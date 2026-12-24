/*
 * Copyright (c) 2026 dingodb.com, Inc. All Rights Reserved
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

/*
 * Project: DingoFS
 * Created Date: 2026-12-24
 * Author: AI
 */

#include <gflags/gflags.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <cstdint>
#include <cstring>
#include <memory>
#include <string>

#include "blockcache/block/block_cache.h"
#include "blockcache/block/local_cache.h"
#include "blockcache/block/uploader.h"
#include "blockcache/common/block_handle.h"
#include "blockcache/common/route.h"
#include "blockcache/core/memory/buffer_view.h"
#include "blockcache/core/reactor/coroutine.h"
#include "blockcache/object/object.h"
#include "blockcache/store/cache_store.h"
#include "common/status.h"
#include "test/unit/blockcache/base/runtime.h"

namespace dingofs {
namespace blockcache {

using ::testing::_;
using ::testing::AnyNumber;
using ::testing::NotNull;
using ::testing::StrictMock;

// RunOnShard keeps each coroutine lambda alive until its coroutine ends.
// NOLINTBEGIN(cppcoreguidelines-avoid-capturing-lambda-coroutines)

namespace {

class MockCacheStore : public CacheStore {
 public:
  MOCK_METHOD(Future<Status>, Start, (UploadFunc uploader), (override));
  MOCK_METHOD(Future<>, Shutdown, (), (override));
  MOCK_METHOD(Future<Status>, Stage, (BlockHandle handle, BufferViews block),
              (override));
  MOCK_METHOD(Future<Status>, RemoveStage, (BlockHandle handle), (override));
  MOCK_METHOD(Future<Status>, Cache, (BlockHandle handle, BufferViews block),
              (override));
  MOCK_METHOD(Future<Status>, Load,
              (BlockHandle handle, uint64_t offset, uint32_t length,
               char* buffer),
              (override));
  MOCK_METHOD(Future<Status>, Delete, (BlockHandle handle), (override));
  MOCK_METHOD(Future<bool>, Exists, (BlockHandle handle), (override));
  MOCK_METHOD(Future<CacheStats>, GetStats, (), (override));
};

class MockObjectStorage : public ObjectStorage {
 public:
  MockObjectStorage() : ObjectStorage(nullptr) {}

  MOCK_METHOD(Future<Status>, Put,
              (BlockHandle handle, BufferViews block, ObjectPutOption option),
              (override));
  MOCK_METHOD(Future<Status>, Get,
              (BlockHandle handle, uint64_t offset, uint32_t length,
               char* buffer, ObjectGetOption option),
              (override));
};

constexpr unsigned kShard = 0;
constexpr uint32_t kBlockSize = 10000;  // not a whole number of pages

template <typename T>
auto Ready(T value) {
  return [value](auto&&...) { return MakeReadyFuture<T>(value); };
}

// Fills what the storage is asked for with `c`.
auto Serve(char c) {
  return [c](BlockHandle /*handle*/, uint64_t /*offset*/, uint32_t length,
             char* buffer, ObjectGetOption /*option*/) {
    std::memset(buffer, c, length);
    return MakeReadyFuture<Status>(Status::OK());
  };
}

}  // namespace

class LocalCacheTest : public ::testing::Test {
 protected:
  void SetUp() override {
    CallOn(kShard, [this] {
      cache_ = std::make_unique<LocalCache>(&storage_);
      // LocalCache builds its disk cache group itself: swap the mock in, and
      // an uploader on top of it, which keeps a pointer to the store.
      auto store = std::make_unique<StrictMock<MockCacheStore>>();
      store_ = store.get();
      cache_->store_ = std::move(store);
      cache_->uploader_ = std::make_unique<Uploader>(store_, &storage_);
    });

    EXPECT_CALL(*store_, Start(_)).WillOnce(Ready(Status::OK()));
    const Status status =
        RunOnShard(kShard, [this] { return cache_->Start(); });
    ASSERT_TRUE(status.ok()) << status.ToString();
  }

  void TearDown() override {
    EXPECT_CALL(*store_, Shutdown()).WillOnce([] {
      return MakeReadyFuture<>();
    });
    RunOnShard(kShard, [this]() -> Future<> {
      co_await cache_->Shutdown();
      cache_.reset();
    });
  }

  // A block of kBlockSize bytes that shard kShard owns.
  static BlockHandle OwnedHandle() {
    return CallOn(kShard, [] {
      BlockHandle handle{.fs_id = 1, .id = 1, .index = 0, .size = kBlockSize};
      while (GetOwnerShard(handle) != kShard) {
        ++handle.id;
      }
      return handle;
    });
  }

  // A miss in the disk cache, for any range of `handle`.
  void ExpectMiss(BlockHandle handle) {
    EXPECT_CALL(*store_, Load(handle, _, _, NotNull()))
        .WillOnce(Ready(Status::NotFound("not cached")));
  }

  Status Get(BlockHandle handle, uint64_t offset, uint32_t length,
             std::string* out) {
    return RunOnShard(kShard, [&] {
      return cache_->Get(handle, offset, length, out->data());
    });
  }

  gflags::FlagSaver flag_saver_;
  ScopedRuntime runtime_;
  StrictMock<MockObjectStorage> storage_;
  MockCacheStore* store_ = nullptr;  // owned by cache_
  LocalCacheUPtr cache_;
};

TEST_F(LocalCacheTest, GetPastBlockEnd) {
  const BlockHandle handle = OwnedHandle();

  {  // a page that runs past the block's end asks the storage up to it only
    ExpectMiss(handle);
    EXPECT_CALL(storage_, Get(handle, 8192, kBlockSize - 8192, NotNull(), _))
        .WillOnce(Serve('x'));
    EXPECT_CALL(*store_, Exists(handle))  // the prefetch GetPart starts
        .Times(AnyNumber())
        .WillRepeatedly(Ready(true));

    std::string out(4096, 'z');
    const Status status = Get(handle, 8192, 4096, &out);
    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(out, std::string(kBlockSize - 8192, 'x') +
                       std::string(4096 - (kBlockSize - 8192), 'z'));
  }

  {  // so do pages that cover the whole block, which is then cached
    ExpectMiss(handle);
    EXPECT_CALL(storage_, Get(handle, 0, kBlockSize, NotNull(), _))
        .WillOnce(Serve('x'));
    EXPECT_CALL(*store_, Cache(handle, _)).WillOnce(Ready(Status::OK()));

    std::string out(12288, 'z');
    const Status status = Get(handle, 0, 12288, &out);
    ASSERT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(out, std::string(kBlockSize, 'x') +
                       std::string(12288 - kBlockSize, 'z'));
  }

  {  // and one that starts at or past it is refused
    ExpectMiss(handle);
    std::string out(4096, 'z');
    const Status status = Get(handle, kBlockSize, 4096, &out);
    EXPECT_TRUE(status.IsInvalidParam()) << status.ToString();
  }
}

// NOLINTEND(cppcoreguidelines-avoid-capturing-lambda-coroutines)

}  // namespace blockcache
}  // namespace dingofs
