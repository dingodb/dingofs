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

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>
#include <string>

#include "blockcache/common/block_handle.h"
#include "blockcache/object/client.h"
#include "blockcache/object/object.h"
#include "common/blockaccess/accesser_common.h"
#include "common/status.h"
#include "test/unit/blockcache/base/runtime.h"
#include "test/unit/common/blockaccess/mock/mock_accesser.h"

namespace dingofs {
namespace blockcache {

using blockaccess::GetObjectAsyncContext;
using blockaccess::MockBlockAccesser;
using ::testing::_;
using ::testing::StrictMock;

// RunOnShard keeps each coroutine lambda alive until its coroutine ends.
// NOLINTBEGIN(cppcoreguidelines-avoid-capturing-lambda-coroutines)

namespace {

constexpr unsigned kShard = 0;
constexpr BlockHandle kHandle{.fs_id = 1, .id = 1, .index = 0, .size = 64};

// Hands every filesystem the same accesser.
class FakeStorageClient final : public StorageClient {
 public:
  explicit FakeStorageClient(blockaccess::BlockAccesser* accesser)
      : StorageClient(nullptr), accesser_(accesser) {
    Start();
  }

  Status GetOrCreate(uint64_t /*fs_id*/,
                     blockaccess::BlockAccesser** accesser) override {
    *accesser = accesser_;
    return Status::OK();
  }

 private:
  blockaccess::BlockAccesser* accesser_;
};

// Completes an AsyncGet on the spot with `data`, which may be shorter than
// what was asked for.
auto Serve(const std::string& data) {
  return [data](const std::string& /*key*/,
                const std::shared_ptr<GetObjectAsyncContext>& ctx) {
    const size_t n = std::min(data.size(), ctx->len);
    std::memcpy(ctx->buf, data.data(), n);
    ctx->actual_len = n;
    ctx->status = Status::OK();
    ctx->cb(ctx);
  };
}

}  // namespace

class ObjectStorageTest : public ::testing::Test {
 protected:
  Status Get(uint64_t offset, uint32_t length, std::string* out) {
    out->assign(length, '\0');
    return RunOnShard(kShard, [&] {
      return storage_.Get(kHandle, offset, length, out->data());
    });
  }

  gflags::FlagSaver flag_saver_;
  ScopedRuntime runtime_;
  StrictMock<MockBlockAccesser> accesser_;
  FakeStorageClient client_{&accesser_};
  ObjectStorage storage_{&client_};
};

TEST_F(ObjectStorageTest, Get) {
  {  // all of the range
    EXPECT_CALL(accesser_, AsyncGet(kHandle.StoreKey(), _))
        .WillOnce(Serve(std::string(64, 'x')));
    std::string out;
    const Status status = Get(0, 64, &out);
    EXPECT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(out, std::string(64, 'x'));
  }

  {  // a short read fails, and is not tried again: the object is truncated
    EXPECT_CALL(accesser_, AsyncGet(kHandle.StoreKey(), _))
        .WillOnce(Serve(std::string(16, 'x')));
    std::string out;
    const Status status = Get(0, 64, &out);
    EXPECT_TRUE(status.IsEndOfFile()) << status.ToString();
  }
}

// NOLINTEND(cppcoreguidelines-avoid-capturing-lambda-coroutines)

}  // namespace blockcache
}  // namespace dingofs
