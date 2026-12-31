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

#include <gflags/gflags.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <chrono>
#include <exception>
#include <filesystem>
#include <fstream>
#include <map>

#include "blockcache/block/local_cache.h"
#include "blockcache/block/uploader.h"
#include "blockcache/core/filesystem/io_ring.h"
#include "blockcache/core/reactor/uring.h"
#include "blockcache/store/disk_cache_group.h"
#include "common/options/cache.h"
#include "test/unit/blockcache/base/runtime.h"
#include "test/unit/blockcache/base/temp_dir.h"

namespace dingofs::blockcache {
DECLARE_uint32(upload_stage_retry_delay_s);
DECLARE_uint32(disk_state_check_duration_ms);
DECLARE_uint32(disk_state_unstable2normal_succ_num);

namespace {
using namespace std::chrono_literals;
namespace fs = std::filesystem;
using Clock = std::chrono::steady_clock;

BlockHandle Handle(uint64_t id) { return {.fs_id = 1, .id = id, .size = 4096}; }

TEST(HealthStateMachineTest, TransitionToDownAndWindowRecovery) {
  HealthStateMachine state(1, 1, 1, 3);
  state.OnError(1);
  state.Advance(100);
  state.OnError(1);
  state.Advance(100);
  EXPECT_EQ(state.state(), DiskHealth::kUnstable);
  state.Advance(99);
  EXPECT_EQ(state.state(), DiskHealth::kUnstable);
  state.OnSuccess(1);
  state.Advance(103);
  EXPECT_EQ(state.state(), DiskHealth::kDown);
  state.OnSuccess(1);
  state.Advance(104);
  EXPECT_EQ(state.state(), DiskHealth::kDown);
  state.TransitionToDown(105);
  state.OnSuccess(1);
  state.Advance(106);
  state.OnError(1);
  state.Advance(107);
  state.OnSuccess(1);
  state.Advance(108);
  EXPECT_EQ(state.state(), DiskHealth::kDown);
  state.OnSuccess(1);
  state.Advance(110);
  EXPECT_EQ(state.state(), DiskHealth::kNormal);
}

TEST(HealthCheckerTest, InFlightIoSuccessDoesNotPolluteDownRecovery) {
  gflags::FlagSaver flags;
  FLAGS_disk_state_check_duration_ms = 30;
  FLAGS_disk_state_unstable2normal_succ_num = 2;
  ScopedRuntime runtime;
  TempDir tmp;
  DiskCacheLayout layout(tmp.path().string());
  std::ofstream(layout.LockPath()) << "disk";
  RunOnShard(0, [&]() -> Future<> {
    HealthChecker health(layout);
    health.MarkDown("test");
    for (int i = 0; i < 10; ++i) health.IoSuccess();
    const auto start = Clock::now();
    (void)health.Start();
    EXPECT_TRUE(co_await YieldUntil([&] { return health.IsNormal(); }, 2s));
    EXPECT_GE(Clock::now() - start, 80ms);
    co_await health.Shutdown();
  });
}

TEST(CacheManagerTest, StagedProtectedFromCacheEraseAndDowngrade) {
  CacheManager manager(DiskCacheLayout("unused"), 65536);
  const auto h = Handle(1);
  manager.Insert(h, 1, true);
  manager.Insert(h, 2, false);
  manager.EraseCache(h);
  EXPECT_EQ(manager.GetStats().staged_blocks, 1);
  EXPECT_EQ(manager.GetStats().cached_blocks, 0);
  manager.EraseStage(h);
  EXPECT_EQ(manager.GetStats().cached_blocks, 1);
  manager.EraseCache(h);
  EXPECT_FALSE(manager.Exist(h));
}

struct Storage : ObjectStorage {
  Storage() : ObjectStorage(nullptr) {}
  std::map<uint64_t, std::string> data;
  int gets = 0;
  Future<Status> Get(BlockHandle, uint64_t, uint32_t length, char* buffer,
                     ObjectGetOption) override {
    ++gets;
    std::fill_n(buffer, length, 's');
    co_return Status::OK();
  }
  int puts = 0;
  bool fail_once = false;
  bool hold = false;
  Future<Status> Put(BlockHandle h, BufferViews views,
                     ObjectPutOption) override {
    ++puts;
    if (std::exchange(fail_once, false)) co_return Status::NotFound("bucket");
    while (hold) co_await Sleep(5ms);
    data[h.id].assign(static_cast<char*>(views.front().data),
                      views.front().size);
    co_return Status::OK();
  }
};

struct Store : CacheStore {
  MOCK_METHOD(Future<Status>, Start, (UploadFunc, RecoverFunc), (override));
  MOCK_METHOD(Future<>, Shutdown, (), (override));
  MOCK_METHOD(Future<Status>, Stage, (BlockHandle, BufferViews), (override));
  MOCK_METHOD(Future<Status>, Cache, (BlockHandle, BufferViews), (override));
  MOCK_METHOD(Future<Status>, Delete, (BlockHandle), (override));
  MOCK_METHOD(Future<bool>, Exists, (BlockHandle), (override));
  MOCK_METHOD(Future<CacheStats>, GetStats, (), (override));
  MOCK_METHOD(Future<Status>, Load, (BlockHandle, uint64_t, uint32_t, char*),
              (override));
  MOCK_METHOD(Future<Status>, RemoveStage, (BlockHandle), (override));
};

class StageUploadRecoveryTest : public testing::Test {
 protected:
  gflags::FlagSaver flags;
  ScopedRuntime runtime;
  TempDir tmp;
  const std::string root = (tmp.path() / "disk").string();
  const std::string hidden = root + ".hidden";
  DiskCacheLayout layout{root};
  Storage storage;
  void SetUp() override {
    FLAGS_upload_stage_retry_delay_s = 60;
    FLAGS_disk_state_check_duration_ms = 50;
    FLAGS_disk_state_unstable2normal_succ_num = 1;
  }

  template <class Fn>
  void Run(Fn test, bool multi = false) {
    RunOnShard(0, [&]() -> Future<> {
      DiskOption first{0, root, 1ULL << 30};
      CacheStoreUPtr disk;
      if (multi)
        disk = std::make_unique<DiskCacheGroup>(
            std::vector<DiskOption>{first, {1, root + "1", 1ULL << 30}});
      else
        disk = std::make_unique<DiskCache>(first);
      Uploader uploader(disk.get(), &storage);
      co_await uploader.Start();
      auto status = co_await disk->Start([](BlockHandle) {},
                                         [&] { uploader.WakeRetry(); });
      EXPECT_TRUE(status.ok()) << status.ToString();
      std::exception_ptr error;
      try {
        co_await Yield();
        if (status.ok()) co_await test(*disk, uploader);
      } catch (...) {
        error = std::current_exception();
      }
      storage.hold = false;
      co_await uploader.Shutdown();
      co_await disk->Shutdown();
      if (error) std::rethrow_exception(error);
    });
  }

  Future<> Stage(CacheStore& disk, BlockHandle h) {
    std::string bytes(h.size, static_cast<char>(h.id));
    BufferView view(bytes.data(), h.size);
    const Status status = co_await disk.Stage(h, {&view, 1});
    EXPECT_TRUE(status.ok()) << status.ToString();
  }

  Future<> WaitFor(CacheStore& disk, uint64_t staged,
                   DiskHealth health = DiskHealth::kNormal) {
    auto deadline = Clock::now() + (health == DiskHealth::kDown ? 1s : 6s);
    do {
      auto stats = co_await disk.GetStats();
      if (stats.staged_blocks == staged && stats.disks.front().health == health)
        co_return;
      co_await Sleep(10ms);
    } while (Clock::now() < deadline);
    ADD_FAILURE() << "Expected " << staged << " staged and health "
                  << static_cast<int>(health);
  }

  void ExpectEmpty() {
    for (const auto& entry :
         fs::recursive_directory_iterator(layout.StageDir()))
      EXPECT_TRUE(entry.is_directory()) << entry.path();
  }
};

TEST_F(StageUploadRecoveryTest, ClientCache003DirectoryHideAndRestore) {
  FLAGS_disk_state_check_duration_ms = 3000;
  FLAGS_disk_state_unstable2normal_succ_num = 0;
  Run([&](CacheStore& disk, Uploader& uploader) -> Future<> {
    for (int i = 1; i <= 16; ++i) co_await Stage(disk, Handle(i));
    fs::rename(root, hidden);
    for (int i = 1; i <= 16; ++i) uploader.Enqueue(Handle(i));
    co_await WaitFor(disk, 16, DiskHealth::kDown);
    EXPECT_EQ(storage.puts, 0);
    fs::rename(hidden, root);
    co_await WaitFor(disk, 0);
    EXPECT_EQ(storage.puts, 16);
    for (int i = 1; i <= 16; ++i)
      EXPECT_EQ(storage.data[i], std::string(4096, static_cast<char>(i)));
    ExpectEmpty();
  });
}

TEST_F(StageUploadRecoveryTest,
       RemoveStageDuringDirectoryHideRetriesOnlyCleanup) {
  Run([&](CacheStore& disk, Uploader& uploader) -> Future<> {
    auto h = Handle(1);
    co_await Stage(disk, h);
    auto parent = fs::path(layout.StagePath(h)).parent_path();
    fs::rename(parent, hidden);
    char buf[4096]{};
    EXPECT_TRUE((co_await disk.Load(h, 0, h.size, buf)).IsCacheDown());
    EXPECT_TRUE((co_await disk.RemoveStage(h)).IsCacheDown());
    fs::rename(hidden, parent);
    co_await WaitFor(disk, 1);
    storage.hold = true;
    uploader.Enqueue(h);
    EXPECT_TRUE(co_await YieldUntil([&] { return storage.puts == 1; }));
    fs::rename(root, hidden);
    storage.hold = false;
    co_await WaitFor(disk, 1, DiskHealth::kDown);
    fs::rename(hidden, root);
    co_await WaitFor(disk, 0);
    EXPECT_EQ(storage.puts, 1);
    ExpectEmpty();
  });
}

void PollUnlink() {
  // Collect the CQE without running the queued unlink continuation.
  auto& ring = ThisIoRing();
  EXPECT_GT(ring.inflight(), 0);
  const auto deadline = Clock::now() + 1s;
  while (ring.inflight() && Clock::now() < deadline) ring.Poll();
  EXPECT_EQ(ring.inflight(), 0);
}

TEST_F(StageUploadRecoveryTest, LoadDuringRemoveStageReadsCacheLink) {
  if (!IsUringOpSupported(IORING_OP_UNLINKAT)) GTEST_SKIP();
  Run([&](CacheStore& disk, Uploader&) -> Future<> {
    auto h = Handle(1);
    co_await Stage(disk, h);
    auto removed = disk.RemoveStage(h);
    PollUnlink();
    EXPECT_FALSE(removed.Available());
    EXPECT_FALSE(fs::exists(layout.StagePath(h)));
    char buf[4096]{};
    auto loaded = disk.Load(h, 0, h.size, buf);
    EXPECT_TRUE((co_await std::move(removed)).ok());
    EXPECT_TRUE((co_await std::move(loaded)).ok());
    EXPECT_EQ(std::string(buf, h.size), std::string(h.size, 1));
  });
}

TEST_F(StageUploadRecoveryTest, TruncatedStageFallsBackToStorage) {
  FLAGS_cache_dir = root;
  FLAGS_cache_dir_uuid.clear();
  RunOnShard(0, [&]() -> Future<> {
    LocalCache cache(&storage);
    EXPECT_TRUE((co_await cache.Start()).ok());
    auto h = Handle(1);
    std::string bytes(h.size, 'a');
    BufferView view(bytes.data(), h.size);
    storage.hold = true;
    EXPECT_TRUE((co_await cache.Put(h, {&view, 1}, {.stage = true})).ok());
    EXPECT_TRUE(co_await YieldUntil([&] { return storage.puts == 1; }));
    std::error_code ec;
    fs::resize_file(layout.StagePath(h), 0, ec);
    EXPECT_FALSE(ec) << ec.message();
    char buf[4096]{};
    auto local =
        co_await cache.Get(h, 0, h.size, buf, {.retrieve_storage = false});
    EXPECT_TRUE(local.IsNotFound()) << local.ToString();
    EXPECT_EQ(storage.gets, 0);
    EXPECT_TRUE((co_await cache.Get(h, 0, h.size, buf)).ok());
    EXPECT_EQ(storage.gets, 1);
    EXPECT_EQ(std::string(buf, h.size), std::string(h.size, 's'));
    storage.hold = false;
    co_await cache.Shutdown();
  });
}

TEST_F(StageUploadRecoveryTest, RemoveStageToctouDoubleUnlink) {
  if (!IsUringOpSupported(IORING_OP_UNLINKAT)) GTEST_SKIP();
  Run([&](CacheStore& disk, Uploader&) -> Future<> {
    co_await Stage(disk, Handle(1));
    fs::rename(root, hidden);
    auto removed = disk.RemoveStage(Handle(1));
    PollUnlink();
    fs::rename(hidden, root);
    EXPECT_TRUE((co_await std::move(removed)).ok());
    co_await WaitFor(disk, 0);
    ExpectEmpty();
  });
}

TEST_F(StageUploadRecoveryTest,
       TransientErrorsTruncatedAndStorageNotFoundRetry) {
  RunOnShard(0, [&]() -> Future<> {
    Store store;
    Uploader uploader(&store, &storage);
    storage.fail_once = true;
    int loads = 0, removes = 0;
    auto start = Clock::now();
    EXPECT_CALL(store, Load)
        .Times(4)
        .WillRepeatedly([&](BlockHandle h, uint64_t, uint32_t,
                            char* buf) -> Future<Status> {
          if (++loads == 1) {
            uploader.WakeRetry();
            co_return Status::IoError("lost wake");
          }
          if (loads == 2) {
            FLAGS_upload_stage_retry_delay_s = 0;
            start = Clock::now();
            co_return Status::NotExist(ENODEV, "offline");
          }
          std::fill_n(buf, h.size, 'a');
          co_return Status::OK();
        });
    EXPECT_CALL(store, RemoveStage)
        .Times(2)
        .WillRepeatedly([&](BlockHandle) -> Future<Status> {
          co_return ++removes == 1 ? Status::IoError("unlink") : Status::OK();
        });
    co_await uploader.Start();
    uploader.Enqueue(Handle(1));
    EXPECT_TRUE(co_await YieldUntil([&] { return removes == 2; }, 2s));
    EXPECT_GE(Clock::now() - start, 300ms);
    co_await uploader.Shutdown();
    EXPECT_EQ(storage.puts, 2);
  });

  Run([&](CacheStore& disk, Uploader& uploader) -> Future<> {
    char buf[4096]{};
    for (int i = 1; i <= 4; ++i) {
      auto h = Handle(i);
      co_await Stage(disk, h);
      fs::resize_file(layout.StagePath(h), 0);
      EXPECT_TRUE((co_await disk.Load(h, 0, h.size, buf)).IsOutOfRange());
    }
    for (int id : {4, 5}) {
      auto h = Handle(id);
      const auto path = layout.StagePath(h);
      if (id == 5) {
        co_await Stage(disk, h);
        fs::rename(path, hidden);
        EXPECT_TRUE((co_await disk.Load(h, 0, h.size, buf)).IsNotExist());
      }
      const auto before = (co_await disk.GetStats()).misses;
      uploader.Enqueue(h);
      const auto deadline = Clock::now() + 1s;
      while ((co_await disk.GetStats()).misses == before &&
             Clock::now() < deadline)
        co_await Sleep(10ms);
      auto stats = co_await disk.GetStats();
      EXPECT_GT(stats.misses, before);
      EXPECT_EQ(stats.io_errors, 0);
      EXPECT_EQ(stats.disks.front().health, DiskHealth::kNormal);
      EXPECT_EQ(stats.staged_blocks, 4);
      EXPECT_FALSE(storage.data.contains(id));
      std::string expected(h.size, static_cast<char>(id));
      if (id == 4)
        std::ofstream(path) << expected;
      else
        fs::rename(hidden, path);
      co_await WaitFor(disk, 3);
      EXPECT_EQ(storage.data[id], expected);
    }
  });
}

TEST_F(StageUploadRecoveryTest, ShutdownAndMultiDiskRecovery) {
  RunOnShard(0, [&]() -> Future<> {
    Store store;
    Uploader uploader(&store, &storage);
    storage.hold = true;
    EXPECT_CALL(store, Load)
        .Times(2)
        .WillRepeatedly(
            [](BlockHandle h, uint64_t, uint32_t, char* buf) -> Future<Status> {
              if (h.id == 1) co_return Status::CacheDown("offline");
              std::fill_n(buf, h.size, 'b');
              co_return Status::OK();
            });
    EXPECT_CALL(store, RemoveStage(Handle(2))).WillOnce([](BlockHandle) {
      return MakeReadyFuture<Status>(Status::OK());
    });
    co_await uploader.Start();
    uploader.Enqueue(Handle(1));
    uploader.Enqueue(Handle(2));
    EXPECT_TRUE(co_await YieldUntil([&] { return storage.puts == 1; }));
    const auto start = Clock::now();
    auto closed = uploader.Shutdown();
    EXPECT_FALSE(closed.Available());
    storage.hold = false;
    co_await std::move(closed);
    EXPECT_LT(Clock::now() - start, 1s);
  });
  storage.data.clear();
  Run(
      [&](CacheStore& disk, Uploader& uploader) -> Future<> {
        auto stats = co_await disk.GetStats();
        ConsistentHash hash;
        for (auto& d : stats.disks) hash.Add(d.uuid, d.capacity_bytes);
        hash.Finalize();
        uint64_t a = 1, b = 1;
        while (hash.GetMember(a) != stats.disks[0].uuid) ++a;
        while (hash.GetMember(b) != stats.disks[1].uuid) ++b;
        co_await Stage(disk, Handle(a));
        co_await Stage(disk, Handle(b));
        fs::rename(root, hidden);
        uploader.Enqueue(Handle(a));
        uploader.Enqueue(Handle(b));
        co_await WaitFor(disk, 1, DiskHealth::kDown);
        EXPECT_TRUE(storage.data.contains(b));
        EXPECT_FALSE(storage.data.contains(a));
        co_await Sleep(150ms);
        EXPECT_FALSE(fs::exists(root));
        fs::rename(hidden, root);
        co_await WaitFor(disk, 0);
        EXPECT_TRUE(storage.data.contains(a));
      },
      true);
}

}  // namespace
}  // namespace dingofs::blockcache
