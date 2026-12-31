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

#include <brpc/server.h>
#include <fcntl.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <utility>

#include "client/vfs/metasystem/mds/metasystem.h"
#include "common/trace/context.h"
#include "common/trace/trace_manager.h"
#include "test/unit/blockcache/base/mock_mds_server.h"
#include "test/unit/client/vfs/mock/mock_compactor.h"

namespace dingofs {
namespace client {
namespace vfs {
namespace meta {

class MDSMetaSystemTestPeer {
 public:
  static bool InitMdsClient(MDSMetaSystem& metasystem) {
    return metasystem.mds_client_.Init();
  }

  static DirIteratorSPtr OpenDirIterator(MDSMetaSystem& metasystem, Ino ino,
                                         uint64_t fh) {
    auto iterator = DirIterator::New(metasystem.mds_client_,
                                     metasystem.inode_cache_, ino, fh);
    metasystem.dir_iterator_manager_.PutWithFunc(ino, fh, iterator,
                                                 [](const auto&) {});
    return iterator;
  }

  static void PutDentry(MDSMetaSystem& metasystem, Ino parent,
                        const std::string& name, Ino ino) {
    metasystem.PutDentryToCache(parent, name, ino);
  }

  static Ino GetDentry(MDSMetaSystem& metasystem, Ino parent,
                       const std::string& name) {
    return metasystem.GetDentryFromCache(parent, name);
  }

  // What Open() leaves behind for a cached inode.
  static void OpenSession(MDSMetaSystem& metasystem, Ino ino, uint64_t fh,
                          const mds::AttrEntry& attr) {
    auto file_session = metasystem.file_session_map_.Put(
        ino, fh, "rollback-test-session", O_WRONLY);
    auto inode = metasystem.PutInodeToCache(attr);
    file_session->SetInode(inode);
    file_session->GetChunkSet()->InitFlushCheckpoint(inode->Length());
  }

  static CommitTaskSPtr PrepareRunningCommit(MDSMetaSystem& metasystem, Ino ino,
                                             uint64_t fh) {
    auto file_session = metasystem.file_session_map_.Put(
        ino, fh, "flush-test-session", O_WRONLY);

    mds::AttrEntry attr;
    attr.set_ino(ino);
    attr.set_type(pb::mds::FileType::FILE);
    attr.set_length(0);
    file_session->SetInode(metasystem.PutInodeToCache(attr));

    auto chunk_set = file_session->GetChunkSet();
    chunk_set->Append(
        0, {Slice{.id = 1, .size = 4096, .off = 0, .len = 4096, .pos = 0}});
    EXPECT_EQ(chunk_set->TryCommitSlice(true), 1);

    auto tasks = chunk_set->ListCommitTask();
    EXPECT_EQ(tasks.size(), 1);
    EXPECT_TRUE(tasks.front()->MaybeRun());
    return tasks.front();
  }

  static void CompleteForCleanup(MDSMetaSystem& metasystem, Ino ino,
                                 CommitTaskSPtr task) {
    auto file_session = metasystem.file_session_map_.GetSession(ino);
    ASSERT_NE(file_session, nullptr);

    std::vector<mds::ChunkEntry> chunks;
    for (uint32_t chunk_index : task->GetChunkIndexs()) {
      auto* chunk = &chunks.emplace_back();
      chunk->set_index(chunk_index);
      chunk->set_version(1);
      chunk->set_just_descriptor(true);
    }
    file_session->GetChunkSet()->FinishCommitTask(task, chunks);
    task->SetDone(Status::OK());
  }

  static ChunkSetSPtr GetChunkSet(MDSMetaSystem& metasystem, Ino ino) {
    auto file_session = metasystem.file_session_map_.GetSession(ino);
    return file_session == nullptr ? nullptr : file_session->GetChunkSet();
  }
};

namespace test {

using namespace std::chrono_literals;

static mds::FsInfoEntry NewFsInfo() {
  mds::FsInfoEntry fs_info;
  fs_info.set_fs_id(1);
  fs_info.set_fs_name("flush-test");
  fs_info.set_chunk_size(1 << 20);
  fs_info.set_block_size(4096);
  return fs_info;
}

TEST(MDSMetaSystemFlushTest, FailedAttemptTerminatesCurrentFlush) {
  TraceManager trace_manager;
  ::dingofs::client::vfs::test::MockCompactor compactor;
  MDSMetaSystem metasystem(NewFsInfo(), ClientId(), RPC(butil::EndPoint()),
                           trace_manager, compactor);

  constexpr Ino kIno = 100;
  constexpr uint64_t kFh = 200;
  auto task =
      MDSMetaSystemTestPeer::PrepareRunningCommit(metasystem, kIno, kFh);
  auto ctx = std::make_shared<Context>("flush_failure_test");

  std::promise<void> flush_started;
  auto flush = std::async(std::launch::async, [&]() {
    flush_started.set_value();
    return metasystem.Flush(ctx, kIno, kFh);
  });
  flush_started.get_future().wait();
  const auto waiter_deadline = std::chrono::steady_clock::now() + 1s;
  while (task->WaiterCount() == 0 &&
         std::chrono::steady_clock::now() < waiter_deadline) {
    std::this_thread::yield();
  }
  ASSERT_GT(task->WaiterCount(), 0);

  const Status injected = Status::Internal("injected writeslice failure");
  task->SetDone(injected);

  if (flush.wait_for(1s) != std::future_status::ready) {
    // Keep a regression from hanging the test process.  The old implementation
    // immediately reset and retried the failed task; finish that retry so the
    // future can be joined and report the wrong result normally.
    MDSMetaSystemTestPeer::CompleteForCleanup(metasystem, kIno, task);
  }

  ASSERT_EQ(flush.wait_for(1s), std::future_status::ready);
  Status status = flush.get();
  ASSERT_FALSE(status.ok());
  EXPECT_EQ(status.ToString(), injected.ToString());
  EXPECT_EQ(task->Retries(), 0);
  EXPECT_FALSE(task->MaybeRun(/*retry_failed=*/false));
  EXPECT_EQ(task->GetStatus().ToString(), injected.ToString());

  auto retry = std::async(std::launch::async,
                          [&]() { return metasystem.Flush(ctx, kIno, kFh); });
  const auto retry_deadline = std::chrono::steady_clock::now() + 1s;
  while (task->Retries() == 0 &&
         std::chrono::steady_clock::now() < retry_deadline) {
    std::this_thread::yield();
  }
  ASSERT_EQ(task->Retries(), 1);

  // No MDS is reachable in this unit test, so the retried write-slice bthread
  // fails its RPC and the explicit Flush propagates that error.  Waiting on the
  // future also joins the detached bthread: its SetDone is what unblocks
  // AsyncFlushSlice's Wait, so the metasystem is never destroyed while the
  // bthread still dereferences `this`.
  ASSERT_EQ(retry.wait_for(1s), std::future_status::ready);
  EXPECT_FALSE(retry.get().ok());
}

TEST(MDSMetaSystemFlushTest, ConcurrentWriteDoesNotExtendActiveFlush) {
  TraceManager trace_manager;
  ::dingofs::client::vfs::test::MockCompactor compactor;
  MDSMetaSystem metasystem(NewFsInfo(), ClientId(), RPC(butil::EndPoint()),
                           trace_manager, compactor);

  constexpr Ino kIno = 100;
  constexpr uint64_t kFh = 200;
  auto task =
      MDSMetaSystemTestPeer::PrepareRunningCommit(metasystem, kIno, kFh);
  auto ctx = std::make_shared<Context>("flush_barrier_test");

  auto flush = std::async(std::launch::async,
                          [&]() { return metasystem.Flush(ctx, kIno, kFh); });
  const auto waiter_deadline = std::chrono::steady_clock::now() + 1s;
  while (task->WaiterCount() == 0 &&
         std::chrono::steady_clock::now() < waiter_deadline) {
    std::this_thread::yield();
  }
  ASSERT_GT(task->WaiterCount(), 0);

  std::promise<void> write_started;
  auto write = std::async(std::launch::async, [&]() {
    write_started.set_value();
    return metasystem.WriteSlice(
        ctx, kIno, 1, kFh,
        {Slice{.id = 2, .size = 4096, .off = 0, .len = 4096, .pos = 0}});
  });
  write_started.get_future().wait();
  const bool write_was_blocked =
      write.wait_for(20ms) == std::future_status::timeout;

  auto chunk_set = MDSMetaSystemTestPeer::GetChunkSet(metasystem, kIno);
  ASSERT_NE(chunk_set, nullptr);
  if (!write_was_blocked) {
    EXPECT_TRUE(write.get().ok());
    chunk_set->TryCommitSlice(true);
    for (const auto& pending : chunk_set->ListCommitTask()) {
      if (pending != task) {
        MDSMetaSystemTestPeer::CompleteForCleanup(metasystem, kIno, pending);
      }
    }
  }

  MDSMetaSystemTestPeer::CompleteForCleanup(metasystem, kIno, task);
  ASSERT_EQ(flush.wait_for(1s), std::future_status::ready);
  EXPECT_TRUE(flush.get().ok());
  EXPECT_TRUE(write_was_blocked);

  if (write_was_blocked) {
    ASSERT_EQ(write.wait_for(1s), std::future_status::ready);
    EXPECT_TRUE(write.get().ok());
  }

  EXPECT_TRUE(chunk_set->ListCommitTask().empty());
  if (write_was_blocked) {
    EXPECT_TRUE(chunk_set->HasStage());
  }
}

// Single-file MDS with the quota pre-check and the conditional rollback of the
// real one.
class FakeMds : public pb::mds::MDSService {
 public:
  static constexpr Ino kIno = 100;
  static constexpr uint32_t kChunkSize = 1 << 20;

  FakeMds(uint64_t length, uint64_t max_bytes)
      : length_(length), max_bytes_(max_bytes) {}

  void SetPort(int port) { port_ = port; }
  uint64_t Length() const { return length_; }

  void FillInode(pb::mds::Inode* inode) const {
    inode->set_ino(kIno);
    inode->set_type(pb::mds::FileType::FILE);
    inode->set_nlink(1);
    inode->set_length(length_);
    inode->set_version(version_);
  }

  void GetMDSList(google::protobuf::RpcController*,
                  const pb::mds::GetMDSListRequest*,
                  pb::mds::GetMDSListResponse* response,
                  google::protobuf::Closure* done) override {
    brpc::ClosureGuard done_guard(done);
    auto* mds = response->add_mdses();
    mds->set_id(1);
    mds->mutable_location()->set_host("127.0.0.1");
    mds->mutable_location()->set_port(port_);
    mds->set_state(pb::mds::MDS::NORMAL);
    mds->set_is_online(true);
  }

  void GetAttr(google::protobuf::RpcController*, const pb::mds::GetAttrRequest*,
               pb::mds::GetAttrResponse* response,
               google::protobuf::Closure* done) override {
    brpc::ClosureGuard done_guard(done);
    FillInode(response->mutable_inode());
  }

  void WriteSlice(google::protobuf::RpcController*,
                  const pb::mds::WriteSliceRequest* request,
                  pb::mds::WriteSliceResponse* response,
                  google::protobuf::Closure* done) override {
    brpc::ClosureGuard done_guard(done);
    uint64_t length = length_;
    for (const auto& delta : request->delta_slices()) {
      for (const auto& slice : delta.slices()) {
        length = std::max<uint64_t>(length, (delta.chunk_index() * kChunkSize) +
                                                slice.pos() + slice.len());
      }
    }
    if (length > max_bytes_) {
      response->mutable_error()->set_errcode(pb::error::EQUOTA_EXCEED);
      return;
    }

    length_ = length;
    ++version_;
    FillInode(response->mutable_inode());
    for (const auto& delta : request->delta_slices()) {
      auto* chunk = response->add_chunks();
      chunk->set_index(delta.chunk_index());
      chunk->set_version(version_);
      chunk->set_just_descriptor(true);
    }
  }

  void RollbackFile(google::protobuf::RpcController*,
                    const pb::mds::RollbackFileRequest* request,
                    pb::mds::RollbackFileResponse* response,
                    google::protobuf::Closure* done) override {
    brpc::ClosureGuard done_guard(done);
    if (length_ > request->rollback_to_length() &&
        length_ <= request->last_write_length()) {
      length_ = request->rollback_to_length();
      ++version_;
      response->set_shrink_file(true);
    }
    FillInode(response->mutable_inode());
  }

 private:
  uint64_t length_;
  uint64_t version_{1};
  const uint64_t max_bytes_;
  int port_{0};
};

class MDSMetaSystemRollbackTest : public ::testing::Test {
 protected:
  static constexpr Ino kIno = FakeMds::kIno;
  static constexpr uint64_t kFh = 200;

  void Start(uint64_t length, uint64_t max_bytes) {
    fake_mds = std::make_unique<FakeMds>(length, max_bytes);
    ASSERT_EQ(
        server.AddService(fake_mds.get(), brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_EQ(server.Start("127.0.0.1:0", nullptr), 0);
    fake_mds->SetPort(server.listen_address().port);

    auto fs_info = NewFsInfo();
    auto* policy = fs_info.mutable_partition_policy();
    policy->set_type(pb::mds::MONOLITHIC_PARTITION);
    policy->mutable_mono()->set_mds_id(1);
    metasystem = std::make_unique<MDSMetaSystem>(fs_info, ClientId(),
                                                 RPC(server.listen_address()),
                                                 trace_manager, compactor);
    ASSERT_TRUE(MDSMetaSystemTestPeer::InitMdsClient(*metasystem));

    mds::AttrEntry attr;
    fake_mds->FillInode(&attr);
    MDSMetaSystemTestPeer::OpenSession(*metasystem, kIno, kFh, attr);
  }

  void TearDown() override {
    metasystem.reset();
    server.Stop(0);
    server.Join();
  }

  static ContextSPtr NewContext() {
    return std::make_shared<Context>("rollback_test");
  }

  void Write(uint64_t offset, int32_t size) {
    ASSERT_TRUE(
        metasystem->Write(NewContext(), kIno, nullptr, offset, size, kFh).ok());
    ASSERT_TRUE(metasystem
                    ->WriteSlice(NewContext(), kIno, 0, kFh,
                                 {Slice{.id = next_slice_id++,
                                        .size = size,
                                        .off = 0,
                                        .len = size,
                                        .pos = static_cast<int32_t>(offset)}})
                    .ok());
  }

  Status Flush() { return metasystem->Flush(NewContext(), kIno, kFh); }
  Status Rollback() {
    return metasystem->RollbackFile(NewContext(), kIno, kFh);
  }

  uint64_t VisibleLength() {
    Attr attr;
    EXPECT_TRUE(metasystem->GetAttr(NewContext(), kIno, &attr).ok());
    return attr.length;
  }

  TraceManager trace_manager;
  ::dingofs::client::vfs::test::MockCompactor compactor;
  brpc::Server server;
  std::unique_ptr<FakeMds> fake_mds;
  std::unique_ptr<MDSMetaSystem> metasystem;
  uint64_t next_slice_id{1};
};

// The rejected slice never reached the MDS, so there is nothing to shrink, but
// the local write memo must not keep advertising the rejected length.
TEST_F(MDSMetaSystemRollbackTest, RejectedAppendRestoresVisibleLength) {
  Start(/*length=*/4096, /*max_bytes=*/8192);

  Write(4096, 4097);
  ASSERT_FALSE(Flush().ok());
  EXPECT_EQ(VisibleLength(), 8193u);
  ASSERT_TRUE(Rollback().ok());

  EXPECT_EQ(fake_mds->Length(), 4096u);
  EXPECT_EQ(VisibleLength(), 4096u);
}

// WriteSlice alone makes the length durable, so Flush skips FlushFile. The
// checkpoint must still advance or a later rollback drops flushed data.
TEST_F(MDSMetaSystemRollbackTest, RejectedAppendKeepsFlushedData) {
  Start(/*length=*/0, /*max_bytes=*/8192);

  Write(0, 8192);
  ASSERT_TRUE(Flush().ok());
  ASSERT_EQ(fake_mds->Length(), 8192u);

  // The second round also covers the checkpoint surviving a rollback reset.
  for (int round = 0; round < 2; ++round) {
    Write(8192, 4096);
    ASSERT_FALSE(Flush().ok());
    ASSERT_TRUE(Rollback().ok());
    EXPECT_EQ(fake_mds->Length(), 8192u) << "round " << round;
    EXPECT_EQ(VisibleLength(), 8192u) << "round " << round;
  }
}

// Part of the round was committed before the rejection: shrink back to the
// last flush, not to the length at open.
TEST_F(MDSMetaSystemRollbackTest, PartialCommitShrinksToLastFlush) {
  Start(/*length=*/0, /*max_bytes=*/8192);

  Write(0, 4096);
  ASSERT_TRUE(Flush().ok());

  Write(4096, 4096);
  auto chunk_set = MDSMetaSystemTestPeer::GetChunkSet(*metasystem, kIno);
  const auto deadline = std::chrono::steady_clock::now() + 5s;
  while (chunk_set->HasUncommitedSlice() &&
         std::chrono::steady_clock::now() < deadline) {
    chunk_set->TryCommitSlice(true);
    ASSERT_TRUE(metasystem->WriteSlice(NewContext(), kIno, 0, kFh, {}).ok());
    std::this_thread::sleep_for(1ms);
  }
  ASSERT_EQ(fake_mds->Length(), 8192u);

  Write(8192, 4096);
  ASSERT_FALSE(Flush().ok());
  ASSERT_TRUE(Rollback().ok());

  EXPECT_EQ(fake_mds->Length(), 4096u);
  EXPECT_EQ(VisibleLength(), 4096u);
}

TEST(MDSMetaSystemLookupTest, MissingNameIsDroppedFromCaches) {
  ::dingofs::blockcache::MockMDSServer server;
  ASSERT_NO_FATAL_FAILURE(server.Start());
  server.ServeMDSList({server.Entry(1001)});

  auto fs_info = NewFsInfo();
  auto* policy = fs_info.mutable_partition_policy();
  policy->set_type(pb::mds::PartitionType::MONOLITHIC_PARTITION);
  policy->mutable_mono()->set_mds_id(1001);

  TraceManager trace_manager;
  ::dingofs::client::vfs::test::MockCompactor compactor;
  MDSMetaSystem metasystem(fs_info, ClientId(),
                           RPC(StrToEndpoint("127.0.0.1", server.port())),
                           trace_manager, compactor);
  ASSERT_TRUE(MDSMetaSystemTestPeer::InitMdsClient(metasystem));

  using ::testing::_;
  EXPECT_CALL(server.service(), ReadDir(_, _, _, _))
      .WillOnce([](auto*, const auto*, pb::mds::ReadDirResponse* response,
                   auto* done) {
        brpc::ClosureGuard done_guard(done);
        for (const auto& [name, ino] :
             {std::pair{"file", 100}, std::pair{"other", 102}}) {
          auto* entry = response->add_entries();
          entry->set_name(name);
          entry->set_ino(ino);
          entry->mutable_inode()->set_ino(ino);
        }
      });
  EXPECT_CALL(server.service(), Lookup(_, _, _, _))
      .WillOnce(::dingofs::blockcache::Reply(pb::error::ENOT_FOUND));

  constexpr Ino kParent = 1;
  auto ctx = std::make_shared<Context>("lookup_missing_test");
  auto iterator =
      MDSMetaSystemTestPeer::OpenDirIterator(metasystem, kParent, 200);
  DirEntry entry;
  ASSERT_TRUE(iterator->GetValue(ctx, 0, false, entry).ok());
  ASSERT_EQ(entry.name, "file");

  // no cached inode for this ino, so Lookup() has to ask the mds
  MDSMetaSystemTestPeer::PutDentry(metasystem, kParent, "file", 999);
  Attr attr;
  EXPECT_TRUE(metasystem.Lookup(ctx, kParent, "file", &attr).IsNotExist());

  EXPECT_EQ(MDSMetaSystemTestPeer::GetDentry(metasystem, kParent, "file"), 0);
  ASSERT_TRUE(iterator->GetValue(ctx, 0, false, entry).ok());
  EXPECT_EQ(entry.name, "other");
}

}  // namespace test
}  // namespace meta
}  // namespace vfs
}  // namespace client
}  // namespace dingofs
