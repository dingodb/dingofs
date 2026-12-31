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
#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <future>
#include <memory>
#include <thread>
#include <vector>

#include "client/vfs/components/warmup_manager.h"
#include "client/vfs/metasystem/mds/metasystem.h"
#include "common/options/client.h"
#include "common/trace/context.h"
#include "common/trace/trace_manager.h"
#include "test/unit/client/vfs/mock/mock_compactor.h"
#include "utils/time.h"

namespace dingofs::client::vfs::meta {

DECLARE_uint32(vfs_meta_chunk_fresh_time_s);
DECLARE_uint32(vfs_meta_open_threshold_count);

class MDSMetaSystemCacheConsistencyTest : public ::testing::Test {
 protected:
  static constexpr Ino kIno = 100;
  static constexpr uint64_t kFh = 200;

  class FakeMds : public pb::mds::MDSService {
   public:
    int port{0};
    std::atomic<int> open_count{0};
    std::atomic<bool> block_open{false};
    std::promise<void> open_returned;
    std::shared_future<void> resume_open = open_returned.get_future().share();

    std::atomic<uint64_t> version{1};

    std::atomic<uint64_t> atime{1}, mtime{1}, ctime{1}, length{4096};
    std::array<std::atomic<uint64_t>, 2> chunk_versions{{1, 1}};
    std::atomic<bool> fail_next_net_error{false};
    std::atomic<bool> timeout_copy{false};
    std::atomic<bool> delete_target{false};
    std::atomic<bool> empty_directory{false};
    std::atomic<bool> block_write{false};
    std::promise<void> batch_started;
    std::promise<void> resume_batch;
    std::promise<void> write_started;
    std::promise<void> resume_write;
    std::atomic<int> read_calls{0};

    bool FailIfRequested(google::protobuf::RpcController* controller) {
      if (!fail_next_net_error.exchange(false)) return false;
      static_cast<brpc::Controller*>(controller)
          ->SetFailed(EHOSTDOWN, "injected net error");
      return true;
    }
    void ChangeContent() {
      ++version;
      ++mtime;
      ++ctime;
    }
    void SimulateRemoteWrite(uint32_t chunk_index = 0) {
      ChangeContent();
      ++chunk_versions.at(chunk_index);
    }
    void SimulateOpen() {
      ++version;
      ++atime;
    }

    void FillInode(pb::mds::Inode* inode) const {
      inode->set_ino(kIno);
      inode->set_type(pb::mds::FileType::FILE);
      inode->set_nlink(1);
      inode->set_length(length.load());
      inode->set_atime(atime.load());
      inode->set_mtime(mtime.load());
      inode->set_ctime(ctime.load());
      inode->set_version(version.load());
    }

    ChunkEntry ChunkAtCurrentVersion(uint32_t index = 0) const {
      ChunkEntry chunk;
      chunk.set_index(index);
      chunk.set_version(chunk_versions.at(index).load());
      auto* slice = chunk.add_slices();
      slice->set_id(chunk.version());
      slice->set_size(4096);
      slice->set_len(4096);
      return chunk;
    }

    void GetMDSList(google::protobuf::RpcController*,
                    const pb::mds::GetMDSListRequest*,
                    pb::mds::GetMDSListResponse* response,
                    google::protobuf::Closure* done) override {
      brpc::ClosureGuard done_guard(done);
      auto* mds = response->add_mdses();
      mds->set_id(1);
      mds->mutable_location()->set_host("127.0.0.1");
      mds->mutable_location()->set_port(port);
      mds->set_state(pb::mds::MDS::NORMAL);
      mds->set_is_online(true);
    }

    void GetAttr(google::protobuf::RpcController*,
                 const pb::mds::GetAttrRequest*,
                 pb::mds::GetAttrResponse* response,
                 google::protobuf::Closure* done) override {
      brpc::ClosureGuard done_guard(done);
      FillInode(response->mutable_inode());
    }

    void Open(google::protobuf::RpcController* controller,
              const pb::mds::OpenRequest* request,
              pb::mds::OpenResponse* response,
              google::protobuf::Closure* done) override {
      brpc::ClosureGuard guard(done);
      if (FailIfRequested(controller)) return;
      ++open_count;
      if (block_open.load()) {
        EXPECT_EQ(resume_open.wait_for(std::chrono::seconds(3)),
                  std::future_status::ready);
      }
      SimulateOpen();
      if (request->flags() & O_TRUNC) {
        length = 0;
        ++mtime;
        ++ctime;
      }
      FillInode(response->mutable_inode());
    }

    void Release(google::protobuf::RpcController*,
                 const pb::mds::ReleaseRequest*, pb::mds::ReleaseResponse*,
                 google::protobuf::Closure* done) override {
      brpc::ClosureGuard guard(done);
    }

    void Lookup(google::protobuf::RpcController*, const pb::mds::LookupRequest*,
                pb::mds::LookupResponse* response,
                google::protobuf::Closure* done) override {
      brpc::ClosureGuard guard(done);
      FillInode(response->mutable_inode());
    }

    void Link(google::protobuf::RpcController*, const pb::mds::LinkRequest*,
              pb::mds::LinkResponse* response,
              google::protobuf::Closure* done) override {
      brpc::ClosureGuard guard(done);
      ++version;
      ++ctime;
      FillInode(response->mutable_inode());
      response->mutable_inode()->set_nlink(2);
      response->mutable_parent_inode()->set_ino(1);
    }
    void UnLink(google::protobuf::RpcController*, const pb::mds::UnLinkRequest*,
                pb::mds::UnLinkResponse* response,
                google::protobuf::Closure* done) override {
      brpc::ClosureGuard guard(done);
      ++version;
      ++ctime;
      FillInode(response->mutable_inode());
      if (delete_target) response->mutable_inode()->set_nlink(0);
      response->mutable_parent_inode()->set_ino(1);
    }
    void Rename(google::protobuf::RpcController*, const pb::mds::RenameRequest*,
                pb::mds::RenameResponse* response,
                google::protobuf::Closure* done) override {
      brpc::ClosureGuard guard(done);
      ++version;
      ++ctime;
      FillInode(response->mutable_child_inode());
      if (delete_target) {
        response->mutable_child_inode()->set_ino(102);
        FillInode(response->mutable_deleted_inode());
        response->mutable_deleted_inode()->set_nlink(0);
      }
      response->mutable_old_parent_inode()->set_ino(1);
      response->mutable_new_parent_inode()->set_ino(1);
    }

    void ReadDir(google::protobuf::RpcController*,
                 const pb::mds::ReadDirRequest* request,
                 pb::mds::ReadDirResponse* response,
                 google::protobuf::Closure* done) override {
      brpc::ClosureGuard guard(done);
      if (!request->last_name().empty() || empty_directory) return;
      auto* entry = response->add_entries();
      entry->set_name("file");
      entry->set_ino(kIno);
      if (request->with_attr()) FillInode(entry->mutable_inode());
    }

    void ReadSlice(google::protobuf::RpcController*,
                   const pb::mds::ReadSliceRequest* request,
                   pb::mds::ReadSliceResponse* response,
                   google::protobuf::Closure* done) override {
      brpc::ClosureGuard guard(done);
      ++read_calls;
      for (const auto& desc : request->chunk_descriptors())
        *response->add_chunks() = ChunkAtCurrentVersion(desc.index());
    }

    void BatchReadSlice(google::protobuf::RpcController*,
                        const pb::mds::BatchReadSliceRequest* request,
                        pb::mds::BatchReadSliceResponse* response,
                        google::protobuf::Closure* done) override {
      brpc::ClosureGuard guard(done);
      for (const auto& in : request->entries()) {
        auto* out = response->add_entries();
        out->set_ino(in.ino());
        *out->mutable_chunk() = ChunkAtCurrentVersion();
      }
      EXPECT_EQ(request->entries_size(), 4);
      batch_started.set_value();
      resume_batch.get_future().wait();
    }

    void WriteSlice(google::protobuf::RpcController*,
                    const pb::mds::WriteSliceRequest* request,
                    pb::mds::WriteSliceResponse* response,
                    google::protobuf::Closure* done) override {
      brpc::ClosureGuard guard(done);
      if (block_write.exchange(false)) {
        write_started.set_value();
        resume_write.get_future().wait();
      }
      ChangeContent();
      FillInode(response->mutable_inode());
      for (const auto& delta : request->delta_slices()) {
        auto* chunk = response->add_chunks();
        chunk->set_index(delta.chunk_index());
        chunk->set_version(++chunk_versions.at(delta.chunk_index()));
        chunk->set_just_descriptor(true);
      }
    }

    void FlushFile(google::protobuf::RpcController* controller,
                   const pb::mds::FlushFileRequest* request,
                   pb::mds::FlushFileResponse* response,
                   google::protobuf::Closure* done) override {
      brpc::ClosureGuard guard(done);
      if (FailIfRequested(controller)) return;
      ChangeContent();
      length = request->length();
      FillInode(response->mutable_inode());
    }

    void SetAttr(google::protobuf::RpcController* controller,
                 const pb::mds::SetAttrRequest* request,
                 pb::mds::SetAttrResponse* response,
                 google::protobuf::Closure* done) override {
      brpc::ClosureGuard guard(done);
      if (FailIfRequested(controller)) return;
      ++version;
      ++ctime;
      if (request->to_set() & kSetAttrSize) {
        length = request->length();
        ++mtime;
      }
      FillInode(response->mutable_inode());
    }

    void SetXAttr(google::protobuf::RpcController* controller,
                  const pb::mds::SetXAttrRequest*,
                  pb::mds::SetXAttrResponse* response,
                  google::protobuf::Closure* done) override {
      brpc::ClosureGuard guard(done);
      if (FailIfRequested(controller)) return;
      ++version;
      ++ctime;
      FillInode(response->mutable_inode());
    }

    void RemoveXAttr(google::protobuf::RpcController* controller,
                     const pb::mds::RemoveXAttrRequest*,
                     pb::mds::RemoveXAttrResponse* response,
                     google::protobuf::Closure* done) override {
      brpc::ClosureGuard guard(done);
      if (FailIfRequested(controller)) return;
      ++version;
      ++ctime;
      FillInode(response->mutable_inode());
    }

    void RollbackFile(google::protobuf::RpcController* controller,
                      const pb::mds::RollbackFileRequest* request,
                      pb::mds::RollbackFileResponse* response,
                      google::protobuf::Closure* done) override {
      brpc::ClosureGuard guard(done);
      if (FailIfRequested(controller)) return;
      if (length.load() == request->last_write_length()) {
        response->set_shrink_file(true);
        length = request->rollback_to_length();
        ChangeContent();
      }
      FillInode(response->mutable_inode());
    }

    void Fallocate(google::protobuf::RpcController* controller,
                   const pb::mds::FallocateRequest*,
                   pb::mds::FallocateResponse* response,
                   google::protobuf::Closure* done) override {
      brpc::ClosureGuard guard(done);
      if (FailIfRequested(controller)) return;
      SimulateRemoteWrite(1);
      *response->add_chunks() = ChunkAtCurrentVersion(1);
      FillInode(response->mutable_inode());
    }

    void CopyFileRange(google::protobuf::RpcController* controller,
                       const pb::mds::CopyFileRangeRequest*,
                       pb::mds::CopyFileRangeResponse* response,
                       google::protobuf::Closure* done) override {
      brpc::ClosureGuard guard(done);
      if (timeout_copy.exchange(false)) {
        static_cast<brpc::Controller*>(controller)
            ->SetFailed(brpc::ERPCTIMEDOUT, "injected copy timeout");
        return;
      }
      if (FailIfRequested(controller)) return;
      SimulateRemoteWrite(1);
      *response->add_dst_chunks() = ChunkAtCurrentVersion(1);
      response->set_bytes_copied(4096);
      FillInode(response->mutable_dst_inode());
    }
  };

  void SetUp() override {
    FLAGS_vfs_meta_rpc_retry_times = 0;
    FLAGS_vfs_meta_inode_attr_ttl_s = 0;
    FLAGS_vfs_meta_chunk_fresh_time_s = 60;
    ASSERT_EQ(server.AddService(&mds, brpc::SERVER_DOESNT_OWN_SERVICE), 0);
    ASSERT_EQ(server.Start("127.0.0.1:0", nullptr), 0);
    mds.port = server.listen_address().port;
    dingofs::mds::FsInfoEntry info;
    info.set_fs_id(1);
    info.set_fs_name("consistency-test");
    info.set_chunk_size(1 << 20);
    info.set_block_size(4096);
    auto* policy = info.mutable_partition_policy();
    policy->set_type(pb::mds::MONOLITHIC_PARTITION);
    policy->mutable_mono()->set_mds_id(1);
    fs = std::make_unique<MDSMetaSystem>(info, ClientId(),
                                         RPC(server.listen_address()),
                                         trace_manager, compactor);
    ASSERT_TRUE(fs->executor_.Init());
    ASSERT_TRUE(fs->mds_client_.Init());
  }

  void TearDown() override {
    if (fs) fs->executor_.Stop();
    fs.reset();
    server.Stop(0);
    server.Join();
  }

  static ContextSPtr Ctx() {
    return std::make_shared<Context>("consistency_test");
  }

  void Open(int flags) {
    bool keep_cache = false;
    ASSERT_TRUE(fs->Open(Ctx(), kIno, flags, kFh, &keep_cache).ok());
    chunks = fs->file_session_map_.GetSession(kIno)->GetChunkSet();
  }

  uint64_t next_fh{kFh};
  void ExpectOpen(bool expected, int open_flags = O_RDONLY,
                  bool keep_cache = true) {
    ASSERT_TRUE(fs->Open(Ctx(), kIno, open_flags, next_fh++, &keep_cache).ok());
    EXPECT_EQ(keep_cache, expected);
    chunks = fs->file_session_map_.GetSession(kIno)->GetChunkSet();
  }

  void DrainOpens() {
    fs->executor_.Stop();
    ASSERT_TRUE(fs->executor_.Init());
  }

  void StopExecutor() { fs->executor_.Stop(); }
  ModifyTimeMemo& Memo() { return fs->modify_time_memo_; }

  void ExpectForgotten() {
    Json::Value dump;
    ASSERT_TRUE(Memo().Dump(dump));
    for (const auto& item : dump["modify_time_memo"]) {
      if (item["ino"].asUInt64() == kIno)
        EXPECT_FALSE(item["has_page_cache_stamp"].asBool());
    }
    EXPECT_FALSE(Memo().AdvancePageCacheStamp(kIno, {}, {1, 2, 3}));
  }

  void ExpectRead(uint64_t expected_version, const std::vector<uint64_t>& ids,
                  uint32_t index = 0) {
    std::vector<Slice> slices;
    uint64_t version = 0;
    ASSERT_TRUE(fs->ReadSlice(Ctx(), kIno, index, kFh, &slices, version).ok());
    EXPECT_EQ(version, expected_version);
    ASSERT_EQ(slices.size(), ids.size());
    for (size_t i = 0; i < ids.size(); ++i) EXPECT_EQ(slices[i].id, ids[i]);
  }

  void AppendSlice(uint32_t index = 0) {
    chunks->Append(
        index, {Slice{.id = 3, .size = 4096, .off = 0, .len = 4096, .pos = 0}});
    ASSERT_TRUE(chunks->Get(index)->HasStage());
  }

  void Reopen() {
    auto ctx = Ctx();
    ASSERT_TRUE(fs->DoOpen(ctx, kIno, O_RDONLY, kFh,
                           fs->file_session_map_.GetSession(kIno), false)
                    .ok());
  }
  bool HasWarmChunk(Ino ino = kIno) {
    ChunkEntry entry;
    return fs->read_chunk_cache_.Get(ino, 0, entry);
  }
  template <typename Operation>
  void ExpectUncertain(Operation operation, bool collapse = false) {
    ASSERT_NO_FATAL_FAILURE(Open(O_RDWR));
    ASSERT_NO_FATAL_FAILURE(ExpectRead(1, {1}));
    WarmCache();
    ASSERT_TRUE(HasWarmChunk());
    ASSERT_TRUE(chunks->Get(0)->IsCompleted());
    ASSERT_NE(fs->inode_cache_.Get(kIno), nullptr);
    mds.fail_next_net_error = true;
    ASSERT_TRUE(operation().IsNetError());
    EXPECT_FALSE(mds.fail_next_net_error.load());
    EXPECT_FALSE(HasWarmChunk());
    EXPECT_EQ(fs->inode_cache_.Get(kIno), nullptr);
    if (collapse) {
      EXPECT_EQ(chunks->Get(0), nullptr);
    } else {
      ASSERT_NE(chunks->Get(0), nullptr);
      EXPECT_FALSE(chunks->Get(0)->IsCompleted());
    }
  }
  InodeSPtr CachedInode(Ino ino = kIno) { return fs->inode_cache_.Get(ino); }

  void RunWarmupBatch() {
    FLAGS_vfs_meta_warmup_small_file_enable = true;
    FLAGS_vfs_meta_open_threshold_count = 1;
    mds.empty_directory = true;
    WarmupManager manager(nullptr);
    fs->SetWarmupManager(&manager);
    fs->warmup_processor_.SetEnableBlockCache(true);
    ASSERT_TRUE(fs->warmup_processor_.Init());
    ASSERT_TRUE(fs->bg_executor_.Init());

    auto cache_inode = [&](Ino ino, uint32_t nlink) {
      pb::mds::Inode inode;
      mds.FillInode(&inode);
      inode.set_ino(ino);
      inode.set_nlink(nlink);
      fs->inode_cache_.Put(ino, inode);
    };
    fs->dentry_cache_.Put(1, "missing", 102);
    fs->dentry_cache_.Put(1, "deleted", 104);
    fs->dentry_cache_.Put(1, "changed", 106);
    fs->dentry_cache_.Put(1, "stable", kIno);
    cache_inode(104, 0);
    cache_inode(106, 1);
    cache_inode(kIno, 1);

    auto started = mds.batch_started.get_future();
    fs->GetAccessStats(1)->IncCount(DirAccessEvent::kOpenSubfileRead);
    EXPECT_EQ(started.wait_for(std::chrono::seconds(5)),
              std::future_status::ready);
    cache_inode(102, 1);
    mds.SimulateRemoteWrite();
    cache_inode(106, 1);
    mds.resume_batch.set_value();
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!HasWarmChunk() && std::chrono::steady_clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    fs->bg_executor_.Stop();
    fs->SetWarmupManager(nullptr);
  }

  void StartWrite() {
    auto ctx = Ctx();
    ASSERT_TRUE(fs->AsyncFlushSlice(ctx, chunks, true, false).ok());
  }

  void ResetChunks() { fs->ResetFileChunkSet(kIno, mds.length.load(), "test"); }

  void Evict() { fs->inode_cache_.Delete(kIno); }
  void WarmCache() {
    fs->read_chunk_cache_.Put(kIno, mds.ChunkAtCurrentVersion());
  }

  gflags::FlagSaver flags;
  TraceManager trace_manager;
  ::dingofs::client::vfs::test::MockCompactor compactor;
  FakeMds mds;
  brpc::Server server;
  MDSMetaSystemUPtr fs;
  ChunkSetSPtr chunks;
  Attr attr;
};

TEST_F(MDSMetaSystemCacheConsistencyTest,
       LookupRefreshInvalidatesOpenSessionChunkSet) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDONLY));
  ExpectRead(1, {1});
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->Lookup(Ctx(), 1, "file", &attr).ok());
  ExpectRead(2, {2});
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       DirIteratorRefreshInvalidatesOpenSessionChunkSet) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDONLY));
  ExpectRead(1, {1});
  mds.SimulateRemoteWrite();
  bool need_cache = false;
  ASSERT_TRUE(fs->OpenDir(Ctx(), 1, 201, need_cache).ok());
  uint32_t count = 0;
  ASSERT_TRUE(fs->ReadDir(
                    Ctx(), 1, 201, 0, true,
                    [](const DirEntry& entry, uint64_t) {
                      EXPECT_EQ(entry.ino, kIno);
                      return true;
                    },
                    count)
                  .ok());
  EXPECT_EQ(count, 1);
  ASSERT_TRUE(fs->ReleaseDir(Ctx(), 1, 201).ok());
  ExpectRead(2, {2});
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       ReadWriteHandleWithoutUncommittedWritesInvalidatesOnRemoteUpdate) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDWR));
  ExpectRead(1, {1});
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->GetAttr(Ctx(), kIno, &attr).ok());
  ExpectRead(2, {2});
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       ReadWriteHandleWithUncommittedWritesPreservesStagedSlices) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDWR));
  ExpectRead(1, {1});
  ASSERT_NO_FATAL_FAILURE(AppendSlice());
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->GetAttr(Ctx(), kIno, &attr).ok());
  EXPECT_TRUE(chunks->HasStage());
  EXPECT_TRUE(chunks->Get(0)->IsCompleted());
  ExpectRead(1, {1, 3});
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       RemoteAttrUpdateInvalidatesReadChunkCache) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDONLY));
  WarmCache();
  mds.SimulateRemoteWrite();
  ExpectRead(1, {1});
  ASSERT_TRUE(fs->Lookup(Ctx(), 1, "file", &attr).ok());
  ExpectRead(2, {2});
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       EvictedInodeCacheInvalidatesOpenSessionOnRefetch) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDONLY));
  ExpectRead(1, {1});
  Evict();
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->GetAttr(Ctx(), kIno, &attr).ok());
  ExpectRead(2, {2});
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       LocalWriteSliceDoesNotSelfInvalidate) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDWR));
  ExpectRead(1, {1});
  ASSERT_TRUE(fs->Write(Ctx(), kIno, nullptr, 0, 4096, kFh).ok());
  ASSERT_NO_FATAL_FAILURE(AppendSlice());
  ASSERT_TRUE(fs->Flush(Ctx(), kIno, kFh).ok());
  EXPECT_FALSE(chunks->HasUncommitedSlice());
  EXPECT_TRUE(chunks->Get(0)->IsCompleted());
  ExpectRead(2, {1, 3});
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       OpenVersionBumpDoesNotSelfInvalidateChunkCaches) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDONLY));
  WarmCache();
  ExpectRead(1, {1});
  chunks->Put(mds.ChunkAtCurrentVersion(), "test");
  ASSERT_NO_FATAL_FAILURE(Reopen());
  EXPECT_TRUE(HasWarmChunk());
  EXPECT_TRUE(chunks->Get(0)->IsCompleted());
  mds.SimulateOpen();
  ASSERT_TRUE(fs->GetAttr(Ctx(), kIno, &attr).ok());
  EXPECT_TRUE(HasWarmChunk());
  EXPECT_TRUE(chunks->Get(0)->IsCompleted());
  ExpectRead(1, {1});
  EXPECT_EQ(mds.read_calls.load(), 0);
  mds.SimulateRemoteWrite();
  ASSERT_NO_FATAL_FAILURE(Reopen());
  EXPECT_FALSE(HasWarmChunk());
  ExpectRead(2, {2});
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       RemoteUpdateInvalidatesCleanChunkWhilePreservingStagedSibling) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDWR));
  ExpectRead(1, {1});
  ExpectRead(1, {1}, 1);
  AppendSlice(1);
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->GetAttr(Ctx(), kIno, &attr).ok());
  EXPECT_TRUE(chunks->Get(1)->HasStage());
  EXPECT_TRUE(chunks->Get(1)->IsCompleted());
  ExpectRead(2, {2});
  ExpectRead(1, {1, 3}, 1);
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       LocalMetadataOpsDoNotSwallowRemoteContentUpdate) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDWR));
  ExpectRead(1, {1});
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->SetAttr(Ctx(), kIno, kSetAttrMode, Attr{}, &attr).ok());
  ExpectRead(2, {2});
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->SetXattr(Ctx(), kIno, "user.test", "value", 0).ok());
  ExpectRead(3, {3});
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->RemoveXattr(Ctx(), kIno, "user.test").ok());
  ExpectRead(4, {4});
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       NamespaceChangesPreserveRemoteInvalidation) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDWR));
  ExpectRead(1, {1});
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->Link(Ctx(), kIno, 1, "alias", &attr).ok());
  ExpectRead(2, {2});
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->Unlink(Ctx(), 1, "alias").ok());
  ExpectRead(3, {3});
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->Rename(Ctx(), 1, "file", 1, "new").ok());
  ExpectRead(4, {4});
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       LocalWriteSliceWithVersionGapInvalidatesUntouchedCleanChunk) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDWR));
  ExpectRead(1, {1});
  ExpectRead(1, {1}, 1);
  mds.SimulateRemoteWrite();
  AppendSlice(1);
  ASSERT_TRUE(fs->Flush(Ctx(), kIno, kFh).ok());
  ExpectRead(2, {2});
  ExpectRead(2, {1, 3}, 1);
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       RollbackFileRemoteExtensionInvalidatesReadCache) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDWR));
  ExpectRead(1, {1});
  WarmCache();
  chunks->SetLastWriteLength(0, 8192);
  mds.length = 16384;
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->RollbackFile(Ctx(), kIno, kFh).ok());
  EXPECT_FALSE(HasWarmChunk());
  ExpectRead(2, {2});
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       PartialMutationsInvalidateUntouchedChunksOnVersionGap) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDWR));
  ExpectRead(1, {1});
  mds.SimulateRemoteWrite();
  chunks->SetLastWriteLength(0, 8192);
  ASSERT_TRUE(fs->Flush(Ctx(), kIno, kFh).ok());
  ExpectRead(2, {2});
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->Fallocate(Ctx(), kIno, 0, 1 << 20, 4096).ok());
  ExpectRead(3, {3});
  ExpectRead(2, {2}, 1);
  mds.SimulateRemoteWrite();
  uint64_t copied = 0;
  ASSERT_TRUE(
      fs->CopyFileRange(Ctx(), 102, 0, kIno, 1 << 20, 4096, 0, &copied).ok());
  ExpectRead(4, {4});
  ExpectRead(3, {3}, 1);
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       CommitUncertainNetErrorInvalidatesChunkAndInodeCaches) {
  ExpectUncertain([&]() { return fs->Fallocate(Ctx(), kIno, 0, 0, 4096); });
}

TEST_F(MDSMetaSystemCacheConsistencyTest, CollapseNetErrorResetsChunks) {
  ExpectUncertain(
      [&]() {
        return fs->Fallocate(Ctx(), kIno, FALLOC_FL_COLLAPSE_RANGE, 0, 4096);
      },
      true);
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       TruncateOpenNetErrorInvalidatesCaches) {
  ExpectUncertain([&]() {
    bool keep = true;
    return fs->Open(Ctx(), kIno, O_RDWR | O_TRUNC, kFh + 1, &keep);
  });
}

TEST_F(MDSMetaSystemCacheConsistencyTest, SetSizeNetErrorInvalidatesCaches) {
  ExpectUncertain(
      [&]() { return fs->SetAttr(Ctx(), kIno, kSetAttrSize, Attr{}, &attr); });
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       CopyFileRangeNetErrorInvalidatesCaches) {
  ExpectUncertain([&]() {
    uint64_t copied = 0;
    return fs->CopyFileRange(Ctx(), 102, 0, kIno, 0, 4096, 0, &copied);
  });
}

TEST_F(MDSMetaSystemCacheConsistencyTest, RollbackNetErrorInvalidatesCaches) {
  ExpectUncertain([&]() {
    chunks->SetLastWriteLength(0, 8192);
    return fs->RollbackFile(Ctx(), kIno, kFh);
  });
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       WarmupRequiresLiveUnchangedInodeAcrossBatchRead) {
  ASSERT_NO_FATAL_FAILURE(RunWarmupBatch());
  EXPECT_TRUE(HasWarmChunk());
  EXPECT_FALSE(HasWarmChunk(102));
  EXPECT_FALSE(HasWarmChunk(104));
  EXPECT_FALSE(HasWarmChunk(106));
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       CopyFileRangeTimeoutInvalidatesCaches) {
  FLAGS_vfs_meta_inode_attr_ttl_s = 60;
  ASSERT_NO_FATAL_FAILURE(ExpectOpen(false, O_RDWR));
  ExpectRead(1, {1});
  WarmCache();
  ASSERT_TRUE(HasWarmChunk());
  ASSERT_TRUE(chunks->Get(0)->IsCompleted());
  ASSERT_NE(CachedInode(), nullptr);
  mds.timeout_copy = true;
  uint64_t copied = 0;
  auto status = fs->CopyFileRange(Ctx(), 102, 0, kIno, 0, 4096, 0, &copied);
  ASSERT_TRUE(status.IsTimeout()) << status.ToString();
  EXPECT_FALSE(mds.timeout_copy.load());
  EXPECT_FALSE(HasWarmChunk());
  EXPECT_FALSE(chunks->Get(0)->IsCompleted());
  EXPECT_EQ(CachedInode(), nullptr);
  ExpectForgotten();
  const auto count = mds.open_count.load();
  StopExecutor();
  ASSERT_NO_FATAL_FAILURE(ExpectOpen(false, O_RDWR));
  EXPECT_EQ(mds.open_count.load(), count + 1);
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       SameTimestampVersionBumpWithoutAtimeChangeInvalidatesCaches) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDONLY));
  ExpectRead(1, {1});
  WarmCache();
  ++mds.version;
  ++mds.chunk_versions[0];
  ASSERT_TRUE(fs->GetAttr(Ctx(), kIno, &attr).ok());
  EXPECT_FALSE(HasWarmChunk());
  EXPECT_FALSE(chunks->Get(0)->IsCompleted());
  ExpectRead(2, {2});
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       RollbackUncertainErrorInvalidatesCommittingChunk) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDWR));
  ExpectRead(1, {1});
  AppendSlice();
  ASSERT_EQ(chunks->TryCommitSlice(true), 1u);
  ASSERT_TRUE(chunks->HasCommitting());
  ASSERT_TRUE(chunks->Get(0)->IsCompleted());
  chunks->SetLastWriteLength(0, 8192);
  mds.fail_next_net_error = true;
  ASSERT_TRUE(fs->RollbackFile(Ctx(), kIno, kFh).IsNetError());
  EXPECT_FALSE(mds.fail_next_net_error.load());
  EXPECT_FALSE(chunks->Get(0)->IsCompleted());
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       RenameOverwriteAndUnlinkInvalidateOpenFileChunks) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDONLY));
  ASSERT_TRUE(fs->Rename(Ctx(), 1, "file", 1, "target").ok());
  EXPECT_EQ(CachedInode(0), nullptr);
  ExpectRead(1, {1});
  WarmCache();
  mds.delete_target = true;
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->Rename(Ctx(), 1, "other", 1, "target").ok());
  ExpectForgotten();
  EXPECT_FALSE(HasWarmChunk());
  EXPECT_FALSE(chunks->Get(0)->IsCompleted());
  ExpectRead(2, {2});

  ASSERT_NO_FATAL_FAILURE(Reopen());
  ExpectRead(2, {2});
  WarmCache();
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->Unlink(Ctx(), 1, "file").ok());
  EXPECT_EQ(CachedInode(), nullptr);
  EXPECT_FALSE(HasWarmChunk());
  EXPECT_FALSE(chunks->Get(0)->IsCompleted());
  ExpectRead(3, {3});
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       LaunchWriteSliceEpochMismatchInvalidatesChunkSet) {
  ASSERT_NO_FATAL_FAILURE(Open(O_RDWR));
  ExpectRead(1, {1});
  AppendSlice();
  auto started = mds.write_started.get_future();
  mds.block_write = true;
  StartWrite();
  auto tasks = chunks->ListCommitTask();
  auto ready = started.wait_for(std::chrono::seconds(5));
  if (ready == std::future_status::ready) {
    ResetChunks();
    chunks->Put(mds.ChunkAtCurrentVersion(), "after reset");
    EXPECT_TRUE(chunks->Get(0)->IsCompleted());
  }
  mds.resume_write.set_value();
  for (auto& task : tasks) task->Wait();
  ASSERT_EQ(ready, std::future_status::ready);
  ASSERT_EQ(tasks.size(), 1u);
  EXPECT_NE(tasks.front()->Epoch(), chunks->Epoch());
  ASSERT_TRUE(tasks.front()->GetStatus().ok());
  ExpectForgotten();
  EXPECT_FALSE(chunks->Get(0)->IsCompleted());
  ExpectRead(2, {2});
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       ReadDirWithoutAttrDoesNotPopulateOrRefreshInodeCache) {
  auto read_names = [&](uint64_t fh) {
    bool need_cache = false;
    ASSERT_TRUE(fs->OpenDir(Ctx(), 1, fh, need_cache).ok());
    uint32_t count = 0;
    ASSERT_TRUE(fs->ReadDir(
                      Ctx(), 1, fh, 0, false,
                      [](const DirEntry& entry, uint64_t) {
                        EXPECT_EQ(entry.ino, kIno);
                        return true;
                      },
                      count)
                    .ok());
    EXPECT_EQ(count, 1u);
    ASSERT_TRUE(fs->ReleaseDir(Ctx(), 1, fh).ok());
  };
  read_names(201);
  EXPECT_EQ(CachedInode(), nullptr);
  FLAGS_vfs_meta_inode_attr_ttl_s = 1;
  ASSERT_TRUE(fs->Lookup(Ctx(), 1, "file", &attr).ok());
  auto inode = CachedInode();
  ASSERT_NE(inode, nullptr);
  std::this_thread::sleep_for(std::chrono::seconds(1));
  ASSERT_FALSE(inode->IsAttrFresh());
  read_names(202);
  EXPECT_EQ(CachedInode(), inode);
  EXPECT_FALSE(inode->IsAttrFresh());
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       RepeatedOpenPreservesKeepCacheDespiteMdsOpenVersionBump) {
  for (int ttl : {0, 60}) {
    SCOPED_TRACE(ttl);
    FLAGS_vfs_meta_inode_attr_ttl_s = ttl;
    Evict();
    Memo().ForgetPageCacheStamp(kIno);
    ExpectOpen(false);
    for (int i = 0; i < 3; ++i) {
      const auto version = mds.version.load();
      ExpectOpen(true);
      if (ttl != 0) DrainOpens();
      EXPECT_EQ(mds.version.load(), version + 1);
      ASSERT_NE(CachedInode(), nullptr);
      EXPECT_EQ(CachedInode()->Snapshot().version, version + 1);
    }
  }
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       LookupGetAttrReadDirDoNotAdvancePageCacheStamp) {
  ExpectOpen(false);
  auto check_refresh = [&] {
    ASSERT_NE(CachedInode(), nullptr);
    EXPECT_EQ(CachedInode()->Snapshot().mtime, mds.mtime.load());
    ExpectOpen(false);
    ExpectOpen(true);
  };
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->Lookup(Ctx(), 1, "file", &attr).ok());
  check_refresh();
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->GetAttr(Ctx(), kIno, &attr).ok());
  check_refresh();
  mds.SimulateRemoteWrite();
  bool need_cache = false;
  ASSERT_TRUE(fs->OpenDir(Ctx(), 1, 300, need_cache).ok());
  uint32_t count = 0;
  ASSERT_TRUE(fs->ReadDir(
                    Ctx(), 1, 300, 0, true,
                    [](const DirEntry&, uint64_t) { return true; }, count)
                  .ok());
  EXPECT_EQ(count, 1);
  ASSERT_TRUE(fs->ReleaseDir(Ctx(), 1, 300).ok());
  check_refresh();
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       OpenKeepCacheDetectsBackwardMtimeCtimeChangeAndTruncate) {
  mds.mtime = 10;
  ExpectOpen(false);
  ExpectOpen(true);
  --mds.mtime;
  ExpectOpen(false);
  ExpectOpen(true);
  ++mds.ctime;
  ExpectOpen(false);
  ExpectOpen(true);
  ++mds.length;
  ExpectOpen(false);
  ExpectOpen(true);
  ExpectOpen(false, O_RDWR | O_TRUNC);
  ExpectOpen(true);
}

TEST_F(MDSMetaSystemCacheConsistencyTest, OpenRespectsCallerKeepCacheFalse) {
  ExpectOpen(false);
  for (int ttl : {0, 60}) {
    FLAGS_vfs_meta_inode_attr_ttl_s = ttl;
    ExpectOpen(false, O_RDONLY, /*keep_cache=*/false);
    ExpectOpen(true);
  }
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       OpenSkipsAsyncOpenWhenAttrTtlZeroAndUsesAsyncWhenFresh) {
  ExpectOpen(false);
  ASSERT_EQ(mds.open_count.load(), 1);
  mds.SimulateRemoteWrite();
  ExpectOpen(false);
  ASSERT_EQ(mds.open_count.load(), 2);
  FLAGS_vfs_meta_inode_attr_ttl_s = 60;
  mds.block_open = true;
  ExpectOpen(true);
  mds.open_returned.set_value();
  StopExecutor();
  EXPECT_EQ(mds.open_count.load(), 3);
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       LocalWriteFlushPreservesPageCacheStampAcrossReopen) {
  ExpectOpen(false, O_RDWR);
  ASSERT_TRUE(fs->Write(Ctx(), kIno, nullptr, 0, 4096, kFh).ok());
  ASSERT_NO_FATAL_FAILURE(AppendSlice());
  ASSERT_TRUE(fs->Flush(Ctx(), kIno, kFh).ok());
  ASSERT_TRUE(fs->Close(Ctx(), kIno, kFh).ok());
  ExpectOpen(true, O_RDWR);
  ASSERT_TRUE(fs->Write(Ctx(), kIno, nullptr, 4096, 4096, kFh + 1).ok());
  ASSERT_TRUE(fs->Flush(Ctx(), kIno, kFh + 1).ok());
  EXPECT_EQ(mds.length.load(), 8192);
  ASSERT_TRUE(fs->Close(Ctx(), kIno, kFh + 1).ok());
  ExpectOpen(true);
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       RemoteWriteNotMaskedByLocalWriteFlushOrSetAttr) {
  ExpectOpen(false, O_RDWR);
  for (bool refresh : {false, true}) {
    SCOPED_TRACE(refresh);
    mds.SimulateRemoteWrite();
    if (refresh) {
      ASSERT_TRUE(fs->GetAttr(Ctx(), kIno, &attr).ok());
      EXPECT_EQ(attr.version, mds.version.load());
    }
    const auto fh = next_fh - 1;
    ASSERT_TRUE(
        fs->Write(Ctx(), kIno, nullptr, mds.length.load(), 4096, fh).ok());
    ASSERT_NO_FATAL_FAILURE(AppendSlice());
    ASSERT_TRUE(fs->Flush(Ctx(), kIno, fh).ok());
    ASSERT_TRUE(fs->Close(Ctx(), kIno, fh).ok());
    ExpectOpen(false, O_RDWR);
  }
  mds.SimulateRemoteWrite();
  ASSERT_TRUE(fs->SetAttr(Ctx(), kIno, kSetAttrMode, Attr{}, &attr).ok());
  ExpectOpen(false);
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       FallocateCopyFileRangeRollbackAndSetSizeForgetPageCacheStamp) {
  ExpectOpen(false, O_RDWR);
  ASSERT_TRUE(fs->Fallocate(Ctx(), kIno, 0, 0, 4096).ok());
  ExpectForgotten();
  ExpectOpen(false);
  uint64_t copied = 0;
  ASSERT_TRUE(fs->CopyFileRange(Ctx(), 102, 0, kIno, 0, 4096, 0, &copied).ok());
  ExpectForgotten();
  ExpectOpen(false);
  chunks->SetLastWriteLength(0, 8192);
  mds.length = 8192;
  ASSERT_TRUE(fs->RollbackFile(Ctx(), kIno, kFh).ok());
  EXPECT_EQ(mds.length.load(), 4096);
  ExpectForgotten();
  ExpectOpen(false);
  ASSERT_TRUE(fs->SetAttr(Ctx(), kIno, kSetAttrSize, Attr{}, &attr).ok());
  ExpectForgotten();
  ExpectOpen(false);
  mds.delete_target = true;
  ASSERT_TRUE(fs->Unlink(Ctx(), 1, "file").ok());
  ExpectForgotten();
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       CommitUncertainNetErrorForgetsPageCacheStamp) {
  FLAGS_vfs_meta_inode_attr_ttl_s = 60;
  ExpectOpen(false, O_RDWR);
  auto check = [&](auto operation) {
    mds.fail_next_net_error = true;
    ASSERT_TRUE(operation().IsNetError());
    ExpectForgotten();
    EXPECT_EQ(CachedInode(), nullptr);
    const auto count = mds.open_count.load();
    ExpectOpen(false, O_RDWR);
    EXPECT_EQ(mds.open_count.load(), count + 1);
  };
  check([&] {
    bool keep = true;
    return fs->Open(Ctx(), kIno, O_RDWR | O_TRUNC, next_fh++, &keep);
  });
  check([&] { return fs->SetAttr(Ctx(), kIno, kSetAttrSize, Attr{}, &attr); });
  check([&] { return fs->Fallocate(Ctx(), kIno, 0, 0, 4096); });
  check([&] {
    uint64_t copied = 0;
    return fs->CopyFileRange(Ctx(), 102, 0, kIno, 0, 4096, 0, &copied);
  });
  chunks->SetLastWriteLength(0, 8192);
  check([&] { return fs->RollbackFile(Ctx(), kIno, kFh); });
}

TEST_F(MDSMetaSystemCacheConsistencyTest,
       ModifyTimeMemoDumpLoadCleanExpiredAndLegacyFallback) {
  FLAGS_vfs_meta_clean_threshold_count = 1;
  const PageCacheStamp stamp{11, 12, 13};
  auto& memo = Memo();
  memo.UpdatePageCacheStamp(kIno, stamp);
  Json::Value dump;
  ASSERT_TRUE(memo.Dump(dump));
  auto& item = dump["modify_time_memo"][0];
  EXPECT_EQ(item["page_cache_stamp"]["mtime"].asUInt64(), stamp.mtime);
  EXPECT_EQ(item["page_cache_stamp"]["ctime"].asUInt64(), stamp.ctime);
  EXPECT_EQ(item["page_cache_stamp"]["length"].asUInt64(), stamp.length);
  ASSERT_GT(item["last_stamp_active_time_ns"].asUInt64(), 0);
  memo.ForgetPageCacheStamp(kIno);
  ASSERT_EQ(memo.Size(), 0);
  ASSERT_TRUE(memo.Load(dump));
  Json::Value restored;
  ASSERT_TRUE(memo.Dump(restored));
  EXPECT_EQ(restored, dump);
  memo.CleanExpired(utils::Timestamp() - 60);
  EXPECT_EQ(memo.Size(), 1);
  memo.CleanExpired(utils::Timestamp() + 60);
  EXPECT_EQ(memo.Size(), 0);
  item.removeMember("last_stamp_active_time_ns");
  ASSERT_TRUE(memo.Load(dump));
  memo.CleanExpired(utils::Timestamp() - 60);
  EXPECT_TRUE(memo.CheckAndUpdatePageCacheStamp(kIno, stamp, false));
  memo.ForgetPageCacheStamp(kIno);
  item.removeMember("page_cache_stamp");
  item.removeMember("has_page_cache_stamp");
  item["kernel_mtime"] = 11;
  ASSERT_TRUE(memo.Load(dump));
  EXPECT_EQ(memo.Size(), 0);
  item["modify_time_ns"] = 42;
  ASSERT_TRUE(memo.Load(dump));
  EXPECT_EQ(memo.Get(kIno), 42);
  ExpectForgotten();
}
}  // namespace dingofs::client::vfs::meta
