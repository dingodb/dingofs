/*
 * Copyright (c) 2025 dingodb.com, Inc. All Rights Reserved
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

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstring>
#include <future>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <thread>

#include "client/vfs/data/reader/file_reader.h"
#include "client/vfs/data_buffer.h"
#include "common/options/client.h"
#include "common/sync_point.h"
#include "common/trace/trace_manager.h"
#include "test/unit/client/vfs/test_base.h"
#include "utils/scoped_cleanup.h"

namespace dingofs {
namespace client {
namespace vfs {

using ::testing::_;
using ::testing::AnyNumber;
using ::testing::DoAll;
using ::testing::Invoke;
using ::testing::Return;
using ::testing::SetArgPointee;

// Helper: build an Attr with a given file length for ino 300.
static Attr MakeAttr(Ino ino, uint64_t length) {
  Attr a;
  a.ino = ino;
  a.type = dingofs::kFile;
  a.length = length;
  a.mode = 0644;
  a.nlink = 1;
  return a;
}

constexpr int64_t kPrefix = 64 << 10;
struct RemoteFile;

class FileReaderTest : public test::VFSTestBase {
 protected:
  void SetUp() override {
    trace_manager_ = std::make_unique<TraceManager>();
    ON_CALL(*mock_hub_, GetTraceManager())
        .WillByDefault(Return(trace_manager_.get()));
    EXPECT_CALL(*mock_hub_, GetTraceManager()).Times(AnyNumber());

    // Default: GetAttr returns a 4 MiB file.
    file_length_ = 4 * 1024 * 1024;
    Attr attr = MakeAttr(kIno, file_length_);
    ON_CALL(*mock_meta_system_, GetAttr(_, kIno, _))
        .WillByDefault(DoAll(SetArgPointee<2>(attr), Return(Status::OK())));
    EXPECT_CALL(*mock_meta_system_, GetAttr(_, kIno, _)).Times(AnyNumber());
  }

  // Creates and acquires a ref on a FileReader.
  FileReader* MakeOpenReader(uint64_t ino = kIno, uint64_t fh = kFh) {
    auto* r = new FileReader(mock_hub_, fh, ino);
    r->AcquireRef();
    return r;
  }

  void CloseAndRelease(FileReader* r) {
    r->Close();
    r->ReleaseRef();
  }

  std::shared_ptr<RemoteFile> InstallRemoteFile(int64_t gate_offset = -1);
  void CheckRead(FileReader* reader, char value, int64_t size,
                 int64_t offset = 0, DataBuffer* published = nullptr);
  void CheckDelayedGetAttr(bool truncate);
  void CheckEof(FileReader* r, int64_t offset) {
    DataBuffer buf;
    uint64_t bytes = 1;
    ASSERT_TRUE(r->Read(ctx_, &buf, kPrefix, offset, &bytes).ok());
    EXPECT_EQ(bytes, 0u);
  }
  template <typename Predicate>
  static bool WaitUntil(Predicate ready) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!ready()) {
      if (std::chrono::steady_clock::now() >= deadline) return false;
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return true;
  }

  bool WaitForPoolDrained() {
    return WaitUntil([&] { return read_mem_pool_->OutstandingBytes() == 0; });
  }

  static constexpr Ino kIno = 300;
  static constexpr uint64_t kFh = 3;
  uint64_t file_length_ = 0;
  std::unique_ptr<TraceManager> trace_manager_;
};

// Read-only white-box synchronization for concurrency tests. Production
// behavior is still driven exclusively through FileReader's public API; the
// peer only lets a test wait for a precise state instead of guessing executor
// progress with sleep_for().
class FileReaderTestPeer {
 public:
  static int64_t RefCount(FileReader* reader) {
    return reader->refs_.load(std::memory_order_acquire);
  }

  static bool WaitForRequest(
      FileReader* reader, int64_t offset, ReadRequestState state,
      int32_t min_readers,
      std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    do {
      {
        std::lock_guard<std::mutex> reader_lock(reader->mutex_);
        for (const auto& [id, req] : reader->requests_) {
          std::lock_guard<std::mutex> req_lock(req->mutex);
          if (req->req.frange.offset == offset && req->state == state &&
              req->readers >= min_readers) {
            return true;
          }
        }
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    } while (std::chrono::steady_clock::now() < deadline);
    return false;
  }
};

// 1. Read() of a zero-length range returns 0 bytes.
TEST_F(FileReaderTest, Read_ZeroSize_ReturnsZero) {
  auto* r = MakeOpenReader();

  DataBuffer buf;
  uint64_t rsize = 0xDEAD;
  Status s = r->Read(ctx_, &buf, /*size=*/0, /*offset=*/0, &rsize);
  EXPECT_TRUE(s.ok());
  EXPECT_EQ(rsize, 0u);

  CloseAndRelease(r);
}

// 2. Read() at an offset beyond EOF returns 0 bytes.
TEST_F(FileReaderTest, Read_OffsetBeyondEOF_ReturnsZero) {
  auto* r = MakeOpenReader();

  DataBuffer buf;
  uint64_t rsize = 0xDEAD;
  // file_length_ = 4 MiB; read from offset 8 MiB.
  Status s = r->Read(ctx_, &buf, 1024, file_length_ + 1024, &rsize);
  EXPECT_TRUE(s.ok());
  EXPECT_EQ(rsize, 0u);

  CloseAndRelease(r);
}

// 3. Read() within file range: RangeAsync is called and returns 0-filled data.
//    The returned size matches requested size (capped at file length).
TEST_F(FileReaderTest, Read_WithinRange_RangeAsyncCalled) {
  // Return a real non-zero slice so the block store is consulted.
  ON_CALL(*mock_meta_system_, ReadSlice)
      .WillByDefault([](ContextSPtr, Ino, uint64_t, uint64_t,
                        std::vector<Slice>* s, uint64_t& v) {
        s->clear();
        Slice sl;
        sl.id = 1;
        sl.pos = 0;
        sl.size = 4 * 1024 * 1024;
        sl.off = 0;
        sl.len = sl.size;
        s->push_back(sl);
        v = 1;
        return Status::OK();
      });

  // shared_ptr capture: see Read_VerifyRangeReqFields for the rationale —
  // readahead is fire-and-forget and may run after the test scope dies.
  auto range_async_calls = std::make_shared<std::atomic<int>>(0);
  ON_CALL(*mock_block_store_, RangeAsync)
      .WillByDefault(
          [range_async_calls](ContextSPtr, RangeReq req, StatusCallback cb) {
            range_async_calls->fetch_add(1, std::memory_order_relaxed);
            if (req.dst.base != nullptr && req.length > 0) {
              std::memset(req.dst.data(), 0, req.length);  // fill slot in place
            }
            cb(Status::OK());
          });

  auto* r = MakeOpenReader();

  DataBuffer buf;
  uint64_t rsize = 0;
  constexpr uint64_t kReadSize = 4096;
  Status s = r->Read(ctx_, &buf, kReadSize, /*offset=*/0, &rsize);
  EXPECT_TRUE(s.ok());
  EXPECT_EQ(rsize, kReadSize);
  EXPECT_GE(range_async_calls->load(std::memory_order_relaxed), 1);

  CloseAndRelease(r);
}

// 3b. Read() propagates BlockKey fields correctly to RangeReq.
//     After removing RangeReq.block_size, block size must be read from
//     req.block_ctx.key.size.
TEST_F(FileReaderTest, Read_VerifyRangeReqFields) {
  constexpr int32_t kBlockSize = 4 * 1024 * 1024;  // 4 MiB
  constexpr uint64_t kSliceId = 12345;

  // One slice covering one full block
  ON_CALL(*mock_meta_system_, ReadSlice)
      .WillByDefault([](ContextSPtr, Ino, uint64_t, int64_t,
                        std::vector<Slice>* s, uint64_t& v) {
        s->clear();
        Slice sl;
        sl.id = kSliceId;
        sl.pos = 0;
        sl.size = kBlockSize;
        sl.off = 0;
        sl.len = sl.size;
        s->push_back(sl);
        v = 1;
        return Status::OK();
      });

  // Capture RangeReqs with a shared, mutex-protected state.
  //
  // Two important non-obvious facts about the production code:
  //   1. A Read at offset=0 promotes ReadaheadPoclicy from level 0 to level 1,
  //      which dispatches extra readahead RangeAsync calls in parallel from
  //      read_executor_. So multiple threads call this lambda concurrently
  //      and captured_reqs needs a mutex.
  //   2. FileReader::Read only waits for the user request; readahead requests
  //      are fire-and-forget and may still run after Read() returns.
  //      Therefore the lambda's captured state must outlive the test function:
  //      we hold it in a shared_ptr captured by value, so it lives as long as
  //      the mock object (released in fixture dtor after executors are
  //      stopped). A naive [&] capture of stack vars triggers stack smashing
  //      when the readahead callback fires after the test scope dies.
  struct Captured {
    std::mutex mu;
    std::vector<RangeReq> reqs;
  };
  auto captured = std::make_shared<Captured>();

  ON_CALL(*mock_block_store_, RangeAsync)
      .WillByDefault([captured](ContextSPtr, RangeReq req, StatusCallback cb) {
        {
          std::lock_guard<std::mutex> lk(captured->mu);
          captured->reqs.push_back(req);
        }
        if (req.dst.base != nullptr && req.length > 0) {
          std::memset(req.dst.data(), 0, req.length);  // fill slot in place
        }
        cb(Status::OK());
      });

  auto* r = MakeOpenReader();

  DataBuffer buf;
  uint64_t rsize = 0;
  constexpr uint64_t kReadSize = 4096;
  Status s = r->Read(ctx_, &buf, kReadSize, /*offset=*/0, &rsize);
  EXPECT_TRUE(s.ok());

  // Locate the user-read request by its (offset,length) signature; other
  // captured requests belong to readahead.
  RangeReq req;
  {
    std::lock_guard<std::mutex> lk(captured->mu);
    ASSERT_GE(captured->reqs.size(), 1u);
    auto it = std::find_if(
        captured->reqs.begin(), captured->reqs.end(), [&](const RangeReq& r) {
          return r.offset == 0 && r.length == static_cast<int64_t>(kReadSize);
        });
    ASSERT_NE(it, captured->reqs.end())
        << "user-read RangeReq (offset=0,length=" << kReadSize << ") not found";
    req = *it;
  }
  // Handle must carry the correct slice id and actual block size.
  EXPECT_EQ(req.handle.Filename(),
            fmt::format("{}_{}_{}", kSliceId, 0, kBlockSize));
  EXPECT_EQ(req.offset, 0);
  EXPECT_EQ(req.length, static_cast<int64_t>(kReadSize));

  CloseAndRelease(r);
}

// 4. Read() with file containing no slices (hole) returns zeros.
//    ReadSlice returns empty vector (hole); block store is not called for
//    holes.
TEST_F(FileReaderTest, Read_Hole_ReturnsZero) {
  // ReadSlice returns empty slices → this is a zero/hole range.
  ON_CALL(*mock_meta_system_, ReadSlice)
      .WillByDefault(
          [](auto, auto, auto, auto, std::vector<Slice>* s, uint64_t& v) {
            s->clear();
            v = 0;
            return Status::OK();
          });

  auto* r = MakeOpenReader();

  DataBuffer buf;
  uint64_t rsize = 0;
  Status s = r->Read(ctx_, &buf, /*size=*/4096, /*offset=*/0, &rsize);
  EXPECT_TRUE(s.ok());
  // Hole reads should still return the requested number of bytes (zeros).
  EXPECT_EQ(rsize, 4096u);

  CloseAndRelease(r);
}

// 5. GetAttr failure causes Read() to return an error.
TEST_F(FileReaderTest, Read_GetAttrFails_ReturnsError) {
  ON_CALL(*mock_meta_system_, GetAttr(_, kIno, _))
      .WillByDefault(Return(Status::Internal("attr error")));

  auto* r = MakeOpenReader();

  DataBuffer buf;
  uint64_t rsize = 0;
  Status s = r->Read(ctx_, &buf, 4096, 0, &rsize);
  EXPECT_FALSE(s.ok());

  CloseAndRelease(r);
}

// 6. Block store read error causes Read() to return an error.
TEST_F(FileReaderTest, Read_BlockStoreError_ReturnsError) {
  // Return a real non-zero slice so the block store is actually consulted.
  ON_CALL(*mock_meta_system_, ReadSlice)
      .WillByDefault([](ContextSPtr, Ino, uint64_t, uint64_t,
                        std::vector<Slice>* s, uint64_t& v) {
        s->clear();
        Slice sl;
        sl.id = 1;
        sl.pos = 0;
        sl.size = 4 * 1024 * 1024;
        sl.off = 0;
        sl.len = sl.size;
        s->push_back(sl);
        v = 1;
        return Status::OK();
      });

  ON_CALL(*mock_block_store_, RangeAsync)
      .WillByDefault([](ContextSPtr, RangeReq, StatusCallback cb) {
        cb(Status::IoError("io err"));
      });

  auto* r = MakeOpenReader();

  DataBuffer buf;
  uint64_t rsize = 0;
  Status s = r->Read(ctx_, &buf, 4096, 0, &rsize);
  EXPECT_FALSE(s.ok());

  CloseAndRelease(r);
}

// A failure after resolving a non-hole block from inode slice metadata is a
// data I/O failure. It must not leak a storage/cache status such as NotFound
// (ENOENT) to the file read caller.
TEST_F(FileReaderTest, Read_BlockStoreNotFound_ReturnsIoError) {
  ON_CALL(*mock_meta_system_, ReadSlice)
      .WillByDefault([](ContextSPtr, Ino, uint64_t, uint64_t,
                        std::vector<Slice>* s, uint64_t& v) {
        s->clear();
        Slice sl;
        sl.id = 1;
        sl.pos = 0;
        sl.size = 4 * 1024 * 1024;
        sl.off = 0;
        sl.len = sl.size;
        s->push_back(sl);
        v = 1;
        return Status::OK();
      });

  ON_CALL(*mock_block_store_, RangeAsync)
      .WillByDefault([](ContextSPtr, RangeReq, StatusCallback cb) {
        cb(Status::NotFound("no such object"));
      });

  auto* r = MakeOpenReader();

  DataBuffer buf;
  uint64_t rsize = 0;
  Status s = r->Read(ctx_, &buf, 4096, 0, &rsize);
  EXPECT_TRUE(s.IsIoError());
  EXPECT_EQ(s.ToSysErrNo(), EIO);

  CloseAndRelease(r);
}

TEST_F(FileReaderTest, Read_BlockStoreNonIoError_ReturnsIoError) {
  ON_CALL(*mock_meta_system_, ReadSlice)
      .WillByDefault([](ContextSPtr, Ino, uint64_t, uint64_t,
                        std::vector<Slice>* s, uint64_t& v) {
        s->clear();
        Slice sl;
        sl.id = 1;
        sl.pos = 0;
        sl.size = 4 * 1024 * 1024;
        sl.off = 0;
        sl.len = sl.size;
        s->push_back(sl);
        v = 1;
        return Status::OK();
      });

  ON_CALL(*mock_block_store_, RangeAsync)
      .WillByDefault([](ContextSPtr, RangeReq, StatusCallback cb) {
        cb(Status::Timeout("storage timeout"));
      });

  auto* r = MakeOpenReader();

  DataBuffer buf;
  uint64_t rsize = 0;
  Status s = r->Read(ctx_, &buf, 4096, 0, &rsize);
  EXPECT_TRUE(s.IsIoError());
  EXPECT_EQ(s.ToSysErrNo(), EIO);

  CloseAndRelease(r);
}

// 7. Invalidate() on a range where there are no active requests does not crash.
TEST_F(FileReaderTest, Invalidate_NoRequests_NoCrash) {
  auto* r = MakeOpenReader();

  // No reads have been issued, so invalidate is a no-op.
  r->Invalidate(/*offset=*/0, /*size=*/4096);

  CloseAndRelease(r);
}

// 8. Close() sets the closing flag; a subsequent Read() is aborted.
TEST_F(FileReaderTest, Close_SetsClosingFlag_ReadAborted) {
  auto* r = MakeOpenReader();
  r->Close();

  DataBuffer buf;
  uint64_t rsize = 0;
  Status s = r->Read(ctx_, &buf, 4096, 0, &rsize);
  EXPECT_TRUE(s.IsAbort()) << s.ToString();
  EXPECT_EQ(rsize, 0u);

  r->ReleaseRef();
}

// 9. Read() that spans two block-aligned segments within a single chunk
//    succeeds and returns the full requested size.
TEST_F(FileReaderTest, Read_MultiBlock_ReturnsFullSize) {
  // File is large enough to span multiple blocks (block_size = 4 MiB by
  // default in MakeTestFsInfo).
  uint64_t big_length = 16 * 1024 * 1024;  // 16 MiB
  Attr attr = MakeAttr(kIno, big_length);
  ON_CALL(*mock_meta_system_, GetAttr(_, kIno, _))
      .WillByDefault(DoAll(SetArgPointee<2>(attr), Return(Status::OK())));

  auto* r = MakeOpenReader();

  DataBuffer buf;
  uint64_t rsize = 0;
  // Read 8 MiB starting at 0 (crosses two 4 MiB blocks).
  constexpr uint64_t kReadSize = 8 * 1024 * 1024;
  Status s = r->Read(ctx_, &buf, kReadSize, /*offset=*/0, &rsize);
  EXPECT_TRUE(s.ok());
  EXPECT_EQ(rsize, kReadSize);

  CloseAndRelease(r);
}

// 10. AcquireRef/ReleaseRef lifecycle: extra ref keeps reader alive; final
//     release destroys it.
TEST_F(FileReaderTest, AcquireRef_ReleaseRef_Lifecycle) {
  auto* r = MakeOpenReader();
  // MakeOpenReader already called AcquireRef once (refs = 1).

  r->AcquireRef();  // refs = 2
  r->Close();       // mark closing

  r->ReleaseRef();  // refs = 1, not destroyed yet
  r->ReleaseRef();  // refs = 0 → destroys; must not crash
}

// 11. Read mempool exhausted: a foreground read whose request can't get a pool
//     slot fails with OutOfMemory (ENOMEM), not a crash. Hogging the whole pool
//     also makes the readahead requests fail+free at once, exercising the
//     idempotent delete path.
TEST_F(FileReaderTest, Read_PoolExhausted_ReturnsOutOfMemory) {
  // Raise the backpressure watermark so the foreground read doesn't burn the
  // bounded wait (~2s); we're testing the hard-fail path, not the wait.
  double saved_wm = FLAGS_vfs_read_mempool_backpressure_watermark;
  FLAGS_vfs_read_mempool_backpressure_watermark = 2.0;
  SCOPED_CLEANUP({ FLAGS_vfs_read_mempool_backpressure_watermark = saved_wm; });

  // Hog the entire read mempool: any further Allocate returns an empty handle.
  auto hog = mock_hub_->GetReadMemPool()->Allocate(64ull * 1024 * 1024);
  ASSERT_TRUE(static_cast<bool>(hog));

  // Real (non-hole) slice so the read actually needs a pool slot.
  ON_CALL(*mock_meta_system_, ReadSlice)
      .WillByDefault([](ContextSPtr, Ino, uint64_t, uint64_t,
                        std::vector<Slice>* s, uint64_t& v) {
        s->clear();
        Slice sl;
        sl.id = 1;
        sl.pos = 0;
        sl.size = 4 * 1024 * 1024;
        sl.off = 0;
        sl.len = sl.size;
        s->push_back(sl);
        v = 1;
        return Status::OK();
      });

  auto* r = MakeOpenReader();
  DataBuffer buf;
  uint64_t rsize = 0;
  Status s = r->Read(ctx_, &buf, 4096, /*offset=*/0, &rsize);
  EXPECT_TRUE(s.IsOutOfMemory()) << s.ToString();

  CloseAndRelease(r);
}

// ---------------------------------------------------------------------------
// Concurrency coverage. Methodology: a "gated" RangeAsync mock blocks the
// first matching callback on a test-controlled latch, turning racy windows
// (request kBusy, foreground waiting) into deterministic interleavings
// without touching production code.
// ---------------------------------------------------------------------------

namespace {

// One non-hole slice covering the whole 4 MiB file so reads consult the
// block store instead of zero-filling holes.
void InstallFullSlice(test::MockMetaSystem* meta,
                      std::shared_ptr<std::atomic<int>> calls = nullptr) {
  ON_CALL(*meta, ReadSlice)
      .WillByDefault([calls](ContextSPtr, Ino, uint64_t, uint64_t,
                             std::vector<Slice>* s, uint64_t& v) {
        if (calls) ++*calls;
        s->clear();
        Slice sl;
        sl.id = 1;
        sl.pos = 0;
        sl.size = 4 * 1024 * 1024;
        sl.off = 0;
        sl.len = sl.size;
        s->push_back(sl);
        v = 1;
        return Status::OK();
      });
}

// Latch that blocks the first RangeAsync matching (offset, length); later
// calls (and all non-matching calls) complete inline with zero-filled data.
struct RangeGate {
  std::mutex mu;
  std::condition_variable cv;
  bool released{false};
  std::once_flag enter_once;
  std::promise<void> entered_promise;
  std::shared_future<void> entered{entered_promise.get_future().share()};

  void EnterAndWait() {
    std::call_once(enter_once, [&] { entered_promise.set_value(); });
    std::unique_lock<std::mutex> lk(mu);
    cv.wait(lk, [&] { return released; });
  }

  bool WaitEntered(
      std::chrono::milliseconds timeout = std::chrono::seconds(5)) {
    return entered.wait_for(timeout) == std::future_status::ready;
  }

  void Release() {
    {
      std::lock_guard<std::mutex> lk(mu);
      released = true;
    }
    cv.notify_all();
  }
};

}  // namespace

constexpr int64_t kFileSize = 4 << 20;
constexpr char kV1 = 'a';
constexpr char kV2 = 'b';

struct RemoteFile {
  explicit RemoteFile(Attr attr) : attr_(std::move(attr)) {}

  void Update(uint64_t version, char value, uint64_t length = kFileSize,
              uint64_t mtime = 1, uint64_t ctime = 1, uint64_t atime = 1) {
    std::scoped_lock lock(mu_);
    attr_.version = version;
    attr_.atime = atime;
    attr_.mtime = mtime;
    attr_.ctime = ctime;
    attr_.length = length;
    payload = value;
  }

  Attr Snapshot() {
    std::scoped_lock lock(mu_);
    return attr_;
  }

  RangeGate gate;
  std::atomic<char> payload{kV1};
  const std::shared_ptr<std::atomic<int>> slices =
      std::make_shared<std::atomic<int>>(0);
  std::atomic<int> ranges{0};
  std::atomic<int> gated_calls{0};

 private:
  std::mutex mu_;
  Attr attr_;
};

std::shared_ptr<RemoteFile> FileReaderTest::InstallRemoteFile(
    int64_t gate_offset) {
  auto file = std::make_shared<RemoteFile>(MakeAttr(kIno, kFileSize));
  file->Update(1, kV1);
  ON_CALL(*mock_meta_system_, GetAttr(_, kIno, _))
      .WillByDefault([file](ContextSPtr, Ino, Attr* attr) {
        *attr = file->Snapshot();
        return Status::OK();
      });
  InstallFullSlice(mock_meta_system_, file->slices);
  ON_CALL(*mock_block_store_, RangeAsync)
      .WillByDefault(
          [file, gate_offset](ContextSPtr, RangeReq req, StatusCallback cb) {
            ++file->ranges;
            const char value = file->payload.load();
            if (req.offset == gate_offset && file->gated_calls++ == 0) {
              file->gate.EnterAndWait();
            }
            std::memset(req.dst.data(), value, req.length);
            cb(Status::OK());
          });
  return file;
}

static void CheckBytes(const DataBuffer& buf, char value, uint64_t size) {
  uint64_t total = 0;
  for (const auto& iov : buf.GatherIOVecs()) {
    const auto* data = static_cast<const char*>(iov.iov_base);
    EXPECT_TRUE(std::all_of(data, data + iov.iov_len,
                            [value](char c) { return c == value; }));
    total += iov.iov_len;
  }
  EXPECT_EQ(total, size);
}

void FileReaderTest::CheckRead(FileReader* reader, char value, int64_t size,
                               int64_t offset, DataBuffer* published) {
  DataBuffer local;
  auto* buf = published ? published : &local;
  uint64_t bytes = 0;
  ASSERT_TRUE(reader->Read(ctx_, buf, size, offset, &bytes).ok());
  ASSERT_EQ(bytes, size);
  CheckBytes(*buf, value, size);
}

TEST_F(FileReaderTest, OverwriteInvalidatesReadyReadahead) {
  auto file = InstallRemoteFile();
  auto* r = MakeOpenReader();
  auto cleanup = MakeScopedCleanup([&] { CloseAndRelease(r); });
  CheckRead(r, kV1, kPrefix);
  ASSERT_TRUE(FileReaderTestPeer::WaitForRequest(r, kPrefix,
                                                 ReadRequestState::kReady, 0));
  const int ranges = file->ranges;
  const int slices = file->slices->load();
  CheckRead(r, kV1, kFileSize);
  EXPECT_EQ(file->ranges.load(), ranges);
  EXPECT_EQ(file->slices->load(), slices);
  file->Update(2, kV2, kFileSize, 2, 2);
  CheckRead(r, kV2, kFileSize);
  EXPECT_GT(file->ranges.load(), ranges);
  EXPECT_GT(file->slices->load(), slices);
}

TEST_F(FileReaderTest, QueuedNewReadaheadCancelledBeforeDispatch) {
  for (bool detach : {false, true}) {
    auto file = InstallRemoteFile();
    auto* r = MakeOpenReader();
    auto close = MakeScopedCleanup([&] { CloseAndRelease(r); });
    {
      auto first = std::make_shared<RangeGate>();
      auto second = std::make_shared<RangeGate>();
      std::thread foreground;
      auto cleanup = MakeScopedCleanup([&] {
        first->Release();
        second->Release();
        if (foreground.joinable()) foreground.join();
      });
      read_executor_->Execute([first] { first->EnterAndWait(); });
      read_executor_->Execute([second] { second->EnterAndWait(); });
      ASSERT_TRUE(first->WaitEntered() && second->WaitEntered());
      foreground = std::thread([&] { CheckRead(r, kV1, kPrefix); });
      ASSERT_TRUE(FileReaderTestPeer::WaitForRequest(
          r, kPrefix, ReadRequestState::kNew, 0));
      const auto before = read_mem_pool_->OutstandingBytes();
      if (detach) {
        file->Update(2, kV2, 0);
        CheckEof(r, 0);
        file->payload = kV1;  // The queued foreground fetch still owns V1.
      } else {
        r->Invalidate(kPrefix, INT64_MAX);
      }
      EXPECT_LT(read_mem_pool_->OutstandingBytes(), before);
    }
    r->Invalidate(0, kPrefix);
    ASSERT_TRUE(
        WaitUntil([&] { return FileReaderTestPeer::RefCount(r) == 1; }));
    ASSERT_TRUE(WaitForPoolDrained());
    EXPECT_EQ(file->ranges.load(), 1);
  }
}

TEST_F(FileReaderTest, IdleBusyReadaheadInvalidationDoesNotRetry) {
  auto file = InstallRemoteFile(kPrefix);
  auto* r = MakeOpenReader();
  auto cleanup = MakeScopedCleanup([&] {
    file->gate.Release();
    CloseAndRelease(r);
  });
  CheckRead(r, kV1, kPrefix);
  ASSERT_TRUE(file->gate.WaitEntered());
  const int ranges = file->ranges.load();
  file->payload = kV2;
  r->Invalidate(kPrefix, INT64_MAX);
  ASSERT_TRUE(FileReaderTestPeer::WaitForRequest(
      r, kPrefix, ReadRequestState::kRefresh, 0));
  file->gate.Release();
  ASSERT_TRUE(WaitUntil([&] { return FileReaderTestPeer::RefCount(r) == 1; }));
  EXPECT_EQ(file->ranges.load(), ranges);
  CheckRead(r, kV2, kFileSize - kPrefix, kPrefix);
  const int after = file->ranges.load();
  CheckRead(r, kV1, kPrefix, 0);
  EXPECT_EQ(file->ranges.load(), after);
}

TEST_F(FileReaderTest, SameVersionShrinkDetachesCacheAndReturnsEof) {
  auto file = InstallRemoteFile();
  auto* r = MakeOpenReader();
  auto cleanup = MakeScopedCleanup([&] { CloseAndRelease(r); });
  CheckRead(r, kV1, kFileSize);
  const int ranges = file->ranges.load();
  file->Update(1, kV2, kPrefix);
  CheckEof(r, kPrefix);
  EXPECT_EQ(file->ranges.load(), ranges);
  CheckRead(r, kV2, kPrefix, 0);
}

TEST_F(FileReaderTest, OverwriteDetachesBusyReadaheadAndServesV2Immediately) {
  auto file = InstallRemoteFile(kPrefix);
  auto* r = MakeOpenReader();
  std::future<void> fresh;
  auto cleanup = MakeScopedCleanup([&] {
    file->gate.Release();
    if (fresh.valid()) fresh.get();
    CloseAndRelease(r);
  });
  CheckRead(r, kV1, kPrefix);
  ASSERT_TRUE(file->gate.WaitEntered());
  file->Update(2, kV2);
  fresh = std::async(std::launch::async, [&] { CheckRead(r, kV2, kFileSize); });
  ASSERT_EQ(fresh.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  fresh.get();
  const int ranges = file->ranges;
  file->gate.Release();
  // Wait for the detached callback without disturbing the V2 cache.
  ASSERT_TRUE(WaitUntil([&] { return FileReaderTestPeer::RefCount(r) == 1; }));
  CheckRead(r, kV2, kFileSize);
  EXPECT_EQ(file->ranges.load(), ranges);
}

TEST_F(FileReaderTest, OverwritePreservesPublishedZeroCopyBuffer) {
  for (bool local : {false, true}) {
    auto file = InstallRemoteFile(4096);
    auto* r = MakeOpenReader();
    DataBuffer published;
    CheckRead(r, kV1, 4096, 8192, &published);
    std::thread spanning([&] {
      DataBuffer buf;
      uint64_t bytes = 0;
      EXPECT_TRUE(r->Read(ctx_, &buf, 8192, 4096, &bytes).ok());
      EXPECT_EQ(bytes, 8192u);
    });
    auto cleanup = MakeScopedCleanup([&] {
      file->gate.Release();
      spanning.join();
      CloseAndRelease(r);
    });
    ASSERT_TRUE(file->gate.WaitEntered());
    ASSERT_TRUE(FileReaderTestPeer::WaitForRequest(
        r, 8192, ReadRequestState::kReady, 1));
    file->Update(local ? 1 : 2, kV2);
    if (local) r->Invalidate(8192, 4096);
    CheckRead(r, kV2, 4096, 8192);
    CheckBytes(published, kV1, 4096);
  }
}

TEST_F(FileReaderTest, TruncateToZeroEofReadDetachesCache) {
  auto file = InstallRemoteFile();
  auto* r = MakeOpenReader();
  auto cleanup = MakeScopedCleanup([&] { CloseAndRelease(r); });
  CheckRead(r, kV1, kFileSize);
  ASSERT_GT(read_mem_pool_->OutstandingBytes(), 0);
  file->Update(2, kV2, 0);
  CheckEof(r, 0);
  ASSERT_TRUE(WaitForPoolDrained());
  file->Update(3, kV2);
  CheckRead(r, kV2, kFileSize);
}

void FileReaderTest::CheckDelayedGetAttr(bool truncate) {
  auto file = InstallRemoteFile();
  auto* r = MakeOpenReader();
  EXPECT_CALL(*mock_meta_system_, GetAttr(_, kIno, _))
      .WillOnce([file](ContextSPtr, Ino, Attr* attr) {
        *attr = file->Snapshot();
        file->gate.EnterAndWait();
        return Status::OK();
      })
      .RetiresOnSaturation();
  auto read = [&] {
    DataBuffer buf;
    uint64_t bytes = 1;
    EXPECT_TRUE(r->Read(ctx_, &buf, 4096, 4096, &bytes).ok());
    EXPECT_EQ(bytes, truncate ? 0u : 4096u);
    CheckBytes(buf, kV2, truncate ? 0 : 4096);
  };
  std::thread delayed(read);
  auto cleanup = MakeScopedCleanup([&] {
    file->gate.Release();
    if (delayed.joinable()) delayed.join();
    CloseAndRelease(r);
  });
  ASSERT_TRUE(file->gate.WaitEntered());
  file->Update(2, kV2, truncate ? 0 : kFileSize);
  read();
  file->gate.Release();
  delayed.join();
  read();
  EXPECT_EQ(file->ranges.load(), truncate ? 0 : 1);
}

TEST_F(FileReaderTest, DelayedGetAttrAfterTruncateReturnsEof) {
  CheckDelayedGetAttr(true);
}

TEST_F(FileReaderTest, DelayedGetAttrCannotRollBackCachedOverwrite) {
  CheckDelayedGetAttr(false);
}

TEST_F(FileReaderTest, VersionChangeDetachesCacheEvenWithUnchangedMtime) {
  auto file = InstallRemoteFile();
  auto* r = MakeOpenReader();
  auto cleanup = MakeScopedCleanup([&] { CloseAndRelease(r); });
  CheckRead(r, kV1, 4096, 4096);
  file->Update(2, kV2, kFileSize, 1, 2);
  CheckRead(r, kV2, 4096, 4096);
  file->Update(3, kV1, kFileSize, 1, 2);
  CheckRead(r, kV1, 4096, 4096);
}

TEST_F(FileReaderTest, AtimeOnlyVersionBumpPreservesReadahead) {
  auto file = InstallRemoteFile();
  auto* r = MakeOpenReader();
  auto cleanup = MakeScopedCleanup([&] { CloseAndRelease(r); });
  CheckRead(r, kV1, kPrefix);
  ASSERT_TRUE(FileReaderTestPeer::WaitForRequest(r, kPrefix,
                                                 ReadRequestState::kReady, 0));
  const int ranges = file->ranges.load();
  const int slices = file->slices->load();

  // Simulate peer read-only opens bumping version and atime without content
  // mutation, plus equal-version atime updates on local filesystems.
  file->Update(1, kV2, kFileSize, 1, 1, 2);
  CheckRead(r, kV1, kFileSize);
  file->Update(2, kV2, kFileSize, 1, 1, 3);
  CheckRead(r, kV1, kFileSize);
  file->Update(3, kV2, kFileSize, 1, 1, 4);
  CheckRead(r, kV1, kFileSize);
  EXPECT_EQ(file->ranges.load(), ranges);
  EXPECT_EQ(file->slices->load(), slices);

  // A subsequent version bump without atime change (e.g. clock-skewed
  // same-length overwrite) still detaches the cached readahead.
  file->Update(4, kV2, kFileSize, 1, 1, 4);
  CheckRead(r, kV2, kFileSize);
  EXPECT_GT(file->ranges.load(), ranges);
  EXPECT_GT(file->slices->load(), slices);
}

TEST_F(FileReaderTest, DisjointForegroundReadDoesNotStarveOnAttrUpdates) {
  auto file = InstallRemoteFile(4096);
  auto* r = MakeOpenReader();
  std::thread foreground([&] { CheckRead(r, kV1, 4096, 4096); });
  auto cleanup = MakeScopedCleanup([&] {
    file->gate.Release();
    if (foreground.joinable()) foreground.join();
    CloseAndRelease(r);
  });
  ASSERT_TRUE(file->gate.WaitEntered());
  for (int version = 2; version <= 8; ++version) {
    file->Update(version, kV2);
    CheckRead(r, kV2, 4096, 16384);
  }
  file->gate.Release();
  foreground.join();
  EXPECT_EQ(file->gated_calls.load(), 1);
}

TEST_F(FileReaderTest, RegistryInvalidatesAllFhsWithoutCrossingInodes) {
  InstallFullSlice(mock_meta_system_);
  constexpr Ino kOtherIno = kIno + 1;
  ON_CALL(*mock_meta_system_, GetAttr(_, kOtherIno, _))
      .WillByDefault(DoAll(SetArgPointee<2>(MakeAttr(kOtherIno, file_length_)),
                           Return(Status::OK())));
  EXPECT_CALL(*mock_meta_system_, GetAttr(_, kOtherIno, _)).Times(AnyNumber());
  auto payload = std::make_shared<std::atomic<char>>('a');
  ON_CALL(*mock_block_store_, RangeAsync)
      .WillByDefault([payload](ContextSPtr, RangeReq req, StatusCallback cb) {
        std::memset(req.dst.data(), payload->load(), req.length);
        cb(Status::OK());
      });

  std::array<FileReader*, 3> readers{MakeOpenReader(kIno, kFh),
                                     MakeOpenReader(kIno, kFh + 1),
                                     MakeOpenReader(kOtherIno, kFh + 2)};
  for (auto* reader : readers) reader_registry_->Register(reader);
  auto cleanup = MakeScopedCleanup([&] {
    for (auto* reader : readers) {
      reader_registry_->Unregister(reader);
      CloseAndRelease(reader);
    }
  });
  auto read_bytes = [&](FileReader* reader) {
    DataBuffer buffer;
    uint64_t size = 0;
    EXPECT_TRUE(reader->Read(ctx_, &buffer, 4096, 0, &size).ok());
    EXPECT_EQ(size, 4096u);
    std::string bytes;
    for (const auto& iov : buffer.GatherIOVecs()) {
      bytes.append(static_cast<const char*>(iov.iov_base), iov.iov_len);
    }
    return bytes;
  };
  EXPECT_EQ(reader_registry_->Size(), 3u);
  for (auto* reader : readers)
    EXPECT_EQ(read_bytes(reader), std::string(4096, 'a'));
  payload->store('b');
  reader_registry_->InvalidateByIno(kIno, 0, 4096);
  EXPECT_EQ(read_bytes(readers[0]), std::string(4096, 'b'));
  EXPECT_EQ(read_bytes(readers[1]), std::string(4096, 'b'));
  EXPECT_EQ(read_bytes(readers[2]), std::string(4096, 'a'));
}

TEST_F(FileReaderTest, RegistrySnapshotPinsReaderAcrossUnregisterAndClose) {
#ifdef NDEBUG
  GTEST_SKIP() << "Deterministic snapshot staging requires TEST_SYNC_POINT.";
#else
  auto* reader = MakeOpenReader();
  // No per-object periodic task holds a reference anymore: only the owner
  // and a registry snapshot can keep this reader alive.
  reader_registry_->Register(reader);
  auto gate = std::make_shared<RangeGate>();
  std::atomic<bool> destroyed{false};
  std::promise<void> retired;
  auto retired_future = retired.get_future();
  std::thread invalidator;
  std::thread retirer;
  bool retirement_started = false;
  auto cleanup = MakeScopedCleanup([&] {
    gate->Release();
    if (retirer.joinable()) retirer.join();
    if (invalidator.joinable()) invalidator.join();
    if (!retirement_started) {
      reader_registry_->Unregister(reader);
      CloseAndRelease(reader);
    }
    SyncPoint::GetInstance()->DisableProcessing();
    SyncPoint::GetInstance()->ClearAllCallBacks();
  });
  SyncPoint::GetInstance()->SetCallBack(
      "ReaderRegistry::InvalidateByIno:after_snapshot", [&](void* arg) {
        if (arg == reader_registry_.get()) gate->EnterAndWait();
      });
  SyncPoint::GetInstance()->SetCallBack("FileReader::~FileReader",
                                        [&](void* arg) {
                                          if (arg == reader)
                                            destroyed.store(true);
                                        });
  SyncPoint::GetInstance()->EnableProcessing();
  invalidator =
      std::thread([&] { reader_registry_->InvalidateByIno(kIno, 0, 4096); });
  ASSERT_TRUE(gate->WaitEntered());
  retirer = std::thread([&] {
    reader_registry_->Unregister(reader);
    CloseAndRelease(reader);
    retired.set_value();
  });
  retirement_started = true;
  const bool retired_without_waiting =
      retired_future.wait_for(std::chrono::seconds(5)) ==
      std::future_status::ready;
  EXPECT_TRUE(retired_without_waiting)
      << "Unregister must not wait for an already-pinned invalidation";
  if (retired_without_waiting) EXPECT_FALSE(destroyed.load());
  gate->Release();
  retirer.join();
  invalidator.join();
  EXPECT_TRUE(destroyed.load());
  EXPECT_EQ(reader_registry_->Size(), 0u);
#endif
}

// 15. Regression for the request birth-window race: a request must not become
// runnable before its creator registered a reference. With an inline-error
// BlockStore the completion path fires as early as possible; pre-fix this
// crashed CHECK(CanDeleteRequest) within a few hundred iterations on 2 cores.
TEST_F(FileReaderTest, Read_RepeatedInlineError_NoCleanupRace) {
  InstallFullSlice(mock_meta_system_);
  ON_CALL(*mock_block_store_, RangeAsync)
      .WillByDefault([](ContextSPtr, RangeReq, StatusCallback cb) {
        cb(Status::IoError("inline failure"));
      });

  auto* r = MakeOpenReader();
  for (int i = 0; i < 200; ++i) {
    DataBuffer buf;
    uint64_t rsize = 0;
    Status s = r->Read(ctx_, &buf, 4096, /*offset=*/0, &rsize);
    ASSERT_FALSE(s.ok()) << "iter=" << i;
  }
  CloseAndRelease(r);
}

// 16. Invalidate() on a kBusy request must trigger a re-read (kRefresh ->
// kNew -> second RangeAsync). Even if the invalidated first attempt fails, its
// result is stale and must not be returned to the foreground reader.
TEST_F(FileReaderTest, Invalidate_BusyFailedRequest_RefreshRereads) {
  InstallFullSlice(mock_meta_system_);

  // Gate only the first fetch of the foreground request (offset 0, 4 KiB) so
  // an ungated readahead fetch cannot steal the latch and let the read finish
  // before Invalidate() lands on the kBusy request.
  auto gate = std::make_shared<RangeGate>();
  auto target_calls = std::make_shared<std::atomic<int>>(0);
  ON_CALL(*mock_block_store_, RangeAsync)
      .WillByDefault(
          [gate, target_calls](ContextSPtr, RangeReq req, StatusCallback cb) {
            bool is_target = (req.offset == 0 && req.length == 4096);
            int call = is_target ? target_calls->fetch_add(1) : -1;
            if (call == 0) {
              gate->EnterAndWait();
            }
            if (call == 0) {
              cb(Status::IoError("stale first attempt"));
              return;
            }
            if (req.dst.base != nullptr && req.length > 0) {
              std::memset(req.dst.data(), 0, req.length);
            }
            cb(Status::OK());
          });

  auto* r = MakeOpenReader();

  DataBuffer buf;
  uint64_t rsize = 0;
  Status read_status;
  std::thread reader(
      [&] { read_status = r->Read(ctx_, &buf, 4096, 0, &rsize); });

  if (!gate->WaitEntered()) {
    gate->Release();
    reader.join();
    CloseAndRelease(r);
    FAIL() << "foreground request did not enter RangeAsync";
  }
  r->Invalidate(0, 4096);  // kBusy -> kRefresh
  r->Invalidate(0, 4096);  // repeated invalidation must remain refresh-safe
  gate->Release();         // first read completes, must be discarded

  reader.join();
  EXPECT_TRUE(read_status.ok()) << read_status.ToString();
  EXPECT_EQ(rsize, 4096u);
  // The refreshed request re-fetched its block from the block store.
  EXPECT_EQ(target_calls->load(), 2);

  CloseAndRelease(r);
}

// 17. Two concurrent reads of the same range share one in-flight request
// (readers > 1) instead of each fetching the block.
TEST_F(FileReaderTest, ConcurrentReads_ShareOneRequest) {
  InstallFullSlice(mock_meta_system_);

  auto gate = std::make_shared<RangeGate>();
  auto target_calls = std::make_shared<std::atomic<int>>(0);
  ON_CALL(*mock_block_store_, RangeAsync)
      .WillByDefault(
          [gate, target_calls](ContextSPtr, RangeReq req, StatusCallback cb) {
            bool is_target = (req.offset == 0 && req.length == 4096);
            if (is_target && target_calls->fetch_add(1) == 0) {
              gate->EnterAndWait();
            }
            if (req.dst.base != nullptr && req.length > 0) {
              std::memset(req.dst.data(), 0, req.length);
            }
            cb(Status::OK());
          });

  auto* r = MakeOpenReader();

  DataBuffer buf1, buf2;
  uint64_t rsize1 = 0, rsize2 = 0;
  Status s1, s2;
  std::thread t1([&] { s1 = r->Read(ctx_, &buf1, 4096, 0, &rsize1); });
  if (!gate->WaitEntered()) {
    gate->Release();
    t1.join();
    CloseAndRelease(r);
    FAIL() << "first request did not enter RangeAsync";
  }
  std::thread t2([&] { s2 = r->Read(ctx_, &buf2, 4096, 0, &rsize2); });

  // Do not release the fetch until the second foreground read has actually
  // attached to this kBusy request. This makes readers>1 deterministic.
  if (!FileReaderTestPeer::WaitForRequest(
          r, /*offset=*/0, ReadRequestState::kBusy, /*min_readers=*/2)) {
    gate->Release();
    t1.join();
    t2.join();
    CloseAndRelease(r);
    FAIL() << "second reader did not attach to the shared request";
  }
  gate->Release();

  t1.join();
  t2.join();
  EXPECT_TRUE(s1.ok()) << s1.ToString();
  EXPECT_TRUE(s2.ok()) << s2.ToString();
  EXPECT_EQ(rsize1, 4096u);
  EXPECT_EQ(rsize2, 4096u);
  // Exactly one fetch of the shared block: the second read attached to the
  // in-flight request rather than issuing its own.
  EXPECT_EQ(target_calls->load(), 1);

  CloseAndRelease(r);
}

// 18. Close() while a read is blocked waiting for its request must abort the
// read once the in-flight completion delivers (completion sees closing_ and
// invalidates even a successful fetch).
TEST_F(FileReaderTest, Close_WhileWaiting_ReturnsAbort) {
  InstallFullSlice(mock_meta_system_);

  // Gate only the foreground request (offset 0, 4 KiB): the first read jumps
  // readahead to level 1, and an ungated readahead fetch must not steal the
  // latch or the foreground read would complete before Close().
  auto gate = std::make_shared<RangeGate>();
  auto target_calls = std::make_shared<std::atomic<int>>(0);
  ON_CALL(*mock_block_store_, RangeAsync)
      .WillByDefault(
          [gate, target_calls](ContextSPtr, RangeReq req, StatusCallback cb) {
            bool is_target = (req.offset == 0 && req.length == 4096);
            if (is_target && target_calls->fetch_add(1) == 0) {
              gate->EnterAndWait();
            }
            if (req.dst.base != nullptr && req.length > 0) {
              std::memset(req.dst.data(), 0, req.length);
            }
            cb(Status::OK());
          });

  auto* r = MakeOpenReader();

  DataBuffer buf;
  uint64_t rsize = 0;
  Status read_status;
  std::thread reader(
      [&] { read_status = r->Read(ctx_, &buf, 4096, 0, &rsize); });

  if (!gate->WaitEntered()) {
    gate->Release();
    reader.join();
    CloseAndRelease(r);
    FAIL() << "foreground request did not enter RangeAsync";
  }
  r->Close();
  gate->Release();  // completion fires, sees closing_, invalidates

  reader.join();
  EXPECT_TRUE(read_status.IsAbort()) << read_status.ToString();

  r->ReleaseRef();
}

// 19. Invalidate() on a kReady request that is still owned by a foreground
// read must retain the request, move it back to kNew, and refill it before the
// foreground read is allowed to consume that range.
TEST_F(FileReaderTest, Invalidate_ReadyRequestWithReader_Rereads) {
  InstallFullSlice(mock_meta_system_);
  ON_CALL(*mock_hub_, GetFsInfo())
      .WillByDefault(Return(test::MakeTestFsInfo(4 * 1024 * 1024, 4096)));
  ON_CALL(*mock_hub_, GetChunkSize()).WillByDefault(Return(4 * 1024 * 1024));
  ON_CALL(*mock_hub_, GetBlockSize()).WillByDefault(Return(4096));

  auto first_gate = std::make_shared<RangeGate>();
  auto second_block_calls = std::make_shared<std::atomic<int>>(0);
  ON_CALL(*mock_block_store_, RangeAsync)
      .WillByDefault([first_gate, second_block_calls](ContextSPtr, RangeReq req,
                                                      StatusCallback cb) {
        const std::string key = req.handle.Filename();
        if (key.rfind("1_0_", 0) == 0) {
          first_gate->EnterAndWait();
        } else if (key.rfind("1_1_", 0) == 0) {
          second_block_calls->fetch_add(1);
        }
        if (req.dst.base != nullptr && req.length > 0) {
          std::memset(req.dst.data(), 0, req.length);
        }
        cb(Status::OK());
      });

  auto* r = MakeOpenReader();
  DataBuffer buf;
  uint64_t rsize = 0;
  Status read_status;
  std::thread reader(
      [&] { read_status = r->Read(ctx_, &buf, 8192, 0, &rsize); });

  if (!first_gate->WaitEntered()) {
    first_gate->Release();
    reader.join();
    CloseAndRelease(r);
    FAIL() << "first block did not enter RangeAsync";
  }
  // The foreground Read waits on block 0 while block 1 has already completed,
  // leaving block 1 in kReady with its reader reference still registered.
  if (!FileReaderTestPeer::WaitForRequest(
          r, /*offset=*/4096, ReadRequestState::kReady, /*min_readers=*/1)) {
    first_gate->Release();
    reader.join();
    CloseAndRelease(r);
    FAIL() << "second block did not reach kReady with a reader";
  }

  r->Invalidate(/*offset=*/4096, /*size=*/4096);
  if (!FileReaderTestPeer::WaitForRequest(
          r, /*offset=*/4096, ReadRequestState::kReady, /*min_readers=*/1)) {
    first_gate->Release();
    reader.join();
    CloseAndRelease(r);
    FAIL() << "invalidated second block did not become ready again";
  }
  first_gate->Release();

  reader.join();
  EXPECT_TRUE(read_status.ok()) << read_status.ToString();
  EXPECT_EQ(rsize, 8192u);
  EXPECT_EQ(second_block_calls->load(), 2);

  CloseAndRelease(r);
}

// 20. Bounded chaos test for the public concurrency surface. Multiple readers
// and invalidators operate on one FileReader until Close races all of them.
// Fixed per-thread seeds keep failures reproducible; the test accepts only a
// complete read before Close or Abort while/after Close.
TEST_F(FileReaderTest, ConcurrentReadInvalidateClose_Chaos) {
  InstallFullSlice(mock_meta_system_);
  ON_CALL(*mock_hub_, GetFsInfo())
      .WillByDefault(Return(test::MakeTestFsInfo(4 * 1024 * 1024, 64 * 1024)));
  ON_CALL(*mock_hub_, GetChunkSize()).WillByDefault(Return(4 * 1024 * 1024));
  ON_CALL(*mock_hub_, GetBlockSize()).WillByDefault(Return(64 * 1024));
  ON_CALL(*mock_block_store_, RangeAsync)
      .WillByDefault([](ContextSPtr, RangeReq req, StatusCallback cb) {
        if (req.dst.base != nullptr && req.length > 0) {
          std::memset(req.dst.data(), 0, req.length);
        }
        cb(Status::OK());
      });

  auto* r = MakeOpenReader();
  std::atomic<bool> stop{false};
  std::atomic<uint64_t> successful_reads{0};
  std::atomic<uint64_t> aborted_reads{0};
  std::atomic<uint64_t> invalidations{0};
  std::mutex error_mu;
  std::vector<std::string> errors;

  auto record_error = [&](std::string error) {
    std::lock_guard<std::mutex> lk(error_mu);
    errors.push_back(std::move(error));
  };

  constexpr int kReaderThreads = 8;
  constexpr int kInvalidatorThreads = 2;
  constexpr int64_t kReadSize = 4096;
  constexpr int64_t kMaxOffset = 4 * 1024 * 1024 - kReadSize;
  std::vector<std::thread> workers;
  workers.reserve(kReaderThreads + kInvalidatorThreads);

  for (int thread_id = 0; thread_id < kReaderThreads; ++thread_id) {
    workers.emplace_back([&, thread_id] {
      std::mt19937 rng(0x52454144u + static_cast<uint32_t>(thread_id));
      std::uniform_int_distribution<int64_t> offset_dist(0, kMaxOffset / 4096);
      while (!stop.load(std::memory_order_acquire)) {
        int64_t offset = offset_dist(rng) * 4096;
        DataBuffer buf;
        uint64_t rsize = 0;
        Status s = r->Read(ctx_, &buf, kReadSize, offset, &rsize);
        if (s.ok()) {
          successful_reads.fetch_add(1, std::memory_order_relaxed);
          if (rsize != kReadSize) {
            record_error(
                fmt::format("successful read returned {} bytes at offset {}",
                            rsize, offset));
          }
        } else if (s.IsAbort()) {
          aborted_reads.fetch_add(1, std::memory_order_relaxed);
        } else {
          record_error(fmt::format("unexpected read status at offset {}: {}",
                                   offset, s.ToString()));
        }
      }
    });
  }

  for (int thread_id = 0; thread_id < kInvalidatorThreads; ++thread_id) {
    workers.emplace_back([&, thread_id] {
      std::mt19937 rng(0x494e5641u + static_cast<uint32_t>(thread_id));
      std::uniform_int_distribution<int64_t> offset_dist(0, kMaxOffset / 4096);
      while (!stop.load(std::memory_order_acquire)) {
        r->Invalidate(offset_dist(rng) * 4096, kReadSize);
        invalidations.fetch_add(1, std::memory_order_relaxed);
        std::this_thread::yield();
      }
    });
  }

  std::this_thread::sleep_for(std::chrono::milliseconds(250));
  r->Close();
  // Let already-running and newly-entering reads observe closing_ before
  // asking workers to stop.
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  stop.store(true, std::memory_order_release);

  for (auto& worker : workers) {
    worker.join();
  }

  EXPECT_TRUE(errors.empty()) << (errors.empty() ? "" : errors.front());
  EXPECT_GT(successful_reads.load(), 0u);
  EXPECT_GT(aborted_reads.load(), 0u);
  EXPECT_GT(invalidations.load(), 0u);

  r->ReleaseRef();
}

// 21. The per-read CleanUpRequest keeps the request table bounded: once more
// than kMaxReadRequests(64) unprotected requests accumulate, old ones are
// evicted and a later read of the same range fetches again.
TEST_F(FileReaderTest, ManySmallReads_EvictionBounded) {
  InstallFullSlice(mock_meta_system_);
  // 64 KiB blocks: with the default 4 MiB block the whole file is one block
  // and IsProtectedReq's window (>= one block around the last offset) would
  // always cover offset 0, so nothing could ever be evicted.
  ON_CALL(*mock_hub_, GetFsInfo())
      .WillByDefault(Return(test::MakeTestFsInfo(4 * 1024 * 1024, 64 * 1024)));
  ON_CALL(*mock_hub_, GetChunkSize()).WillByDefault(Return(4 * 1024 * 1024));
  ON_CALL(*mock_hub_, GetBlockSize()).WillByDefault(Return(64 * 1024));

  // Count fetches of the file-offset-0 request only: slice 1 block 0 at
  // in-block offset 0 (strided reads below alias in-block offset 0 in OTHER
  // blocks, so match the block identity too).
  auto offset0_calls = std::make_shared<std::atomic<int>>(0);
  ON_CALL(*mock_block_store_, RangeAsync)
      .WillByDefault(
          [offset0_calls](ContextSPtr, RangeReq req, StatusCallback cb) {
            if (req.handle.Filename().rfind("1_0_", 0) == 0 &&
                req.offset == 0 && req.length == 4096) {
              offset0_calls->fetch_add(1);
            }
            if (req.dst.base != nullptr && req.length > 0) {
              std::memset(req.dst.data(), 0, req.length);
            }
            cb(Status::OK());
          });

  auto* r = MakeOpenReader();
  DataBuffer first;
  uint64_t rsize = 0;
  ASSERT_TRUE(r->Read(ctx_, &first, 4096, /*offset=*/0, &rsize).ok());
  EXPECT_EQ(offset0_calls->load(), 1);

  // Disjoint 4 KiB reads alternating between a low ([64K, ~1M)) and a high
  // ([3M, ~4M)) region: every jump exceeds kSeqAccessWindowSize (2 MiB), so
  // the readahead policy degrades to level 0 after the first hops — no big
  // readahead request swallows the strides (each read creates its own
  // request) and IsProtectedReq() protects nothing. That pushes the table
  // past kMaxReadRequests(64) and lets eviction reclaim the offset-0 entry.
  for (int i = 0; i < 112; ++i) {
    DataBuffer buf;
    int64_t base = (i % 2 == 0) ? 64 * 1024 : 3 * 1024 * 1024;
    int64_t offset = base + static_cast<int64_t>(i / 2) * 16 * 1024;
    ASSERT_TRUE(r->Read(ctx_, &buf, 4096, offset, &rsize).ok()) << i;
  }

  // The offset-0 request was evicted, so this read must fetch again.
  DataBuffer again;
  ASSERT_TRUE(r->Read(ctx_, &again, 4096, /*offset=*/0, &rsize).ok());
  EXPECT_EQ(offset0_calls->load(), 2);

  CloseAndRelease(r);
}

}  // namespace vfs
}  // namespace client
}  // namespace dingofs
