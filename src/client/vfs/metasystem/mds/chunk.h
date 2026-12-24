// Copyright (c) 2023 dingodb.com, Inc. All Rights Reserved
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#ifndef DINGOFS_SRC_CLIENT_VFS_META_MDS_CHUNK_H_
#define DINGOFS_SRC_CLIENT_VFS_META_MDS_CHUNK_H_

#include <sys/types.h>

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "client/vfs/metasystem/mds/helper.h"
#include "client/vfs/vfs_meta.h"
#include "json/value.h"
#include "mds/common/synchronization.h"
#include "mds/common/type.h"
#include "utils/concurrent/concurrent.h"
#include "utils/shards.h"
#include "utils/time.h"

namespace dingofs {
namespace client {
namespace vfs {
namespace meta {

using dingofs::mds::ChunkDescriptor;
using dingofs::mds::ChunkEntry;

class Chunk;
using ChunkSPtr = std::shared_ptr<Chunk>;

class ChunkSet;
using ChunkSetSPtr = std::shared_ptr<ChunkSet>;

class Chunk {
 public:
  Chunk(Ino ino, uint32_t index)
      : ino_(ino), index_(index), last_active_s_(utils::Timestamp()) {}
  Chunk(Ino ino, const ChunkEntry& chunk, const char* reason)
      : ino_(ino),
        index_(chunk.index()),
        is_completed_(true),
        last_active_s_(utils::Timestamp()) {
    Put(chunk, reason);
  }

  ~Chunk() = default;

  static ChunkSPtr New(Ino ino, uint32_t index) {
    return std::make_shared<Chunk>(ino, index);
  }

  static ChunkSPtr New(Ino ino, const ChunkEntry& chunk, const char* reason) {
    return std::make_shared<Chunk>(ino, chunk, reason);
  }

  Ino GetIno() const { return ino_; }
  uint32_t GetIndex() const { return index_; }

  bool Put(const ChunkEntry& chunk, const char* reason);
  bool Compact(const std::vector<Slice>& old_slices,
               const std::vector<Slice>& new_slices);
  void AppendSlice(const std::vector<Slice>& slices);

  void SetNotCompleted() {
    utils::WriteLockGuard guard(lock_);
    is_completed_ = false;
  }
  bool IsCompleted() const {
    utils::ReadLockGuard guard(lock_);
    return is_completed_;
  }

  bool HasStage() const {
    utils::ReadLockGuard guard(lock_);
    return !stage_slices_.empty();
  }
  bool HasCommitting() const {
    utils::ReadLockGuard guard(lock_);

    return !commiting_slices_.empty();
  }
  std::vector<Slice> CommitSlice(uint64_t& version);
  void MarkCommited(uint64_t version);

  Status IsNeedCompaction(bool check_interval = true);

  uint64_t GetVersion() {
    utils::ReadLockGuard guard(lock_);
    return commited_version_;
  }

  std::vector<Slice> GetAllSlice(uint64_t& version);
  std::vector<Slice> GetCommitedSlice(uint64_t& version);

  uint64_t GetlastActiveTime() {
    utils::ReadLockGuard guard(lock_);

    return last_active_s_;
  }

  size_t Bytes() {
    utils::ReadLockGuard guard(lock_);
    return sizeof(Chunk) + ((stage_slices_.size() + commiting_slices_.size() +
                             commited_slices_.size()) *
                            sizeof(Slice));
  }

  // output json format string
  bool Dump(Json::Value& value, bool is_summary = false);
  bool Load(const Json::Value& value);

 private:
  mutable utils::RWLock lock_;

  const Ino ino_;
  const uint32_t index_{0};

  // use put ChunkEntry's is completed
  bool is_completed_{false};

  std::vector<Slice> stage_slices_;
  std::vector<Slice> commiting_slices_;
  std::vector<Slice> commited_slices_;

  uint64_t commited_version_{0};
  uint64_t last_compaction_time_ms_{0};

  uint64_t last_active_s_{0};
};

class CommitTask;
using CommitTaskSPtr = std::shared_ptr<CommitTask>;

// for commit new slice
class CommitTask {
 public:
  struct DeltaSlice {
    uint32_t chunk_index{0};
    uint64_t version{0};
    std::vector<Slice> slices;
  };

  CommitTask(uint64_t task_id, uint64_t epoch,
             std::vector<DeltaSlice>&& delta_slices, uint32_t chunk_size)
      : task_id_(task_id),
        epoch_(epoch),
        delta_slices_(std::move(delta_slices)),
        chunk_size_(chunk_size),
        cond(1) {}

  uint64_t TaskID() const { return task_id_; }
  uint64_t Epoch() const { return epoch_; }
  const std::vector<DeltaSlice>& DeltaSlices() const { return delta_slices_; }

  std::vector<uint32_t> GetChunkIndexs() const {
    utils::ReadLockGuard lk(lock_);

    std::vector<uint32_t> indexs;
    indexs.reserve(delta_slices_.size());
    for (const auto& delta_slice : delta_slices_) {
      indexs.push_back(delta_slice.chunk_index);
    }
    return indexs;
  }

  uint64_t GetLength() const {
    utils::ReadLockGuard lk(lock_);

    uint64_t length = 0;
    for (const auto& delta_slice : delta_slices_) {
      uint64_t chunk_pos =
          static_cast<uint64_t>(delta_slice.chunk_index) * chunk_size_;
      for (const auto& slice : delta_slice.slices) {
        length = std::max(length, chunk_pos + slice.End());
      }
    }
    return length;
  }

  std::string Describe() const {
    std::string str;
    str.reserve(1024);
    for (uint32_t i = 0; i < delta_slices_.size(); ++i) {
      const auto& delta_slice = delta_slices_[i];
      str +=
          fmt::format("{}:{}:{}", delta_slice.chunk_index, delta_slice.version,
                      Helper::ToString(delta_slice.slices));
      if (i + 1 != delta_slices_.size()) str += ";";
    }
    return fmt::format("task_id({}) retry({}) slices({})", task_id_, Retries(),
                       str);
  }

  void SetDone(const Status& s) {
    utils::WriteLockGuard lk(lock_);

    state_ = State::DONE;
    status_ = s;

    Signal();
  }

  bool IsDone() {
    utils::ReadLockGuard lk(lock_);

    return state_ == State::DONE;
  }

  Status GetStatus() {
    utils::ReadLockGuard lk(lock_);
    return status_;
  }

  bool MaybeRun(bool retry_failed = true) {
    utils::WriteLockGuard lk(lock_);

    if (state_ == State::INIT) {
      state_ = State::RUNNING;
      return true;

    } else if (state_ == State::RUNNING) {
      return false;

    } else {
      if (status_.ok() || !retry_failed) return false;

      retries_.fetch_add(1, std::memory_order_relaxed);
      state_ = State::RUNNING;
      status_ = Status::OK();
      cond.Reset(1);

      return true;
    }
  }

  uint32_t Retries() const { return retries_.load(std::memory_order_relaxed); }

  void Wait() {
    waiter_count_.fetch_add(1, std::memory_order_relaxed);
    cond.Wait();
    waiter_count_.fetch_sub(1, std::memory_order_relaxed);
  }

  // for unit test only, return waiter count
  uint32_t WaiterCount() const {
    return waiter_count_.load(std::memory_order_relaxed);
  }

  void Signal() { cond.DecreaseBroadcast(); }

  // output json format string
  bool Dump(Json::Value& value);

  enum class State : uint8_t {
    INIT = 0,
    RUNNING = 1,
    DONE = 2,
  };

 private:
  mutable utils::RWLock lock_;

  const uint64_t task_id_;
  const uint64_t epoch_;
  const std::vector<DeltaSlice> delta_slices_;

  const uint32_t chunk_size_{0};

  State state_{State::INIT};
  Status status_;

  std::atomic<uint32_t> retries_{0};
  // for unit test only, record how many waiters are waiting for this task
  std::atomic<uint32_t> waiter_count_{0};

  mds::BthreadCond cond;
};

// chunk set per file
class ChunkSet {
 public:
  ChunkSet(Ino ino, uint32_t chunk_size);
  ~ChunkSet();

  static ChunkSetSPtr New(Ino ino, uint32_t chunk_size) {
    return std::make_shared<ChunkSet>(ino, chunk_size);
  }

  Ino GetIno() const { return ino_; }
  uint64_t Epoch() const;

  // Serializes a metadata flush against new writes for this inode, so the set
  // being drained cannot grow indefinitely under a sustained concurrent
  // writer. Write operations take this mutex before updating the set.
  using FlushGuard = std::unique_lock<bthread_mutex_t>;
  FlushGuard AcquireFlushGuard() { return FlushGuard(write_flush_mutex_); }

  uint64_t GetLastWriteSliceLength() const;
  void SetLastWriteLength(uint64_t offset, uint64_t size);

  // flush checkpoint (ADR-0003): file length at open, advanced whenever a
  // longer length is known durable; rollback target on flush failure.
  // InitFlushCheckpoint only takes effect while there are no writes to roll
  // back, so a later open (e.g. a reader) cannot move the writer's target.
  void InitFlushCheckpoint(uint64_t length);
  void SetFlushCheckpoint(uint64_t length);
  uint64_t GetFlushCheckpoint() const;

  uint64_t GetLastWriteLength() const;
  uint64_t GetLastWriteTimeNs() const;

  // chunk operations
  void Append(uint32_t index, const std::vector<Slice>& slices);
  void Put(const ChunkEntry& chunk, const char* reason);
  void Put(const std::vector<ChunkEntry>& chunks, const char* reason);

  void InvalidateReadCache();

  size_t GetChunkSize() const;

  bool Exist(uint32_t index);
  ChunkSPtr Get(uint32_t index);
  std::vector<ChunkSPtr> GetAll();

  uint64_t GetVersion(uint32_t index);
  std::vector<std::pair<uint32_t, uint64_t>> GetAllVersion();

  bool HasStage();
  bool HasCommitting();
  bool HasCommitTask();

  uint32_t TryCommitSlice(bool is_force);

  Status FinishCommitTask(CommitTaskSPtr& task,
                          const std::vector<ChunkEntry>& chunks);
  std::vector<CommitTaskSPtr> ListCommitTask();

  size_t GetCommitTaskSize() const;
  bool HasUncommitedSlice();

  void Reset();

  size_t Size() const { return GetChunkSize(); }
  size_t Bytes() const;

  // output json format string
  bool Dump(Json::Value& valuem, bool is_summary = false);
  bool Load(const Json::Value& value);

 private:
  bool HasSpecificChunkCommitTaskUnlock(uint32_t chunk_index) {
    return committing_chunk_index_set_.find(chunk_index) !=
           committing_chunk_index_set_.end();
  }

  CommitTaskSPtr CreateCommitTaskUnlock(
      std::vector<CommitTask::DeltaSlice>&& delta_slices);

  const Ino ino_;
  const uint32_t chunk_size_;

  mutable bthread_mutex_t write_flush_mutex_;
  mutable utils::RWLock lock_;

  // truncate/setattr(length) operation epoch
  uint64_t epoch_{0};

  // record write file length by writeslice operation
  uint64_t last_write_slice_length_{0};

  // record write file length by write operation
  uint64_t last_write_length_{0};
  uint64_t last_write_time_ns_{0};
  // ADR-0003 flush checkpoint, protected by lock_. Unknown never rolls back:
  // guessing low would drop durable data.
  static constexpr uint64_t kUnknownCheckpoint = UINT64_MAX;
  uint64_t flush_checkpoint_length_{kUnknownCheckpoint};

  // chunk index -> chunk
  absl::flat_hash_map<uint32_t, ChunkSPtr> chunk_map_;

  // task id -> commit task
  absl::flat_hash_map<uint64_t, CommitTaskSPtr> commit_task_map_;
  // committing chunk index set, to avoid commit same chunk concurrently
  absl::flat_hash_set<uint32_t> committing_chunk_index_set_;

  std::atomic<uint64_t> last_commit_ms_{0};
};

class ReadChunkCache {
 public:
  ReadChunkCache() = default;
  ~ReadChunkCache() = default;

  void Put(Ino ino, const ChunkEntry& chunk);
  void Delete(Ino ino, uint32_t chunk_index);
  void DeleteByIno(Ino ino);

  bool Get(Ino ino, uint32_t chunk_index, ChunkEntry& chunk);

  void CleanExpired(uint64_t expire_s);

  size_t Size();
  size_t Bytes();

  void Summary(Json::Value& value);

 private:
  struct Key {
    Ino ino{0};
    uint32_t chunk_index{0};
  };

  struct KeyHash {
    size_t operator()(const Key& key) const {
      return absl::HashOf(key.ino, key.chunk_index);
    }
  };

  struct KeyEqual {
    bool operator()(const Key& lhs, const Key& rhs) const {
      return lhs.ino == rhs.ino && lhs.chunk_index == rhs.chunk_index;
    }
  };

  struct Value {
    ChunkEntry chunk;
    uint64_t last_fresh_s{0};

    Value(const ChunkEntry& c) : chunk(c), last_fresh_s(utils::Timestamp()) {}
  };

  using Map = absl::flat_hash_map<Key, Value, KeyHash, KeyEqual>;

  constexpr static size_t kShardNum = 64;
  utils::Shards<Map, kShardNum> shard_map_;

  // metric
  bvar::Adder<uint64_t> total_count_{"meta_read_chunk_cache_total_count"};
  bvar::Adder<uint64_t> clean_count_{"meta_read_chunk_cache_clean_count"};
};

}  // namespace meta
}  // namespace vfs
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_SRC_CLIENT_VFS_META_MDS_CHUNK_H_
