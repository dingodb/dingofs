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

#include "client/vfs/metasystem/mds/chunk.h"

#include <atomic>
#include <cstdint>
#include <vector>

#include "boost/range/algorithm/remove_if.hpp"
#include "client/vfs/metasystem/mds/helper.h"
#include "common/logging.h"
#include "common/options/client.h"
#include "fmt/format.h"
#include "glog/logging.h"
#include "json/value.h"
#include "utils/time.h"

namespace dingofs {
namespace client {
namespace vfs {
namespace meta {

static const uint32_t kChunkCommitIntervalMs = 1000;  // milliseconds

static std::atomic<uint64_t> task_id_generator{10000};

DEFINE_uint32(vfs_meta_chunk_fresh_time_s, 10,
              "chunk cache fresh time seconds");

bool Chunk::Put(const ChunkEntry& chunk, const char* reason) {
  CHECK(chunk.index() == index_)
      << fmt::format("[meta.chunk.{}.{}] mismatch chunk index({}|{}).", ino_,
                     index_, index_, chunk.index());

  utils::WriteLockGuard guard(lock_);

  last_active_s_ = utils::Timestamp();

  LOG_DEBUG << fmt::format(
      "[meta.chunk.{}.{}.{}] put chunk, version({}|{}), slice_num({}|{}|{}|{}) "
      "reason({}).",
      ino_, index_, (void*)this, commited_version_, chunk.version(),
      chunk.slices_size(), stage_slices_.size(), commiting_slices_.size(),
      commited_slices_.size(), reason);

  if (chunk.version() < commited_version_) return false;
  if (chunk.version() == commited_version_ && is_completed_) return false;

  commited_slices_.clear();
  for (const auto& slice : chunk.slices()) {
    commited_slices_.push_back(Helper::ToSlice(slice));
  }

  // delete repetition delta slices
  if (!commiting_slices_.empty()) {
    auto new_end = boost::range::remove_if(
        commiting_slices_, [this](const Slice& commiting_slice) {
          for (auto& slice : commited_slices_) {
            if (commiting_slice.id == slice.id) {
              return true;
            }
          }
          return false;
        });
    commiting_slices_.erase(new_end, commiting_slices_.end());
  }

  commited_version_ = chunk.version();
  is_completed_ = true;

  return true;
}

bool Chunk::Compact(const std::vector<Slice>& old_slices,
                    const std::vector<Slice>& new_slices) {
  CHECK(!old_slices.empty()) << "old_slices is empty";
  CHECK(!new_slices.empty()) << "new_slices is empty";

  utils::WriteLockGuard guard(lock_);

  if (old_slices.size() > commited_slices_.size()) return false;

  for (size_t i = 0; i < old_slices.size(); ++i) {
    if (old_slices[i].id != commited_slices_[i].id) return false;
  }

  uint32_t pos = 0;
  for (const auto& new_slice : new_slices) {
    commited_slices_[pos++] = new_slice;
  }
  for (uint32_t i = old_slices.size(); i < commited_slices_.size(); ++i) {
    commited_slices_[pos++] = commited_slices_[i];
  }
  commited_slices_.resize(pos);

  return true;
}

void Chunk::AppendSlice(const std::vector<Slice>& slices) {
  utils::WriteLockGuard guard(lock_);

  stage_slices_.insert(stage_slices_.end(), slices.begin(), slices.end());
}

Status Chunk::IsNeedCompaction(bool check_interval) {
  utils::ReadLockGuard guard(lock_);

  if (!FLAGS_vfs_meta_compact_chunk_enable) {
    return Status::NotFit("compact not enabled");
  }

  if (check_interval) {
    uint64_t now_ms = utils::TimestampMs();
    if (now_ms <
        (last_compaction_time_ms_ + FLAGS_vfs_meta_compact_chunk_interval_ms)) {
      return Status::NotFit("compact interval not reached");
    }

    last_compaction_time_ms_ = now_ms;
  }

  int64_t slice_count = commited_slices_.size();

  if (slice_count % 100 == 99 ||
      slice_count > FLAGS_vfs_meta_compact_chunk_threshold_num) {
    return Status::OK();
  }

  return Status::NotFit(
      fmt::format("compact condition not reached, {}/{}.", slice_count,
                  FLAGS_vfs_meta_compact_chunk_threshold_num));
}

std::vector<Slice> Chunk::CommitSlice(uint64_t& version) {
  utils::WriteLockGuard guard(lock_);

  if (!commiting_slices_.empty()) return {};

  const uint32_t max_num = FLAGS_vfs_meta_commit_slice_max_num;
  if (stage_slices_.size() < max_num) {
    commiting_slices_.swap(stage_slices_);
  } else {
    commiting_slices_.insert(commiting_slices_.end(), stage_slices_.begin(),
                             stage_slices_.begin() + max_num);
    stage_slices_.erase(stage_slices_.begin(), stage_slices_.begin() + max_num);
  }

  version = commited_version_;

  return commiting_slices_;
}

void Chunk::MarkCommited(uint64_t version) {
  utils::WriteLockGuard guard(lock_);

  LOG_DEBUG << fmt::format(
      "[meta.chunk.{}.{}.{}] mark commited, version({}|{}), "
      "slice_num({}|{}|{}).",
      ino_, index_, (void*)this, commited_version_, version,
      stage_slices_.size(), commiting_slices_.size(), commited_slices_.size());

  last_active_s_ = utils::Timestamp();

  if (version <= commited_version_) {
    commiting_slices_.clear();
    return;
  }

  if (version != commited_version_ + 1) {
    is_completed_ = false;
  }
  commited_version_ = version;

  commited_slices_.insert(commited_slices_.end(), commiting_slices_.begin(),
                          commiting_slices_.end());
  commiting_slices_.clear();
}

std::vector<Slice> Chunk::GetAllSlice(uint64_t& version) {
  utils::ReadLockGuard lk(lock_);

  last_active_s_ = utils::Timestamp();

  std::vector<Slice> slices;
  slices.reserve(commited_slices_.size() + commiting_slices_.size() +
                 stage_slices_.size());

  slices.insert(slices.end(), commited_slices_.begin(), commited_slices_.end());
  slices.insert(slices.end(), commiting_slices_.begin(),
                commiting_slices_.end());
  slices.insert(slices.end(), stage_slices_.begin(), stage_slices_.end());

  // todo: remove duplicate slices

  version = commited_version_;

  return slices;
}

std::vector<Slice> Chunk::GetCommitedSlice(uint64_t& version) {
  utils::ReadLockGuard lk(lock_);

  version = commited_version_;
  return commited_slices_;
}

// output json format string
bool Chunk::Dump(Json::Value& value, bool is_summary) {
  value["index"] = index_;

  if (is_summary) {
    value["stage_slices_count"] = stage_slices_.size();
    value["commiting_slices_count"] = commiting_slices_.size();
    value["commited_slices_count"] = commited_slices_.size();

  } else {
    Json::Value stage_slices_items = Json::arrayValue;
    for (const auto& slice : stage_slices_) {
      stage_slices_items.append(Helper::DumpSlice(slice));
    }

    value["stage_slices"] = stage_slices_items;

    Json::Value commiting_slices_items = Json::arrayValue;
    for (const auto& slice : commiting_slices_) {
      stage_slices_items.append(Helper::DumpSlice(slice));
    }

    value["commiting_slices"] = commiting_slices_items;

    Json::Value commited_slices_items = Json::arrayValue;
    for (const auto& slice : commited_slices_) {
      commited_slices_items.append(Helper::DumpSlice(slice));
    }

    value["commited_slices"] = commited_slices_items;
  }

  value["is_completed"] = is_completed_;
  value["commited_version"] = commited_version_;
  value["last_compaction_time_ms"] = last_compaction_time_ms_;

  return true;
}

bool Chunk::Load(const Json::Value& value) {
  if (value.isNull()) return true;

  if (!value.isObject()) {
    LOG(ERROR) << fmt::format("[meta.chunk.{}.{}] chunk is not object.", ino_,
                              index_);
    return false;
  }

  // load stage_slices
  const auto& stage_slices_value = value["stage_slices"];
  if (!stage_slices_value.isArray()) {
    LOG(ERROR) << fmt::format("[meta.chunk.{}.{}] stage_slices is not array.",
                              ino_, index_);
    return false;
  }

  for (const auto& slice_item : stage_slices_value) {
    stage_slices_.push_back(Helper::LoadSlice(slice_item));
  }

  // load commiting_slices
  const auto& commiting_slices_value = value["commiting_slices"];
  if (!commiting_slices_value.isArray()) {
    LOG(ERROR) << fmt::format(
        "[meta.chunk.{}.{}] commiting_slices is not array.", ino_, index_);
    return false;
  }

  for (const auto& slice_item : commiting_slices_value) {
    commiting_slices_.push_back(Helper::LoadSlice(slice_item));
  }

  // load commited_slices
  const auto& commited_slices_value = value["commited_slices"];
  if (!commited_slices_value.isArray()) {
    LOG(ERROR) << fmt::format(
        "[meta.chunk.{}.{}] commited_slices is not array.", ino_, index_);
    return false;
  }

  for (const auto& slice_item : commited_slices_value) {
    commited_slices_.push_back(Helper::LoadSlice(slice_item));
  }

  is_completed_ = value["is_completed"].asBool();
  commited_version_ = value["commited_version"].asUInt64();
  last_compaction_time_ms_ = value["last_compaction_time_ms"].asUInt64();

  return true;
}

// output json format string
bool CommitTask::Dump(Json::Value& value) {
  value["task_id"] = task_id_;

  Json::Value delta_slices_items = Json::arrayValue;
  for (const auto& delta_slice : delta_slices_) {
    Json::Value delta_slice_item = Json::objectValue;
    delta_slice_item["chunk_index"] = delta_slice.chunk_index;

    Json::Value slices_items = Json::arrayValue;
    for (const auto& slice : delta_slice.slices) {
      slices_items.append(Helper::DumpSlice(slice));
    }
    delta_slice_item["slices"] = slices_items;

    delta_slices_items.append(delta_slice_item);
  }
  value["delta_slices"] = delta_slices_items;

  value["state"] = static_cast<uint32_t>(state_);
  value["status"] = status_.ok() ? "OK" : status_.ToString();
  value["retries"] = retries_.load();

  return true;
}

ChunkSet::ChunkSet(Ino ino, uint32_t chunk_size)
    : ino_(ino), chunk_size_(chunk_size) {
  CHECK(bthread_mutex_init(&write_flush_mutex_, nullptr) == 0)
      << "init write_flush_mutex_ fail.";
}

ChunkSet::~ChunkSet() {
  CHECK(bthread_mutex_destroy(&write_flush_mutex_) == 0)
      << "destroy write_flush_mutex_ fail.";
}

uint64_t ChunkSet::Epoch() const {
  utils::ReadLockGuard guard(lock_);
  return epoch_;
}

uint64_t ChunkSet::GetLastWriteSliceLength() const {
  utils::ReadLockGuard guard(lock_);
  return last_write_slice_length_;
}

void ChunkSet::SetLastWriteLength(uint64_t offset, uint64_t size) {
  std::lock_guard<bthread_mutex_t> flush_guard(write_flush_mutex_);
  utils::WriteLockGuard lk(lock_);

  last_write_length_ = std::max(last_write_length_, offset + size);
  last_write_time_ns_ = utils::TimestampNs();
}

void ChunkSet::InitFlushCheckpoint(uint64_t length) {
  utils::WriteLockGuard lk(lock_);
  if (last_write_length_ == 0) flush_checkpoint_length_ = length;
}
void ChunkSet::SetFlushCheckpoint(uint64_t length) {
  utils::WriteLockGuard lk(lock_);
  flush_checkpoint_length_ = length;
}
uint64_t ChunkSet::GetFlushCheckpoint() const {
  utils::ReadLockGuard guard(lock_);
  return flush_checkpoint_length_;
}
uint64_t ChunkSet::GetLastWriteLength() const {
  utils::ReadLockGuard guard(lock_);
  return last_write_length_;
}

uint64_t ChunkSet::GetLastWriteTimeNs() const {
  utils::ReadLockGuard guard(lock_);
  return last_write_time_ns_;
}

void ChunkSet::Append(uint32_t index, const std::vector<Slice>& slices) {
  std::lock_guard<bthread_mutex_t> flush_guard(write_flush_mutex_);
  utils::WriteLockGuard guard(lock_);

  auto it = chunk_map_.find(index);
  if (it != chunk_map_.end()) {
    auto& chunk = it->second;
    chunk->AppendSlice(slices);

  } else {
    auto chunk = Chunk::New(ino_, index);
    chunk->AppendSlice(slices);
    chunk_map_.emplace(index, chunk);
  }

  // calculate file length with write memo
  uint64_t chunk_offset = index * chunk_size_;
  for (const auto& slice : slices) {
    last_write_slice_length_ =
        std::max(last_write_slice_length_, chunk_offset + slice.End());
  }
}

void ChunkSet::Put(const ChunkEntry& chunk, const char* reason) {
  utils::WriteLockGuard guard(lock_);

  auto it = chunk_map_.find(chunk.index());
  if (it != chunk_map_.end()) {
    it->second->Put(chunk, reason);

  } else {
    chunk_map_.emplace(chunk.index(), Chunk::New(ino_, chunk, reason));
  }
}

void ChunkSet::Put(const std::vector<ChunkEntry>& chunks, const char* reason) {
  utils::WriteLockGuard guard(lock_);

  for (const auto& chunk : chunks) {
    auto it = chunk_map_.find(chunk.index());
    if (it != chunk_map_.end()) {
      it->second->Put(chunk, reason);
    } else {
      chunk_map_.emplace(chunk.index(), Chunk::New(ino_, chunk, reason));
    }
  }
}

void ChunkSet::InvalidateReadCache(bool skip_if_uncommitted) {
  utils::ReadLockGuard guard(lock_);

  size_t invalidated_count = 0;
  for (const auto& [index, chunk] : chunk_map_) {
    if (skip_if_uncommitted && (HasSpecificChunkCommitTaskUnlock(index) ||
                                chunk->HasStage() || chunk->HasCommitting()))
      continue;
    chunk->SetNotCompleted();
    ++invalidated_count;
  }
  LOG_DEBUG << fmt::format(
      "[meta.chunkset.{}] invalidate read cache, chunk_num({}/{}).", ino_,
      invalidated_count, chunk_map_.size());
}

size_t ChunkSet::GetChunkSize() const {
  utils::ReadLockGuard guard(lock_);
  return chunk_map_.size();
}

bool ChunkSet::Exist(uint32_t index) {
  utils::ReadLockGuard guard(lock_);
  return chunk_map_.find(index) != chunk_map_.end();
}

ChunkSPtr ChunkSet::Get(uint32_t index) {
  utils::ReadLockGuard guard(lock_);

  auto it = chunk_map_.find(index);
  return (it != chunk_map_.end()) ? it->second : nullptr;
}

uint64_t ChunkSet::GetVersion(uint32_t index) {
  utils::ReadLockGuard guard(lock_);

  auto it = chunk_map_.find(index);
  if (it != chunk_map_.end()) {
    return it->second->GetVersion();
  }

  return 0;
}

std::vector<std::pair<uint32_t, uint64_t>> ChunkSet::GetAllVersion() {
  utils::ReadLockGuard guard(lock_);

  std::vector<std::pair<uint32_t, uint64_t>> versions;

  for (auto& [index, chunk] : chunk_map_) {
    versions.emplace_back(index, chunk->GetVersion());
  }

  return versions;
}

std::vector<ChunkSPtr> ChunkSet::GetAll() {
  utils::ReadLockGuard guard(lock_);

  std::vector<ChunkSPtr> chunks;
  chunks.reserve(chunk_map_.size());
  for (const auto& [index, chunk] : chunk_map_) {
    chunks.push_back(chunk);
  }

  return chunks;
}

bool ChunkSet::HasStage() {
  utils::ReadLockGuard guard(lock_);

  for (const auto& [index, chunk] : chunk_map_) {
    if (chunk->HasStage()) return true;
  }

  return false;
}

bool ChunkSet::HasCommitting() {
  utils::ReadLockGuard guard(lock_);

  for (const auto& [index, chunk] : chunk_map_) {
    if (chunk->HasCommitting()) return true;
  }

  return false;
}

bool ChunkSet::HasCommitTask() {
  utils::ReadLockGuard guard(lock_);
  return !commit_task_map_.empty();
}

uint32_t ChunkSet::TryCommitSlice(bool is_force) {
  uint64_t now_ms = utils::TimestampMs();
  if (!is_force && now_ms < (last_commit_ms_.load(std::memory_order_relaxed) +
                             kChunkCommitIntervalMs)) {
    return 0;
  }

  last_commit_ms_.store(now_ms, std::memory_order_relaxed);

  utils::WriteLockGuard guard(lock_);

  uint32_t count = 0, total_count = 0;
  std::vector<CommitTask::DeltaSlice> delta_slices;
  delta_slices.reserve(1024);
  for (auto& [chunk_index, chunk] : chunk_map_) {
    if (HasSpecificChunkCommitTaskUnlock(chunk_index)) continue;

    uint64_t curr_version = 0;
    auto slices = chunk->CommitSlice(curr_version);
    if (slices.empty()) continue;

    CommitTask::DeltaSlice delta_slice;
    delta_slice.chunk_index = chunk_index;
    delta_slice.version = curr_version;
    delta_slice.slices = std::move(slices);
    count += delta_slice.slices.size();
    total_count += delta_slice.slices.size();

    delta_slices.push_back(std::move(delta_slice));

    if (count > FLAGS_vfs_meta_commit_slice_max_num) {
      CreateCommitTaskUnlock(std::move(delta_slices));
      delta_slices.clear();
      count = 0;
    }
  }

  if (!delta_slices.empty()) {
    CreateCommitTaskUnlock(std::move(delta_slices));
  }

  return total_count;
}

CommitTaskSPtr ChunkSet::CreateCommitTaskUnlock(
    std::vector<CommitTask::DeltaSlice>&& delta_slices) {
  auto task =
      std::make_shared<CommitTask>(task_id_generator.fetch_add(1), epoch_,
                                   std::move(delta_slices), chunk_size_);

  commit_task_map_.insert({task->TaskID(), task});

  for (auto& chunk_index : task->GetChunkIndexs()) {
    committing_chunk_index_set_.insert(chunk_index);
  }

  return task;
}

Status ChunkSet::FinishCommitTask(CommitTaskSPtr& commit_task,
                                  const std::vector<ChunkEntry>& chunks) {
  const uint64_t task_id = commit_task->TaskID();
  const uint64_t task_epoch = commit_task->Epoch();
  CHECK(!chunks.empty()) << "chunks is empty.";

  utils::WriteLockGuard guard(lock_);

  if (task_epoch != epoch_) {
    LOG(WARNING) << fmt::format(
        "[meta.chunkset.{}] discard commit task({}), epoch({}->{}).", ino_,
        task_id, task_epoch, epoch_);
    return Status::NotFit("epoch mismatch");
  }

  auto task_it = commit_task_map_.find(task_id);
  CHECK(task_it != commit_task_map_.end()) << fmt::format(
      "[meta.chunkset.{}] finish commit task fail, task({}) not found.", ino_,
      task_id);

  auto& task = task_it->second;

  // delete finished task
  for (auto& chunk_index : task->GetChunkIndexs()) {
    committing_chunk_index_set_.erase(chunk_index);
  }
  commit_task_map_.erase(task_it);

  // mark chunks commited
  for (const auto& chunk : chunks) {
    auto it = chunk_map_.find(chunk.index());
    if (it != chunk_map_.end()) {
      if (!chunk.just_descriptor()) {
        // chunk is complete
        it->second->Put(chunk, "writeslice");
      }
      it->second->MarkCommited(chunk.version());
    }
  }

  return Status::OK();
}

std::vector<CommitTaskSPtr> ChunkSet::ListCommitTask() {
  utils::ReadLockGuard guard(lock_);

  std::vector<CommitTaskSPtr> tasks;
  tasks.reserve(commit_task_map_.size());

  for (const auto& [_, task] : commit_task_map_) {
    tasks.push_back(task);
  }

  return tasks;
}

size_t ChunkSet::GetCommitTaskSize() const {
  utils::ReadLockGuard guard(lock_);
  return commit_task_map_.size();
}

bool ChunkSet::HasUncommitedSlice() {
  utils::ReadLockGuard guard(lock_);

  if (!commit_task_map_.empty()) return true;

  for (const auto& [_, chunk] : chunk_map_) {
    if (chunk->HasStage() || chunk->HasCommitting()) return true;
  }

  return false;
}

void ChunkSet::Reset() {
  std::lock_guard<bthread_mutex_t> flush_guard(write_flush_mutex_);
  utils::WriteLockGuard guard(lock_);

  chunk_map_.clear();
  commit_task_map_.clear();
  committing_chunk_index_set_.clear();

  last_write_length_ = 0;
  last_write_time_ns_ = 0;
  last_write_slice_length_ = 0;

  ++epoch_;
}

size_t ChunkSet::Bytes() const {
  utils::ReadLockGuard guard(lock_);

  size_t bytes = 0;
  for (const auto& [_, chunk] : chunk_map_) {
    bytes += chunk->Bytes();
  }

  return bytes;
}

// output json format string
bool ChunkSet::Dump(Json::Value& value, bool is_summary) {
  value["ino"] = ino_;
  value["epoch"] = epoch_;
  value["last_write_length"] = last_write_length_;
  value["last_write_time_ns"] = last_write_time_ns_;
  value["flush_checkpoint_length"] = flush_checkpoint_length_;

  if (is_summary) {
    value["chunk_count"] = chunk_map_.size();
    value["commit_task_count"] = commit_task_map_.size();

  } else {
    // dump chunk_map
    Json::Value chunk_items = Json::arrayValue;
    for (const auto& [index, chunk] : chunk_map_) {
      Json::Value chunk_value = Json::objectValue;
      chunk_value["index"] = index;
      chunk->Dump(chunk_value);
      chunk_items.append(chunk_value);
    }
    value["chunks"] = chunk_items;

    // dump commit_task_list
    Json::Value commit_task_list_items = Json::arrayValue;
    for (const auto& [_, task] : commit_task_map_) {
      Json::Value task_value = Json::objectValue;
      task->Dump(task_value);
      commit_task_list_items.append(task_value);
    }
    value["commit_tasks"] = commit_task_list_items;
  }

  value["id_generator"] = task_id_generator.load();
  value["last_commit_ms"] = last_commit_ms_.load();

  return true;
}

bool ChunkSet::Load(const Json::Value& value) {
  if (value.isNull()) return true;
  if (!value.isObject()) {
    LOG(ERROR) << "[meta.chunkset] chunkset is not object.";
    return false;
  }

  epoch_ = value["epoch"].isNull() ? 0 : value["epoch"].asUInt64();

  // load last_write_length and last_time_ns
  last_write_length_ = value["last_write_length"].asUInt64();
  last_write_time_ns_ = value["last_write_time_ns"].asUInt64();
  // absent in dumps from older clients
  if (!value["flush_checkpoint_length"].isNull()) {
    flush_checkpoint_length_ = value["flush_checkpoint_length"].asUInt64();
  }

  // load chunk_map
  const auto& chunk_map_value = value["chunks"];
  if (!chunk_map_value.isArray()) {
    LOG(ERROR) << "[meta.chunkset] chunk_map is not array.";
    return false;
  }

  for (const auto& chunk_item : chunk_map_value) {
    uint32_t index = chunk_item["index"].asUInt();
    auto chunk = Chunk::New(ino_, index);
    if (!chunk->Load(chunk_item)) {
      LOG(ERROR) << "[meta.chunkset] load chunk fail.";
      return false;
    }
    chunk_map_.emplace(index, chunk);
  }

  task_id_generator.store(
      std::max(task_id_generator.load(), value["id_generator"].asUInt64()));

  last_commit_ms_.store(value["last_commit_time_ms"].asUInt64());

  return true;
}

void ReadChunkCache::Put(Ino ino, const ChunkEntry& chunk) {
  Key key{ino, chunk.index()};

  shard_map_.withWLock(
      [&](Map& map) {
        auto [it, inserted] = map.try_emplace(key, Value(chunk));
        if (inserted) {
          entry_count_.fetch_add(1, std::memory_order_release);
        } else {
          it->second.chunk = chunk;
          it->second.last_fresh_s = utils::Timestamp();
        }
      },
      ino);

  total_count_ << 1;
}

void ReadChunkCache::Delete(Ino ino, uint32_t chunk_index) {
  Key key{ino, chunk_index};

  shard_map_.withWLock(
      [&](Map& map) {
        if (map.erase(key))
          entry_count_.fetch_sub(1, std::memory_order_acq_rel);
      },
      ino);
}

void ReadChunkCache::DeleteByIno(Ino ino) {
  if (entry_count_.load(std::memory_order_acquire) == 0) return;
  shard_map_.withWLock(
      [&](Map& map) {
        size_t erased = 0;
        auto it = map.lower_bound(Key{ino, 0});
        while (it != map.end() && it->first.ino == ino) {
          it = map.erase(it);
          ++erased;
        }
        if (erased > 0)
          entry_count_.fetch_sub(erased, std::memory_order_acq_rel);
      },
      ino);
}

bool ReadChunkCache::Get(Ino ino, uint32_t chunk_index, ChunkEntry& chunk) {
  uint64_t now_s = utils::Timestamp();
  Key key{ino, chunk_index};

  bool found = false;
  shard_map_.withRLock(
      [&](const Map& map) {
        auto it = map.find(key);
        if (it != map.end() &&
            it->second.last_fresh_s + FLAGS_vfs_meta_chunk_fresh_time_s >
                now_s) {
          chunk = it->second.chunk;
          found = true;
        }
      },
      ino);

  return found;
}

void ReadChunkCache::CleanExpired(uint64_t expire_s) {
  if (Size() < FLAGS_vfs_meta_clean_threshold_count) return;

  shard_map_.iterateWLock([&](Map& map) {
    for (auto it = map.begin(); it != map.end();) {
      if (it->second.last_fresh_s < expire_s) {
        it = map.erase(it);
        entry_count_.fetch_sub(1, std::memory_order_acq_rel);
        clean_count_ << 1;

      } else {
        ++it;
      }
    }
  });
}

size_t ReadChunkCache::Size() {
  return entry_count_.load(std::memory_order_relaxed);
}

size_t ReadChunkCache::Bytes() {
  return Size() * (sizeof(Key) + sizeof(Value));
}

void ReadChunkCache::Summary(Json::Value& value) {
  value["name"] = "readchunkcache";
  value["count"] = Size();
  value["bytes"] = Bytes();
  value["total_count"] = total_count_.get_value();
  value["clean_count"] = clean_count_.get_value();
}

}  // namespace meta
}  // namespace vfs
}  // namespace client
}  // namespace dingofs