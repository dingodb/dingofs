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

#ifndef DINGOFS_BLOCKCACHE_BLOCK_UPLOADER_H_
#define DINGOFS_BLOCKCACHE_BLOCK_UPLOADER_H_

#include <deque>
#include <memory>

#include "blockcache/core/reactor/gate.h"
#include "blockcache/object/object.h"
#include "blockcache/store/cache_store.h"

namespace dingofs {
namespace blockcache {

class Uploader final {
 public:
  Uploader(CacheStore* store, ObjectStorage* storage);
  Uploader(const Uploader&) = delete;
  Uploader& operator=(const Uploader&) = delete;

  Future<> Start();
  Future<> Shutdown();

  void Enqueue(BlockHandle handle);

  void WakeRetry();

 private:
  static constexpr uint32_t kIdleSleepMs = 100;

  static constexpr uint64_t kMinRetryDelayMs = 100;
  static constexpr uint32_t kErrorLogRetryThreshold = 5;

  struct PendingBlock {
    BlockHandle handle;
    bool uploaded = false;
    uint32_t retry_count = 0;
  };
  struct RetryEntry {
    PendingBlock item;
    uint64_t ready_at_ns = 0;
    uint64_t op_epoch = 0;
    bool wake_on_disk_recover = false;
  };
  struct UploadingBlock {
    PendingBlock item;
    Gate::Holder holder;
  };

  Future<> Worker();
  Future<> UploadOne(UploadingBlock block);
  void DrainRetryQueueIfDue();
  void ScheduleRetry(PendingBlock item, uint64_t op_epoch,
                     bool wake_on_disk_recover);

  bool running_ = false;
  CacheStore* store_;
  ObjectStorage* storage_;
  unsigned inflight_;
  const unsigned max_inflight_;
  std::deque<PendingBlock> queue_;
  std::deque<RetryEntry> retry_queue_;
  uint64_t wake_epoch_ = 0;
  uint64_t last_drained_epoch_ = 0;
  uint64_t next_time_drain_ns_ = 0;
  uint64_t min_ready_at_ns_ = UINT64_MAX;
  Gate gate_;
};

using UploaderUPtr = std::unique_ptr<Uploader>;

}  // namespace blockcache
}  // namespace dingofs

#endif  // DINGOFS_BLOCKCACHE_BLOCK_UPLOADER_H_
