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

#include "blockcache/block/uploader.h"

#include <absl/cleanup/cleanup.h>
#include <brpc/reloadable_flags.h>
#include <gflags/gflags.h>
#include <glog/logging.h>

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <utility>

#include "blockcache/core/runtime/smp.h"
#include "blockcache/utils/align.h"
#include "blockcache/utils/time.h"

namespace dingofs {
namespace blockcache {

DEFINE_uint32(upload_stage_max_inflights, 32, "upload stage block concurrency");
DEFINE_uint32(upload_stage_max_tries, 3, "max tries for upload stage block");
DEFINE_validator(upload_stage_max_tries, brpc::PassValidate);
DEFINE_uint32(upload_stage_retry_delay_s, 60, "delay before a failed retry");
DEFINE_validator(upload_stage_retry_delay_s, brpc::PassValidate);

Uploader::Uploader(CacheStore* store, ObjectStorage* storage)
    : store_(store),
      storage_(storage),
      inflight_(0),
      max_inflight_(
          std::max(1U, FLAGS_upload_stage_max_inflights / ShardCount())) {}

Future<> Uploader::Start() {
  LOG(INFO) << "Uploader is starting...";

  running_ = true;
  (void)Worker();

  LOG(INFO) << "Successfully start Uploader{max_inflights=" << max_inflight_
            << "}";
  return MakeReadyFuture<>();
}

Future<> Uploader::Shutdown() {
  running_ = false;
  ++wake_epoch_;
  queue_.clear();
  retry_queue_.clear();
  next_time_drain_ns_ = 0;
  min_ready_at_ns_ = UINT64_MAX;
  return gate_.Close();
}

void Uploader::Enqueue(BlockHandle handle) {
  DCHECK(HasReactor()) << "Enqueue is shard-only (all feeds are)";
  if (!running_) {
    LOG(WARNING) << "Fail to enqueue " << handle << "  for uploader is down";
    return;
  }
  queue_.push_back({handle});
}

void Uploader::WakeRetry() {
  DCHECK(HasReactor());
  ++wake_epoch_;
}

void Uploader::DrainRetryQueueIfDue() {
  if (retry_queue_.empty()) return;
  const uint64_t now_ns = TimestampNs();
  if (wake_epoch_ == last_drained_epoch_ &&
      (now_ns < min_ready_at_ns_ || now_ns < next_time_drain_ns_)) {
    return;
  }

  min_ready_at_ns_ = UINT64_MAX;
  std::erase_if(retry_queue_, [&](const RetryEntry& entry) {
    if (now_ns >= entry.ready_at_ns ||
        (entry.wake_on_disk_recover && wake_epoch_ != entry.op_epoch)) {
      queue_.push_back(entry.item);
      return true;
    }
    min_ready_at_ns_ = std::min(min_ready_at_ns_, entry.ready_at_ns);
    return false;
  });
  last_drained_epoch_ = wake_epoch_;
  next_time_drain_ns_ = now_ns + kIdleSleepMs * kNsPerMs;
}

void Uploader::ScheduleRetry(PendingBlock item, uint64_t op_epoch,
                             bool wake_on_disk_recover) {
  if (!running_) return;
  if (item.retry_count < UINT32_MAX) ++item.retry_count;
  // Recovery may have raced the failed operation before it could park.
  if (wake_on_disk_recover && wake_epoch_ != op_epoch) {
    queue_.push_back(item);
    return;
  }
  const uint64_t delay_ms = std::max(
      uint64_t{FLAGS_upload_stage_retry_delay_s} * 1000, kMinRetryDelayMs);
  const uint64_t ready_at_ns = TimestampNs() + delay_ms * kNsPerMs;
  retry_queue_.push_back({item, ready_at_ns, op_epoch, wake_on_disk_recover});
  min_ready_at_ns_ = std::min(min_ready_at_ns_, ready_at_ns);
}

Future<> Uploader::Worker() {
  Gate::Holder holder(gate_);
  CHECK(holder.ok()) << "Uploader is shutdown";

  while (running_) {
    if (NeedPreempt()) {
      co_await Yield();
      if (!running_) break;
    }
    DrainRetryQueueIfDue();
    if (queue_.empty() || inflight_ >= max_inflight_) {
      co_await Sleep(std::chrono::milliseconds(kIdleSleepMs));
      continue;
    }

    const auto item = queue_.front();
    queue_.pop_front();
    UploadingBlock block{.item = item, .holder = Gate::Holder(gate_)};
    if (!block.holder.ok()) {
      break;
    }

    ++inflight_;
    (void)UploadOne(std::move(block));
  }
}

Future<> Uploader::UploadOne(UploadingBlock block) {
  absl::Cleanup release_slot = [this] { --inflight_; };
  auto& item = block.item;
  const BlockHandle handle = item.handle;
  auto log_retry = [&](const char* op, const Status& status,
                       bool severe = false) {
    if (severe || item.retry_count >= kErrorLogRetryThreshold) {
      LOG_EVERY_SECOND(ERROR)
          << op << " failed for " << handle << ": " << status.ToString();
    } else {
      LOG_EVERY_SECOND(WARNING)
          << op << " failed for " << handle << ": " << status.ToString();
    }
  };

  if (!item.uploaded) {
    if (!running_) co_return;
    if (handle.size == 0) {
      LOG_EVERY_SECOND(ERROR) << "Zero-sized staged block " << handle;
      co_return;
    }
    const uint64_t op_epoch = wake_epoch_;
    std::unique_ptr<char, decltype(&std::free)> buffer(
        AlignedAlloc(handle.size), &std::free);
    if (!buffer) {
      log_retry("Allocate",
                Status::OutOfMemory("no memory for upload scratch"));
      ScheduleRetry(item, op_epoch, false);
      co_return;
    }
    const Status loaded =
        co_await store_->Load(handle, 0, handle.size, buffer.get());
    if (loaded.IsNotFound()) {
      LOG_EVERY_SECOND(WARNING)
          << "Fail to upload stage " << handle
          << " that is already gone: " << loaded.ToString();
      co_return;
    }
    if (!loaded.ok()) {
      const bool wake = !loaded.IsNotExist() && !loaded.IsOutOfRange();
      log_retry("Load", loaded, !wake);
      ScheduleRetry(item, op_epoch, wake);
      co_return;
    }
    if (!running_) co_return;
    const BufferView view(buffer.get(), handle.size);
    const Status put = co_await storage_->Put(
        handle, {&view, 1}, {.max_tries = FLAGS_upload_stage_max_tries});
    buffer.reset();
    if (!put.ok()) {
      log_retry("Put", put);
      ScheduleRetry(item, wake_epoch_, false);
      co_return;
    }
    item.uploaded = true;
  }

  // Finish a successful Put even if shutdown began while it was in flight.
  const uint64_t op_epoch = wake_epoch_;
  const Status removed = co_await store_->RemoveStage(handle);
  if (!removed.ok() && !removed.IsNotFound()) {
    log_retry("RemoveStage", removed);
    ScheduleRetry(item, op_epoch, true);
  }
}

}  // namespace blockcache
}  // namespace dingofs
