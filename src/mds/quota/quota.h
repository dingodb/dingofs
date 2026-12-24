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

#ifndef DINGOFS_MDS_QUOTA_QUOTA_H_
#define DINGOFS_MDS_QUOTA_QUOTA_H_

#include <sys/types.h>

#include <atomic>
#include <cstdint>
#include <deque>
#include <memory>
#include <string>
#include <unordered_map>
#include <vector>

#include "common/metrics/mds/quota_metrics.h"
#include "mds/common/runnable.h"
#include "mds/common/status.h"
#include "mds/common/tracing.h"
#include "mds/common/type.h"
#include "mds/filesystem/fs_info.h"
#include "mds/filesystem/notify_buddy.h"
#include "mds/filesystem/parent_memo.h"
#include "mds/filesystem/store_operation.h"
#include "utils/concurrent/concurrent.h"

namespace dingofs {
namespace mds {
namespace quota {

class Quota;
using QuotaSPtr = std::shared_ptr<Quota>;

class QuotaManager;

class Quota {
 public:
  struct InnerQuota {
    std::atomic<int64_t> max_bytes{0};
    std::atomic<int64_t> max_inodes{0};
    std::atomic<int64_t> used_bytes{0};
    std::atomic<int64_t> used_inodes{0};

    std::string uuid;
    uint64_t version{10};
    uint64_t create_time_ns{11};
    uint64_t config_version{12};

    InnerQuota& operator=(const InnerQuota& other) {
      max_bytes = other.max_bytes.load();
      max_inodes = other.max_inodes.load();
      used_bytes = other.used_bytes.load();
      used_inodes = other.used_inodes.load();
      uuid = other.uuid;
      version = other.version;
      create_time_ns = other.create_time_ns;
      config_version = other.config_version;

      return *this;
    }
  };
  struct InnerUsage {
    int64_t bytes{0};
    int64_t inodes{0};
    uint64_t time_ns{0};
  };

  Quota(uint32_t fs_id, Ino ino, const QuotaEntry& quota);
  ~Quota() = default;

  static QuotaSPtr New(uint32_t fs_id, Ino ino, const QuotaEntry& quota) {
    return std::make_shared<Quota>(fs_id, ino, quota);
  }

  Ino INo() const { return ino_; }
  std::string UUID();

  void UpdateUsage(int64_t byte_delta, int64_t inode_delta, const std::string& reason);

  bool Check(int64_t byte_delta, int64_t inode_delta);

  std::vector<UsageEntry> GetUsage();

  QuotaEntry GetAccumulatedQuota();

  int64_t GetMaxBytes() const { return quota_.max_bytes.load(std::memory_order_relaxed); }
  int64_t GetMaxInodes() const { return quota_.max_inodes.load(std::memory_order_relaxed); }
  int64_t GetUsedBytes() const { return quota_.used_bytes.load(std::memory_order_relaxed); }
  int64_t GetUsedInodes() const { return quota_.used_inodes.load(std::memory_order_relaxed); }

  void Refresh(const QuotaEntry& quota, uint64_t timepoint, const std::string& reason);

  uint32_t IncNotFoundCount() { return not_found_count_++; }

 private:
  static InnerQuota ToInnerQuota(const QuotaEntry& quota);
  static QuotaEntry ToQuotaEntry(const InnerQuota& inner_quota);
  static InnerUsage ToInnerUsage(const UsageEntry& usage);
  static UsageEntry ToUsageEntry(const InnerUsage& inner_usage);

  InnerUsage GetDeltaAccumulatedUsage(uint64_t& timepoint);
  InnerUsage GetTotalAccumulatedUsage(uint64_t& timepoint);
  InnerUsage CompactDeltaUsage(uint64_t timepoint);

  uint32_t fs_id_{0};
  Ino ino_{0};

  utils::RWLock rwlock_;

  InnerQuota quota_;
  std::deque<InnerUsage> delta_usages_;
  // running aggregate of delta_usages_, kept in sync on push/compact so
  // per-request quota checks are O(1) instead of scanning the deque
  int64_t delta_bytes_{0};
  int64_t delta_inodes_{0};

  uint64_t last_time_ns_{0};

  // store not found count, if beyond threshold then clean
  uint32_t not_found_count_{0};
};

// manage directory quotas
class DirQuotaMap {
 public:
  DirQuotaMap(uint32_t fs_id, ParentMemo& parent_memo, OperationProcessorSPtr operation_processor)
      : fs_id_(fs_id), parent_memo_(parent_memo), operation_processor_(operation_processor) {}
  ~DirQuotaMap() = default;

  void UpsertQuota(Ino ino, const QuotaEntry& quota, const std::string& reason);

  // bypass_parent_memo: resolve every ancestor hop from the store instead of
  // the parent memo. Restore-path credits need this -- another MDS may hold a
  // stale memo entry recorded before a trash-move, and trusting it would walk
  // the credit straight through the trash boundary.
  void UpdateUsage(Ino ino, int64_t byte_delta, int64_t inode_delta, const std::string& reason,
                   bool bypass_parent_memo = false);

  void DeleteQuota(Ino ino, const std::string& uuid);

  bool CheckQuota(Ino ino, int64_t byte_delta, int64_t inode_delta);

  QuotaSPtr GetNearestQuota(Ino ino);

  std::vector<QuotaSPtr> GetAllQuota();

  void Refresh(const std::unordered_map<Ino, QuotaEntry>& quota_map, const std::string& reason);

 private:
  QuotaSPtr GetQuota(Ino ino);
  bool GetParent(Ino ino, Ino& parent, bool bypass_parent_memo = false);
  bool HasQuota();

  uint32_t fs_id_{0};
  ParentMemo& parent_memo_;
  OperationProcessorSPtr operation_processor_;

  utils::RWLock rwlock_;
  // ino -> Quota
  std::unordered_map<Ino, QuotaSPtr> quota_map_;
};

class UpdateFsUsageTask;
using UpdateFsUsageTaskSPtr = std::shared_ptr<UpdateFsUsageTask>;

class UpdateFsUsageTask : public TaskRunnable {
 public:
  UpdateFsUsageTask(QuotaManager& quota_manager, int64_t byte_delta, int64_t inode_delta, const std::string& reason)
      : quota_manager_(quota_manager), byte_delta_(byte_delta), inode_delta_(inode_delta), reason_(reason) {}

  ~UpdateFsUsageTask() override = default;

  static UpdateFsUsageTaskSPtr New(QuotaManager& quota_manager, int64_t byte_delta, int64_t inode_delta,
                                   const std::string& reason) {
    return std::make_shared<UpdateFsUsageTask>(quota_manager, byte_delta, inode_delta, reason);
  }

  std::string Type() override { return "UpdateFsUsageTask"; }

  void Run() override;

 private:
  QuotaManager& quota_manager_;

  int64_t byte_delta_;
  int64_t inode_delta_;

  const std::string reason_;
};

class UpdateDirUsageTask;
using UpdateDirUsageTaskSPtr = std::shared_ptr<UpdateDirUsageTask>;

class UpdateDirUsageTask : public TaskRunnable {
 public:
  UpdateDirUsageTask(QuotaManager& quota_manager, Ino parent, int64_t byte_delta, int64_t inode_delta,
                     const std::string& reason, bool bypass_parent_memo)
      : quota_manager_(quota_manager),
        parent_(parent),
        byte_delta_(byte_delta),
        inode_delta_(inode_delta),
        reason_(reason),
        bypass_parent_memo_(bypass_parent_memo) {}

  ~UpdateDirUsageTask() override = default;

  static UpdateDirUsageTaskSPtr New(QuotaManager& quota_manager, Ino parent, int64_t byte_delta, int64_t inode_delta,
                                    const std::string& reason, bool bypass_parent_memo = false) {
    return std::make_shared<UpdateDirUsageTask>(quota_manager, parent, byte_delta, inode_delta, reason,
                                                bypass_parent_memo);
  }

  std::string Type() override { return "UpdateDirUsageTask"; }

  void Run() override;

 private:
  QuotaManager& quota_manager_;

  Ino parent_;
  int64_t byte_delta_;
  int64_t inode_delta_;

  const std::string reason_;
  bool bypass_parent_memo_{false};
};

class DeleteDirQuotaTask;
using DeleteDirQuotaTaskSPtr = std::shared_ptr<DeleteDirQuotaTask>;

class DeleteDirQuotaTask : public TaskRunnable {
 public:
  DeleteDirQuotaTask(QuotaManager& quota_manager, Ino ino) : quota_manager_(quota_manager), ino_(ino) {}

  ~DeleteDirQuotaTask() override = default;

  static DeleteDirQuotaTaskSPtr New(QuotaManager& quota_manager, Ino ino) {
    return std::make_shared<DeleteDirQuotaTask>(quota_manager, ino);
  }

  std::string Type() override { return "DeleteDirQuotaTask"; }

  void Run() override;

 private:
  QuotaManager& quota_manager_;
  Ino ino_;
};

// manages filesystem and directory quotas
// include cache and store
class QuotaManager {
 public:
  QuotaManager(FsInfoSPtr fs_info, ParentMemo& parent_memo, OperationProcessorSPtr operation_processor,
               WorkerSetSPtr worker_set, notify::NotifyBuddySPtr notify_buddy);

  ~QuotaManager() = default;

  QuotaManager(const QuotaManager&) = delete;
  QuotaManager& operator=(const QuotaManager&) = delete;
  QuotaManager(QuotaManager&&) = delete;
  QuotaManager& operator=(QuotaManager&&) = delete;

  bool Init();
  void Stop();

  Status SetFsQuota(Trace& trace, const QuotaEntry& quota);
  Status GetFsQuota(Trace& trace, bool is_bypass_cache, QuotaEntry& quota);
  Status DeleteFsQuota(Trace& trace);

  Status SetDirQuota(Trace& trace, Ino ino, const QuotaEntry& quota, bool is_lead);
  Status GetDirQuota(Trace& trace, Ino ino, bool not_use_fs_quota, QuotaEntry& quota);
  Status DeleteDirQuota(Trace& trace, Ino ino);
  Status DeleteDirQuotaByNotified(Ino ino, const std::string& uuid);
  void AsyncDeleteDirQuota(Ino ino);
  Status LoadDirQuotas(Trace& trace, std::map<Ino, QuotaEntry>& quota_entry_map);

  void UpdateFsUsage(int64_t byte_delta, int64_t inode_delta, const std::string& reason);

  void AsyncUpdateFsUsage(int64_t byte_delta, int64_t inode_delta, const std::string& reason);
  void UpdateDirUsage(Ino parent, int64_t byte_delta, int64_t inode_delta, const std::string& reason,
                      bool bypass_parent_memo = false);
  void AsyncUpdateDirUsage(Ino parent, int64_t byte_delta, int64_t inode_delta, const std::string& reason,
                           bool bypass_parent_memo = false);

  bool CheckQuota(Trace& trace, Ino ino, int64_t byte_delta, int64_t inode_delta);
  QuotaSPtr GetNearestDirQuota(Ino ino);

  Status LoadQuota();
  Status FlushUsage();

 private:
  static int64_t GetFsUsedBytes(void* arg) {
    auto* manager = reinterpret_cast<QuotaManager*>(arg);
    return manager->fs_quota_.GetUsedBytes();
  }

  static int64_t GetFsUsedInodes(void* arg) {
    auto* manager = reinterpret_cast<QuotaManager*>(arg);
    return manager->fs_quota_.GetUsedInodes();
  }

  static int64_t GetFsMaxBytes(void* arg) {
    auto* manager = reinterpret_cast<QuotaManager*>(arg);
    return manager->fs_quota_.GetMaxBytes();
  }

  static int64_t GetFsMaxInodes(void* arg) {
    auto* manager = reinterpret_cast<QuotaManager*>(arg);
    return manager->fs_quota_.GetMaxInodes();
  }

  Status FlushFsUsage();
  Status FlushDirUsage();

  Status LoadFsQuota();
  Status LoadAllDirQuota();

  FsInfoSPtr fs_info_;

  Quota fs_quota_;

  DirQuotaMap dir_quota_map_;

  OperationProcessorSPtr operation_processor_;

  WorkerSetSPtr worker_set_;

  notify::NotifyBuddySPtr notify_buddy_;

  metrics::mds::FsQuotaMetric fs_quota_metric_;
};

}  // namespace quota
}  // namespace mds
}  // namespace dingofs

#endif  // DINGOFS_MDS_QUOTA_QUOTA_H_