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

#include "mds/quota/quota.h"

#include <atomic>
#include <cstdint>
#include <string>
#include <vector>

#include "common/logging.h"
#include "fmt/format.h"
#include "glog/logging.h"
#include "mds/common/trash.h"
#include "mds/filesystem/store_operation.h"

namespace dingofs {
namespace mds {
namespace quota {

static const uint32_t kMaxNotFoundCount = 30;

static const uint32_t kMaxDepth = 4096;

Quota::Quota(uint32_t fs_id, Ino ino, const QuotaEntry& quota) : fs_id_(fs_id), ino_(ino), quota_(ToInnerQuota(quota)) {
  last_time_ns_ = utils::TimestampNs();

  LOG_DEBUG << fmt::format("[quota.{}.{}] create quota, detail({}).", fs_id_, ino_, quota.ShortDebugString());
}

std::string Quota::UUID() {
  utils::ReadLockGuard lk(rwlock_);
  return quota_.uuid;
}

Quota::InnerUsage Quota::GetDeltaAccumulatedUsage(uint64_t& timepoint) {
  if (!delta_usages_.empty()) timepoint = delta_usages_.back().time_ns;

  InnerUsage usage;
  usage.bytes = delta_bytes_;
  usage.inodes = delta_inodes_;

  return usage;
}

Quota::InnerUsage Quota::GetTotalAccumulatedUsage(uint64_t& timepoint) {
  InnerUsage usage = GetDeltaAccumulatedUsage(timepoint);
  usage.bytes += quota_.used_bytes.load(std::memory_order_acquire);
  usage.inodes += quota_.used_inodes.load(std::memory_order_acquire);

  return usage;
}

Quota::InnerUsage Quota::CompactDeltaUsage(uint64_t timepoint) {
  InnerUsage usage;
  while (!delta_usages_.empty()) {
    const auto& delta_usage = delta_usages_.front();
    if (delta_usage.time_ns > timepoint) break;
    usage.bytes += delta_usage.bytes;
    usage.inodes += delta_usage.inodes;

    delta_bytes_ -= delta_usage.bytes;
    delta_inodes_ -= delta_usage.inodes;
    delta_usages_.pop_front();
  }

  return usage;
}

void Quota::UpdateUsage(int64_t byte_delta, int64_t inode_delta, const std::string& reason) {
  LOG_DEBUG << fmt::format("[quota.{}.{}] update usage, byte_delta({}) inode_delta({}) reason({}).", fs_id_, ino_,
                           byte_delta, inode_delta, reason);

  {
    utils::WriteLockGuard lk(rwlock_);

    uint64_t now_ns = utils::TimestampNs();
    uint64_t time_ns = std::max({now_ns, last_time_ns_}) + 1;
    last_time_ns_ = time_ns;

    InnerUsage usage;
    usage.bytes = byte_delta;
    usage.inodes = inode_delta;
    usage.time_ns = time_ns;

    delta_usages_.push_back(usage);
    delta_bytes_ += byte_delta;
    delta_inodes_ += inode_delta;
  }
}

bool Quota::Check(int64_t byte_delta, int64_t inode_delta) {
  utils::ReadLockGuard lk(rwlock_);

  uint64_t timepoint;
  auto usage = GetTotalAccumulatedUsage(timepoint);

  int64_t used_bytes = usage.bytes + byte_delta;
  int64_t used_inodes = usage.inodes + inode_delta;

  if ((quota_.max_bytes > 0 && used_bytes > quota_.max_bytes) ||
      (quota_.max_inodes > 0 && used_inodes > quota_.max_inodes)) {
    LOG(WARNING) << fmt::format(
        "[quota.{}.{}] check fail, uuid({}) version({}) config_version({}) byte_delta({}) used_bytes({}) "
        "max_bytes({}) inode_delta({}) used_inodes({}) max_inodes({}).",
        fs_id_, ino_, quota_.uuid, quota_.version, quota_.config_version, byte_delta, usage.bytes,
        quota_.max_bytes.load(), inode_delta, usage.inodes, quota_.max_inodes.load());
    return false;
  }

  return true;
}

std::vector<UsageEntry> Quota::GetUsage() {
  utils::ReadLockGuard lk(rwlock_);

  std::vector<UsageEntry> usages;
  usages.reserve(delta_usages_.size());
  for (auto& usage : delta_usages_) {
    usages.push_back(Quota::ToUsageEntry(usage));
  }

  return usages;
}

QuotaEntry Quota::GetAccumulatedQuota() {
  utils::ReadLockGuard lk(rwlock_);

  uint64_t timepoint;
  auto usage = GetDeltaAccumulatedUsage(timepoint);

  QuotaEntry quota = ToQuotaEntry(quota_);
  quota.set_used_bytes(quota.used_bytes() + usage.bytes);
  quota.set_used_inodes(quota.used_inodes() + usage.inodes);

  return quota;
}

void Quota::Refresh(const QuotaEntry& quota, uint64_t timepoint, const std::string& reason) {
  bool is_change = false, is_change_uuid = false, config_conflict = false;
  InnerQuota old_quota;
  InnerUsage compact_usage;
  {
    utils::WriteLockGuard lk(rwlock_);

    old_quota = quota_;
    compact_usage = CompactDeltaUsage(timepoint);
    if (compact_usage.bytes != 0 || compact_usage.inodes != 0) is_change = true;

    if (quota_.uuid == quota.uuid()) {
      // Config and usage are versioned independently: a usage flush bumps
      // only the row version, so it must not downgrade newer local limits.
      if (quota_.config_version < quota.config_version()) {
        quota_.max_bytes = quota.max_bytes();
        quota_.max_inodes = quota.max_inodes();
        quota_.uuid = quota.uuid();
        quota_.config_version = quota.config_version();
        quota_.create_time_ns = quota.create_time_ns();
        is_change = true;
      } else if (quota_.config_version == quota.config_version() &&
                 (quota_.max_bytes.load() != quota.max_bytes() || quota_.max_inodes.load() != quota.max_inodes())) {
        // Equal config version but different limits: trust the store snapshot.
        config_conflict = true;
        quota_.max_bytes = quota.max_bytes();
        quota_.max_inodes = quota.max_inodes();
        is_change = true;
      }

      if (quota_.version < quota.version()) {
        quota_.used_bytes = quota.used_bytes();
        quota_.used_inodes = quota.used_inodes();
        quota_.version = quota.version();
        is_change = true;
      }

    } else {
      is_change_uuid = true;
      if (quota_.create_time_ns < quota.create_time_ns()) {
        quota_ = ToInnerQuota(quota);
        is_change = true;
      }
    }
  }

  if (config_conflict) {
    LOG(WARNING) << fmt::format(
        "[quota.{}.{}] refresh config conflict with equal config_version({}), max_bytes({}->{}), "
        "max_inodes({}->{}), reason({}).",
        fs_id_, ino_, quota.config_version(), old_quota.max_bytes.load(), quota.max_bytes(),
        old_quota.max_inodes.load(), quota.max_inodes(), reason);
  }

  if (is_change) {
    LOG(INFO) << fmt::format(
        "[quota.{}.{}] refresh quota(version {}->{}, config_version {}->{}), timepoint({}) change_uuid({}) "
        "bytes({}/{}/{}) inodes({}/{}/{}) reason({}).",
        fs_id_, ino_, old_quota.version, quota.version(), old_quota.config_version, quota.config_version(), timepoint,
        is_change_uuid, compact_usage.bytes, quota.used_bytes(), quota.max_bytes(), compact_usage.inodes,
        quota.used_inodes(), quota.max_inodes(), reason);
  }
}

Quota::InnerQuota Quota::ToInnerQuota(const QuotaEntry& quota) {
  return InnerQuota{
      .max_bytes = quota.max_bytes(),
      .max_inodes = quota.max_inodes(),
      .used_bytes = quota.used_bytes(),
      .used_inodes = quota.used_inodes(),
      .uuid = quota.uuid(),
      .version = quota.version(),
      .create_time_ns = quota.create_time_ns(),
      .config_version = quota.config_version(),
  };
}

QuotaEntry Quota::ToQuotaEntry(const InnerQuota& inner_quota) {
  QuotaEntry quota;
  quota.set_max_bytes(inner_quota.max_bytes);
  quota.set_max_inodes(inner_quota.max_inodes);
  quota.set_used_bytes(inner_quota.used_bytes);
  quota.set_used_inodes(inner_quota.used_inodes);
  quota.set_uuid(inner_quota.uuid);
  quota.set_version(inner_quota.version);
  quota.set_create_time_ns(inner_quota.create_time_ns);
  quota.set_config_version(inner_quota.config_version);

  return quota;
}

Quota::InnerUsage Quota::ToInnerUsage(const UsageEntry& usage) {
  return InnerUsage{
      .bytes = usage.bytes(),
      .inodes = usage.inodes(),
      .time_ns = usage.time_ns(),
  };
}

UsageEntry Quota::ToUsageEntry(const InnerUsage& inner_usage) {
  UsageEntry usage;
  usage.set_bytes(inner_usage.bytes);
  usage.set_inodes(inner_usage.inodes);
  usage.set_time_ns(inner_usage.time_ns);

  return usage;
}

void DirQuotaMap::UpsertQuota(Ino ino, const QuotaEntry& quota, const std::string& reason) {
  utils::WriteLockGuard lk(rwlock_);

  auto it = quota_map_.find(ino);
  if (it == quota_map_.end()) {
    quota_map_[ino] = Quota::New(fs_id_, ino, quota);
  } else {
    // update existing quota
    it->second->Refresh(quota, 0, reason);
  }
}

void DirQuotaMap::UpdateUsage(Ino ino, int64_t byte_delta, int64_t inode_delta, const std::string& reason,
                              bool bypass_parent_memo) {
  Ino curr_ino = ino;
  while (true) {
    auto quota = GetQuota(curr_ino);
    if (quota != nullptr) quota->UpdateUsage(byte_delta, inode_delta, reason);

    if (curr_ino == kRootIno) break;

    Ino parent;
    if (!GetParent(curr_ino, parent, bypass_parent_memo)) break;

    curr_ino = parent;
  }
}

void DirQuotaMap::DeleteQuota(Ino ino, const std::string& uuid) {
  utils::WriteLockGuard lk(rwlock_);

  auto it = quota_map_.find(ino);
  if (it == quota_map_.end()) return;
  if (it->second->UUID() != uuid) return;

  quota_map_.erase(ino);
}

bool DirQuotaMap::CheckQuota(Ino ino, int64_t byte_delta, int64_t inode_delta) {
  // not check quota if fs has no quota
  if (!HasQuota()) return true;

  Ino curr_ino = ino;
  uint32_t depth = 0;
  do {
    auto quota = GetQuota(curr_ino);
    if (quota != nullptr) {
      if (!quota->Check(byte_delta, inode_delta)) return false;
    }

    if (curr_ino == kRootIno) break;

    Ino parent;
    if (!GetParent(curr_ino, parent)) break;

    curr_ino = parent;
  } while (++depth <= kMaxDepth);

  LOG(WARNING) << fmt::format("[quota.{}.{}] beyond max depth({}).", fs_id_, ino, depth);

  return true;
}

QuotaSPtr DirQuotaMap::GetNearestQuota(Ino ino) {
  Ino curr_ino = ino;
  uint32_t depth = 0;
  do {
    auto quota = GetQuota(curr_ino);
    if (quota != nullptr) return quota;

    if (curr_ino == kRootIno) break;

    Ino parent;
    if (!GetParent(curr_ino, parent)) break;

    curr_ino = parent;
  } while (++depth <= kMaxDepth);

  LOG(WARNING) << fmt::format("[quota.{}.{}] beyond max depth({}).", fs_id_, ino, depth);

  return nullptr;
}

std::vector<QuotaSPtr> DirQuotaMap::GetAllQuota() {
  utils::ReadLockGuard lk(rwlock_);

  std::vector<QuotaSPtr> quotas;
  quotas.reserve(quota_map_.size());
  for (const auto& [_, quota] : quota_map_) {
    quotas.push_back(quota);
  }

  return quotas;
}

void DirQuotaMap::Refresh(const std::unordered_map<Ino, QuotaEntry>& quota_map, const std::string& reason) {
  utils::WriteLockGuard lk(rwlock_);

  for (auto it = quota_map_.begin(); it != quota_map_.end();) {
    const auto& ino = it->first;
    auto& quota = it->second;

    auto new_it = quota_map.find(ino);
    if (new_it == quota_map.end()) {
      if (quota->IncNotFoundCount() >= kMaxNotFoundCount) {
        it = quota_map_.erase(it);
        LOG(INFO) << fmt::format("[quota.{}.{}] not found in store, clean it.", fs_id_, ino);
      } else {
        ++it;
      }
    } else {
      // update existing quota
      quota->Refresh(new_it->second, 0, reason);

      ++it;
    }
  }

  // add new quotas
  for (const auto& [ino, quota_entry] : quota_map) {
    if (quota_map_.find(ino) == quota_map_.end()) {
      quota_map_[ino] = Quota::New(fs_id_, ino, quota_entry);
    }
  }
}

QuotaSPtr DirQuotaMap::GetQuota(Ino ino) {
  utils::ReadLockGuard lk(rwlock_);

  auto it = quota_map_.find(ino);
  return (it != quota_map_.end()) ? it->second : nullptr;
}

bool DirQuotaMap::GetParent(Ino ino, Ino& parent, bool bypass_parent_memo) {
  // Stop the quota walk at the trash boundary: kTrashInodeId is virtual (no
  // KV record) and sub_trash buckets carry no quota. Any caller hitting an
  // ino in the trash range has already reached the top of the relevant
  // ancestor chain.
  if (ino == 0 || IsTrashInode(ino)) {
    return false;
  }

  // The memo has no cross-MDS invalidation: after a trash-move processed on
  // another MDS, a locally cached entry still points at the pre-trash parent
  // and would carry the walk across the trash boundary. Callers on the
  // restore path bypass it and resolve from the store (cold path, few hops);
  // the fresh value still gets Remeber'd below.
  if (!bypass_parent_memo && parent_memo_.GetParent(ino, parent)) {
    return true;
  }

  // if not found, try to get parent from store
  Trace trace;
  GetInodeAttrOperation operation(trace, fs_id_, ino);
  auto status = operation_processor_->RunAlone(&operation);
  if (!status.ok()) {
    LOG(WARNING) << fmt::format("[quota.{}.{}] query parent fail, status({}).", fs_id_, ino, status.error_str());
    return false;
  }

  auto& result = operation.GetResult();
  auto& attr = result.attr_with_mutation.attr;
  if (IsDeleted(attr)) {
    LOG(WARNING) << fmt::format("[quota.{}.{}] query parent fail, file is deleted.", fs_id_, ino);
    return false;
  }

  CHECK(attr.parents().size() >= 1) << fmt::format("[quota.{}.{}] dir should only one parent, attr({}).", fs_id_, ino,
                                                   attr.ShortDebugString());

  parent = attr.parents().at(0);

  parent_memo_.Remeber(ino, parent);

  LOG_DEBUG << fmt::format("[quota.{}.{}] query parent finish, parent({}).", fs_id_, ino, parent);

  return true;
}

bool DirQuotaMap::HasQuota() {
  utils::ReadLockGuard lk(rwlock_);

  return !quota_map_.empty();
}

void UpdateFsUsageTask::Run() { quota_manager_.UpdateFsUsage(byte_delta_, inode_delta_, reason_); }

void UpdateDirUsageTask::Run() {
  quota_manager_.UpdateDirUsage(parent_, byte_delta_, inode_delta_, reason_, bypass_parent_memo_);
}

void DeleteDirQuotaTask::Run() {
  class Trace trace;
  quota_manager_.DeleteDirQuota(trace, ino_);
}

QuotaManager::QuotaManager(FsInfoSPtr fs_info, ParentMemo& parent_memo, OperationProcessorSPtr operation_processor,
                           WorkerSetSPtr worker_set, notify::NotifyBuddySPtr notify_buddy)
    : fs_info_(fs_info),
      fs_quota_(fs_info->GetFsId(), 0, {}),
      dir_quota_map_(fs_info->GetFsId(), parent_memo, operation_processor),
      operation_processor_(std::move(operation_processor)),
      worker_set_(std::move(worker_set)),
      notify_buddy_(notify_buddy),
      fs_quota_metric_(fmt::format("fs_quota_{}", fs_info->GetName()), this, GetFsUsedBytes, GetFsUsedInodes,
                       GetFsMaxBytes, GetFsMaxInodes) {}

bool QuotaManager::Init() {
  CHECK(fs_info_ != nullptr) << "[quota] fs_info is nullptr.";
  const uint32_t fs_id = fs_info_->GetFsId();

  auto status = LoadQuota();
  if (!status.ok()) {
    LOG(ERROR) << fmt::format("[quota.{}] init load quota fail, status({}).", fs_id, status.error_str());
    return false;
  }

  return true;
}

void QuotaManager::Stop() {
  const uint32_t fs_id = fs_info_->GetFsId();
  auto status = FlushUsage();
  if (!status.ok()) {
    LOG(ERROR) << fmt::format("[quota.{}] destroy flush usage fail, status({}).", fs_id, status.error_str());
  }
}

void QuotaManager::UpdateFsUsage(int64_t byte_delta, int64_t inode_delta, const std::string& reason) {
  fs_quota_.UpdateUsage(byte_delta, inode_delta, reason);
}

void QuotaManager::AsyncUpdateFsUsage(int64_t byte_delta, int64_t inode_delta, const std::string& reason) {
  const uint32_t fs_id = fs_info_->GetFsId();

  auto task = UpdateFsUsageTask::New(*this, byte_delta, inode_delta, reason);

  if (!worker_set_->ExecuteRR(task)) {
    LOG(ERROR) << fmt::format("[quota.{}] async update fs usage fail, byte_delta({}), inode_delta({}) reason({}).",
                              fs_id, byte_delta, inode_delta, reason);
  }
}

void QuotaManager::UpdateDirUsage(Ino parent, int64_t byte_delta, int64_t inode_delta, const std::string& reason,
                                  bool bypass_parent_memo) {
  dir_quota_map_.UpdateUsage(parent, byte_delta, inode_delta, reason, bypass_parent_memo);
}

void QuotaManager::AsyncUpdateDirUsage(Ino parent, int64_t byte_delta, int64_t inode_delta, const std::string& reason,
                                       bool bypass_parent_memo) {
  const uint32_t fs_id = fs_info_->GetFsId();

  auto task = UpdateDirUsageTask::New(*this, parent, byte_delta, inode_delta, reason, bypass_parent_memo);

  if (!worker_set_->ExecuteHash(parent, task)) {
    LOG(ERROR) << fmt::format(
        "[quota.{}] async update dir usage fail, parent({}), byte_delta({}), inode_delta({}) reason({}).", fs_id,
        parent, byte_delta, inode_delta, reason);
  }
}

bool QuotaManager::CheckQuota(Trace& trace, Ino ino, int64_t byte_delta, int64_t inode_delta) {
  if (!fs_quota_.Check(byte_delta, inode_delta)) {
    return false;
  }

  bool ret = dir_quota_map_.CheckQuota(ino, byte_delta, inode_delta);

  trace.RecordElapsedTime("check_quota");

  return ret;
}

QuotaSPtr QuotaManager::GetNearestDirQuota(Ino ino) { return dir_quota_map_.GetNearestQuota(ino); }

Status QuotaManager::SetFsQuota(Trace& trace, const QuotaEntry& quota) {
  const uint32_t fs_id = fs_info_->GetFsId();

  LOG(INFO) << fmt::format("[quota.{}] set fs quota, quota({}).", fs_id, quota.ShortDebugString());

  SetFsQuotaOperation operation(trace, fs_id, quota);

  auto status = operation_processor_->RunAlone(&operation);
  if (!status.ok()) {
    LOG(ERROR) << fmt::format("[quota.{}] set fs quota fail, status({}).", fs_id, status.error_str());
    return status;
  }

  auto& result = operation.GetResult();

  fs_quota_.Refresh(result.quota, 0, "set-fs-quota");

  return Status::OK();
}

Status QuotaManager::GetFsQuota(Trace& trace, bool is_bypass_cache, QuotaEntry& quota) {
  const uint32_t fs_id = fs_info_->GetFsId();

  if (!is_bypass_cache) {
    quota = fs_quota_.GetAccumulatedQuota();

    return Status::OK();
  }

  GetFsQuotaOperation operation(trace, fs_id);

  auto status = operation_processor_->RunAlone(&operation);
  if (!status.ok()) {
    LOG(ERROR) << fmt::format("[quota.{}] get fs quota fail, status({}).", fs_id, status.error_str());
    return status;
  }

  auto& result = operation.GetResult();
  quota = result.quota;

  return Status::OK();
}

Status QuotaManager::DeleteFsQuota(Trace& trace) {
  const uint32_t fs_id = fs_info_->GetFsId();

  LOG(INFO) << fmt::format("[quota.{}] delete fs quota.", fs_id);

  DeleteFsQuotaOperation operation(trace, fs_id);

  auto status = operation_processor_->RunAlone(&operation);
  if (!status.ok()) {
    LOG(ERROR) << fmt::format("[quota.{}] delete fs quota fail, status({}).", fs_id, status.error_str());
    return status;
  }

  return Status::OK();
}

Status QuotaManager::SetDirQuota(Trace& trace, Ino ino, const QuotaEntry& quota, bool is_lead) {
  const uint32_t fs_id = fs_info_->GetFsId();

  LOG(INFO) << fmt::format("[quota.{}.{}] set dir quota, quota({}).", fs_id, ino, quota.ShortDebugString());

  if (!is_lead) {
    dir_quota_map_.UpsertQuota(ino, quota, "follow-set-dir-quota");
    return Status::OK();
  }

  SetDirQuotaOperation operation(trace, fs_id, ino, quota);

  auto status = operation_processor_->RunAlone(&operation);
  if (!status.ok()) {
    LOG(ERROR) << fmt::format("[quota.{}.{}] set dir quota fail, status({}).", fs_id, ino, status.error_str());
    return status;
  }

  auto& result = operation.GetResult();

  dir_quota_map_.UpsertQuota(ino, result.quota, "set-dir-quota");

  auto mds_ids = fs_info_->GetMdsIds();
  for (auto mds_id : mds_ids) {
    notify_buddy_->AsyncNotify(notify::SetDirQuotaMessage::Create(mds_id, fs_id, ino, result.quota, "set-dir-quota"));
  }

  return Status::OK();
}

Status QuotaManager::GetDirQuota(Trace& trace, Ino ino, bool not_use_fs_quota, QuotaEntry& quota) {
  // first try to get from cache
  auto dir_quota = dir_quota_map_.GetNearestQuota(ino);
  if (dir_quota != nullptr) {
    quota = dir_quota->GetAccumulatedQuota();
    return Status::OK();
  }

  if (not_use_fs_quota) {
    return Status(pb::error::ENOT_FOUND, "not found dir quota");
  }

  // if not found dir quota, get fs quota
  return GetFsQuota(trace, false, quota);
}

Status QuotaManager::DeleteDirQuota(Trace& trace, Ino ino) {
  const uint32_t fs_id = fs_info_->GetFsId();

  LOG(INFO) << fmt::format("[quota.{}.{}] delete dir quota.", fs_id, ino);

  DeleteDirQuotaOperation operation(trace, fs_id, ino);

  auto status = operation_processor_->RunAlone(&operation);
  if (!status.ok()) {
    if (status.error_code() != pb::error::ENOT_FOUND) {
      LOG(ERROR) << fmt::format("[quota.{}.{}] delete dir quota fail, status({}).", fs_id, ino, status.error_str());
    }
    return status;
  }

  auto& result = operation.GetResult();

  const auto& uuid = result.quota.uuid();
  dir_quota_map_.DeleteQuota(ino, uuid);

  auto mds_ids = fs_info_->GetMdsIds();
  for (auto mds_id : mds_ids) {
    notify_buddy_->AsyncNotify(notify::DeleteDirQuotaMessage::Create(mds_id, fs_id, ino, uuid, "delete-dir-quota"));
  }

  return Status::OK();
}

Status QuotaManager::DeleteDirQuotaByNotified(Ino ino, const std::string& uuid) {
  dir_quota_map_.DeleteQuota(ino, uuid);

  return Status::OK();
}

void QuotaManager::AsyncDeleteDirQuota(Ino ino) {
  const uint32_t fs_id = fs_info_->GetFsId();

  auto task = DeleteDirQuotaTask::New(*this, ino);

  if (!worker_set_->ExecuteHash(ino, task)) {
    LOG(ERROR) << fmt::format("[quota.{}.{}] async delete dir quota fail.", fs_id, ino);
  }
}

Status QuotaManager::LoadDirQuotas(Trace&, std::map<Ino, QuotaEntry>& quota_entry_map) {
  auto quotas = dir_quota_map_.GetAllQuota();
  for (auto& quota : quotas) {
    quota_entry_map[quota->INo()] = quota->GetAccumulatedQuota();
  }

  return Status::OK();
}

Status QuotaManager::LoadQuota() {
  const uint32_t fs_id = fs_info_->GetFsId();

  // load fs quota
  auto status = LoadFsQuota();
  if (!status.ok()) {
    LOG(ERROR) << fmt::format("[quota.{}] load fs quota fail, status({}).", fs_id, status.error_str());
    return status;
  }

  // load all dir quotas
  status = LoadAllDirQuota();
  if (!status.ok()) {
    LOG(ERROR) << fmt::format("[quota.{}] load all dir quota fail, status({}).", fs_id, status.error_str());
    return status;
  }

  return Status::OK();
}

Status QuotaManager::FlushUsage() {
  const uint32_t fs_id = fs_info_->GetFsId();

  // flush fs usage
  auto status = FlushFsUsage();
  if (!status.ok()) {
    LOG(ERROR) << fmt::format("[quota.{}] flush fs usage fail, status({}).", fs_id, status.error_str());
    return status;
  }

  // flush all dir usage
  status = FlushDirUsage();
  if (!status.ok()) {
    LOG(ERROR) << fmt::format("[quota.{}] flush all dir usage fail, status({}).", fs_id, status.error_str());
    return status;
  }

  return Status::OK();
}

Status QuotaManager::FlushFsUsage() {
  const uint32_t fs_id = fs_info_->GetFsId();

  Trace trace;

  auto usages = fs_quota_.GetUsage();
  if (usages.empty()) return Status::OK();

  FlushFsUsageOperation operation(trace, fs_id, usages);

  auto status = operation_processor_->RunAlone(&operation);
  if (!status.ok()) return status;

  auto& result = operation.GetResult();

  uint64_t timepoint = usages.back().time_ns();
  fs_quota_.Refresh(result.quota, timepoint, "flush-fs-usage");

  return Status::OK();
}

Status QuotaManager::FlushDirUsage() {
  using UsageEntrySet = std::vector<UsageEntry>;

  const uint32_t fs_id = fs_info_->GetFsId();

  // ino->usage
  std::map<uint64_t, UsageEntrySet> usage_map;
  auto quotas = dir_quota_map_.GetAllQuota();
  for (auto& quota : quotas) {
    auto usages = quota->GetUsage();
    if (usages.empty()) continue;

    usage_map[quota->INo()] = usages;
  }

  if (usage_map.empty()) return Status::OK();

  Trace trace;
  FlushDirUsagesOperation operation(trace, fs_id, usage_map);

  auto status = operation_processor_->RunAlone(&operation);
  if (!status.ok()) {
    LOG(ERROR) << fmt::format("[quota.{}] flush fs quota fail, status({}).", fs_id, status.error_str());
    return status;
  }

  auto& result = operation.GetResult();
  for (auto& quota : quotas) {
    Ino ino = quota->INo();
    auto it = result.quotas.find(ino);
    if (it == result.quotas.end()) {
      continue;
    }
    auto& new_quota = it->second;

    auto usage_it = usage_map.find(ino);
    if (usage_it == usage_map.end()) continue;

    uint64_t timepoint = usage_it->second.back().time_ns();
    quota->Refresh(new_quota, timepoint, "flush-dir-usage");
  }

  return Status::OK();
}

Status QuotaManager::LoadFsQuota() {
  const uint32_t fs_id = fs_info_->GetFsId();
  Trace trace;
  GetFsQuotaOperation operation(trace, fs_id);
  operation.SetIsolationLevel(Txn::kReadCommitted);

  auto status = operation_processor_->RunAlone(&operation);
  if (!status.ok()) {
    if (status.error_code() == pb::error::ENOT_FOUND) {
      return Status::OK();
    }

    LOG(ERROR) << fmt::format("[quota.{}] get fs quota fail, status({}).", fs_id, status.error_str());
    return status;
  }

  auto& result = operation.GetResult();

  fs_quota_.Refresh(result.quota, 0, "load-fs-quota");

  return Status::OK();
}

Status QuotaManager::LoadAllDirQuota() {
  const uint32_t fs_id = fs_info_->GetFsId();
  Trace trace;
  LoadDirQuotasOperation operation(trace, fs_id);
  operation.SetIsolationLevel(Txn::kReadCommitted);

  auto status = operation_processor_->RunAlone(&operation);
  if (!status.ok()) {
    LOG(ERROR) << fmt::format("[quota.{}] load dir quotas fail, status({}).", fs_id, status.error_str());
    return status;
  }

  auto& result = operation.GetResult();
  if (!result.quotas.empty()) {
    dir_quota_map_.Refresh(result.quotas, "load-all-dir-quota");
  }

  return Status::OK();
}

}  // namespace quota
}  // namespace mds
}  // namespace dingofs
