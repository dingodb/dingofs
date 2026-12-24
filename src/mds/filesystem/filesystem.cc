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

#include "mds/filesystem/filesystem.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <sys/types.h>

#include <algorithm>
#include <atomic>
#include <cstdint>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "absl/container/flat_hash_set.h"
#include "brpc/reloadable_flags.h"
#include "bthread/bthread.h"
#include "bthread/types.h"
#include "butil/status.h"
#include "common/const.h"
#include "common/helper.h"
#include "common/logging.h"
#include "common/options/mds.h"
#include "dingofs/error.pb.h"
#include "dingofs/mds.pb.h"
#include "fmt/core.h"
#include "fmt/format.h"
#include "fmt/ranges.h"
#include "gflags/gflags.h"
#include "glog/logging.h"
#include "json/value.h"
#include "mds/common/codec.h"
#include "mds/common/helper.h"
#include "mds/common/partition_helper.h"
#include "mds/common/status.h"
#include "mds/common/tracing.h"
#include "mds/common/trash.h"
#include "mds/common/type.h"
#include "mds/filesystem/dentry.h"
#include "mds/filesystem/file_session.h"
#include "mds/filesystem/fs_info.h"
#include "mds/filesystem/inode.h"
#include "mds/filesystem/notify_buddy.h"
#include "mds/filesystem/store_operation.h"
#include "mds/mds/mds_helper.h"
#include "mds/mds/mds_meta.h"
#include "mds/storage/storage.h"
#include "utils/time.h"
#include "utils/uuid.h"

namespace dingofs {
namespace mds {

static const std::string kFsTableName = "dingofs";

static const std::string kStatsName = ".stats";
static const std::string kRecyleName = ".recycle";

const std::string kQuotaWorkerSetName = "QUOTA_WORKER_SET";
DEFINE_uint32(mds_quota_worker_num, 8, "quota worker number");
DEFINE_uint32(mds_quota_worker_max_pending_num, 1000000, "quota worker max pending number");

const std::string kDirStatWorkerSetName = "DIR_STAT_WORKER_SET";
DEFINE_uint32(mds_dir_stat_worker_num, 8, "dir stat worker number");
DEFINE_uint32(mds_dir_stat_worker_max_pending_num, 1000000, "dir stat worker max pending number");

DEFINE_uint32(mds_filesystem_name_max_size, 1024, "Max size of filesystem name.");
DEFINE_validator(mds_filesystem_name_max_size, brpc::PassValidate);
DEFINE_uint32(mds_filesystem_hash_bucket_num, 1024, "Filesystem hash bucket num.");
DEFINE_validator(mds_filesystem_hash_bucket_num, brpc::PassValidate);
DEFINE_uint32(mds_filesystem_hash_mds_num_default, 3, "Filesystem hash mds num.");
DEFINE_validator(mds_filesystem_hash_mds_num_default, brpc::PassValidate);
DEFINE_uint32(mds_filesystem_recycle_time_hour, 1, "Filesystem recycle time hour.");
DEFINE_validator(mds_filesystem_recycle_time_hour, brpc::PassValidate);

DEFINE_uint32(mds_transfer_max_slice_num, 8096, "Max slice num for transfer.");
DEFINE_validator(mds_transfer_max_slice_num, brpc::PassValidate);

DEFINE_uint32(mds_prefetch_chunk_num, 64, "Prefetch chunk num.");
DEFINE_validator(mds_prefetch_chunk_num, brpc::PassValidate);

DEFINE_uint32(mds_copy_file_range_max_chunks_per_rpc, 256,
              "Max number of dst chunks affected by a single CopyFileRange RPC.");
DEFINE_validator(mds_copy_file_range_max_chunks_per_rpc, brpc::PassValidate);

DEFINE_uint64(mds_clean_threshold_count, 4 * 1024 * 1024, "clean cache threshold count");
DEFINE_validator(mds_clean_threshold_count, brpc::PassValidate);
DEFINE_uint32(mds_clean_expire_s, 3600, "Cache expire interval in seconds.");
DEFINE_validator(mds_clean_expire_s, brpc::PassValidate);

DEFINE_string(mds_storage_engine, "dummy", "mds storage engine, e.g dingo-store|tikv|tikv-go|dummy");
DEFINE_validator(mds_storage_engine, [](const char*, const std::string& value) -> bool {
  return value == "dingo-store" || value == "tikv" || value == "tikv-go" || value == "dummy";
});

DEFINE_bool(mds_partition_inflight_controller_enable, true, "Partition inflight controller enable.");
DEFINE_validator(mds_partition_inflight_controller_enable, brpc::PassValidate);

DECLARE_uint32(mds_txn_max_retry_times);

static bool IsInvalidName(const std::string& name) {
  return name.empty() || name.size() > FLAGS_mds_filesystem_name_max_size;
}

// Trash mutation gate: an inode is considered "in trash" only when no real
// (non-trash) parent remains. This is the deferred-delete-on-last-hardlink
// model (JuiceFS-aligned): mutations via a surviving hardlink succeed and
// will be observable when the trashed entry is later restored. The trash
// "immutability" rule applies to access via .trash/<bucket>/<entry> paths
// (enforced by CheckCreateInTrash on the dentry parent), not to inode-level
// mutations through live hardlinks.
//
// Trash membership in parents_: when an inode is moved into trash, the
// original parent is replaced with the sub_trash bucket ino (>=
// kTrashInodeId). Hardlink targets keep their other real parents alongside
// the sub_trash entry; those real parents are what we look for to decide
// mutability.
static bool IsInodeInTrash(const InodeSPtr& inode) {
  // Self-check first: the synthesized trash root has no parents, so a
  // parents-only walk would miss it and let mutation ops reach the batch
  // path against an inode with no KV record (fail-loud CHECK).
  if (IsTrashInode(inode->Ino())) return true;

  if (inode->Parents().empty()) return false;  // no parents → not in trash

  for (auto p : inode->Parents()) {
    if (!IsTrashInode(p)) return false;
  }

  return true;  // every parent is a trash bucket (or parents is empty)
}

FileSystem::FileSystem(uint64_t self_mds_id, FsInfoSPtr fs_info, IdGeneratorUPtr ino_id_generator,
                       IdGeneratorSPtr slice_id_generator, OperationProcessorSPtr operation_processor,
                       WarmupProcessorSPtr warmup_processor, MDSMetaMapSPtr mds_meta_map,
                       WorkerSetSPtr quota_worker_set, WorkerSetSPtr dir_stat_worker_set,
                       notify::NotifyBuddySPtr notify_buddy)
    : self_mds_id_(self_mds_id),
      fs_info_(fs_info),
      fs_id_(fs_info_->GetFsId()),
      inode_cache_(fs_id_),
      partition_cache_(fs_id_),
      ino_id_generator_(std::move(ino_id_generator)),
      slice_id_generator_(slice_id_generator),
      operation_processor_(operation_processor),
      mds_meta_map_(mds_meta_map),
      parent_memo_(fs_id_),
      chunk_cache_(fs_id_),
      quota_manager_(fs_info, parent_memo_, operation_processor, quota_worker_set, notify_buddy),
      dir_stat_manager_(fs_info, operation_processor, dir_stat_worker_set),
      warmup_processor_(warmup_processor),
      notify_buddy_(notify_buddy),
      file_session_manager_(fs_id_, operation_processor) {
  // Inject the live-tree recompute: DirStatManager's seed/repair paths need it
  // but the scan relies on FileSystem's dentry/inode traversal primitives.
  dir_stat_manager_.SetRecomputeFn(
      [this](Context& ctx, Ino ino, DirStatEntry& out) { return CalcDirStat(ctx, ino, out); });
  can_serve_ = CanServe(self_mds_id);
};

FileSystem::~FileSystem() {
  // destroy
  quota_manager_.Stop();

  renamer_.Stop();
}

FileSystemSPtr FileSystem::GetSelfPtr() { return std::dynamic_pointer_cast<FileSystem>(shared_from_this()); }

bool FileSystem::Init() {
  if (!ino_id_generator_->Init()) {
    LOG(ERROR) << fmt::format("[fs.{}] init generator fail.", fs_id_);
    return false;
  }

  if (!quota_manager_.Init()) {
    LOG(ERROR) << fmt::format("[fs.{}] init quota manager fail.", fs_id_);
    return false;
  }

  if (!renamer_.Init(fs_id_)) {
    LOG(ERROR) << fmt::format("[fs.{}] init renamer fail.", fs_id_);
    return false;
  }

  return true;
}

void FileSystem::Stop() {}

Status FileSystem::CreateRoot() {
  CHECK(fs_id_ > 0) << "fs_id is invalid.";

  utils::Duration duration;

  AttrEntry attr;
  attr.set_fs_id(fs_id_);
  attr.set_ino(kRootIno);
  attr.set_length(4096);
  attr.set_uid(0);
  attr.set_gid(0);
  attr.set_mode(S_IFDIR | S_IRUSR | S_IWUSR | S_IRGRP | S_IXUSR | S_IWGRP | S_IXGRP | S_IROTH | S_IWOTH | S_IXOTH);
  attr.set_nlink(kEmptyDirMinLinkNum);
  attr.set_type(pb::mds::FileType::DIRECTORY);
  attr.set_rdev(0);

  attr.set_ctime(duration.StartNs());
  attr.set_mtime(duration.StartNs());
  attr.set_atime(duration.StartNs());

  attr.add_parents(kRootParentIno);

  attr.set_version(1);

  auto inode = Inode::New(attr);

  Dentry dentry(fs_id_, "/", kRootParentIno, kRootIno, pb::mds::FileType::DIRECTORY, 0);

  // update backend store
  Trace trace;
  CreateRootOperation operation(trace, dentry, attr);

  auto status = RunOperation(&operation);
  LOG_DEBUG << fmt::format("[fs.{}][{}us] create root finish, status({}).", fs_id_, duration.ElapsedUs(),
                           status.error_str());

  if (!status.ok()) return status;

  InsertInodeCache(attr, "createroot");
  partition_cache_.PutIf(ShardPartition::New(operation_processor_, attr));

  return Status::OK();
}

Status FileSystem::CreateQuota() {
  Trace trace;
  QuotaEntry quota_entry;
  quota_entry.set_max_inodes(INT64_MAX);
  quota_entry.set_max_bytes(INT64_MAX);
  quota_entry.set_used_inodes(1);

  auto status = quota_manager_.SetFsQuota(trace, quota_entry);
  if (!status.ok()) {
    LOG(ERROR) << fmt::format("[fs.{}] create quota fail, status({}).", fs_id_, status.error_str());
    return Status(pb::error::EBACKEND_STORE, fmt::format("create quota fail, {}", status.error_str()));
  }

  return Status::OK();
}

Status FileSystem::Lookup(Context& ctx, Ino parent, const std::string& name, EntryOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();
  utils::Duration duration;

  Dentry dentry;
  Status status;
  if (ctx.IsBypassCache()) {
    status = GetDentryFromStore(parent, name, dentry);
  } else {
    PartitionPtr partition;
    status = GetPartition(ctx, parent, partition);
    if (!status.ok()) return status;
    status = partition->Get(name, dentry);
  }
  if (!status.ok()) return status;
  trace.RecordElapsedTime("prepare");

  InodeSPtr inode;
  status = GetInode(ctx, 0, dentry.INo(), inode);
  if (!status.ok()) return status;

  parent_memo_.Remeber(inode->Ino(), parent);

  entry_out.attr = inode->ToAttr();

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] lookup ({}/{}) version({}) ptr({}).", fs_id_, ctx.RequestId(),
                           trace.GetReqTypeInt(), duration.ElapsedUs(), parent, name, entry_out.attr.version(),
                           (void*)inode.get());

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::BatchCreate(Context& ctx, Ino parent, const std::vector<MkNodParam>& params,
                               EntriesWithPaOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  if (IsTrashInode(parent)) {
    return Status(pb::error::ENOT_SUPPORT, "cannot create in trash");
  }

  UpdateParentMemo(ctx.GetAncestors());

  auto& trace = ctx.GetTrace();
  const std::string& client_id = ctx.ClientId();
  const std::string& request_id = ctx.RequestId();

  InodeSPtr parent_inode;
  auto status = GetInode(ctx, parent, parent_inode);
  if (!status.ok()) return status;

  // check quota
  if (!quota_manager_.CheckQuota(trace, parent, 0, params.size())) {
    return Status(pb::error::EQUOTA_EXCEED, "exceed quota limit");
  }

  utils::Duration duration;

  std::vector<Inode::AttrEntry> attrs;
  attrs.reserve(params.size());
  std::vector<Dentry> dentries;
  dentries.reserve(params.size());
  std::vector<FileSessionSPtr> file_sessions;
  file_sessions.reserve(params.size());

  std::string names;
  for (const auto& param : params) {
    // check request
    if (param.name.empty()) {
      return Status(pb::error::EILLEGAL_PARAMTETER, "name is empty");
    }

    if (param.parent == 0) {
      return Status(pb::error::EILLEGAL_PARAMTETER, "invalid parent inode id");
    }

    Ino ino = 0;
    auto status = GenFileIno(ino);
    if (!status.ok()) return status;

    Inode::AttrEntry attr;
    attr.set_fs_id(fs_id_);
    attr.set_ino(ino);
    attr.set_length(0);
    attr.set_ctime(duration.StartNs());
    attr.set_mtime(duration.StartNs());
    attr.set_atime(duration.StartNs());
    attr.set_uid(param.uid);
    attr.set_gid(param.gid);
    attr.set_mode(param.mode);
    attr.set_nlink(1);
    attr.set_type(pb::mds::FileType::FILE);
    attr.set_rdev(param.rdev);
    attr.add_parents(param.parent);
    attr.set_version(1);

    attrs.push_back(attr);

    dentries.emplace_back(fs_id_, param.name, param.parent, ino, pb::mds::FileType::FILE, param.flag);

    FileSessionSPtr file_session = file_session_manager_.Create(ino, client_id, param.session_id);
    file_sessions.push_back(file_session);

    names += param.name + ",";
  }
  names.resize(names.size() - 1);

  trace.RecordElapsedTime("prepare");

  BatchCreateFileOperation operation(trace, parent_inode, dentries, attrs, file_sessions);

  status = RunOperation(&operation);

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] create {} finish, status({}).", fs_id_, ctx.RequestId(),
                           trace.GetReqTypeInt(), duration.ElapsedUs(), names, status.error_str());
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  auto& parent_attr_or_mutation = result.parent_attr_or_mutation;

  // add file session
  for (auto& file_session : file_sessions) file_session_manager_.Put(file_session);

  // update inode cache
  std::string reason = fmt::format("create.{}.{}.{}", request_id, parent, names);
  for (auto& attr : attrs) InsertInodeCache(attr, reason);

  // add dentry to partition
  for (auto& dentry : dentries) AddDentryToPartition(parent, dentry, parent_attr_or_mutation.ToAttrVersion());

  // update quota
  quota_manager_.AsyncUpdateFsUsage(0, params.size(), reason);
  quota_manager_.AsyncUpdateDirUsage(parent, 0, params.size(), reason);
  AsyncUpdateDirStat(parent, 0, static_cast<int64_t>(params.size()), 0, reason);

  // update parent memo
  for (auto& dentry : dentries) parent_memo_.Remeber(dentry.INo(), parent);

  // notify buddy
  AttrEntry last_parent_attr = parent_inode->ToAttr();
  if (operation.GetBatchIndex() == 0 && IsParentHashPartition()) {
    NotifyBuddyRefreshInode(last_parent_attr.parents(), parent_attr_or_mutation, reason);
  }

  // output
  entry_out.parent_attr = last_parent_attr;
  entry_out.attrs.swap(attrs);

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

// create file, need below steps:
// 1. create inode
// 2. create dentry and update parent inode(nlink/mtime/ctime)
Status FileSystem::MkNod(Context& ctx, const MkNodParam& param, EntryWithPaOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  if (IsTrashInode(param.parent)) {
    return Status(pb::error::ENOT_SUPPORT, "cannot create in trash");
  }

  // Populate the parent memo first so the trash check can avoid a KV walk.
  UpdateParentMemo(ctx.GetAncestors());

  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();
  Ino parent = param.parent;

  if (param.name.empty()) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "name is empty");
  }

  if (param.parent == 0) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "invalid parent inode id");
  }

  Ino ino = 0;
  auto status = GenFileIno(ino);
  if (!status.ok()) return status;
  trace.RecordElapsedTime("gen_ino");

  InodeSPtr parent_inode;
  status = GetInode(ctx, parent, parent_inode);
  if (!status.ok()) return status;

  // check quota
  if (!quota_manager_.CheckQuota(trace, param.parent, 0, 1)) {
    return Status(pb::error::EQUOTA_EXCEED, "exceed quota limit");
  }

  utils::Duration duration;

  // build inode
  Inode::AttrEntry attr;
  attr.set_fs_id(fs_id_);
  attr.set_ino(ino);
  attr.set_length(0);
  attr.set_ctime(duration.StartNs());
  attr.set_mtime(duration.StartNs());
  attr.set_atime(duration.StartNs());
  attr.set_uid(param.uid);
  attr.set_gid(param.gid);
  attr.set_mode(param.mode);
  attr.set_nlink(1);
  attr.set_type(pb::mds::FileType::FILE);
  attr.set_rdev(param.rdev);
  attr.add_parents(parent);
  attr.set_version(1);

  // build dentry
  Dentry dentry(fs_id_, param.name, parent, ino, pb::mds::FileType::FILE, param.flag);

  trace.RecordElapsedTime("prepare");

  std::string reason = fmt::format("mknod.{}.{}.{}", request_id, parent, param.name);

  // update backend store
  MkNodOperation operation(trace, parent_inode, dentry, attr);

  status = RunOperation(&operation);

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] mknod {} finish, status({}).", fs_id_, ctx.RequestId(),
                           trace.GetReqTypeInt(), duration.ElapsedUs(), param.name, status.error_str());
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  auto& parent_attr_or_mutation = result.parent_attr_or_mutation;

  // update inode cache
  InsertInodeCache(attr, reason);
  // add dentry to partition
  AttrEntry last_parent_attr = parent_inode->ToAttr();
  AddDentryToPartition(parent, dentry, parent_attr_or_mutation.ToAttrVersion());

  // update quota
  quota_manager_.AsyncUpdateFsUsage(0, 1, reason);
  quota_manager_.AsyncUpdateDirUsage(param.parent, 0, 1, reason);
  // update dir stat
  AsyncUpdateDirStat(param.parent, 0, 1, 0, reason);

  // update parent memo
  parent_memo_.Remeber(attr.ino(), param.parent);

  // notify buddy
  if (operation.GetBatchIndex() == 0 && IsParentHashPartition()) {
    NotifyBuddyRefreshInode(last_parent_attr.parents(), parent_attr_or_mutation, reason);
  }

  // set output
  entry_out.parent_attr = last_parent_attr;
  entry_out.attr.Swap(&attr);

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::BatchMkNod(Context& ctx, const std::vector<MkNodParam>& params, EntriesWithPaOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();
  Ino parent = params[0].parent;

  if (parent == 0) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "invalid parent inode id");
  }
  for (const auto& param : params) {
    if (param.name.empty()) {
      return Status(pb::error::EILLEGAL_PARAMTETER, "name is empty");
    }
  }

  UpdateParentMemo(ctx.GetAncestors());

  if (IsTrashInode(parent)) {
    return Status(pb::error::ENOT_SUPPORT, "cannot create in trash");
  }

  InodeSPtr parent_inode;
  auto status = GetInode(ctx, parent, parent_inode);
  if (!status.ok()) return status;

  // check quota
  if (!quota_manager_.CheckQuota(trace, parent, 0, 1)) {
    return Status(pb::error::EQUOTA_EXCEED, "exceed quota limit");
  }

  utils::Duration duration;

  std::string join_name;
  join_name.reserve(params.size() * 128);

  std::vector<Dentry> dentries;
  std::vector<Inode::AttrEntry> attrs;

  dentries.reserve(params.size());
  attrs.reserve(params.size());
  for (const auto& param : params) {
    join_name += param.name + ",";

    // generate inode id
    Ino ino = 0;
    auto status = GenFileIno(ino);
    if (!status.ok()) return status;

    // build inode
    Inode::AttrEntry attr;
    attr.set_fs_id(fs_id_);
    attr.set_ino(ino);
    attr.set_length(0);
    attr.set_ctime(duration.StartNs());
    attr.set_mtime(duration.StartNs());
    attr.set_atime(duration.StartNs());
    attr.set_uid(param.uid);
    attr.set_gid(param.gid);
    attr.set_mode(param.mode);
    attr.set_nlink(1);
    attr.set_type(pb::mds::FileType::FILE);
    attr.set_rdev(param.rdev);
    attr.add_parents(parent);
    attr.set_version(1);

    attrs.push_back(attr);

    // build dentry
    Dentry dentry(fs_id_, param.name, parent, ino, pb::mds::FileType::FILE, param.flag);
    dentries.push_back(std::move(dentry));
  }
  join_name.resize(join_name.size() - 1);  // remove last ','

  trace.RecordElapsedTime("prepare");

  // update backend store
  BatchMkNodOperation operation(trace, parent_inode, dentries, attrs);
  status = RunOperation(&operation);

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] mknod {}/{} finish, status({}).", fs_id_, ctx.RequestId(),
                           trace.GetReqTypeInt(), duration.ElapsedUs(), parent, join_name, status.error_str());
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  auto& parent_attr_or_mutation = result.parent_attr_or_mutation;

  // update inode cache
  std::string reason = fmt::format("batchmknod.{}.{}.{}", request_id, parent, join_name);
  AttrEntry last_parent_attr = parent_inode->ToAttr();
  for (const auto& attr : attrs) InsertInodeCache(attr, reason);

  // add dentry to partition
  for (const auto& dentry : dentries) AddDentryToPartition(parent, dentry, parent_attr_or_mutation.ToAttrVersion());

  // update quota
  quota_manager_.AsyncUpdateFsUsage(0, params.size(), reason);
  quota_manager_.AsyncUpdateDirUsage(parent, 0, params.size(), reason);
  // update dir stat
  AsyncUpdateDirStat(parent, 0, static_cast<int64_t>(params.size()), 0, reason);

  // update parent memo
  for (const auto& dentry : dentries) parent_memo_.Remeber(dentry.INo(), parent);

  // notify buddy
  if (operation.GetBatchIndex() == 0 && IsParentHashPartition()) {
    NotifyBuddyRefreshInode(last_parent_attr.parents(), parent_attr_or_mutation, reason);
  }

  // set output
  entry_out.parent_attr = last_parent_attr;
  entry_out.attrs.swap(attrs);

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::Open(Context& ctx, Ino ino, const OpenParam& param, EntryOutForOpen& out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  // O_ACCMODE	         0003
  // O_RDONLY	             00
  // O_WRONLY	             01
  // O_RDWR		             02
  // O_CREAT		         0100
  // O_TRUNC		        01000
  // O_APPEND		        02000
  // O_NONBLOCK	        04000
  // O_SYNC	         04010000
  // O_ASYNC	         020000
  uint32_t flags = param.flags;
  if ((flags & O_TRUNC) && !(flags & O_WRONLY || flags & O_RDWR)) {
    return Status(pb::error::ENO_PERMISSION, "O_TRUNC without O_WRONLY or O_RDWR");
  }

  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();
  const std::string& client_id = ctx.ClientId();
  const bool bypass_cache = ctx.IsBypassCache();

  const uint64_t chunk_size = fs_info_->GetChunkSize();

  utils::Duration duration;

  InodeSPtr inode;
  auto status = GetInode(ctx, ino, inode);
  if (!status.ok()) return status;

  if (inode->IsDeleted()) {
    return Status(pb::error::EDELETED, "file is deleted");
  }

  if ((flags & (O_WRONLY | O_RDWR | O_TRUNC | O_APPEND)) && IsInodeInTrash(inode)) {
    return Status(pb::error::ENOT_SUPPORT, "cannot open trashed inode for write");
  }

  // update parent memo
  UpdateParentMemo(ctx.GetAncestors());

  // get chunks from cache
  auto get_chunks_from_cache_fn = [&](std::vector<ChunkEntry>& chunks) {
    auto cache_chunks = chunk_cache_.Get(ino);
    uint32_t slice_num = 0;
    for (auto& chunk : cache_chunks) {
      // check chunk version
      auto it = param.chunk_version_map.find(chunk->index());
      if (it != param.chunk_version_map.end() && chunk->version() < it->second) {
        continue;
      }

      chunks.push_back(*chunk);

      slice_num += chunk->slices_size();
      if (slice_num >= FLAGS_mds_transfer_max_slice_num) break;
    }
  };

  auto is_completely_fn = [&](const std::vector<ChunkEntry>& chunks, uint64_t file_length) -> bool {
    uint32_t slice_num = 0;
    for (const auto& chunk : chunks) {
      slice_num += chunk.slices_size();
      if (slice_num >= FLAGS_mds_transfer_max_slice_num) return true;
    }

    if (file_length == 0) return true;

    uint64_t chunk_num = file_length % chunk_size == 0 ? file_length / chunk_size : (file_length / chunk_size) + 1;
    return chunks.size() >= chunk_num;
  };

  // decide fetch chunks from cache or store
  uint64_t file_length = inode->Length();
  std::vector<uint32_t> prefetch_chunks;
  std::string fetch_from("none");
  if (param.is_prefetch_chunk && ((flags & O_ACCMODE) == O_RDONLY || flags & O_RDWR) && !(flags & O_TRUNC)) {
    fetch_from = "cache";
    if (!bypass_cache) {
      // priority take from cache
      get_chunks_from_cache_fn(out.chunks);
    }

    // if not enough then fetch from store
    if (!is_completely_fn(out.chunks, file_length)) {
      out.chunks.clear();
      fetch_from = "store";
      uint32_t chunk_index = 0;
      for (uint64_t offset = 0; offset < file_length; offset += chunk_size) {
        prefetch_chunks.push_back(chunk_index++);
        if (chunk_index >= FLAGS_mds_prefetch_chunk_num) break;
      }

    } else {
      trace.SetHitChunk();
    }
  }

  FileSessionSPtr file_session = file_session_manager_.Create(ino, client_id, param.session_id);

  OpenFileOperation operation(trace, flags, *file_session, chunk_size, prefetch_chunks);

  trace.RecordElapsedTime("prepare");

  status = RunOperation(&operation);

  auto& result = operation.GetResult();
  auto& attr = result.attr;
  int64_t delta_bytes = result.delta_bytes;
  auto& chunks = result.chunks;

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}.{}][{}us] open {} finish, flags({:o}:{}) fetch_chunk({}:{}) status({}).",
                           fs_id_, ino, ctx.RequestId(), trace.GetReqTypeInt(), duration.ElapsedUs(), param.session_id,
                           flags, dingofs::Helper::DescOpenFlags(flags), fetch_from,
                           out.chunks.empty() ? chunks.size() : out.chunks.size(), status.error_str());

  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  if (IsDeleted(attr)) {
    return Status(pb::error::EDELETED, "file is deleted");
  }

  // add file session
  std::string reason = fmt::format("open.{}.{}", request_id, ino);
  bool put_success = file_session_manager_.Put(file_session);
  if (put_success && delta_bytes != 0) {
    // update quota and dir stat
    quota_manager_.AsyncUpdateFsUsage(delta_bytes, 0, reason);
    for (const auto& parent : attr.parents()) {
      quota_manager_.AsyncUpdateDirUsage(parent, delta_bytes, 0, reason);
      AsyncUpdateDirStat(parent, delta_bytes, 0, 0, reason);
    }
  }

  // update inode cache
  UpsertInodeCache(attr, reason);

  // update chunk cache
  for (const auto& chunk : chunks) chunk_cache_.PutIf(ino, chunk);

  // set output
  out.attr = attr;
  for (const auto& chunk : chunks) out.chunks.push_back(chunk);

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::Release(Context& ctx, Ino ino, const std::string& session_id) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();

  utils::Duration duration;

  CloseFileOperation operation(trace, fs_id_, ino, session_id);

  trace.RecordElapsedTime("prepare");

  auto status = RunOperation(&operation);
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] release finish, ino({}) session_id({}) status({}).", fs_id_,
                           ctx.RequestId(), trace.GetReqTypeInt(), duration.ElapsedUs(), ino, session_id,
                           status.error_str());

  // delete file session
  file_session_manager_.Delete(ino, session_id);

  // delete inode cache if nlink == 0
  InodeSPtr inode;
  GetInode(ctx, ino, inode);
  if (inode != nullptr && inode->IsDeleted()) DeleteInodeFromCache(ino);

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::FlushFile(Context& ctx, Ino ino, const FlushFileParam& param, EntryWithFileChangeOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();

  utils::Duration duration;

  InodeSPtr inode;
  auto status = GetInode(ctx, ino, inode);
  if (!status.ok()) return status;

  // update parent memo
  UpdateParentMemo(ctx.GetAncestors());

  FlushFileOperation::ExtraParam extra_param;
  extra_param.length = param.length;
  extra_param.chunk_size = fs_info_->GetChunkSize();

  if (param.length > inode->Length() && inode->Nlink() > 0) {
    // check quota
    if (!quota_manager_.CheckQuota(trace, ino, param.length - inode->Length(), 0)) {
      return Status(pb::error::EQUOTA_EXCEED, "exceed quota limit");
    }
  }

  trace.RecordElapsedTime("prepare");

  FlushFileOperation operation(trace, fs_id_, ino, extra_param);

  status = RunOperation(&operation);
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  auto& attr = result.attr;
  int64_t delta_bytes = result.delta_bytes;

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}.{}][{}us] flush file finish, delta_bytes({}) version({}) status({}).", fs_id_,
                           ino, ctx.RequestId(), trace.GetReqTypeInt(), duration.ElapsedUs(), delta_bytes,
                           attr.version(), status.error_str());

  // update quota and dir stat
  std::string reason = fmt::format("flushfile.{}.{}", request_id, ino);
  if (delta_bytes != 0 && attr.nlink() > 0) {
    quota_manager_.AsyncUpdateFsUsage(delta_bytes, 0, reason);

    for (const auto& parent : attr.parents()) {
      quota_manager_.AsyncUpdateDirUsage(parent, delta_bytes, 0, reason);
      AsyncUpdateDirStat(parent, delta_bytes, 0, 0, reason);
    }
  }

  // update inode cache
  UpsertInodeCache(attr, reason);

  // set output
  entry_out.attr = attr;
  entry_out.expand_file = (delta_bytes > 0) ? true : false;

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::RollbackFile(Context& ctx, Ino ino, const RollbackFileParam& param,
                                EntryWithFileChangeOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();

  utils::Duration duration;

  InodeSPtr inode;
  auto status = GetInode(ctx, ino, inode);
  if (!status.ok()) return status;

  // update parent memo
  UpdateParentMemo(ctx.GetAncestors());

  RollbackFileOperation::ExtraParam extra_param;
  extra_param.last_write_length = param.last_write_length;
  extra_param.rollback_to_length = param.rollback_to_length;
  extra_param.chunk_size = fs_info_->GetChunkSize();

  trace.RecordElapsedTime("prepare");

  RollbackFileOperation operation(trace, fs_id_, ino, extra_param);

  status = RunOperation(&operation);
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  auto& attr = result.attr;
  int64_t delta_bytes = result.delta_bytes;
  auto& effected_chunks = result.effected_chunks;

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}.{}][{}us] rollback file finish, delta_bytes({}) version({}) status({}).",
                           fs_id_, ino, ctx.RequestId(), trace.GetReqTypeInt(), duration.ElapsedUs(), delta_bytes,
                           attr.version(), status.error_str());

  // update quota and dir stat
  std::string reason = fmt::format("rollbackfile.{}.{}", request_id, ino);
  if (delta_bytes != 0 && attr.nlink() > 0) {
    quota_manager_.AsyncUpdateFsUsage(delta_bytes, 0, reason);

    for (const auto& parent : attr.parents()) {
      quota_manager_.AsyncUpdateDirUsage(parent, delta_bytes, 0, reason);
      AsyncUpdateDirStat(parent, delta_bytes, 0, 0, reason);
    }
  }

  // update chunk cache
  for (auto& chunk : effected_chunks) chunk_cache_.PutIf(ino, std::move(chunk));

  // update inode cache
  UpsertInodeCache(attr, reason);

  // set output
  entry_out.attr = attr;
  entry_out.shrink_file = (delta_bytes < 0) ? true : false;

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

void FileSystem::AsyncKeepAliveFileSession(const std::vector<FileSessionParam>& file_sessions) {
  struct Param {
    FileSystem& filesystem;
    uint32_t fs_id;
    const std::vector<FileSessionParam> file_sessions;

    Param(FileSystem& filesystem, uint32_t fs_id, const std::vector<FileSessionParam>& file_sessions)
        : filesystem(filesystem), fs_id(fs_id), file_sessions(file_sessions) {}
  };

  // async close file
  Param* param = new Param(*this, fs_id_, file_sessions);

  bthread_t tid;
  const bthread_attr_t attr = BTHREAD_ATTR_NORMAL;
  int ret = bthread_start_background(
      &tid, &attr,
      [](void* arg) -> void* {
        Param* param = static_cast<Param*>(arg);
        uint32_t fs_id = param->fs_id;

        std::string ino_str;
        Trace trace;
        KeepAliveFileSessionOperation::Param op_param;
        for (const auto& file_session : param->file_sessions) {
          KeepAliveFileSessionOperation::Param::FileSession op_file_session;
          op_file_session.ino = file_session.ino();
          op_file_session.session_ids = ::dingofs::Helper::PbRepeatedToVector(file_session.session_ids());
          op_param.file_sessions.push_back(std::move(op_file_session));
          ino_str += fmt::format("{},", file_session.ino());
        }
        ino_str.resize(ino_str.size() - 1);  // remove last ','

        KeepAliveFileSessionOperation operation(trace, fs_id, op_param);

        auto status = param->filesystem.RunOperation(&operation);
        LOG_DEBUG << fmt::format("[meta.fs.{}] keep alive file session finish, ino({}), status({}).", fs_id, ino_str,
                                 status.error_str());

        delete param;

        return nullptr;
      },
      param);
  if (ret != 0) {
    delete param;
    LOG(FATAL) << fmt::format("[meta.fs.{}] start bthread fail, error({}).", fs_id_, strerror(ret));
  }
}

// create directory, need below steps:
// 1. create inode
// 2. create dentry and update parent inode(nlink/mtime/ctime)
Status FileSystem::MkDir(Context& ctx, const MkDirParam& param, EntryWithPaOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  UpdateParentMemo(ctx.GetAncestors());

  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();
  Ino parent = param.parent;

  if (param.name.empty()) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "name is empty.");
  }
  if (parent == 0) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "invalid parent inode id.");
  }
  if (IsTrashInode(parent)) {
    return Status(pb::error::ENOT_SUPPORT, "cannot create in trash");
  }

  Ino ino = 0;
  auto status = GenDirIno(ino);
  if (!status.ok()) return status;
  trace.RecordElapsedTime("gen_ino");

  // check quota
  if (!quota_manager_.CheckQuota(trace, param.parent, 0, 1)) {
    return Status(pb::error::EQUOTA_EXCEED, "exceed quota limit");
  }

  // build inode
  utils::Duration duration;

  Inode::AttrEntry attr;
  attr.set_fs_id(fs_id_);
  attr.set_ino(ino);
  attr.set_length(4096);
  attr.set_ctime(duration.StartNs());
  attr.set_mtime(duration.StartNs());
  attr.set_atime(duration.StartNs());
  attr.set_uid(param.uid);
  attr.set_gid(param.gid);
  attr.set_mode(S_IFDIR | param.mode);
  attr.set_nlink(kEmptyDirMinLinkNum);
  attr.set_type(pb::mds::FileType::DIRECTORY);
  attr.set_rdev(param.rdev);
  attr.add_parents(parent);
  attr.set_version(1);

  // build dentry
  Dentry dentry(fs_id_, param.name, parent, ino, pb::mds::FileType::DIRECTORY, param.flag);

  // update backend store
  MkDirOperation operation(trace, dentry, attr);

  trace.RecordElapsedTime("prepare");

  status = RunOperation(&operation);

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] mkdir {} finish, status({}).", fs_id_, ctx.RequestId(),
                           trace.GetReqTypeInt(), duration.ElapsedUs(), param.name, status.error_str());
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  auto& parent_attr = result.parent_attr;

  // update inode cache
  std::string reason = fmt::format("mkdir.{}.{}.{}", request_id, parent, param.name);
  InsertInodeCache(attr, reason);
  InodeSPtr last_parent_inode = UpsertInodeCache(parent_attr, reason);

  trace.RecordElapsedTime("post_inode");
  // add dentry to partition
  AttrVersion parent_attr_version(parent_attr.version());
  AddDentryToPartition(parent, dentry, parent_attr_version);

  trace.RecordElapsedTime("post_dentry");

  // update quota
  quota_manager_.AsyncUpdateFsUsage(0, 1, reason);
  quota_manager_.AsyncUpdateDirUsage(param.parent, 0, 1, reason);
  // update dir stat
  AsyncUpdateDirStat(param.parent, 0, 1, 1, reason);

  trace.RecordElapsedTime("post_quota");

  // update parent memo
  parent_memo_.Remeber(attr.ino(), param.parent);

  // notify buddy
  if (operation.GetBatchIndex() == 0 && IsParentHashPartition()) {
    NotifyBuddyRefreshInode(parent_attr, reason);
  }

  // set output
  entry_out.parent_attr = last_parent_inode->ToAttr();
  entry_out.attr.Swap(&attr);

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::BatchMkDir(Context& ctx, const std::vector<MkDirParam>& params, EntriesWithPaOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();
  Ino parent = params[0].parent;

  if (parent == 0) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "invalid parent inode id.");
  }
  if (IsTrashInode(parent)) {
    return Status(pb::error::ENOT_SUPPORT, "cannot create in trash");
  }
  for (const auto& param : params) {
    if (param.name.empty()) {
      return Status(pb::error::EILLEGAL_PARAMTETER, "name is empty.");
    }
  }

  UpdateParentMemo(ctx.GetAncestors());

  Ino ino = 0;
  auto status = GenDirIno(ino);
  if (!status.ok()) return status;
  trace.RecordElapsedTime("gen_ino");

  // check quota
  if (!quota_manager_.CheckQuota(trace, parent, 0, 1)) {
    return Status(pb::error::EQUOTA_EXCEED, "exceed quota limit");
  }

  // build inode
  utils::Duration duration;

  std::string join_name;
  join_name.reserve(params.size() * 128);

  std::vector<Dentry> dentries;
  std::vector<Inode::AttrEntry> attrs;

  dentries.reserve(params.size());
  attrs.reserve(params.size());
  for (const auto& param : params) {
    join_name += param.name + ",";

    Inode::AttrEntry attr;
    attr.set_fs_id(fs_id_);
    attr.set_ino(ino);
    attr.set_length(4096);
    attr.set_ctime(duration.StartNs());
    attr.set_mtime(duration.StartNs());
    attr.set_atime(duration.StartNs());
    attr.set_uid(param.uid);
    attr.set_gid(param.gid);
    attr.set_mode(S_IFDIR | param.mode);
    attr.set_nlink(kEmptyDirMinLinkNum);
    attr.set_type(pb::mds::FileType::DIRECTORY);
    attr.set_rdev(param.rdev);
    attr.add_parents(parent);
    attr.set_version(1);

    attrs.push_back(attr);

    // build dentry
    Dentry dentry(fs_id_, param.name, parent, ino, pb::mds::FileType::DIRECTORY, param.flag);
    dentries.push_back(std::move(dentry));
  }
  join_name.resize(join_name.size() - 1);

  // update backend store
  BatchMkDirOperation operation(trace, dentries, attrs);

  trace.RecordElapsedTime("prepare");

  status = RunOperation(&operation);

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] mkdir {}/{} finish, status({}).", fs_id_, ctx.RequestId(),
                           trace.GetReqTypeInt(), duration.ElapsedUs(), parent, join_name, status.error_str());
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  auto& parent_attr = result.parent_attr;

  // update inode cache
  std::string reason = fmt::format("batchmkdir.{}.{}.{}", request_id, parent, join_name);
  for (auto& attr : attrs) InsertInodeCache(attr, reason);
  InodeSPtr last_parent_inode = UpsertInodeCache(parent_attr, reason);
  // add dentry to partition
  AttrVersion parent_attr_version(parent_attr.version());
  for (auto& dentry : dentries) AddDentryToPartition(parent, dentry, parent_attr_version);

  // update quota
  quota_manager_.AsyncUpdateFsUsage(0, params.size(), reason);
  quota_manager_.AsyncUpdateDirUsage(parent, 0, params.size(), reason);
  // update dir stat
  AsyncUpdateDirStat(parent, 0, static_cast<int64_t>(params.size()), static_cast<int64_t>(params.size()), reason);

  // update parent memo
  for (const auto& dentry : dentries) parent_memo_.Remeber(dentry.INo(), dentry.ParentIno());

  // notify buddy
  if (operation.GetBatchIndex() == 0 && IsParentHashPartition()) {
    NotifyBuddyRefreshInode(parent_attr, reason);
  }

  // set output
  entry_out.parent_attr = last_parent_inode->ToAttr();
  entry_out.attrs.swap(attrs);

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::RmDir(Context& ctx, Ino parent, const std::string& name, EntryWithPaOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  if (parent == kRootIno && name == kTrashName) {
    return Status(pb::error::ENOT_SUPPORT, "cannot rmdir .trash directory");
  }
  if (parent == kTrashInodeId) {
    return Status(pb::error::ENOT_SUPPORT, "cannot rmdir trash hour buckets");
  }

  const bool is_trash_cleanup = IsTrashBucketChild(parent);
  if (is_trash_cleanup && ctx.Uid() != 0) {
    return Status(pb::error::ENO_PERMISSION, "manual trash cleanup requires root");
  }

  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();

  // update parent memo
  UpdateParentMemo(ctx.GetAncestors());

  utils::Duration duration;

  // Build trash-move inputs. Skip entirely for manual trash cleanup so the
  // operation goes down the plain-delete path (no trash re-wrap of an
  // already-trashed entry).
  TrashMove trash;
  if (!is_trash_cleanup) trash = BuildTrashMove(parent);

  const bool enable_trash = trash.Enabled();
  const bool immediate_trash_quota = IsImmediateTrashQuota();

  Status status;
  // Resolve the dentry upstream so RmDirOperation can prefetch the child
  // inode in the same BatchGet (mirrors FileSystem::UnLink). Without this,
  // the op would have to issue an extra Get to discover child_ino from the
  // dentry value before it could read/rewrite child attrs.
  Dentry pre_dentry;
  if (enable_trash) {
    PartitionPtr partition;
    status = GetPartition(ctx, parent, partition);
    if (!status.ok()) return status;
    status = partition->Get(name, pre_dentry);
    if (!status.ok()) return status;
  }

  RmDirOperation operation(trace, fs_id_, parent, name, pre_dentry.INo(), trash);

  trace.RecordElapsedTime("prepare");

  status = RunOperation(&operation);

  auto& result = operation.GetResult();

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] rmdir {}/{} finish, trash({},{}) status({}).", fs_id_, ctx.RequestId(),
                           trace.GetReqTypeInt(), duration.ElapsedUs(), parent, name, enable_trash,
                           immediate_trash_quota, status.error_str());

  trace.RecordElapsedTime("resume");
  if (!status.ok()) return status;

  auto& parent_attr = result.parent_attr;
  auto& dentry = result.dentry;

  // update  inodecache
  std::string reason = fmt::format("rmdir.{}.{}.{}", request_id, parent, name);
  InodeSPtr last_parent_inode = UpsertInodeCache(parent_attr, reason);
  // delete dentry from partition
  AttrVersion parent_attr_version(parent_attr.version());
  DeleteDentryFromPartition(parent, name, parent_attr_version);
  if (enable_trash) {
    // Refresh child inode cache so immutability gates (CheckCreateInTrash etc.)
    // see parents=[trash_ino] on the hot path instead of a stale [orig_parent].
    UpsertInodeCache(result.child_attr, reason);
    RecordTrashMoveOutcome(trash.bucket_ino);
  }

  // update quota:
  //  - plain rmdir: debit fs-level + per-dir + drop the rmdir'd dir's quota.
  //  - trash-rmdir with immediate_trash_quota: debit per-dir inode count
  //    immediately. Do NOT drop the dir's own quota config (restore must
  //    preserve it) and do NOT debit fs-level (that's GC-driven on final
  //    BatchTrashUnlinkOperation).
  //  - trash-rmdir without immediate_trash_quota: defer everything to
  //    CleanTrashTask (restored dirs keep their original quota config).
  //  - manual trash cleanup: walk ancestors from origin_parent (parsed out of
  //    the trash entry name) for per-dir quota; UpdateDirUsage is fail-soft on
  //    missing ancestors. With immediate_trash_quota, the per-dir debit
  //    already happened at trash-move; skip it here.
  if (is_trash_cleanup) {
    // trash rmdir
    Ino origin_parent = ParseTrashEntryName(name);
    if (!immediate_trash_quota && origin_parent != 0) {
      quota_manager_.AsyncUpdateDirUsage(origin_parent, 0, -1, reason);
    }

  } else {
    // plain rmdir
    if (enable_trash) {
      if (immediate_trash_quota) quota_manager_.AsyncUpdateDirUsage(parent, 0, -1, reason);

    } else {
      quota_manager_.AsyncUpdateFsUsage(0, -1, reason);
      quota_manager_.AsyncUpdateDirUsage(parent, 0, -1, reason);
      quota_manager_.AsyncDeleteDirQuota(dentry.ino());
    }

    AsyncUpdateDirStat(parent, 0, -1, -1, reason);
  }

  // update parent memo
  parent_memo_.Forget(dentry.ino());
  if (!enable_trash) DeleteInodeFromCache(dentry.ino());

  // notify buddy
  if (IsParentHashPartition()) {
    NotifyBuddyRefreshInode(parent_attr, reason);
    NotifyBuddyCleanPartitionCache(dentry.ino(), reason);

  } else {
    partition_cache_.Delete(dentry.ino());
  }

  // set output
  entry_out.attr.set_ino(dentry.ino());
  entry_out.parent_attr = last_parent_inode->ToAttr();

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::ReadDir(Context& ctx, Ino ino, const std::string& last_name, uint32_t limit, bool with_attr,
                           std::vector<EntryWithNameOut>& entry_outs) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();

  utils::Duration duration;

  std::vector<Dentry> dentries;
  Status status;
  if (ctx.IsBypassCache()) {
    status = ListDentryFromStore(ino, last_name, limit, /*is_only_dir=*/false, dentries);
  } else {
    PartitionPtr partition;
    status = GetPartition(ctx, ino, partition);
    if (!status.ok()) return status;
    status = partition->Scan(ctx.RequestId(), last_name, limit, false, dentries);
  }
  if (!status.ok()) return status;
  trace.RecordElapsedTime("prepare");

  entry_outs.reserve(dentries.size());

  std::vector<Ino> warmup_inoes;
  for (auto& dentry : dentries) {
    EntryWithNameOut entry_out;
    entry_out.name = dentry.Name();
    entry_out.attr.set_ino(dentry.INo());

    if (with_attr) {
      // need inode attr
      InodeSPtr inode;
      status = GetInode(ctx, 0, dentry.INo(), inode);
      if (!status.ok()) {
        if (status.error_code() == pb::error::ENOT_FOUND) {
          LOG(WARNING) << fmt::format("[fs.{}.{}.{}] get inode fail, dentry({}/{}) status({}).", fs_id_, ino,
                                      ctx.RequestId(), dentry.Name(), dentry.INo(), status.error_str());
          continue;
        }

        LOG(ERROR) << fmt::format("[fs.{}.{}.{}] get inode fail, dentry({}/{}) status({}).", fs_id_, ino,
                                  ctx.RequestId(), dentry.Name(), dentry.INo(), status.error_str());

        return status;
      }

      entry_out.attr = inode->ToAttr();

      // warmup small file chunks in cache
      if (IsFile(dentry.INo()) && dingofs::Helper::IsSmallFile(entry_out.attr.length()) &&
          !chunk_cache_.IsExist(dentry.INo())) {
        // just first chunk because small file
        warmup_inoes.push_back(dentry.INo());
      }
    }

    entry_outs.push_back(std::move(entry_out));
  }

  if (!warmup_inoes.empty()) {
    warmup_processor_->Execute(WarmupChunkTask::Param{.fs = GetSelfPtr(), .inoes = warmup_inoes});
  }

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] readdir {}/{} finish, dentries({}).", fs_id_, ctx.RequestId(),
                           trace.GetReqTypeInt(), duration.ElapsedUs(), ino, last_name, entry_outs.size());

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

// create hard link for file
// 1. create dentry and update parent inode(nlink/mtime/ctime)
// 2. update inode(mtime/ctime/nlink)
Status FileSystem::Link(Context& ctx, Ino ino, Ino new_parent, const std::string& new_name, EntryWithPaOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  if (IsTrashInode(ino) || IsTrashInode(new_parent)) {
    return Status(pb::error::ENOT_SUPPORT, "cannot link in trash");
  }

  UpdateParentMemo(ctx.GetAncestors());

  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();

  const uint32_t fs_id = FsId();

  InodeSPtr parent_inode;
  auto status = GetInode(ctx, new_parent, parent_inode);
  if (!status.ok()) return status;

  InodeSPtr inode;
  status = GetInode(ctx, ino, inode);
  if (!status.ok()) return status;

  // check quota
  if (!quota_manager_.CheckQuota(trace, new_parent, 0, 1)) {
    return Status(pb::error::EQUOTA_EXCEED, "exceed quota limit");
  }

  // build dentry
  Dentry dentry(fs_id, new_name, new_parent, ino, pb::mds::FileType::FILE, 0);

  // update backend store
  utils::Duration duration;

  HardLinkOperation operation(trace, parent_inode, dentry);
  trace.RecordElapsedTime("prepare");

  status = RunOperation(&operation);

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] link {} -> {}/{} finish, status({}).", fs_id, ctx.RequestId(),
                           trace.GetReqTypeInt(), duration.ElapsedUs(), ino, new_parent, new_name, status.error_str());
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  auto& parent_attr_or_mutation = result.parent_attr_or_mutation;
  auto& attr = result.child_attr;

  std::string reason = fmt::format("link.{}.{}.{}.{}", request_id, ino, new_parent, new_name);

  // update inode cache
  InsertInodeCache(attr, reason);
  // add dentry to partition
  AddDentryToPartition(new_parent, dentry, parent_attr_or_mutation.ToAttrVersion());

  // update quota
  quota_manager_.AsyncUpdateDirUsage(new_parent, attr.length(), 1, reason);
  // update dir stat
  AsyncUpdateDirStat(new_parent, attr.type() == pb::mds::FileType::FILE ? static_cast<int64_t>(attr.length()) : 0, 1, 0,
                     reason);

  // notify buddy
  AttrEntry last_parent_attr = parent_inode->ToAttr();
  if (operation.GetBatchIndex() == 0 && IsParentHashPartition()) {
    NotifyBuddyRefreshInode(last_parent_attr.parents(), parent_attr_or_mutation, reason);
  }

  // set output
  entry_out.parent_attr = last_parent_attr;
  entry_out.attr.Swap(&attr);

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

// delete hard link for file
// 1. delete dentry and update parent inode(nlink/mtime/ctime)
// 3. update inode(nlink/mtime/ctime)
Status FileSystem::UnLink(Context& ctx, Ino parent, const std::string& name, EntryWithPaOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  if (parent == kRootIno && name == kTrashName) {
    return Status(pb::error::ENOT_SUPPORT, "cannot unlink .trash directory");
  }

  const bool is_trash_cleanup = IsTrashBucketChild(parent);
  if (is_trash_cleanup && ctx.Uid() != 0) {
    return Status(pb::error::ENO_PERMISSION, "manual trash cleanup requires root");
  }

  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();

  PartitionPtr partition;
  auto status = GetPartition(ctx, parent, partition);
  if (!status.ok()) return status;

  Dentry dentry;
  status = partition->Get(name, dentry);
  if (!status.ok()) return status;

  if (dentry.Type() == pb::mds::FileType::DIRECTORY) {
    return Status(pb::error::ENOT_FILE, "directory not allow unlink");
  }

  // get parent inode
  InodeSPtr parent_inode;
  status = GetInode(ctx, parent, parent_inode);
  if (!status.ok()) return status;

  // update parent memo
  UpdateParentMemo(ctx.GetAncestors());

  utils::Duration duration;

  // Manual trash cleanup skips trash entirely so a grafted-subtree unlink
  // permanently deletes (rather than re-wrapping a trashed entry).
  TrashMove trash;
  if (!is_trash_cleanup) trash = BuildTrashMove(parent);

  const bool enable_trash = trash.Enabled();
  const bool immediate_trash_quota = IsImmediateTrashQuota();

  UnlinkOperation operation(trace, parent_inode, dentry, trash);
  trace.RecordElapsedTime("prepare");

  status = RunOperation(&operation);

  auto& result = operation.GetResult();
  auto& parent_attr_or_mutation = result.parent_attr_or_mutation;
  auto& attr = result.child_attr;

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] unlink {}/{} finish, nlink({}) trash({},{}) status({}).", fs_id_,
                           ctx.RequestId(), trace.GetReqTypeInt(), duration.ElapsedUs(), parent, name, attr.nlink(),
                           enable_trash, immediate_trash_quota, status.error_str());
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  std::string reason = fmt::format("unlink.{}.{}.{}", request_id, parent, name);

  // update inode cache
  UpsertInodeCache(attr, reason);
  // delete dentry from partition
  AttrEntry last_parent_attr = parent_inode->ToAttr();
  DeleteDentryFromPartition(parent, name, parent_attr_or_mutation.ToAttrVersion());

  // update quota:
  //  - plain unlink: debit fs-level + per-dir immediately.
  //  - trash-unlink with immediate_trash_quota: debit per-dir of `parent`
  //    immediately; fs-level stays deferred (nlink preserved at trash-move).
  //  - trash-unlink without immediate_trash_quota: defer everything to
  //    CleanTrashTask (see gc.cc).
  const int64_t delta_bytes = (attr.type() == pb::mds::FILE) ? static_cast<int64_t>(attr.length()) : 0;
  if (is_trash_cleanup) {
    // trash unlink
    if (IsDeleted(attr)) quota_manager_.UpdateFsUsage(-delta_bytes, -1, reason);

    Ino origin_parent = ParseTrashEntryName(name);
    if (!immediate_trash_quota && origin_parent != 0) {
      quota_manager_.AsyncUpdateDirUsage(origin_parent, -delta_bytes, -1, reason);
    }

  } else {
    // plain unlink
    if (enable_trash) {
      if (immediate_trash_quota) quota_manager_.AsyncUpdateDirUsage(parent, -delta_bytes, -1, reason);

    } else {
      if (IsDeleted(attr)) quota_manager_.UpdateFsUsage(-delta_bytes, -1, reason);
      quota_manager_.AsyncUpdateDirUsage(parent, -delta_bytes, -1, reason);
    }

    // dir-stat: debit `parent` at dentry-move time (see AsyncUpdateDirStat docs).
    AsyncUpdateDirStat(parent, -delta_bytes, -1, 0, reason);
  }

  if (IsDeleted(attr)) chunk_cache_.Delete(attr.ino());

  if (enable_trash) RecordTrashMoveOutcome(trash.bucket_ino);

  // notify buddy
  if (operation.GetBatchIndex() == 0 && IsParentHashPartition()) {
    NotifyBuddyRefreshInode(last_parent_attr.parents(), parent_attr_or_mutation, reason);
  }

  // set output
  entry_out.parent_attr = last_parent_attr;
  entry_out.attr.Swap(&attr);

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::BatchUnLink(Context& ctx, Ino parent, const std::vector<std::string>& names,
                               EntriesWithPaOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  const bool is_trash_cleanup = IsTrashBucketChild(parent);
  if (is_trash_cleanup && ctx.Uid() != 0) {
    return Status(pb::error::ENO_PERMISSION, "manual trash cleanup requires root");
  }

  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();

  std::string join_name;
  join_name.reserve(names.size() * 128);

  PartitionPtr partition;
  auto status = GetPartition(ctx, parent, partition);
  if (!status.ok()) return status;

  // get dentry
  std::vector<Dentry> dentries;
  dentries.reserve(names.size());
  for (const auto& name : names) {
    Dentry dentry;
    status = partition->Get(name, dentry);
    if (!status.ok()) return status;

    if (dentry.Type() == pb::mds::FileType::DIRECTORY) {
      return Status(pb::error::ENOT_FILE, "directory not allow unlink");
    }

    join_name += name + ",";
    dentries.push_back(std::move(dentry));
  }
  join_name.resize(join_name.size() - 1);

  // get parent inode
  InodeSPtr parent_inode;
  status = GetInode(ctx, parent, parent_inode);
  if (!status.ok()) return status;

  // update parent memo
  UpdateParentMemo(ctx.GetAncestors());

  utils::Duration duration;

  // Manual cleanup skips trash entirely so grafted-subtree batch removes
  // are permanent.
  TrashMove trash;
  if (!is_trash_cleanup) trash = BuildTrashMove(parent);

  const bool enable_trash = trash.Enabled();
  const bool immediate_trash_quota = IsImmediateTrashQuota();

  // update backend store
  BatchUnlinkOperation operation(trace, parent_inode, dentries, trash);

  trace.RecordElapsedTime("prepare");

  status = RunOperation(&operation);

  auto& result = operation.GetResult();
  auto& parent_attr_or_mutation = result.parent_attr_or_mutation;
  auto& child_attrs = result.child_attrs;

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] unlink {}/{} finish, trash({},{}) status({}).", fs_id_, ctx.RequestId(),
                           trace.GetReqTypeInt(), duration.ElapsedUs(), parent, join_name, enable_trash,
                           immediate_trash_quota, status.error_str());
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  std::string reason = fmt::format("unlink.{}.{}.{}", request_id, parent, join_name);

  // update inode cache
  for (const auto& attr : child_attrs) UpsertInodeCache(attr, reason);
  // delete dentry from partition
  AttrEntry last_parent_attr = parent_inode->ToAttr();
  DeleteDentryFromPartition(parent, names, parent_attr_or_mutation.ToAttrVersion());

  if (enable_trash) RecordTrashMoveOutcome(trash.bucket_ino);

  // Quota: same matrix as UnLink, applied per-child. Manual-cleanup parses
  // the per-entry origin parent from names[i] (trash entry name encoding).
  // dir-stat: accumulate all removed children's deltas and apply once (one lock
  // acquisition) after the loop. See AsyncUpdateDirStat docs for trash policy.
  DirStatDelta dir_stat_delta;
  for (size_t i = 0; i < child_attrs.size(); ++i) {
    const auto& attr = child_attrs[i];
    const int64_t delta_bytes = attr.type() == pb::mds::FILE ? static_cast<int64_t>(attr.length()) : 0;

    if (is_trash_cleanup) {
      // trash unlink
      if (IsDeleted(attr)) quota_manager_.UpdateFsUsage(-delta_bytes, -1, reason);

      Ino origin_parent = ParseTrashEntryName(names[i]);
      if (!immediate_trash_quota && origin_parent != 0) {
        quota_manager_.AsyncUpdateDirUsage(origin_parent, -delta_bytes, -1, reason);
      }

    } else {
      // plain unlink
      if (enable_trash) {
        if (immediate_trash_quota) quota_manager_.AsyncUpdateDirUsage(parent, -delta_bytes, -1, reason);

      } else {
        if (IsDeleted(attr)) quota_manager_.UpdateFsUsage(-delta_bytes, -1, reason);
        quota_manager_.AsyncUpdateDirUsage(parent, -delta_bytes, -1, reason);
      }

      dir_stat_delta.length -= delta_bytes;
      dir_stat_delta.inodes -= 1;
    }

    if (IsDeleted(attr)) chunk_cache_.Delete(attr.ino());
  }
  if (dir_stat_delta.inodes != 0) {
    AsyncUpdateDirStat(parent, dir_stat_delta.length, dir_stat_delta.inodes, 0, reason);
  }

  // notify buddy
  if (operation.GetBatchIndex() == 0 && IsParentHashPartition()) {
    NotifyBuddyRefreshInode(last_parent_attr.parents(), parent_attr_or_mutation, reason);
  }

  // set output
  entry_out.parent_attr = last_parent_attr;
  entry_out.attrs.swap(child_attrs);

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

// create symbol link
// 1. create inode
// 2. create dentry
// 3. update parent inode mtime/ctime/nlink
Status FileSystem::Symlink(Context& ctx, const std::string& symlink, Ino new_parent, const std::string& new_name,
                           uint32_t uid, uint32_t gid, EntryWithPaOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  if (new_parent == 0) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "Invalid parent param.");
  }
  if (IsInvalidName(new_name)) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "Invalid name param.");
  }
  if (IsTrashInode(new_parent)) {
    return Status(pb::error::ENOT_SUPPORT, "cannot smylink in trash");
  }

  UpdateParentMemo(ctx.GetAncestors());

  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();

  Ino ino = 0;
  auto status = GenFileIno(ino);
  if (!status.ok()) return status;
  trace.RecordElapsedTime("gen_ino");

  InodeSPtr parent_inode;
  status = GetInode(ctx, new_parent, parent_inode);
  if (!status.ok()) return status;

  // check quota
  if (!quota_manager_.CheckQuota(trace, new_parent, 0, 1)) {
    return Status(pb::error::EQUOTA_EXCEED, "exceed quota limit");
  }

  // build inode
  utils::Duration duration;

  Inode::AttrEntry attr;
  attr.set_fs_id(fs_id_);
  attr.set_ino(ino);
  attr.set_symlink(symlink);
  attr.set_length(symlink.size());
  attr.set_ctime(duration.StartNs());
  attr.set_mtime(duration.StartNs());
  attr.set_atime(duration.StartNs());
  attr.set_uid(uid);
  attr.set_gid(gid);
  attr.set_mode(S_IFLNK | 0777);
  attr.set_nlink(1);
  attr.set_type(pb::mds::FileType::SYM_LINK);
  attr.set_rdev(1);
  attr.add_parents(new_parent);
  attr.set_version(1);

  // build dentry
  Dentry dentry(fs_id_, new_name, new_parent, ino, pb::mds::FileType::SYM_LINK, 0);

  // update backend store
  SymLinkOperation operation(trace, parent_inode, dentry, attr);

  trace.RecordElapsedTime("prepare");

  status = RunOperation(&operation);

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] symlink {}/{} finish,  status({}).", fs_id_, ctx.RequestId(),
                           trace.GetReqTypeInt(), duration.ElapsedUs(), new_parent, new_name, status.error_str());
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  auto& parent_attr_or_mutation = result.parent_attr_or_mutation;

  std::string reason = fmt::format("symlink.{}.{}.{}", request_id, new_parent, new_name);

  // update inode cache
  InsertInodeCache(attr, reason);
  // add dentry to partition
  AddDentryToPartition(new_parent, dentry, parent_attr_or_mutation.ToAttrVersion());

  // update quota
  quota_manager_.AsyncUpdateFsUsage(0, 1, reason);
  quota_manager_.AsyncUpdateDirUsage(new_parent, 0, 1, reason);
  // symlink contributes 0 length (consistent with
  // CalcDirStat treating non-FILE as length 0).
  AsyncUpdateDirStat(new_parent, 0, 1, 0, reason);

  // note buddy
  AttrEntry last_parent_attr = parent_inode->ToAttr();
  if (operation.GetBatchIndex() == 0 && IsParentHashPartition()) {
    NotifyBuddyRefreshInode(last_parent_attr.parents(), parent_attr_or_mutation, reason);
  }

  // set output
  entry_out.parent_attr = last_parent_attr;
  entry_out.attr.Swap(&attr);

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::ReadLink(Context& ctx, Ino ino, std::string& link) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();

  InodeSPtr inode;
  auto status = GetInode(ctx, ino, inode);
  if (!status.ok()) return status;
  trace.RecordElapsedTime("prepare");

  if (inode->Type() != pb::mds::FileType::SYM_LINK) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "not symlink inode");
  }

  link = inode->Symlink();
  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::SetAttr(Context& ctx, Ino ino, const SetAttrParam& param, EntryWithChunkOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();

  utils::Duration duration;

  InodeSPtr inode;
  auto status = GetInode(ctx, ino, inode);
  if (!status.ok()) return status;

  if (IsInodeInTrash(inode)) {
    return Status(pb::error::ENOT_SUPPORT, "cannot setattr on trashed inode");
  }

  UpdateAttrOperation::ExtraParam extra_param;
  extra_param.block_size = fs_info_->GetBlockSize();
  extra_param.chunk_size = fs_info_->GetChunkSize();

  if (param.to_set & kSetAttrSize) {
    if (param.attr.length() > inode->Length()) {
      // check quota
      if (!quota_manager_.CheckQuota(trace, ino, param.attr.length() - inode->Length(), 0)) {
        return Status(pb::error::EQUOTA_EXCEED, "exceed quota limit");
      }
    }
  }

  // update backend store
  UpdateAttrOperation operation(trace, ino, param.to_set, param.attr, extra_param);

  trace.RecordElapsedTime("prepare");

  status = RunOperation(&operation);

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] setattr {} finish, status({}).", fs_id_, ctx.RequestId(),
                           trace.GetReqTypeInt(), duration.ElapsedUs(), ino, status.error_str());
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  auto& attr = result.attr;
  int64_t delta_bytes = result.delta_bytes;
  auto& effected_chunks = result.effected_chunks;

  std::string reason = fmt::format("setattr.{}.{}", request_id, ino);

  // update cache
  auto last_inode = UpsertInodeCache(attr, reason);

  // update chunk cache
  for (auto& chunk : effected_chunks) chunk_cache_.PutIf(ino, chunk);

  // update quota and dir stat
  if (param.to_set & kSetAttrSize && attr.nlink() > 0) {
    quota_manager_.AsyncUpdateFsUsage(delta_bytes, 0, reason);

    for (const auto& parent : attr.parents()) {
      quota_manager_.AsyncUpdateDirUsage(parent, delta_bytes, 0, reason);
      AsyncUpdateDirStat(parent, delta_bytes, 0, 0, reason);
    }
  }

  // notify buddy
  if (operation.GetBatchIndex() == 0 && IsDir(ino) && IsParentHashPartition()) {
    NotifyBuddyRefreshInode(attr, reason);
  }

  // set output
  entry_out.attr = last_inode->ToAttr();
  entry_out.shrink_file = (delta_bytes < 0) ? true : false;
  entry_out.expand_file = (delta_bytes > 0) ? true : false;
  entry_out.chunks.swap(effected_chunks);

  if (IsDir(ino)) {
    AttrVersion attr_version(attr.version());
    RefreshPartitionVersion(ino, attr_version);
  }

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::GetAttr(Context& ctx, Ino ino, EntryOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();

  InodeSPtr inode;
  auto status = GetInode(ctx, ino, inode);
  if (!status.ok()) return status;
  trace.RecordElapsedTime("prepare");

  entry_out.attr = inode->ToAttr();
  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::GetXAttr(Context& ctx, Ino ino, Inode::XAttrMap& xattr) {
  LOG_DEBUG << fmt::format("[fs.{}] getxattr ino({}).", fs_id_, ino);

  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();

  InodeSPtr inode;
  auto status = GetInode(ctx, ino, inode);
  if (!status.ok()) return status;
  trace.RecordElapsedTime("prepare");

  xattr = inode->XAttrs();
  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::GetXAttr(Context& ctx, Ino ino, const std::string& name, std::string& value) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();

  InodeSPtr inode;
  auto status = GetInode(ctx, ino, inode);
  if (!status.ok()) return status;
  trace.RecordElapsedTime("prepare");

  value = inode->XAttr(name);
  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::SetXAttr(Context& ctx, Ino ino, const Inode::XAttrMap& xattrs, EntryOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();

  InodeSPtr inode;
  auto status = GetInode(ctx, ino, inode);
  if (!status.ok()) return status;

  if (IsInodeInTrash(inode)) {
    return Status(pb::error::ENOT_SUPPORT, "cannot setxattr on trashed inode");
  }

  utils::Duration duration;

  // update backend store
  UpdateXAttrOperation operation(trace, fs_id_, ino, xattrs);

  trace.RecordElapsedTime("prepare");

  status = RunOperation(&operation);

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] setxattr {} finish, status({}).", fs_id_, ctx.RequestId(),
                           trace.GetReqTypeInt(), duration.ElapsedUs(), ino, status.error_str());
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  auto& attr = result.attr;

  // update inode cache
  std::string reason = fmt::format("setxattr.{}.{}", request_id, ino);
  auto last_inode = UpsertInodeCache(attr, reason);

  // notify buddy
  if (operation.GetBatchIndex() == 0 && IsDir(ino) && IsParentHashPartition()) {
    NotifyBuddyRefreshInode(attr, reason);
  }

  // set output
  entry_out.attr = last_inode->ToAttr();

  if (IsDir(ino)) {
    AttrVersion attr_version(attr.version());
    RefreshPartitionVersion(ino, attr_version);
  }

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::RemoveXAttr(Context& ctx, Ino ino, const std::string& name, EntryOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();

  InodeSPtr inode;
  auto status = GetInode(ctx, ino, inode);
  if (!status.ok()) return status;

  if (IsInodeInTrash(inode)) {
    return Status(pb::error::ENOT_SUPPORT, "cannot removexattr on trashed inode");
  }

  utils::Duration duration;

  // update backend store
  RemoveXAttrOperation operation(trace, fs_id_, ino, name);

  trace.RecordElapsedTime("prepare");

  status = RunOperation(&operation);

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] removexattr {} finish, status({}).", fs_id_, ctx.RequestId(),
                           trace.GetReqTypeInt(), duration.ElapsedUs(), ino, status.error_str());
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  auto& attr = result.attr;

  // update inode cache
  std::string reason = fmt::format("removexattr.{}.{}", request_id, ino);
  auto last_inode = UpsertInodeCache(attr, reason);

  // notify buddy
  if (operation.GetBatchIndex() == 0 && IsDir(ino) && IsParentHashPartition()) {
    NotifyBuddyRefreshInode(attr, reason);
  }

  // set output
  entry_out.attr = last_inode->ToAttr();

  if (IsDir(ino)) {
    AttrVersion attr_version(attr.version());
    RefreshPartitionVersion(ino, attr_version);
  }

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::Rename(Context& ctx, const RenameParam& param, RenameResult& out) {
  Ino old_parent = param.old_parent;
  const std::string& old_name = param.old_name;
  Ino new_parent = param.new_parent;
  const std::string& new_name = param.new_name;

  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();

  utils::Duration duration;

  // check name is valid
  if (new_name.size() > FLAGS_mds_filesystem_name_max_size) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "new name is too long.");
  }

  if (old_parent == new_parent && old_name == new_name) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "not allow same name");
  }

  // Trash protection.
  if (old_parent == kRootIno && old_name == kTrashName) {
    return Status(pb::error::ENOT_SUPPORT, "cannot rename .trash");
  }
  if (new_parent == kRootIno && new_name == kTrashName) {
    return Status(pb::error::ENOT_SUPPORT, "cannot rename to .trash");
  }
  if (IsTrashInode(new_parent)) {
    return Status(pb::error::ENOT_SUPPORT, "cannot move into trash");
  }
  // Sub-trash hour buckets are server-managed; extracting one strands its
  // contents (their parents_ still points at the original sub_trash_ino, so
  // neither ScanTrash nor RestoreFromTrash can reach them anymore).
  // Disallow unconditionally -- granular rescue is still possible by renaming
  // individual children out of the bucket, or via RestoreFromTrash.
  if (old_parent == kTrashInodeId) {
    return Status(pb::error::ENOT_SUPPORT, "cannot rename trash hour buckets");
  }

  Dentry dentry;
  auto status = GetDentryFromStore(old_parent, old_name, dentry);
  if (!status.ok()) return status;

  // update parent memo
  UpdateParentMemo(param.old_ancestors);
  UpdateParentMemo(param.new_ancestors);

  // check quota
  bool is_exist_quota = false;
  if (dentry.Type() == pb::mds::FileType::DIRECTORY) {
    auto old_quota = quota_manager_.GetNearestDirQuota(old_parent);
    auto new_quota = quota_manager_.GetNearestDirQuota(new_parent);
    bool can_rename = (old_quota == nullptr && new_quota == nullptr) ||
                      (old_quota != nullptr && new_quota != nullptr && old_quota->INo() == new_quota->INo());
    if (!can_rename) {
      return Status(pb::error::ENOT_SUPPORT, "not support rename between quota directory");
    }
    if (old_quota) is_exist_quota = true;
  }

  TrashMove trash = BuildTrashMove(new_parent);

  RenameOperation operation(trace, fs_id_, old_parent, old_name, new_parent, new_name, trash);

  trace.RecordElapsedTime("prepare");

  status = RunOperation(&operation);

  auto& result = operation.GetResult();
  auto& old_parent_attr_with_mutation = result.old_parent_attr_with_mutation;
  auto& old_parent_attr = old_parent_attr_with_mutation.attr;
  auto& new_parent_attr_with_mutation = result.new_parent_attr_with_mutation;
  auto& new_parent_attr = new_parent_attr_with_mutation.attr;
  auto& old_dentry = result.old_dentry;
  auto& new_dentry = result.new_dentry;
  auto& prev_new_dentry = result.prev_new_dentry;
  auto& prev_new_attr = result.prev_new_attr;
  // auto& new_dentry = result.new_dentry;
  auto& old_attr = result.old_attr;
  bool is_same_parent = result.is_same_parent;
  bool is_exist_new_dentry = result.is_exist_new_dentry;

  LOG_DEBUG << fmt::format(
      "[fs.{}.{}.{}][{}us] rename {}/{} -> {}/{} finish, state({},{}) version({},{}) "
      "status({}).",
      fs_id_, ctx.RequestId(), trace.GetReqTypeInt(), duration.ElapsedUs(), old_parent, old_name, new_parent, new_name,
      is_same_parent, is_exist_new_dentry, old_parent_attr.version(), new_parent_attr.version(), status.error_str());
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  out.old_parent_inode = old_parent_attr_with_mutation.ToCompleteAttr();
  out.new_parent_inode = is_same_parent ? out.old_parent_inode : new_parent_attr_with_mutation.ToCompleteAttr();

  out.child_inode = old_attr;
  if (is_exist_new_dentry) out.deleted_inode = prev_new_attr;

  std::string reason = fmt::format("rename.{}.{}.{}->{}.{}", request_id, old_parent, old_name, new_parent, new_name);

  UpsertInodeCache(old_attr, reason);

  auto handle_overwritten_cache = [&]() {
    if (prev_new_dentry.type() == pb::mds::FileType::DIRECTORY) {
      if (IsMonoPartition()) {
        partition_cache_.Delete(prev_new_dentry.ino());
      } else {
        NotifyBuddyCleanPartitionCache(prev_new_dentry.ino(), reason);
      }
    }
    if (result.prev_new_outcome == RenameOperation::OverwrittenOutcome::kPhysicallyDeleted) {
      DeleteInodeFromCache(prev_new_attr.ino());
    } else {
      UpsertInodeCache(prev_new_attr, reason);
    }
  };

  if (IsMonoPartition()) {
    // old parent dentry/inode
    AttrVersion old_parent_attr_version(old_parent_attr_with_mutation.BaseVersion());
    DeleteDentryFromPartition(old_parent, old_name, old_parent_attr_version);
    UpsertInodeCache(old_parent_attr_with_mutation, reason);

    // new parent dentry/inode
    auto new_parent_node = UpsertInodeCache(new_parent_attr_with_mutation, reason);

    Dentry new_dentry(fs_id_, new_name, new_parent, old_dentry.ino(), old_dentry.type(), 0);
    AttrVersion new_parent_attr_version(new_parent_attr_with_mutation.BaseVersion());
    AddDentryToPartition(new_parent, new_dentry, new_parent_attr_version);

    // delete exist new partition
    if (is_exist_new_dentry) handle_overwritten_cache();

  } else {
    // refresh new parent inode and dentry cache
    auto new_parent_inode = UpsertInodeCache(new_parent_attr_with_mutation, reason);
    AttrVersion new_parent_attr_version(new_parent_attr_with_mutation.BaseVersion());
    AddDentryToPartition(new_parent, new_dentry, new_parent_attr_version);
    if (is_same_parent) {
      DeleteDentryFromPartition(new_parent, old_dentry.name(), new_parent_attr_version);
    } else {
      // clean old parent partition cache
      NotifyBuddyCleanPartitionCache(old_parent, reason);
    }

    // refresh parent of parent inode cache. kTrashInodeId is virtual and has
    // no real parents, so skip the buddy refresh for it (NotifyBuddyRefreshInode
    // expects parents.size() >= 1).
    if (old_parent != kTrashInodeId) NotifyBuddyRefreshInode(old_parent_attr, reason);
    if (!is_same_parent && new_parent != kTrashInodeId) NotifyBuddyRefreshInode(new_parent_attr, reason);

    // delete exist new partition
    if (is_exist_new_dentry) handle_overwritten_cache();
  }

  const bool overwrite_to_trash = is_exist_new_dentry && trash.Enabled();

  // Mirror RmDir/Unlink/BatchUnlink success paths: feed the SubTrashCache the
  // bucket outcome. Trash partitions don't participate in partition_cache_.
  if (overwrite_to_trash) RecordTrashMoveOutcome(trash.bucket_ino);

  // update fs quota.
  // Only release FS-level usage when the overwritten target was physically
  // deleted. Trash overwrite keeps nlink unchanged (only parents is rewritten
  // to the sub-trash inode), so trash entries are accounted for when
  // CleanTrashTask reclaims them. Hardlinked survivors are still reachable and
  // must not be released here.
  const bool overwritten_physically_deleted =
      is_exist_new_dentry && result.prev_new_outcome == RenameOperation::OverwrittenOutcome::kPhysicallyDeleted;
  if (overwritten_physically_deleted) {
    int64_t fs_delta_bytes =
        prev_new_attr.type() == pb::mds::FileType::FILE ? -static_cast<int64_t>(prev_new_attr.length()) : 0;
    quota_manager_.AsyncUpdateFsUsage(fs_delta_bytes, -1, reason);
    if (prev_new_attr.type() == pb::mds::FileType::DIRECTORY) {
      quota_manager_.AsyncDeleteDirQuota(prev_new_attr.ino());
    }
  }

  // update dir quota. The cross-parent rebalance for the renamed entry is
  // always applied (independent of trash). For overwrite-to-trash, the
  // overwritten-entry debit fires only when the fs opts into immediate trash
  // quota; otherwise it's deferred to CleanTrashTask so the quota doesn't
  // bounce on the trash cycle.
  const bool immediate_quota = GetFsInfo().immediate_trash_quota();
  const bool debit_overwritten = is_exist_new_dentry && (!overwrite_to_trash || immediate_quota);
  if (dentry.Type() == pb::mds::FileType::FILE) {
    if (!is_same_parent) {
      quota_manager_.AsyncUpdateDirUsage(old_parent, -old_attr.length(), -1, reason);
      quota_manager_.AsyncUpdateDirUsage(new_parent, old_attr.length(), 1, reason);
    }

    if (debit_overwritten) {
      quota_manager_.AsyncUpdateDirUsage(new_parent, -prev_new_attr.length(), -1, reason);
    }

  } else if (dentry.Type() == pb::mds::FileType::DIRECTORY) {
    if (debit_overwritten && is_exist_quota) {
      quota_manager_.AsyncUpdateDirUsage(old_parent, 0, -1, reason);
    }
  }

  // update dir-stat. Independent of trash: the dentry physically moves between
  // parents at rename time, and the overwritten target leaves new_parent now.
  // (src = renamed entry, tgt = overwritten existing entry.)
  {
    const bool src_is_file = (dentry.Type() == pb::mds::FileType::FILE);
    const bool src_is_dir = (dentry.Type() == pb::mds::FileType::DIRECTORY);
    const int64_t src_len = src_is_file ? static_cast<int64_t>(old_attr.length()) : 0;
    if (!is_same_parent) {
      AsyncUpdateDirStat(old_parent, -src_len, -1, /*dir_delta=*/src_is_dir ? -1 : 0, reason);
      AsyncUpdateDirStat(new_parent, +src_len, +1, /*dir_delta=*/src_is_dir ? +1 : 0, reason);
    }
    if (is_exist_new_dentry) {
      const bool tgt_is_file = (prev_new_attr.type() == pb::mds::FileType::FILE);
      const bool tgt_is_dir = (prev_new_attr.type() == pb::mds::FileType::DIRECTORY);
      const int64_t tgt_len = tgt_is_file ? static_cast<int64_t>(prev_new_attr.length()) : 0;
      AsyncUpdateDirStat(new_parent, -tgt_len, -1, /*dir_delta=*/tgt_is_dir ? -1 : 0, reason);
    }
  }

  // If an hour bucket was renamed out of .trash, the cached <bucket_name,
  // bucket_ino> may now point at an inode that no longer lives under .trash.
  // Drop the cache so subsequent trash-move requests re-resolve cleanly.
  // (kTrashInodeId itself is not in partition_cache_ — trash partitions
  // bypass the cache entirely; see FetchPartition.)
  if (old_parent == kTrashInodeId) {
    last_trash_bucket_ino_.store(0, std::memory_order_release);
  }

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::CommitRename(Context& ctx, const RenameParam& param, RenameResult& out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();
  trace.RecordElapsedTime("prepare");

  auto status = renamer_.Execute<RenameParam>(GetSelfPtr(), ctx, param, out);
  trace.RecordElapsedTime("resume");
  if (!status.ok()) return status;

  trace.RecordElapsedTime("post_handle");

  return status;
}

Status FileSystem::RestoreFromTrash(Context& ctx, Ino trash_parent, const std::string& trash_name,
                                    bool allow_trash_parent, uint64_t carried_bytes, uint64_t carried_inodes) {
  // dst (parent + name) is always parsed from trash_name.
  Ino actual_dst_parent = 0, orig_ino = 0;
  std::string actual_dst_name;
  if (!ParseTrashEntryName(trash_name, actual_dst_parent, orig_ino, actual_dst_name)) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "invalid trash entry name");
  }

  if (IsTrashInode(actual_dst_parent)) {
    if (!allow_trash_parent) {
      return Status(pb::error::ENOT_SUPPORT, "cannot restore into trash");
    }
    // In tree-rebuild mode, the dst is allowed to be a trashed user directory,
    // but never the trash root itself. Whether it's also not an hour bucket is
    // checked in RestoreFromTrashOperation::Run once we have dst_parent attrs.
    if (actual_dst_parent == kTrashInodeId) {
      return Status(pb::error::ENOT_SUPPORT, "cannot restore under .trash root");
    }
  }

  auto& trace = ctx.GetTrace();
  RestoreFromTrashOperation operation(trace, fs_id_, trash_parent, trash_name, actual_dst_parent, actual_dst_name,
                                      allow_trash_parent, orig_ino);

  trace.RecordElapsedTime("prepare");

  auto status = RunOperation(&operation);

  LOG(INFO) << fmt::format("[fs.{}.{}] restore {} from trash to {}/{}, status({}).", fs_id_, ctx.RequestId(),
                           trash_name, actual_dst_parent, actual_dst_name, status.error_str());
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  auto& dst_parent_attr = result.dst_parent_attr;
  auto& file_attr = result.file_attr;

  // Update caches.
  std::string cache_reason = fmt::format("trash-restore.{}.{}", trash_parent, trash_name);
  UpsertInodeCache(dst_parent_attr, cache_reason);
  UpsertInodeCache(file_attr, cache_reason);

  // Add restored dentry to partition cache.
  Dentry dentry(fs_id_, actual_dst_name, actual_dst_parent, result.file_ino, result.file_type, 0);
  AttrVersion dst_parent_attr_version(dst_parent_attr.version());
  AddDentryToPartition(actual_dst_parent, dentry, dst_parent_attr_version);

  // Push the fresh dst-parent/file attrs to the other MDSes caching them,
  // mirroring MkNod/Rename. Parent-hash only: under mono GetMdsIdByIno reads
  // an empty parent_hash() and the notify helpers CHECK(mds_id != 0).
  if (IsParentHashPartition()) {
    NotifyBuddyRefreshInode(dst_parent_attr, cache_reason);
  }

  // Trash partitions don't participate in partition_cache_ (see
  // FetchPartition), so there's nothing to evict here — the next
  // ls .trash/<bucket> reads dentries directly from KV.

  // Refresh parent_memo_ for restored DIRECTORY: the dir's parents() just
  // flipped from [trash_parent_] back to [actual_dst_parent]. Any
  // AsyncUpdateDirUsage(parent=this_dir_ino, ...) that fires next (e.g. when
  // a child file is restored or written into it) walks ancestors via
  // DirQuotaMap::GetParent, which would otherwise either read the new value
  // from KV or, worse, return a stale [trash_parent_] cached from when the
  // dir was still in trash -- in which case the walk hits IsTrashInode and
  // stops at the trash boundary, losing the per-dir quota credit. Updating
  // the memo here closes that window for the in-process MDS.
  if (result.file_type == pb::mds::FileType::DIRECTORY) {
    parent_memo_.Remeber(result.file_ino, actual_dst_parent);
  }

  // Quota.
  //  - immediate_trash_quota=false: nothing to do. Trash-move didn't touch
  //    per-dir quota, so there's no debit to reverse.
  //  - immediate_trash_quota=true: symmetric attach/detach model, same as
  //    dir-stat below -- one debit per detach (trash-move), one credit per
  //    attach (any restore leg, tree-rebuild grafts included). The ancestor
  //    walk truncates at the trash-range boundary (the grafted-into dir is a
  //    normal ino; the hour bucket is not), so a graft settles exactly the
  //    rebuilt subtree's interior quotas, and put_back settles one hop into
  //    the live chain. Crediting only on regular restores is NOT enough: a
  //    put_back of a rebuilt directory carries the grafted children along
  //    with no restore leg of their own, permanently losing their credits.
  //    What stays unsettled is the live ancestors' share of a carried
  //    subtree (put_back credits just the dir's own (0,+1)); that residual
  //    is owned by the restore tool's ancestor-reconcile step.
  //  - FS-level usage is untouched in all cases -- trash-move never debits
  //    it (nlink is preserved) and it's released only when CleanTrashTask
  //    actually purges the inode.
  if (GetFsInfo().immediate_trash_quota()) {
    int64_t delta_bytes = file_attr.type() == pb::mds::FileType::FILE ? static_cast<int64_t>(file_attr.length()) : 0;
    int64_t delta_inodes = 1;
    // Carried settlement: a directory put back after tree-rebuild carries its
    // grafted subtree along with no restore leg of its own for the children.
    // The restore tool measures the assembled subtree (dir-stats skeleton
    // walk) and passes the totals; fold them into this one credit so the
    // carried children's trash-move debits are settled on the live chain.
    // Graft legs and files never carry (the tool sends 0; ignore defensively).
    if (!allow_trash_parent && file_attr.type() == pb::mds::FileType::DIRECTORY) {
      delta_bytes += static_cast<int64_t>(carried_bytes);
      delta_inodes += static_cast<int64_t>(carried_inodes);
    } else if (carried_bytes != 0 || carried_inodes != 0) {
      LOG(WARNING) << fmt::format("[fs.{}.{}] ignore carried({},{}) on non-put-back-dir leg {}.", fs_id_,
                                  ctx.RequestId(), carried_bytes, carried_inodes, trash_name);
    }
    std::string reason = fmt::format("trash-restore.{}.{}", trash_parent, trash_name);
    // bypass_parent_memo: the boundary truncation must hold on any MDS. A
    // stale memo entry (recorded before the trash-move, never invalidated
    // cross-MDS) would walk this credit straight past the bucket into the
    // live ancestors -- and if the rebuilt tree is later purged instead of
    // put back, that credit is never re-debited.
    quota_manager_.AsyncUpdateDirUsage(actual_dst_parent, delta_bytes, delta_inodes, reason,
                                       /*bypass_parent_memo=*/true);
  }

  // dir-stat: any restore re-adds the dentry to actual_dst_parent, so credit
  // that directory -- mirroring the trash-move debit symmetrically (debit at
  // dentry-move time, credit at dentry-restore time), independent of
  // immediate_trash_quota. This must be gated on "dst is a real user directory"
  // rather than allow_trash_parent: a tree-rebuild graft (allow_trash_parent)
  // still moves the dentry into a real (merely trashed) user dir, and that dir
  // may later be put_back carrying the dentry along -- if we skip the credit
  // here, the restored dir's stat permanently under-counts the grafted child.
  // The only dst we must NOT credit is the trash bucket itself (which is never
  // tracked); a bucket-range dst means the entry stays loose in trash.
  if (!IsTrashInode(actual_dst_parent)) {
    AsyncUpdateDirStat(actual_dst_parent,
                       file_attr.type() == pb::mds::FileType::FILE ? static_cast<int64_t>(file_attr.length()) : 0, 1,
                       /*dir_delta=*/file_attr.type() == pb::mds::FileType::DIRECTORY ? 1 : 0, cache_reason);
  }

  trace.RecordElapsedTime("post_handle");

  return status;
}

Status FileSystem::WriteSlice(Context& ctx, Ino ino, const std::vector<DeltaSliceEntry>& delta_slices,
                              EntryWithChunkOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  InodeSPtr inode;
  auto status = GetInode(ctx, ino, inode);
  if (!status.ok()) return status;

  auto& trace = ctx.GetTrace();

  utils::Duration duration;

  // Check quota before writing (mirrors SetAttr/FlushFile pre-check); the
  // authoritative delta is still accounted asynchronously after the operation.
  uint64_t max_length = inode->Length();
  const uint64_t chunk_size = fs_info_->GetChunkSize();
  for (const auto& delta_slice : delta_slices) {
    uint64_t chunk_offset = delta_slice.chunk_index() * chunk_size;
    for (const auto& slice : delta_slice.slices()) {
      max_length = std::max(max_length, chunk_offset + slice.pos() + slice.len());
    }
  }
  if (max_length > inode->Length()) {
    if (!quota_manager_.CheckQuota(trace, ino, max_length - inode->Length(), 0)) {
      return Status(pb::error::EQUOTA_EXCEED, "exceed quota limit");
    }
  }

  // update backend store
  UpsertChunkOperation operation(trace, GetFsInfo(), ino, delta_slices);

  trace.RecordElapsedTime("prepare");

  status = RunOperation(&operation);
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  auto& attr = result.attr;
  auto& effected_chunks = result.effected_chunks;

  // print log
  for (auto& chunk : effected_chunks) {
    LOG_DEBUG << fmt::format("[fs.{}.{}.{}.{}][{}us] writeslice finish, chunk({},{}).", fs_id_, ino, ctx.RequestId(),
                             trace.GetReqTypeInt(), duration.ElapsedUs(), chunk.index(), chunk.version());
  }

  entry_out.attr = attr;

  // update inode cache
  std::string reason = fmt::format("writeslice.{}.{}", ctx.RequestId(), ino);
  UpsertInodeCache(attr, reason);

  auto query_curr_version_fn = [&delta_slices](uint32_t index) -> uint64_t {
    for (const auto& slice : delta_slices) {
      if (slice.chunk_index() == index) return slice.curr_version();
    }

    return 0;
  };

  // update chunk cache and build chunk results
  for (auto& chunk : effected_chunks) {
    uint64_t curr_version = query_curr_version_fn(chunk.index());
    if (chunk.version() == (curr_version + 1)) {
      // just return simple descriptor info
      ChunkEntry simple_chunk;
      simple_chunk.set_index(chunk.index());
      simple_chunk.set_version(chunk.version());
      simple_chunk.set_just_descriptor(true);
      entry_out.chunks.push_back(simple_chunk);

    } else {
      // return full chunk info
      entry_out.chunks.push_back(chunk);
    }

    chunk_cache_.PutIf(ino, std::move(chunk));
  }

  // update quota
  int64_t delta_bytes = result.delta_bytes;
  if (delta_bytes != 0) {
    quota_manager_.AsyncUpdateFsUsage(delta_bytes, 0, reason);

    for (const auto& parent : attr.parents()) {
      quota_manager_.AsyncUpdateDirUsage(parent, delta_bytes, 0, reason);
      AsyncUpdateDirStat(parent, delta_bytes, 0, 0, reason);
    }
  }

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::ReadSlice(Context& ctx, Ino ino, const std::vector<ChunkDescriptor>& chunk_descriptors,
                             std::vector<ChunkEntry>& chunks) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();
  const bool bypass_cache = ctx.IsBypassCache();

  utils::Duration duration;

  // get chunk from cache
  std::string param_desc;
  std::vector<uint32_t> miss_chunk_indexes;
  for (const auto& chunk_descriptor : chunk_descriptors) {
    const uint32_t chunk_index = chunk_descriptor.index();
    const uint64_t chunk_version = chunk_descriptor.version();

    param_desc += fmt::format("{}:{},", chunk_index, chunk_version);

    if (!bypass_cache) {
      auto chunk = chunk_cache_.Get(ino, chunk_index);
      if (chunk != nullptr && chunk->version() >= chunk_version) {
        chunks.push_back(*chunk);
        continue;
      }
    }

    miss_chunk_indexes.push_back(chunk_index);
  }
  if (miss_chunk_indexes.empty()) {
    trace.SetHitChunk();
    return Status::OK();
  }

  // get chunk from backend store
  GetChunkOperation operation(trace, fs_id_, ino, miss_chunk_indexes);

  trace.RecordElapsedTime("prepare");

  auto status = RunOperation(&operation);

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] readslice {}/{} finish, miss({}) status({}).", fs_id_, ctx.RequestId(),
                           trace.GetReqTypeInt(), duration.ElapsedUs(), ino, param_desc,
                           ::dingofs::Helper::VectorToString(miss_chunk_indexes), status.error_str());
  trace.RecordElapsedTime("resume");

  if (!status.ok() && status.error_code() != pb::error::ENOT_FOUND) {
    return status;
  }

  if (status.ok()) {
    auto& result = operation.GetResult();

    for (auto& chunk : result.chunks) {
      chunks.push_back(chunk);
      // update chunk cache
      chunk_cache_.PutIf(ino, std::move(chunk));
    }
  }

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::BatchReadSlice(Context& ctx, const std::vector<BatchReadSliceReqEntry>& in_entries,
                                  std::vector<BatchReadSliceResEntry>& out_entries) {
  if (in_entries.empty()) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "entries is empty");
  }
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();
  const bool bypass_cache = ctx.IsBypassCache();

  utils::Duration duration;

  std::vector<BatchGetChunkOperation::Entry> miss_entries;
  for (const auto& entry : in_entries) {
    if (!bypass_cache) {
      auto chunk = chunk_cache_.Get(entry.ino(), entry.index());
      if (chunk != nullptr && chunk->version() >= entry.version()) {
        BatchReadSliceResEntry res_entry;
        res_entry.set_ino(entry.ino());
        res_entry.mutable_chunk()->CopyFrom(*chunk);

        out_entries.push_back(res_entry);
        continue;
      }
    }

    miss_entries.push_back({.ino = entry.ino(), .chunk_index = entry.index()});
  }

  if (miss_entries.empty()) {
    trace.SetHitChunk();
    return Status::OK();
  }

  // get chunk from backend store
  BatchGetChunkOperation operation(trace, fs_id_, miss_entries);

  trace.RecordElapsedTime("prepare");

  auto status = RunOperation(&operation);

  for (const auto& entry : miss_entries) {
    LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] batchreadslice {}/{} finish, status({}).", fs_id_, ctx.RequestId(),
                             trace.GetReqTypeInt(), duration.ElapsedUs(), entry.ino, entry.chunk_index,
                             status.error_str());
  }

  trace.RecordElapsedTime("resume");

  if (!status.ok() && status.error_code() != pb::error::ENOT_FOUND) {
    return status;
  }

  auto& result = operation.GetResult();
  for (auto& entry : result.entries) {
    BatchReadSliceResEntry res_entry;
    res_entry.set_ino(entry.ino);
    res_entry.mutable_chunk()->CopyFrom(entry.chunk);
    out_entries.push_back(res_entry);

    chunk_cache_.PutIf(entry.ino, std::move(entry.chunk));
  }

  return Status::OK();
}

Status FileSystem::CopyFileRange(Context& ctx, const CopyFileRangeParam& param, EntryWithChunkOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }
  if (param.src_ino == 0 || param.dst_ino == 0) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "invalid ino");
  }
  if (param.len == 0) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "len is 0");
  }
  // Same-file ranges must not overlap (Linux copy_file_range semantics).
  // Compare offset distance against len to stay overflow-safe; ranges of equal
  // length overlap iff |src_off - dst_off| < len.
  if (param.src_ino == param.dst_ino) {
    const uint64_t hi = std::max(param.src_off, param.dst_off);
    const uint64_t lo = std::min(param.src_off, param.dst_off);
    if (hi - lo < param.len) {
      return Status(pb::error::EILLEGAL_PARAMTETER, "overlapping ranges in same file");
    }
  }

  auto& trace = ctx.GetTrace();
  utils::Duration duration;

  // optimistic quota pre-check — uses requested `len`; src EOF may shrink the
  // actual delta, but we err on the safe side here (mirrors fallocate path).
  if (!quota_manager_.CheckQuota(trace, param.dst_ino, param.len, 0)) {
    return Status(pb::error::EQUOTA_EXCEED, "exceed quota limit");
  }

  CopyFileRangeOperation::Param op_param;
  op_param.src_ino = param.src_ino;
  op_param.dst_ino = param.dst_ino;
  op_param.src_off = param.src_off;
  op_param.dst_off = param.dst_off;
  op_param.len = param.len;

  CopyFileRangeOperation operation(trace, GetFsInfo(), op_param);

  trace.RecordElapsedTime("prepare");

  auto status = RunOperation(&operation);

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] copyfilerange {}->{} finish, param({}|{}|{}) status({}).", fs_id_,
                           ctx.RequestId(), trace.GetReqTypeInt(), duration.ElapsedUs(), param.src_ino, param.dst_ino,
                           param.src_off, param.dst_off, param.len, status.error_str());
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  auto& dst_attr = result.dst_attr;
  int64_t length_delta = result.length_delta;
  int64_t bytes_copied = result.bytes_copied;
  auto& effect_chunks = result.effected_chunks;

  std::string reason = fmt::format("copy_file_range.{}.{}->{}", ctx.RequestId(), param.src_ino, param.dst_ino);
  if (bytes_copied > 0) {
    UpsertInodeCache(dst_attr, reason);
  }

  // update chunk cache
  for (auto& chunk : effect_chunks) chunk_cache_.PutIf(param.dst_ino, chunk);

  if (length_delta > 0) {
    quota_manager_.AsyncUpdateFsUsage(length_delta, 0, reason);
    quota_manager_.AsyncUpdateDirUsage(param.dst_ino, length_delta, 0, reason);

    // dir-stat must target the dst file's parent directory(ies) (CalcDirStat
    // sums over a directory's children), not the file inode. dst_attr carries
    // the parent list.
    for (const auto& parent : dst_attr.parents()) {
      AsyncUpdateDirStat(parent, length_delta, 0, 0, reason);
    }
  }

  entry_out.attr = dst_attr;
  entry_out.delta_bytes = bytes_copied;
  entry_out.chunks.swap(effect_chunks);

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::Fallocate(Context& ctx, Ino ino, int32_t mode, uint64_t offset, uint64_t len,
                             EntryWithChunkOut& entry_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();

  InodeSPtr inode;
  auto status = GetInode(ctx, ino, inode);
  if (!status.ok()) {
    return status;
  }

  if (IsInodeInTrash(inode)) {
    return Status(pb::error::ENOT_SUPPORT, "cannot fallocate on trashed inode");
  }

  if (mode & FALLOC_FL_COLLAPSE_RANGE) {
    const uint64_t chunk_size = fs_info_->GetChunkSize();
    const bool valid_range = mode == FALLOC_FL_COLLAPSE_RANGE && chunk_size != 0 && len != 0 &&
                             offset % chunk_size == 0 && len % chunk_size == 0 && offset < inode->Length() &&
                             len < inode->Length() - offset;
    if (!valid_range) {
      return Status(pb::error::EILLEGAL_PARAMTETER, "invalid collapse range");
    }
  }

  auto parse_mode_fn = [](int32_t mode) -> const char* {
    if (mode == 0) {
      return "PreAlloc";
    } else if (mode & FALLOC_FL_PUNCH_HOLE) {
      return "PunchHole";
    } else if (mode & FALLOC_FL_ZERO_RANGE) {
      return (mode & FALLOC_FL_KEEP_SIZE) ? "ZeroRangeKeepSize" : "ZeroRange";
    } else if (mode == FALLOC_FL_COLLAPSE_RANGE) {
      return "CollapseRange";
    } else {
      return "Unknown";
    }
  };

  utils::Duration duration;

  if (mode == 0) {
    // Plain preallocate: only the file size changes, no chunk is touched.
    uint64_t new_length = offset + len;
    if (new_length > inode->Length()) {
      if (!quota_manager_.CheckQuota(trace, ino, new_length - inode->Length(), 0)) {
        return Status(pb::error::EQUOTA_EXCEED, "exceed quota limit");
      }
    }
  } else if (mode & (FALLOC_FL_PUNCH_HOLE | FALLOC_FL_ZERO_RANGE)) {
    // PUNCH_HOLE / ZERO_RANGE write zero slices over [offset, offset+len).
    // Always pre-allocate slice ids covering every chunk the range touches —
    // without this, FallocateOperation::SetZero fails with `beyond slice
    // num(0)`. ZERO_RANGE without KEEP_SIZE may extend the file → quota check.
    if ((mode & FALLOC_FL_ZERO_RANGE) && !(mode & FALLOC_FL_KEEP_SIZE)) {
      uint64_t new_length = offset + len;
      if (new_length > inode->Length()) {
        if (!quota_manager_.CheckQuota(trace, ino, new_length - inode->Length(), 0)) {
          return Status(pb::error::EQUOTA_EXCEED, "exceed quota limit");
        }
      }
    }
  }

  FallocateOperation::Param param;
  param.fs_id = fs_id_;
  param.ino = ino;
  param.mode = mode;
  param.offset = offset;
  param.len = len;
  param.block_size = fs_info_->GetBlockSize();
  param.chunk_size = fs_info_->GetChunkSize();

  FallocateOperation operation(trace, param);

  trace.RecordElapsedTime("prepare");

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}][{}us] fallocate finish, param({}|{}|{}) status({}).", fs_id_, ino,
                           ctx.RequestId(), trace.GetReqTypeInt(), duration.ElapsedUs(), parse_mode_fn(mode), offset,
                           len, status.error_str());

  status = RunOperation(&operation);
  trace.RecordElapsedTime("resume");

  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  auto& attr = result.attr;
  int64_t delta_bytes = result.delta_bytes;
  auto& effected_chunks = result.effected_chunks;

  // update inode cache
  std::string reason = fmt::format("fallocate.{}.{}", request_id, ino);
  UpsertInodeCache(attr, reason);

  // A collapse changes the meaning of every cached chunk index at and after
  // offset. Drop the whole inode cache before installing the shifted entries.
  if (mode == FALLOC_FL_COLLAPSE_RANGE) chunk_cache_.Delete(ino);
  for (auto& chunk : effected_chunks) chunk_cache_.PutIf(ino, chunk);

  // update quota
  if (delta_bytes != 0 && attr.nlink() > 0) {
    quota_manager_.UpdateFsUsage(delta_bytes, 0, reason);

    for (const auto& parent : attr.parents()) {
      quota_manager_.AsyncUpdateDirUsage(parent, delta_bytes, 0, reason);
      AsyncUpdateDirStat(parent, delta_bytes, 0, 0, reason);
    }
  }

  entry_out.attr = std::move(attr);
  entry_out.shrink_file = (delta_bytes < 0) ? true : false;
  entry_out.expand_file = (delta_bytes > 0) ? true : false;
  entry_out.chunks.swap(effected_chunks);

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::CompactChunk(Context& ctx, Ino ino, uint32_t index, const CompactChunkParam& param,
                                ChunkEntry& chunk_out) {
  if (!CanServe(ctx)) {
    return Status(pb::error::ENOT_SERVE, "can not serve");
  }

  auto& trace = ctx.GetTrace();
  utils::Duration duration;

  CompactChunkOperation::Param chunk_param{
      .chunk_index = index,
      .version = param.version,
      .start_pos = param.start_pos,
      .start_slice_id = param.start_slice_id,
      .end_pos = param.end_pos,
      .end_slice_id = param.end_slice_id,
      .new_slices = param.new_slices,
  };
  CompactChunkOperation operation(trace, fs_id_, ino, chunk_param);

  trace.RecordElapsedTime("prepare");

  auto status = RunOperation(&operation);

  auto& result = operation.GetResult();
  auto& chunk = result.chunk;

  chunk_out = chunk;

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}.{}.{}][{}us] compactchunk finish, param({}|{}|{}) version({}->{}) status({}).",
                           fs_id_, ino, index, ctx.RequestId(), trace.GetReqTypeInt(), duration.ElapsedUs(),
                           param.start_slice_id, param.end_slice_id, param.new_slices.size(), param.version,
                           chunk.version(), status.error_str());
  trace.RecordElapsedTime("resume");
  if (!status.ok()) return status;

  // update chunk cache
  chunk_cache_.PutIf(ino, std::move(chunk));

  trace.RecordElapsedTime("post_handle");

  return Status::OK();
}

Status FileSystem::CalcDirStat(Context& ctx, Ino ino, DirStatEntry& out) {
  out.Clear();

  int64_t total_inodes = 0;
  int64_t total_dirs = 0;
  int64_t total_length = 0;

  auto status = ForEachDentryPage(ctx, ino, /*is_only_dir=*/false, [&](const std::vector<Dentry>& dentries) -> Status {
    total_inodes += static_cast<int64_t>(dentries.size());

    // Only files carry a non-zero length; dirs/symlinks contribute none. Collect
    // the file children of this page and read their inodes in one BatchGetInode
    // (bypassing the inode cache so a full-directory scan does not evict the hot
    // working set) instead of a serial per-child store round-trip. Sub-directory
    // children are counted into `dirs` so non-recursive summaries need no scan.
    //
    // A same-directory hardlink (`ln f hl`) puts two dentries on one inode, so
    // the inode number repeats within the page. BatchGet rejects duplicate keys,
    // and length must still be charged once per dentry (matching `find`), so key
    // the BatchGet by unique inode while remembering each inode's dentry count.
    std::map<uint64_t, int64_t> file_ino_count;
    for (const auto& dentry : dentries) {
      if (dentry.Type() == pb::mds::FileType::FILE) {
        ++file_ino_count[dentry.INo()];
      } else if (dentry.Type() == pb::mds::FileType::DIRECTORY) {
        ++total_dirs;
      }
    }

    if (file_ino_count.empty()) return Status::OK();

    std::vector<uint64_t> file_inos;
    file_inos.reserve(file_ino_count.size());
    for (const auto& [file_ino, count] : file_ino_count) file_inos.push_back(file_ino);

    std::vector<InodeSPtr> inodes;
    auto st = BatchGetInodeFromStore(ctx, file_inos, "CalcDirStat", /*is_cache=*/false, inodes);
    if (!st.ok()) return st;
    for (const auto& inode : inodes) {
      total_length += static_cast<int64_t>(inode->Length()) * file_ino_count[inode->Ino()];
    }
    return Status::OK();
  });

  if (!status.ok()) return status;

  out.set_inodes(total_inodes);
  out.set_dirs(total_dirs);
  out.set_length(total_length);

  return Status::OK();
}

Status FileSystem::GetDentry(Context& ctx, Ino parent, const std::string& name, Dentry& dentry) {
  bool bypass_cache = ctx.IsBypassCache();
  auto& trace = ctx.GetTrace();

  if (!bypass_cache) {
    auto partition = GetPartitionFromCache(parent);
    if (partition != nullptr) {
      trace.SetHitPartition();
      auto status = partition->Get(name, dentry);
      if (!status.ok()) return status;

      trace.SetHitDentry();
      return Status::OK();
    }
  }

  return GetDentryFromStore(parent, name, dentry);
}

Status FileSystem::ListDentry(Context& ctx, Ino parent, const std::string& last_name, uint32_t limit, bool is_only_dir,
                              std::vector<Dentry>& dentries) {
  bool bypass_cache = ctx.IsBypassCache();
  auto& trace = ctx.GetTrace();

  if (!bypass_cache) {
    auto partition = GetPartitionFromCache(parent);
    if (partition != nullptr) {
      trace.SetHitPartition();
      return partition->Scan(ctx.RequestId(), last_name, limit, is_only_dir, dentries);
    }
  }

  return ListDentryFromStore(parent, last_name, limit, is_only_dir, dentries);
}

Status FileSystem::GetInode(Context& ctx, Ino ino, EntryOut& entry_out) {
  LOG_DEBUG << fmt::format("[fs.{}] getinode ino({}).", fs_id_, ino);

  InodeSPtr inode;
  auto status = GetInode(ctx, ino, inode);
  if (!status.ok()) return status;

  entry_out.attr = inode->ToAttr();

  return Status::OK();
}

Status FileSystem::BatchGetInode(Context& ctx, const std::vector<uint64_t>& inoes, std::vector<EntryOut>& out_entries) {
  bool bypass_cache = ctx.IsBypassCache();

  out_entries.reserve(inoes.size());
  if (!bypass_cache) {
    for (auto ino : inoes) {
      InodeSPtr inode = GetInodeFromCache(ino);
      if (inode == nullptr) {
        LOG(WARNING) << fmt::format("[fs.{}] not found inode({}).", fs_id_, ino);
        continue;
      }

      EntryOut entry_out;
      entry_out.attr = inode->ToAttr();
      out_entries.push_back(entry_out);
    }

  } else {
    std::vector<InodeSPtr> inodes;
    auto status = BatchGetInodeFromStore(ctx, inoes, "BatchGetInode", false, inodes);
    if (!status.ok()) return status;

    for (auto& inode : inodes) {
      EntryOut entry_out;
      entry_out.attr = inode->ToAttr();
      out_entries.push_back(entry_out);
    }
  }

  return Status::OK();
}

Status FileSystem::BatchGetXAttr(Context& ctx, const std::vector<uint64_t>& inoes,
                                 std::vector<pb::mds::XAttr>& out_xattrs) {
  bool bypass_cache = ctx.IsBypassCache();

  auto add_xattr_func = [&out_xattrs](const InodeSPtr& inode) {
    pb::mds::XAttr xattr;
    for (auto& [k, v] : inode->XAttrs()) {
      xattr.mutable_xattrs()->insert({k, v});
    }
    out_xattrs.push_back(xattr);
  };

  out_xattrs.reserve(inoes.size());
  if (!bypass_cache) {
    for (auto ino : inoes) {
      InodeSPtr inode = GetInodeFromCache(ino);
      if (inode == nullptr) {
        LOG(WARNING) << fmt::format("[fs.{}] not found inode({}).", fs_id_, ino);
        continue;
      }

      add_xattr_func(inode);
    }

  } else {
    std::vector<InodeSPtr> inodes;
    auto status = BatchGetInodeFromStore(ctx, inoes, "BatchGetXAttr", false, inodes);
    if (!status.ok()) return status;

    for (auto& inode : inodes) {
      add_xattr_func(inode);
    }
  }

  return Status::OK();
}

void FileSystem::RefreshInode(const AttrEntry& attr, const AttrMutationEntry& mutation, const std::string& reason) {
  if (attr.ino() == 0) {
    CHECK(mutation.ino() != 0) << fmt::format("mutation ino should not be 0 when attr ino is 0, mutation ino({}).",
                                              mutation.ino());
    auto inode = GetInodeFromCache(mutation.ino());
    if (inode != nullptr) inode->PutByMutation(mutation, reason);

  } else {
    auto inode = GetInodeFromCache(attr.ino());
    if (inode != nullptr) inode->PutIf(attr, reason);
  }
}

Status FileSystem::RefreshFsInfo(const std::string& reason) { return RefreshFsInfo(fs_info_->GetName(), reason); }

Status FileSystem::RefreshFsInfo(const std::string& name, const std::string& reason) {
  LOG(INFO) << fmt::format("[fs.{}] refresh fs({}) info.", fs_id_, name);

  Trace trace;
  GetFsOperation operation(trace, name);

  auto status = RunOperation(&operation);
  if (!status.ok()) return status;

  auto& result = operation.GetResult();

  RefreshFsInfo(result.fs_info, reason);

  return Status::OK();
}

static std::set<uint32_t> GetDeletedBucketIds(int64_t mds_id, const pb::mds::HashPartition& old_hash,
                                              const pb::mds::HashPartition& hash) {
  std::set<uint32_t> deleted_bucket_ids;
  auto old_bucketset = old_hash.distributions().find(mds_id);
  auto bucketset = hash.distributions().find(mds_id);
  if (old_bucketset == old_hash.distributions().end() || bucketset == hash.distributions().end()) {
    LOG(INFO) << fmt::format("[fs] mds_id({}) not found in old or new hash partition.", mds_id);
    return deleted_bucket_ids;
  }

  const auto& old_bucket_ids = old_bucketset->second.bucket_ids();
  const auto& new_bucket_ids = bucketset->second.bucket_ids();
  for (const auto& old_bucket_id : old_bucket_ids) {
    if (std::find(new_bucket_ids.begin(), new_bucket_ids.end(), old_bucket_id) == new_bucket_ids.end()) {  // NOLINT
      deleted_bucket_ids.insert(old_bucket_id);
    }
  }

  return deleted_bucket_ids;
}

void FileSystem::RefreshFsInfo(const FsInfoEntry& fs_info, const std::string& reason) {
  // clean partition and inode cache
  auto pre_handler = [&](const FsInfoEntry& old_fs_info, const FsInfoEntry& new_fs_info) {
    const auto& partition_policy = new_fs_info.partition_policy();
    if (partition_policy.type() == pb::mds::PartitionType::MONOLITHIC_PARTITION) {
      if (partition_policy.mono().mds_id() != self_mds_id_) {
        ClearCache();
      }

    } else if (partition_policy.type() == pb::mds::PartitionType::PARENT_ID_HASH_PARTITION) {
      auto old_hash = old_fs_info.partition_policy().parent_hash();
      auto new_hash = new_fs_info.partition_policy().parent_hash();
      if (!new_hash.distributions().contains(self_mds_id_)) {
        ClearCache();

      } else {
        BatchDeleteCache(new_hash.bucket_num(), GetDeletedBucketIds(self_mds_id_, old_hash, new_hash));
      }
    }
  };

  utils::Duration duration;

  if (fs_info_->Update(fs_info, pre_handler)) {
    can_serve_.store(CanServe(self_mds_id_), std::memory_order_release);

    LOG(INFO) << fmt::format("[fs.{}][{}us] update fs({} v{}) can_serve({}) reason({}).", fs_id_, duration.ElapsedUs(),
                             fs_info.fs_name(), fs_info.version(), can_serve_ ? "true" : "false", reason);
  }
}

Status FileSystem::JoinMonoFs(Context& ctx, uint64_t mds_id, const std::string& reason) {
  if (PartitionType() != pb::mds::PartitionType::MONOLITHIC_PARTITION) {
    return Status(pb::error::ENOT_SUPPORT, "not support join fs for hash partition");
  }

  uint64_t old_mds_id = 0;
  auto handler = [&](PartitionPolicy& partition_policy, FsOpLog& log) -> Status {
    auto* mono = partition_policy.mutable_mono();
    if (mono->mds_id() == mds_id) {
      return Status(pb::error::EEXISTED, "mds already exist");
    }
    old_mds_id = mono->mds_id();

    mono->set_mds_id(mds_id);

    log.set_fs_name(FsName());
    log.set_fs_id(fs_id_);
    log.set_type(pb::mds::FsOpLog::JOIN_FS);
    log.mutable_join_fs()->add_mds_ids(mds_id);
    log.set_comment(reason);

    return Status::OK();
  };

  auto& trace = ctx.GetTrace();
  UpdateFsPartitionOperation operation(trace, FsName(), handler);

  auto status = RunOperation(&operation);
  if (!status.ok()) return status;

  auto& result = operation.GetResult();

  RefreshFsInfo(result.fs_info, "join_mono");

  NotifyBuddyRefreshFsInfo({old_mds_id}, result.fs_info, "join_mono");

  return Status::OK();
}

static std::vector<uint64_t> GetMdsIdFromHashPartitioin(const pb::mds::HashPartition& hash) {
  std::vector<uint64_t> mds_ids;
  mds_ids.reserve(hash.distributions_size());
  for (const auto& [mds_id, _] : hash.distributions()) {
    mds_ids.push_back(mds_id);
  }

  return mds_ids;
}

// 按bucket_id数量平均分布
static void DistributeByMean(const std::vector<uint64_t>& mds_ids, pb::mds::HashPartition& hash) {
  uint32_t mean_num = hash.bucket_num() / (hash.distributions_size() + mds_ids.size());

  std::vector<uint64_t> pending_bucket_ids;
  pending_bucket_ids.reserve(mean_num * mds_ids.size());
  for (auto& [_, bucket_set] : *hash.mutable_distributions()) {
    for (int i = mean_num; i < bucket_set.bucket_ids_size(); ++i) {
      pending_bucket_ids.push_back(bucket_set.bucket_ids(i));
    }
    if (static_cast<uint32_t>(bucket_set.bucket_ids_size()) > mean_num) {
      bucket_set.mutable_bucket_ids()->Resize(mean_num, 0);
    }
  }

  uint32_t pending_offset = 0;
  for (size_t i = 0; i < mds_ids.size(); ++i) {
    BucketSetEntry bucket_set;
    while (pending_offset < pending_bucket_ids.size()) {
      bucket_set.add_bucket_ids(pending_bucket_ids[pending_offset++]);
      if ((i + 1) < mds_ids.size() && static_cast<uint32_t>(bucket_set.bucket_ids_size()) >= mean_num) break;
    }

    // sort bucket id
    std::sort(bucket_set.mutable_bucket_ids()->begin(), bucket_set.mutable_bucket_ids()->end());

    hash.mutable_distributions()->insert({mds_ids[i], std::move(bucket_set)});
  }
}

Status FileSystem::JoinHashFs(Context& ctx, const std::vector<uint64_t>& mds_ids, const std::string& reason) {
  if (PartitionType() != pb::mds::PartitionType::PARENT_ID_HASH_PARTITION) {
    return Status(pb::error::ENOT_SUPPORT, "not support join fs for mono partition");
  }

  auto has_mds_fn = [&](const pb::mds::HashPartition& hash) -> bool {
    for (const auto& mds_id : mds_ids) {
      if (hash.distributions().find(mds_id) != hash.distributions().end()) {
        return true;
      }
    }

    return false;
  };

  std::vector<uint64_t> old_mds_ids;
  auto handler = [&](PartitionPolicy& partition_policy, FsOpLog& log) -> Status {
    auto* hash = partition_policy.mutable_parent_hash();

    if (has_mds_fn(*hash)) {
      return Status(pb::error::EEXISTED, "mds already exists");
    }

    old_mds_ids = GetMdsIdFromHashPartitioin(*hash);

    DistributeByMean(mds_ids, *hash);

    CHECK(HashPartitionHelper::CheckHashPartition(*hash)) << "invalid hash partition bucket id size.";

    hash->set_expect_mds_num(hash->distributions_size());

    log.set_fs_name(FsName());
    log.set_fs_id(fs_id_);
    log.set_type(pb::mds::FsOpLog::JOIN_FS);
    ::dingofs::Helper::VectorToPbRepeated(mds_ids, log.mutable_join_fs()->mutable_mds_ids());
    log.set_comment(reason);

    return Status::OK();
  };

  auto& trace = ctx.GetTrace();
  UpdateFsPartitionOperation operation(trace, FsName(), handler);

  auto status = RunOperation(&operation);
  if (!status.ok()) return status;

  auto& result = operation.GetResult();

  RefreshFsInfo(result.fs_info, "join_hash");

  NotifyBuddyRefreshFsInfo(old_mds_ids, result.fs_info, "join_hash");

  return Status::OK();
}

// 把准备退出的mds负责的bucket_id平均分配给剩余mds
static void ReDistributeByDeleteMds(const std::vector<uint64_t>& quit_mds_ids, pb::mds::HashPartition& hash) {
  std::vector<uint64_t> pending_bucket_ids;
  for (const auto& mds_id : quit_mds_ids) {
    auto it = hash.distributions().find(mds_id);
    if (it == hash.distributions().end()) {
      continue;  // not found, skip
    }

    const auto& bucket_set = it->second;

    pending_bucket_ids.insert(pending_bucket_ids.end(), bucket_set.bucket_ids().begin(), bucket_set.bucket_ids().end());

    hash.mutable_distributions()->erase(mds_id);
  }

  if (hash.distributions().empty()) return;

  const uint32_t mean_num = pending_bucket_ids.size() / hash.distributions_size();
  uint32_t pending_offset = 0;
  for (auto& [_, bucket_set] : *hash.mutable_distributions()) {
    for (uint32_t i = 0; i < mean_num; ++i) {
      bucket_set.add_bucket_ids(pending_bucket_ids[pending_offset++]);
    }
  }

  for (uint32_t i = pending_offset; i < pending_bucket_ids.size(); ++i) {
    hash.mutable_distributions()->begin()->second.add_bucket_ids(pending_bucket_ids[i]);
  }

  // sort bucket id
  for (auto& [_, bucket_set] : *hash.mutable_distributions()) {
    std::sort(bucket_set.mutable_bucket_ids()->begin(), bucket_set.mutable_bucket_ids()->end());
  }
}

Status FileSystem::QuitFs(Context& ctx, const std::vector<uint64_t>& mds_ids, const std::string& reason) {
  if (PartitionType() != pb::mds::PartitionType::PARENT_ID_HASH_PARTITION) {
    return Status(pb::error::ENOT_SUPPORT, "not support join fs for mono partition");
  }

  auto miss_mds_fn = [&](const pb::mds::HashPartition& hash) -> bool {
    for (const auto& mds_id : mds_ids) {
      if (hash.distributions().find(mds_id) != hash.distributions().end()) {
        return false;
      }
    }

    return true;
  };

  std::vector<uint64_t> old_mds_ids;
  auto handler = [&](PartitionPolicy& partition_policy, FsOpLog& log) -> Status {
    auto* hash = partition_policy.mutable_parent_hash();

    if (hash->distributions_size() <= 1) {
      return Status(pb::error::EINTERNAL, "not enough mds");
    }
    if (miss_mds_fn(*hash)) {
      return Status(pb::error::ENOT_FOUND, "not found mds");
    }

    old_mds_ids = GetMdsIdFromHashPartitioin(*hash);

    ReDistributeByDeleteMds(mds_ids, *hash);

    CHECK(HashPartitionHelper::CheckHashPartition(*hash)) << "invalid hash partition bucket id size.";

    hash->set_expect_mds_num(hash->distributions_size());

    log.set_fs_name(FsName());
    log.set_fs_id(fs_id_);
    log.set_type(pb::mds::FsOpLog::QUIT_FS);
    ::dingofs::Helper::VectorToPbRepeated(mds_ids, log.mutable_quit_fs()->mutable_mds_ids());
    log.set_comment(reason);

    return Status::OK();
  };

  auto& trace = ctx.GetTrace();
  UpdateFsPartitionOperation operation(trace, FsName(), handler);

  auto status = RunOperation(&operation);
  if (!status.ok()) return status;

  auto& result = operation.GetResult();

  RefreshFsInfo(result.fs_info, "quit_fs");

  NotifyBuddyRefreshFsInfo(old_mds_ids, result.fs_info, "quit_fs");

  return Status::OK();
}

Status FileSystem::QuitAndJoinFs(Context& ctx, const std::vector<uint64_t>& quit_mds_ids,
                                 const std::vector<uint64_t>& join_mds_ids, const std::string& reason) {
  if (PartitionType() != pb::mds::PartitionType::PARENT_ID_HASH_PARTITION) {
    return Status(pb::error::ENOT_SUPPORT, "not support join fs for mono partition");
  }

  auto miss_mds_fn = [&](const pb::mds::HashPartition& hash) -> bool {
    for (const auto& mds_id : quit_mds_ids) {
      if (hash.distributions().find(mds_id) != hash.distributions().end()) {
        return false;
      }
    }

    return true;
  };

  auto has_mds_fn = [&](const pb::mds::HashPartition& hash) -> bool {
    for (const auto& mds_id : join_mds_ids) {
      if (hash.distributions().find(mds_id) != hash.distributions().end()) {
        return true;
      }
    }

    return false;
  };

  std::vector<uint64_t> old_mds_ids;
  auto handler = [&](PartitionPolicy& partition_policy, FsOpLog& log) -> Status {
    auto* hash = partition_policy.mutable_parent_hash();

    if (hash->distributions_size() <= 1) {
      return Status(pb::error::EINTERNAL, "not enough mds");
    }
    if (miss_mds_fn(*hash)) {
      return Status(pb::error::ENOT_FOUND, "not found mds");
    }
    if (has_mds_fn(*hash)) {
      return Status(pb::error::EEXISTED, "mds already exists");
    }

    old_mds_ids = GetMdsIdFromHashPartitioin(*hash);

    ReDistributeByDeleteMds(quit_mds_ids, *hash);

    CHECK(HashPartitionHelper::CheckHashPartition(*hash)) << "invalid hash partition bucket id size.";

    DistributeByMean(join_mds_ids, *hash);

    CHECK(HashPartitionHelper::CheckHashPartition(*hash)) << "invalid hash partition bucket id size.";

    log.set_fs_name(FsName());
    log.set_fs_id(fs_id_);
    log.set_type(pb::mds::FsOpLog::QUIT_AND_JOIN_FS);
    ::dingofs::Helper::VectorToPbRepeated(quit_mds_ids, log.mutable_quit_and_join_fs()->mutable_quit_mds_ids());
    ::dingofs::Helper::VectorToPbRepeated(join_mds_ids, log.mutable_quit_and_join_fs()->mutable_join_mds_ids());
    log.set_comment(reason);

    return Status::OK();
  };

  auto& trace = ctx.GetTrace();
  UpdateFsPartitionOperation operation(trace, FsName(), handler);

  auto status = RunOperation(&operation);
  if (!status.ok()) return status;

  auto& result = operation.GetResult();

  RefreshFsInfo(result.fs_info, "quit_and_join_fs");

  NotifyBuddyRefreshFsInfo(old_mds_ids, result.fs_info, "quit_and_join_fs");

  return Status::OK();
}

static void GetQuitAndJoinMdsIds(const std::vector<uint64_t>& old_mds_ids, const std::vector<uint64_t>& new_mds_ids,
                                 std::vector<uint64_t>& quit_mds_ids, std::vector<uint64_t>& join_mds_ids) {
  for (const auto& mds_id : old_mds_ids) {
    if (std::find(new_mds_ids.begin(), new_mds_ids.end(), mds_id) == new_mds_ids.end()) {  // NOLINT
      quit_mds_ids.push_back(mds_id);
    }
  }

  for (const auto& mds_id : new_mds_ids) {
    if (std::find(old_mds_ids.begin(), old_mds_ids.end(), mds_id) == old_mds_ids.end()) {  // NOLINT
      join_mds_ids.push_back(mds_id);
    }
  }
}

Status FileSystem::UpdatePartitionPolicy(const std::map<uint64_t, BucketSetEntry>& distributions,
                                         const std::string& reason) {
  auto handler = [&](PartitionPolicy& partition_policy, FsOpLog& log) -> Status {
    auto* hash = partition_policy.mutable_parent_hash();

    auto old_mds_ids = Helper::GetMdsIds(*hash);
    auto new_mds_ids = Helper::GetMdsIds(distributions);

    hash->mutable_distributions()->clear();
    for (const auto& [mds_id, bucket_set] : distributions) {
      hash->mutable_distributions()->insert({mds_id, bucket_set});
    }

    CHECK(HashPartitionHelper::CheckHashPartition(*hash)) << "invalid hash partition bucket id size.";

    std::vector<uint64_t> quit_mds_ids, join_mds_ids;
    GetQuitAndJoinMdsIds(old_mds_ids, new_mds_ids, quit_mds_ids, join_mds_ids);

    log.set_fs_name(FsName());
    log.set_fs_id(fs_id_);
    log.set_type(pb::mds::FsOpLog::QUIT_AND_JOIN_FS);
    ::dingofs::Helper::VectorToPbRepeated(quit_mds_ids, log.mutable_quit_and_join_fs()->mutable_quit_mds_ids());
    ::dingofs::Helper::VectorToPbRepeated(join_mds_ids, log.mutable_quit_and_join_fs()->mutable_join_mds_ids());
    log.set_comment(reason);

    return Status::OK();
  };

  Trace trace;
  UpdateFsPartitionOperation operation(trace, FsName(), handler);

  auto status = RunOperation(&operation);
  if (!status.ok()) return status;

  auto& result = operation.GetResult();

  RefreshFsInfo(result.fs_info, reason);

  return Status::OK();
}

void FileSystem::CleanExpiredCache() {
  uint64_t now_s = utils::Timestamp();

  uint64_t expired_time = now_s - FLAGS_mds_clean_expire_s;
  partition_cache_.CleanExpired(expired_time);
  inode_cache_.CleanExpired(expired_time);
  chunk_cache_.CleanExpired(expired_time);
  parent_memo_.CleanExpired(expired_time);
}

void FileSystem::DescribeByJson(Json::Value& value) {
  value["fs_id"] = fs_id_;
  value["fs_name"] = fs_info_->GetName();
  value["uuid"] = fs_info_->GetUUID();
  value["version"] = fs_info_->GetVersion();

  Json::Value partition_cache;
  partition_cache_.DescribeByJson(partition_cache);
  value["partition_cache"] = partition_cache;

  Json::Value inode_cache;
  inode_cache_.DescribeByJson(inode_cache);
  value["inode_cache"] = inode_cache;

  Json::Value chunk_cache;
  chunk_cache_.DescribeByJson(chunk_cache);
  value["chunk_cache"] = chunk_cache;

  Json::Value parent_memo;
  parent_memo_.DescribeByJson(parent_memo);
  value["parent_memo"] = parent_memo;
}

void FileSystem::Summary(Json::Value& value) {
  CHECK(value.isObject()) << "value is not object.";

  Json::Value fs_value = Json::arrayValue;

  Json::Value partition_value = Json::objectValue;
  partition_cache_.Summary(partition_value);
  fs_value.append(partition_value);

  Json::Value inode_value = Json::objectValue;
  inode_cache_.Summary(inode_value);
  fs_value.append(inode_value);

  Json::Value chunk_value = Json::objectValue;
  chunk_cache_.Summary(chunk_value);
  fs_value.append(chunk_value);

  Json::Value file_session_value = Json::objectValue;
  file_session_manager_.Summary(file_session_value);
  fs_value.append(file_session_value);

  Json::Value parent_memo_value = Json::objectValue;
  parent_memo_.Summary(parent_memo_value);
  fs_value.append(parent_memo_value);

  value["fsid"] = fs_id_;
  value["fs_name"] = fs_info_->GetName();
  value["caches"] = fs_value;
}

Status FileSystem::DescribePartitionShard(Ino ino, Json::Value& value) {
  auto partition = GetPartitionFromCache(ino);
  if (partition == nullptr) {
    Context ctx;
    InodeSPtr inode;
    auto status = GetInodeFromStore(ctx, ino, "DescribePartitionShard", false, inode);
    if (!status.ok()) return status;

    partition = ShardPartition::New(operation_processor_, inode->ToAttr());
  }
  partition->Dump(value);
  return Status::OK();
}

Status FileSystem::RunOperation(Operation* operation) {
  CHECK(operation != nullptr) << "operation is null.";

  if (!operation->IsBatchRun()) {
    return operation_processor_->RunAlone(operation);
  }

  bthread::CountdownEvent count_down(1);

  operation->SetEvent(&count_down);

  if (!operation_processor_->RunBatched(operation)) {
    return Status(pb::error::EINTERNAL, "commit mutation fail");
  }

  CHECK(count_down.wait() == 0) << "count down wait fail.";

  return operation->GetStatus();
}

// odd number is dir inode
Status FileSystem::GenDirIno(Ino& ino) {
  bool ret = ino_id_generator_->GenID(2, ino);

  if (!FLAGS_mds_ino_generator_share_enable) {
    ino = (self_mds_id_ << kInoMdsIdBits) + ((ino & kInoBucketMask) << kInoShiftBits) + (ino & kInoMask);
  }
  ino = (ino & 1) ? ino : (ino + 1);  // ensure odd number for dir inode

  return ret ? Status::OK() : Status(pb::error::EALLOC_ID, "generate inode id fail");
}

// even number is file inode
Status FileSystem::GenFileIno(Ino& ino) {
  bool ret = ino_id_generator_->GenID(2, ino);

  if (!FLAGS_mds_ino_generator_share_enable) {
    // mds_id + bucket_id + ino
    ino = (self_mds_id_ << kInoMdsIdBits) + ((ino & kInoBucketMask) << kInoShiftBits) + (ino & kInoMask);
  }
  ino = (ino & 1) ? (ino + 1) : ino;  // ensure even number for file inode

  return ret ? Status::OK() : Status(pb::error::EALLOC_ID, "generate inode id fail");
}

bool FileSystem::CanServe(uint64_t self_mds_id) {
  const auto& partition_policy = fs_info_->GetPartitionPolicy();
  if (partition_policy.type() == pb::mds::PartitionType::MONOLITHIC_PARTITION) {
    return partition_policy.mono().mds_id() == self_mds_id;

  } else if (partition_policy.type() == pb::mds::PartitionType::PARENT_ID_HASH_PARTITION) {
    return partition_policy.parent_hash().distributions().contains(self_mds_id);
  }

  return false;
}

void FileSystem::AddDentryToPartition(Ino parent, const Dentry& dentry, const AttrVersion& version) {
  // Trash parents (.trash root + hour buckets) never enter partition_cache_;
  // see FetchPartition for the design rationale.
  if (IsTrashInode(parent)) return;

  auto partition = GetPartitionFromCache(parent);
  if (partition != nullptr) {
    partition->Put(dentry, version);
  } else {
    LOG_DEBUG << fmt::format("[fs.{}.{}] partition not exist in cache.", fs_id_, parent);
  }
}

void FileSystem::DeleteDentryFromPartition(Ino parent, const std::string& name, const AttrVersion& version) {
  if (IsTrashInode(parent)) return;
  auto partition = GetPartitionFromCache(parent);
  if (partition != nullptr) {
    partition->Delete(name, version);
  } else {
    LOG_DEBUG << fmt::format("[fs.{}.{}] partition not exist in cache.", fs_id_, parent);
  }
}

void FileSystem::DeleteDentryFromPartition(Ino parent, const std::vector<std::string>& names,
                                           const AttrVersion& version) {
  if (IsTrashInode(parent)) return;
  auto partition = GetPartitionFromCache(parent);
  if (partition != nullptr) {
    partition->Delete(names, version);
  } else {
    LOG_DEBUG << fmt::format("[fs.{}.{}] partition not exist in cache.", fs_id_, parent);
  }
}

void FileSystem::RefreshPartitionVersion(Ino parent, const AttrVersion& version) {
  if (IsTrashInode(parent)) return;

  auto partition = GetPartitionFromCache(parent);
  if (partition != nullptr) partition->RefreshVersion(version);
}

Status FileSystem::GetPartition(Context& ctx, Ino parent, PartitionPtr& out_partition) {
  auto status = GetPartition(ctx, ctx.GetInodeVersion(), parent, out_partition);
  if (status.ok()) {
    LOG_DEBUG << fmt::format("[fs.{}.{}.{}] get partition({}/{}) this({}).", fs_id_, out_partition->INo(),
                             ctx.RequestId(), out_partition->BaseVersion(), out_partition->CompleteVersion(),
                             (void*)out_partition.get());
  }

  return status;
}

Status FileSystem::GetPartition(Context& ctx, uint64_t version, Ino parent, PartitionPtr& out_partition) {
  auto& trace = ctx.GetTrace();
  const bool bypass_cache = ctx.IsBypassCache();
  const bool use_base_version = ctx.UseBaseVersion();
  const std::string& request_id = ctx.RequestId();
  const std::string& method_name = ctx.MethodName();

  // Trash parents bypass partition_cache_: client routing fans them across
  // MDSes (random fallback), buckets have a frozen attr.version, and GC
  // patches KV out-of-band — any cache would go stale undetectably. Trash
  // listing is admin-rare, so a per-request ShardPartition is acceptable.
  if (IsTrashInode(parent)) {
    return FetchPartition(ctx, parent, fmt::format("Trash.{}.{}", method_name, request_id), out_partition);
  }

  if (bypass_cache) {
    auto status = FetchPartition(ctx, parent, fmt::format("bypass.{}.{}", method_name, request_id), out_partition);
    if (!status.ok()) {
      return Status(status.error_code(), fmt::format("not found partition({}), {}.", parent, status.error_str()));
    }

    return status;
  }

  auto partition = GetPartitionFromCache(parent);
  if (partition == nullptr) {
    auto status = FetchPartition(ctx, parent, fmt::format("cache-miss.{}.{}", method_name, request_id), out_partition);
    if (!status.ok()) {
      return Status(status.error_code(), fmt::format("not found partition({}), {}.", parent, status.error_str()));
    }

    return status;
  }

  uint64_t cache_version = use_base_version ? partition->BaseVersion() : partition->CompleteVersion();
  if (version > cache_version) {
    std::string reason = fmt::format("out-of-date.{}.{}.[{},cache{},req{}]", method_name, request_id, use_base_version,
                                     cache_version, version);
    auto status = FetchPartition(ctx, parent, reason, out_partition);
    if (!status.ok()) {
      return Status(status.error_code(), fmt::format("not found partition({}), {}.", parent, status.error_str()));
    }

    // singleflight may have piggybacked on a fetch started before this
    // request; re-validate and refetch (as a new leader) if still stale.
    uint64_t got_version = use_base_version ? out_partition->BaseVersion() : out_partition->CompleteVersion();
    if (version > got_version) {
      status = FetchPartition(ctx, parent, reason + ".retry", out_partition);
      if (!status.ok()) {
        return Status(status.error_code(), fmt::format("not found partition({}), {}.", parent, status.error_str()));
      }
    }

    return status;
  }

  if (partition->NeedCompact()) {
    auto status = FetchPartition(ctx, parent, "compact", out_partition);
    if (!status.ok()) {
      return Status(status.error_code(), fmt::format("not found partition({}), {}.", parent, status.error_str()));
    }

    return status;
  }

  trace.SetHitPartition();
  out_partition = partition;

  return Status::OK();
}

PartitionPtr FileSystem::GetPartitionFromCache(Ino parent) { return partition_cache_.Get(parent); }

std::vector<PartitionPtr> FileSystem::GetAllPartitionsFromCache() { return partition_cache_.GetAll(); }

Status FileSystem::FetchPartition(Context& ctx, Ino parent, const std::string& reason, PartitionPtr& out_partition) {
  // Trash parents never enter partition_cache_ and are admin-rare — skip singleflight.
  if (IsTrashInode(parent)) {
    return DoFetchPartition(ctx, parent, reason, out_partition);
  }

  if (!FLAGS_mds_partition_inflight_controller_enable) {
    return DoFetchPartition(ctx, parent, reason, out_partition);
  }

  // singleflight: coalesce concurrent store fetches of the same parent. The
  // leader fetches, followers wait and share status/partition. OutOfDate
  // callers re-validate the version in GetPartition and refetch if stale.
  // std::shared_ptr<InflightPartitionFetch> inflight;
  bool is_leader = false;
  auto inflight = partition_inflight_controller_.GetOrCreate(parent, is_leader);

  if (!is_leader) {
    inflight->done.wait();
    out_partition = inflight->value;
    return inflight->status;
  }

  inflight->status = DoFetchPartition(ctx, parent, reason, out_partition);
  inflight->value = out_partition;
  partition_inflight_controller_.Delete(parent);

  inflight->done.signal();

  return inflight->status;
}

Status FileSystem::DoFetchPartition(Context& ctx, Ino parent, const std::string& reason, PartitionPtr& out_partition) {
  auto& trace = ctx.GetTrace();
  const std::string& request_id = ctx.RequestId();
  const std::string& method_name = ctx.MethodName();

  utils::Duration duration;

  // Trash parents never enter partition_cache_ — rationale in GetPartition().
  // Build a fresh ShardPartition (empty shard_boundaries_ → one Range{"",""}
  // shard loaded on first access) and return before the cache PutIf at the
  // bottom of this function.
  if (IsTrashInode(parent)) {
    AttrEntry attr;
    if (parent == kTrashInodeId) {
      attr = BuildTrashInodeAttr(fs_id_, GetFsInfo().create_time_s() * 1000000000ULL);
    } else {
      GetInodeAttrOperation operation(trace, fs_id_, parent);
      auto status = RunOperation(&operation);
      if (!status.ok()) return status;
      attr = operation.GetResult().attr_with_mutation.ToCompleteAttr();
    }
    out_partition = ShardPartition::New(operation_processor_, attr);
    LOG_DEBUG << fmt::format("[fs.{}.{}.{}.{}][{}us] fetch partition (trash, no-cache), version({}) reason({}).",
                             fs_id_, parent, method_name, request_id, duration.ElapsedUs(), attr.version(), reason);
    return Status::OK();
  }

  GetInodeAttrOperation operation(trace, fs_id_, parent);
  auto status = RunOperation(&operation);
  if (!status.ok()) return status;
  auto attr_with_mutation = std::move(operation.GetResult().attr_with_mutation);
  // auto attr = attr_with_mutation.ToCompleteAttr();

  auto partition = ShardPartition::New(operation_processor_, attr_with_mutation);
  out_partition = partition_cache_.PutIf(partition);

  UpsertInodeCache(attr_with_mutation, reason);

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}.{}][{}us] fetch partition, version({}) shard_boundaries({}) reason({}).",
                           fs_id_, parent, method_name, request_id, duration.ElapsedUs(),
                           attr_with_mutation.CompleteVersion(),
                           ::dingofs::Helper::VectorToString(
                               ::dingofs::Helper::PbRepeatedToVector(attr_with_mutation.attr.shard_boundaries())),
                           reason);

  return Status::OK();
}

Status FileSystem::GetDentryFromStore(Ino parent, const std::string& name, Dentry& dentry) {
  Trace trace;
  GetDentryOperation operation(trace, fs_id_, parent, name);

  auto status = RunOperation(&operation);
  if (!status.ok()) return status;
  LOG_DEBUG << fmt::format("[fs.{}] fetch dentry({}/{}).", fs_id_, parent, name);

  auto& result = operation.GetResult();
  dentry = Dentry(result.dentry);

  return Status::OK();
}

Status FileSystem::ListDentryFromStore(Ino parent, const std::string& last_name, uint32_t limit, bool is_only_dir,
                                       std::vector<Dentry>& dentries) {
  limit = limit > 0 ? limit : UINT32_MAX;

  Trace trace;
  ScanDentryOperation operation(trace, fs_id_, parent, last_name, [&](DentryEntry dentry) -> bool {
    if (is_only_dir && dentry.type() != pb::mds::FileType::DIRECTORY) {
      return true;  // skip non-directory entries
    }

    dentries.push_back(Dentry(dentry));
    return dentries.size() < limit;
  });

  return RunOperation(&operation);
}

template <typename Fn>
Status FileSystem::ForEachDentryPage(Context& ctx, Ino ino, bool is_only_dir, Fn fn) {
  constexpr uint32_t kDirStatScanPageSize = 1000;
  std::string last_name;
  for (;;) {
    std::vector<Dentry> dentries;
    auto status = ListDentry(ctx, ino, last_name, kDirStatScanPageSize, is_only_dir, dentries);
    if (!status.ok()) return status;
    if (dentries.empty()) break;

    const bool full_page = dentries.size() >= kDirStatScanPageSize;
    // The store-backed ListDentry scans inclusive of last_name while the cache
    // path is exclusive; drop the duplicated boundary entry so it is never
    // processed twice across pages (names are unique within a directory).
    const bool dup_front = (!last_name.empty() && dentries.front().Name() == last_name);
    last_name = dentries.back().Name();
    if (dup_front) dentries.erase(dentries.begin());

    if (!dentries.empty()) {
      status = fn(dentries);
      if (!status.ok()) return status;
    }

    if (!full_page) break;
  }
  return Status::OK();
}

Status FileSystem::GetInode(Context& ctx, Ino ino, InodeSPtr& out_inode) {
  return GetInode(ctx, ctx.GetInodeVersion(), ino, out_inode);
}

Status FileSystem::GetInode(Context& ctx, uint64_t version, Ino ino, InodeSPtr& out_inode) {
  auto& trace = ctx.GetTrace();
  const bool bypass_cache = ctx.IsBypassCache();
  const bool use_base_version = ctx.UseBaseVersion();
  const std::string& request_id = ctx.RequestId();
  const std::string& method_name = ctx.MethodName();

  if (bypass_cache) {
    return GetInodeFromStore(ctx, ino, fmt::format("bypass.{}.{}", method_name, request_id), false, out_inode);
  }

  auto inode = GetInodeFromCache(ino);
  if (inode == nullptr) {
    return GetInodeFromStore(ctx, ino, fmt::format("cache-miss.{}.{}", method_name, request_id), true, out_inode);
  }

  if (!inode->IsFresh()) {
    std::string reason = fmt::format("stale.{}.{}", method_name, request_id);
    return GetInodeFromStore(ctx, ino, reason, true, out_inode);
  }

  uint64_t cache_version = use_base_version ? inode->BaseVersion() : inode->CompleteVersion();
  if (cache_version < version) {
    std::string reason = fmt::format("out-of-date.{}.{}.[{},cache{},req{}]", method_name, request_id, use_base_version,
                                     cache_version, version);
    return GetInodeFromStore(ctx, ino, reason, true, out_inode);
  }

  out_inode = inode;
  trace.SetHitInode();

  return Status::OK();
}

Status FileSystem::GetInodeFromStore(Context& ctx, Ino ino, const std::string& reason, bool is_cache,
                                     InodeSPtr& out_inode) {
  const auto& request_id = ctx.RequestId();
  const auto& method_name = ctx.MethodName();

  // kTrashInodeId is virtual — synthesize its attr on demand.
  if (ino == kTrashInodeId) {
    auto attr = BuildTrashInodeAttr(fs_id_, GetFsInfo().create_time_s() * 1000000000ULL);
    out_inode = Inode::New(attr);
    if (is_cache) {
      std::string reason = fmt::format("trash-virtual.{}.{}", method_name, request_id);
      UpsertInodeCache(attr, reason);
    }
    return Status::OK();
  }

  Trace trace;
  GetInodeAttrOperation operation(trace, fs_id_, ino);

  auto status = RunOperation(&operation);
  if (!status.ok()) {
    if (status.error_code() != pb::error::ENOT_FOUND) {
      LOG(ERROR) << fmt::format("[fs.{}.{}.{}.{}] fetch inode from store fail, reason({}), status({}).", fs_id_,
                                method_name, request_id, ino, reason, status.error_str());
    }
    return Status(status.error_code(), fmt::format("get inode({}) {}.", ino, status.error_str()));
  }

  auto& result = operation.GetResult();
  auto& attr_with_mutation = result.attr_with_mutation;

  out_inode = is_cache ? UpsertInodeCache(attr_with_mutation, reason) : Inode::New(attr_with_mutation);

  LOG_DEBUG << fmt::format("[fs.{}.{}.{}.{}] fetch inode, version({}) is_cache({}) reason({}).", fs_id_, method_name,
                           request_id, ino, attr_with_mutation.attr.version(), is_cache, reason);

  return Status::OK();
}

Status FileSystem::BatchGetInodeFromStore(Context& ctx, std::vector<uint64_t> inoes, const std::string& reason,
                                          bool is_cache, std::vector<InodeSPtr>& out_inodes) {
  auto& trace = ctx.GetTrace();
  const auto& request_id = ctx.RequestId();
  const auto& method_name = ctx.MethodName();

  BatchGetInodeAttrOperation operation(trace, fs_id_, inoes);

  auto status = RunOperation(&operation);
  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  for (auto& attr_with_mutation : result.attr_with_mutations) {
    out_inodes.push_back(is_cache ? UpsertInodeCache(attr_with_mutation, reason) : Inode::New(attr_with_mutation));

    const auto& attr = attr_with_mutation.attr;
    LOG_DEBUG << fmt::format("[fs.{}.{}.{}.{}] fetch inode, version({}) is_cache({}) reason({}).", fs_id_, method_name,
                             request_id, attr.ino(), attr.version(), is_cache, reason);
  }

  return Status::OK();
}

Status FileSystem::GetDelFileFromStore(Ino ino, AttrEntry& out_attr) {
  Trace trace;
  GetDelFileOperation operation(trace, fs_id_, ino);

  auto status = RunOperation(&operation);
  if (!status.ok()) return status;

  auto& result = operation.GetResult();
  out_attr = result.attr;

  return Status::OK();
}

InodeSPtr FileSystem::GetInodeFromCache(Ino ino) { return inode_cache_.Get(ino); }

std::vector<InodeSPtr> FileSystem::GetAllInodesFromCache() { return inode_cache_.GetAll(); }

void FileSystem::InsertInodeCache(const AttrEntry& attr, const std::string& reason) {
  inode_cache_.Insert(attr, reason);
}

InodeSPtr FileSystem::UpsertInodeCache(const AttrWithMutation& attr_with_mutation, const std::string& reason) {
  return inode_cache_.PutIf(attr_with_mutation, reason);
}

InodeSPtr FileSystem::UpsertInodeCache(const AttrEntry& attr, const std::string& reason) {
  return inode_cache_.PutIf(attr, reason);
}

void FileSystem::DeleteInodeFromCache(Ino ino) { inode_cache_.Delete(ino); }

void FileSystem::ClearCache() {
  ClearPartitionCache();
  ClearInodeCache();
  ClearChunkCache();
}

void FileSystem::ClearInodeCache() { inode_cache_.Clear(); }

void FileSystem::ClearPartitionCache() { partition_cache_.Clear(); }

void FileSystem::ClearChunkCache() { chunk_cache_.Clear(); }

void FileSystem::BatchDeleteCache(uint32_t bucket_num, const std::set<uint32_t>& bucket_ids) {
  if (bucket_ids.empty()) return;

  auto check_fn = [&](const Ino& ino) -> bool {
    uint32_t bucket_id = ino % bucket_num;

    return (bucket_ids.find(bucket_id) != bucket_ids.end());
  };

  partition_cache_.DeleteIf(check_fn);
  inode_cache_.DeleteIf(check_fn);
  chunk_cache_.BatchDeleteIf(check_fn);
}

uint64_t FileSystem::GetMdsIdByIno(Ino ino) {
  ino = (ino != kRootParentIno) ? ino : kRootIno;
  auto partition_policy = fs_info_->GetPartitionPolicy();
  const auto& parent_hash = partition_policy.parent_hash();

  uint64_t target_mds_id = 0;
  uint32_t target_bucket_id = ino % parent_hash.bucket_num();
  for (const auto& [mds_id, bucket_set] : parent_hash.distributions()) {
    for (const auto& bucket_id : bucket_set.bucket_ids()) {
      if (bucket_id == target_bucket_id) {
        target_mds_id = mds_id;
        break;
      }
    }

    if (target_mds_id > 0) break;
  }

  return target_mds_id;
}

void FileSystem::UpdateParentMemo(const std::vector<Ino>& ancestors) {
  if (IsParentHashPartition()) {
    for (size_t i = 1; i < ancestors.size(); ++i) {
      const Ino& ino = ancestors[i - 1];
      const Ino& parent = ancestors[i];

      // update parent memo
      parent_memo_.Remeber(ino, parent);
    }
  }
}

void FileSystem::NotifyBuddyRefreshFsInfo(std::vector<uint64_t> mds_ids, const FsInfoEntry& fs_info,
                                          const std::string& reason) {
  for (auto mds_id : mds_ids) {
    if (mds_id == 0 || mds_id == self_mds_id_) continue;

    notify_buddy_->AsyncNotify(
        notify::RefreshFsInfoMessage::Create(mds_id, fs_info.fs_id(), fs_info.fs_name(), reason));
  }
}

void FileSystem::NotifyBuddyRefreshInode(const AttrEntry& attr, const std::string& reason) {
  NotifyBuddyRefreshInode(attr.parents(), {.attr = attr}, reason);
}

void FileSystem::NotifyBuddyRefreshInode(const PBvector<Ino>& parents, const AttrOrMutation& attr_or_mutation,
                                         const std::string& reason) {
  if (notify_buddy_ == nullptr) return;

  Ino ino = attr_or_mutation.attr.ino() != 0 ? attr_or_mutation.attr.ino() : attr_or_mutation.mutation.ino();
  if (ino == kRootIno) return;

  CHECK(parents.size() >= 1) << fmt::format("parent size should be 1, but is {} ino({}).", parents.size(), ino);

  const std::string notify_reason = reason + ".notifybuddy";
  absl::flat_hash_set<uint64_t> notified_mds_ids;
  for (const Ino& parent : parents) {
    uint64_t mds_id = GetMdsIdByIno(parent);

    CHECK(mds_id != 0) << fmt::format("mds id should not be 0, ino({}).", parent);
    if (notified_mds_ids.contains(mds_id)) continue;

    if (mds_id != self_mds_id_) {
      notify_buddy_->AsyncNotify(notify::RefreshInodeMessage::Create(mds_id, fs_id_, attr_or_mutation.attr,
                                                                     attr_or_mutation.mutation, notify_reason));
    }

    notified_mds_ids.insert(mds_id);
  }
}

void FileSystem::NotifyBuddyCleanPartitionCache(Ino ino, const std::string& reason) {
  if (notify_buddy_ == nullptr) return;

  auto mds_id = GetMdsIdByIno(ino);
  CHECK(mds_id != 0) << fmt::format("mds id should not be 0, ino({}).", ino);
  if (mds_id == self_mds_id_) {
    partition_cache_.Delete(ino);

  } else {
    notify_buddy_->AsyncNotify(notify::RefreshPartitionMessage::Create(mds_id, fs_id_, ino, 0, reason));
  }
}

void FileSystem::AsyncUpdateDirStat(Ino parent, int64_t length_delta, int64_t inode_delta, int64_t dir_delta,
                                    const std::string& reason) {
  if (!EnableDirStats()) return;
  // Trash buckets (kTrashInodeId and the hour-bucket inodes) are never tracked.
  // Gate here so every caller is covered in one place -- e.g. a Rename rescuing
  // a child out of an hour bucket, or a flush/setattr on a hardlinked file whose
  // parents still include a bucket -- instead of each site needing its own guard
  // (a missed one silently materializes a never-reclaimed bucket record).
  if (IsTrashInode(parent)) return;

  dir_stat_manager_.AsyncUpdateDirStat(parent, length_delta, inode_delta, dir_delta, reason);
}

TrashMove FileSystem::BuildTrashMove(Ino parent) {
  TrashMove trash;
  if (IsTrashInode(parent) || !EnableTrash()) return trash;

  trash.enable = true;

  uint64_t now_s = utils::Timestamp();
  trash.bucket_name = FormatTrashBucketName(now_s);
  Ino bucket_ino = kTrashInodeId + (now_s / 3600);
  trash.bucket_ino = (bucket_ino & 1) ? bucket_ino : bucket_ino + 1;  // ensure odd

  LOG(INFO) << fmt::format("[fs.{}] build trash move bucket_name({}), bucket_ino({}).", fs_id_, trash.bucket_name,
                           trash.bucket_ino);

  trash.already_exist = (trash.bucket_ino == last_trash_bucket_ino_);

  return trash;
}

void FileSystem::RecordTrashMoveOutcome(Ino bucket_ino) {
  if (last_trash_bucket_ino_.load(std::memory_order_acquire) < bucket_ino) {
    last_trash_bucket_ino_.store(bucket_ino, std::memory_order_release);
  }
}

FileSystemSet::FileSystemSet(KVStorageSPtr kv_storage, MDSMeta self_mds_meta, MDSMetaMapSPtr mds_meta_map,
                             OperationProcessorSPtr operation_processor, notify::NotifyBuddySPtr notify_buddy)
    : kv_storage_(kv_storage),
      self_mds_meta_(self_mds_meta),
      mds_meta_map_(mds_meta_map),
      operation_processor_(operation_processor),
      warmup_processor_(WarmupProcessor::New(operation_processor)),
      notify_buddy_(notify_buddy) {
  fs_id_generator_ = NewFsIdGenerator(kv_storage_);
  CHECK(fs_id_generator_ != nullptr) << "fs_id_generator is null.";

  slice_id_generator_ = FLAGS_mds_slice_id_generator_share_enable
                            ? NewSliceIdGenerator(kv_storage_)
                            : NewSliceIdGenerator(self_mds_meta_.ID(), kv_storage_);
  CHECK(slice_id_generator_ != nullptr) << "slice_id_generator is null.";

  quota_worker_set_ = ExecqWorkerSet::NewUnique(kQuotaWorkerSetName, FLAGS_mds_quota_worker_num,
                                                FLAGS_mds_quota_worker_max_pending_num, true);
  CHECK(quota_worker_set_ != nullptr) << "quota_worker_set is null.";

  dir_stat_worker_set_ = ExecqWorkerSet::NewUnique(kDirStatWorkerSetName, FLAGS_mds_dir_stat_worker_num,
                                                   FLAGS_mds_dir_stat_worker_max_pending_num, true);
  CHECK(dir_stat_worker_set_ != nullptr) << "dir_stat_worker_set is null.";
}

FileSystemSet::~FileSystemSet() {}  // NOLINT

bool FileSystemSet::Init() {
  CHECK(kv_storage_ != nullptr) << "kv_storage is null.";
  CHECK(mds_meta_map_ != nullptr) << "mds_meta_map is null.";
  CHECK(operation_processor_ != nullptr) << "operation_processor is null.";

  if (!fs_id_generator_->Init()) {
    LOG(ERROR) << "[fsset] init fs id generator fail.";
    return false;
  }

  if (!slice_id_generator_->Init()) {
    LOG(ERROR) << "[fsset] init slice id generator fail.";
    return false;
  }

  if (!quota_worker_set_->Init()) {
    LOG(ERROR) << "[fsset] init quota worker set fail.";
    return false;
  }

  if (!dir_stat_worker_set_->Init()) {
    LOG(ERROR) << "[fsset] init dir stat worker set fail.";
    return false;
  }

  if (!warmup_processor_->Init()) {
    LOG(ERROR) << "[fsset] init warmup processor fail.";
    return false;
  }

  if (!IsExistMetaTable()) {
    LOG(ERROR) << "[fsset] not exist fs table.";
    return false;
  }

  if (!LoadFileSystems()) {
    LOG(ERROR) << "[fsset] load already exist file systems fail.";
    return false;
  }

  constexpr size_t kFsMapSize = 1024;
  if (!fs_map_.Init(kFsMapSize)) {
    LOG(ERROR) << "[fsset] init fs map fail.";
    return false;
  }

  return true;
}

void FileSystemSet::Stop(bool is_force) {
  if (warmup_processor_ != nullptr) {
    warmup_processor_->Stop();
  }

  if (dir_stat_worker_set_ != nullptr) {
    dir_stat_worker_set_->Stop();
  }

  if (quota_worker_set_ != nullptr) {
    quota_worker_set_->Stop();
  }

  if (slice_id_generator_ != nullptr) {
    slice_id_generator_->Stop();
  }

  if (fs_id_generator_ != nullptr) {
    fs_id_generator_->Stop();
  }
}

static Status ValidateCreateFsParam(const FileSystemSet::CreateFsParam& param) {
  if (param.fs_name.empty()) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "fs name is empty");
  }

  if (param.block_size == 0) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "block size is zero");
  }

  if (param.chunk_size == 0) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "chunk size is zero");
  }

  return Status::OK();
}

// todo: create fs/dentry/inode table
Status FileSystemSet::CreateFs(const CreateFsParam& param, FsInfoEntry& fs_info) {
  auto status = ValidateCreateFsParam(param);
  if (!status.ok()) {
    return status;
  }

  // when create fs fail, clean up
  auto cleanup = [&](uint32_t fs_id, int64_t table_id, const std::string& fs_key, const std::string& quota_key) {
    // clean fsmeta table
    if (table_id > 0) {
      auto status = kv_storage_->DropTable(table_id);
      if (!status.ok()) {
        LOG(ERROR) << fmt::format("[fsset.{}] clean fsmeta table fail, table_id({}) status({})", fs_id, table_id,
                                  status.error_str());
      }
    }

    // clean fs info
    if (!fs_key.empty()) {
      auto status = kv_storage_->Delete(fs_key);
      if (!status.ok()) {
        LOG(ERROR) << fmt::format("[fsset.{}] clean fs info fail, status({})", fs_id, status.error_str());
      }
    }

    // clean quota
    if (!quota_key.empty()) {
      auto status = kv_storage_->Delete(quota_key);
      if (!status.ok()) {
        LOG(ERROR) << fmt::format("[fsset.{}] clean quota info fail, status({})", fs_id, status.error_str());
      }
    }
  };

  std::string fs_key = MetaCodec::EncodeFsKey(param.fs_name);
  // check fs exist
  {
    std::string value;
    Status status = kv_storage_->Get(fs_key, value);
    if (!status.ok() && status.error_code() != pb::error::ENOT_FOUND) {
      return Status(pb::error::EINTERNAL, "get fs info fail");
    }

    if (status.ok() && !value.empty()) {
      return Status(pb::error::EEXISTED, fmt::format("fs({}) exist.", param.fs_name));
    }
  }

  // generate fs id
  uint32_t fs_id = 0;
  if (param.fs_id == 0) {
    // The generator may hand out an id that is already taken (e.g. its persisted
    // counter was reset). Skip such ids instead of failing with a misleading
    // "fs(x) exist.".
    constexpr int kMaxTryGenFsId = 100;
    int tries = 0;
    do {
      status = GenFsId(fs_id);
      if (BAIDU_UNLIKELY(!status.ok())) {
        return status;
      }
    } while (IsExistFileSystem(fs_id) && ++tries < kMaxTryGenFsId);

    if (IsExistFileSystem(fs_id)) {
      return Status(pb::error::EALLOC_ID, fmt::format("gen free fs id fail, fs({})", param.fs_name));
    }
  } else {
    fs_id = param.fs_id;
    // check fs_id exist
    if (IsExistFileSystem(fs_id)) {
      return Status(pb::error::EEXISTED, fmt::format("fs id({}) exist.", fs_id));
    }
  }

  // create dentry/inode table
  int64_t table_id = 0;
  status = CreateFsMetaTable(fs_id, param.fs_name, table_id);
  if (!status.ok()) return status;

  fs_info = GenFsInfo(fs_id, param);

  // create fs
  Trace trace;
  CreateFsOperation operation(trace, fs_info);
  status = RunOperation(&operation);
  if (!status.ok()) {
    cleanup(fs_id, table_id, "", "");
    return Status(pb::error::EBACKEND_STORE, fmt::format("put store fs fail, {}", status.error_str()));
  }

  // create FileSystem instance
  auto ino_id_generator = NewInoGenerator(fs_id);
  CHECK(ino_id_generator != nullptr) << "new id generator fail.";

  auto fs = FileSystem::New(self_mds_meta_.ID(), FsInfo::New(fs_info), std::move(ino_id_generator), slice_id_generator_,
                            operation_processor_, warmup_processor_, mds_meta_map_, quota_worker_set_,
                            dir_stat_worker_set_, notify_buddy_);
  if (!fs->Init()) {
    cleanup(fs_id, table_id, fs_key, "");
    return Status(pb::error::EINTERNAL, "init FileSystem fail");
  }

  // set quota
  status = fs->CreateQuota();
  if (!status.ok()) {
    cleanup(fs_id, table_id, fs_key, "");
    return Status(pb::error::EINTERNAL, fmt::format("create quota fail, {}", status.error_str()));
  }

  // create root inode
  status = fs->CreateRoot();
  if (!status.ok()) {
    cleanup(fs_id, table_id, fs_key, MetaCodec::EncodeFsQuotaKey(fs_id));
    return Status(pb::error::EINTERNAL, fmt::format("create root fail, {}", status.error_str()));
  }

  CHECK(AddFileSystem(fs, true)) << fmt::format("add filesystem({}) fail, already exist.", fs_id);

  return Status::OK();
}

Status FileSystemSet::MountFs(Context& ctx, const std::string& fs_name, const pb::mds::MountPoint& mountpoint) {
  CHECK(!fs_name.empty()) << "fs name is empty.";

  auto& trace = ctx.GetTrace();

  MountFsOperation operation(trace, fs_name, mountpoint);

  auto status = RunOperation(&operation);

  LOG(INFO) << fmt::format("[fsset.{}] mount fs finish, mountpoint({}) status({}).", fs_name,
                           mountpoint.ShortDebugString(), status.error_str());

  return status;
}

Status FileSystemSet::UmountFs(Context& ctx, const std::string& fs_name, const std::string& client_id) {
  CHECK(!fs_name.empty()) << "fs name is empty.";

  auto& trace = ctx.GetTrace();

  UmountFsOperation operation(trace, fs_name, client_id);

  auto status = RunOperation(&operation);

  LOG(INFO) << fmt::format("[fsset.{}] umount fs finish, client({}) status({}).", fs_name, client_id,
                           status.error_str());
  if (!status.ok() && status.error_code() != pb::error::ENOT_FOUND) {
    return status;
  }

  return Status::OK();
}

// check if fs is mounted
Status FileSystemSet::DeleteFs(Context& ctx, const std::string& fs_name, bool is_force, bool keep_data,
                               bool immediately) {
  CHECK(!fs_name.empty()) << "fs name is empty.";
  CHECK(keep_data || !immediately) << "immediately only valid with keep_data.";

  auto& trace = ctx.GetTrace();

  DeleteFsOperation operation(trace, fs_name, is_force, keep_data);

  auto status = RunOperation(&operation);

  LOG(INFO) << fmt::format("[fsset.{}] delete fs finish, status({}).", fs_name, status.error_str());

  auto& result = operation.GetResult();
  auto& fs_info = result.fs_info;

  if (!status.ok()) return status;

  DeleteFileSystem(fs_info.fs_id());

  if (immediately) {
    status = DestroyFsResource(fs_info.fs_id());
    if (!status.ok()) return status;

    // fs_info carries the renamed fs name, same as gc
    CleanFsOperation clean_operation(trace, fs_info.fs_name(), fs_info.fs_id());
    status = RunOperation(&clean_operation);
    LOG(INFO) << fmt::format("[fsset.{}] clean fs meta immediately, status({}).", fs_name, status.error_str());
  }

  return status;
}

Status FileSystemSet::UpdateFsInfo(Context& ctx, const std::string& fs_name, const FsInfoEntry& fs_info) {
  auto trace = ctx.GetTrace();

  UpdateFsOperation operation(trace, fs_name, fs_info);

  auto status = RunOperation(&operation);
  if (!status.ok()) {
    LOG(ERROR) << fmt::format("[fsset.{}] update fs info fail, status({}).", fs_name, status.error_str());
    return status;
  }

  return Status::OK();
}

Status FileSystemSet::GetFsInfo(Context& ctx, const std::string& fs_name, FsInfoEntry& fs_info) {
  auto& trace = ctx.GetTrace();

  GetFsOperation operation(trace, fs_name);

  auto status = RunOperation(&operation);
  if (!status.ok()) return status;

  auto& result = operation.GetResult();

  fs_info = result.fs_info;

  return Status::OK();
}

Status FileSystemSet::GetAllFsInfo(Context& ctx, bool include_deleted, std::vector<FsInfoEntry>& fs_infoes) {
  auto& trace = ctx.GetTrace();

  ScanFsOperation operation(trace);
  operation.SetIsolationLevel(Txn::kReadCommitted);

  auto status = RunOperation(&operation);
  if (!status.ok()) return status;

  auto& all_fs_infoes = operation.GetResult().fs_infoes;
  for (const auto& fs_info : all_fs_infoes) {
    if (include_deleted || !fs_info.is_deleted()) {
      fs_infoes.push_back(fs_info);
    }
  }

  return Status::OK();
}

Status FileSystemSet::GetDeletedFsInfo(Context& ctx, std::vector<FsInfoEntry>& fs_infoes) {
  std::vector<FsInfoEntry> all_fs_infoes;
  auto status = GetAllFsInfo(ctx, true, all_fs_infoes);
  if (!status.ok()) return status;

  for (auto& fs_info : all_fs_infoes) {
    if (fs_info.is_deleted()) {
      fs_infoes.push_back(fs_info);
    }
  }

  return Status::OK();
}

Status FileSystemSet::RefreshFsInfo(const std::string& fs_name, const std::string& reason) {
  auto fs = GetFileSystem(fs_name);
  if (fs == nullptr) {
    return Status(pb::error::ENOT_FOUND, fmt::format("not found fs({}).", fs_name));
  }

  return fs->RefreshFsInfo(reason);
}

Status FileSystemSet::RefreshFsInfo(uint32_t fs_id, const std::string& reason) {
  auto fs = GetFileSystem(fs_id);
  if (fs == nullptr) {
    return Status(pb::error::ENOT_FOUND, fmt::format("not found fs({}).", fs_id));
  }

  return fs->RefreshFsInfo(reason);
}

Status FileSystemSet::AllocSliceId(uint32_t num, uint64_t min_slice_id, uint64_t& slice_id) {
  if (!slice_id_generator_->GenID(num, min_slice_id, slice_id)) {
    return Status(pb::error::EALLOC_ID, "generate slice id fail");
  }

  return Status::OK();
}

bool FileSystemSet::IsExistFileSystem(uint32_t fs_id) { return fs_map_.IsExist(fs_id); }

FileSystemSPtr FileSystemSet::GetFileSystem(uint32_t fs_id) { return fs_map_.Get(fs_id); }

FileSystemSPtr FileSystemSet::GetFileSystem(const std::string& fs_name) {
  return fs_map_.Filter([&fs_name](const auto&, const auto& fs) { return fs->FsName() == fs_name; });
}

uint32_t FileSystemSet::GetFsId(const std::string& fs_name) {
  auto fs = GetFileSystem(fs_name);
  return fs != nullptr ? fs->FsId() : 0;
}

std::string FileSystemSet::GetFsName(uint32_t fs_id) {
  auto fs = fs_map_.Filter([fs_id](const auto&, const auto& fs) { return fs->FsId() == fs_id; });

  return fs != nullptr ? fs->FsName() : "";
}

std::string FileSystemSet::GetFsName(const std::string& client_id) {
  auto fs = fs_map_.Filter([client_id](const auto&, const auto& fs) {
    auto fs_info = fs->GetFsInfo();
    for (const auto& mountpoint : fs_info.mount_points()) {
      if (mountpoint.client_id() == client_id) {
        return true;
      }
    }

    return false;
  });

  return fs != nullptr ? fs->FsName() : "";
}

std::vector<FileSystemSPtr> FileSystemSet::GetAllFileSystem() { return fs_map_.GetAll(); }

Status FileSystemSet::CheckMdsNormal(const std::vector<uint64_t>& mds_ids) {
  for (const auto& mds_id : mds_ids) {
    if (!mds_meta_map_->IsNormalMDSMeta(mds_id)) {
      return Status(pb::error::ENOT_FOUND, fmt::format("mds({}) is not normal", mds_id));
    }
  }

  return Status::OK();
}

std::vector<std::string> FileSystemSet::GetAllClientId() {
  auto fses = GetAllFileSystem();

  std::vector<std::string> client_ids;
  for (const auto& fs : fses) {
    auto fs_info = fs->GetFsInfo();
    for (const auto& mountpoint : fs_info.mount_points()) {
      client_ids.push_back(mountpoint.client_id());
    }
  }

  return client_ids;
}

Status FileSystemSet::JoinFs(Context& ctx, uint32_t fs_id, const std::vector<uint64_t>& mds_ids,
                             const std::string& reason) {
  auto fs = GetFileSystem(fs_id);
  if (fs == nullptr) {
    return Status(pb::error::ENOT_FOUND, fmt::format("not found fs({})", fs_id));
  }

  auto status = CheckMdsNormal(mds_ids);
  if (!status.ok()) return status;

  return JoinFs(ctx, fs->FsName(), mds_ids, reason);
}

Status FileSystemSet::JoinFs(Context& ctx, const std::string& fs_name, const std::vector<uint64_t>& mds_ids,
                             const std::string& reason) {
  auto fs = GetFileSystem(fs_name);
  if (fs == nullptr) {
    return Status(pb::error::ENOT_FOUND, fmt::format("not found fs({})", fs_name));
  }

  auto status = CheckMdsNormal(mds_ids);
  if (!status.ok()) return status;

  if (fs->PartitionType() == pb::mds::PartitionType::MONOLITHIC_PARTITION) {
    if (mds_ids.size() > 1) {
      return Status(pb::error::EILLEGAL_PARAMTETER, "not support join mono fs with multiple mds");
    }

    return fs->JoinMonoFs(ctx, mds_ids.front(), reason);

  } else if (fs->PartitionType() == pb::mds::PartitionType::PARENT_ID_HASH_PARTITION) {
    return fs->JoinHashFs(ctx, mds_ids, reason);
  }

  return Status::OK();
}

Status FileSystemSet::QuitFs(Context& ctx, uint32_t fs_id, const std::vector<uint64_t>& mds_ids,
                             const std::string& reason) {
  auto fs = GetFileSystem(fs_id);
  if (fs == nullptr) {
    return Status(pb::error::ENOT_FOUND, fmt::format("not found fs({})", fs_id));
  }

  return QuitFs(ctx, fs->FsName(), mds_ids, reason);
}

Status FileSystemSet::QuitFs(Context& ctx, const std::string& fs_name, const std::vector<uint64_t>& mds_ids,
                             const std::string& reason) {
  auto fs = GetFileSystem(fs_name);
  if (fs == nullptr) {
    return Status(pb::error::ENOT_FOUND, fmt::format("not found fs({})", fs_name));
  }

  if (fs->PartitionType() == pb::mds::PartitionType::MONOLITHIC_PARTITION) {
    return Status(pb::error::EILLEGAL_PARAMTETER, "not support mono fs quit fs");

  } else if (fs->PartitionType() == pb::mds::PartitionType::PARENT_ID_HASH_PARTITION) {
    return fs->QuitFs(ctx, mds_ids, reason);

  } else {
    return Status(pb::error::ENOT_SUPPORT, reason);
  }

  return Status::OK();
}

Status FileSystemSet::GetFileSessions(uint32_t fs_id, std::vector<FileSessionEntry>& file_sessions) {
  Trace trace;
  ScanFileSessionOperation operation(trace, fs_id, [&](const FileSessionEntry& file_session) -> bool {
    file_sessions.push_back(file_session);
    return true;
  });
  operation.SetIsolationLevel(Txn::kReadCommitted);

  return RunOperation(&operation);
}

Status FileSystemSet::GetDelFiles(uint32_t fs_id, std::vector<AttrEntry>& delfiles) {
  Trace trace;
  uint32_t count = 0;
  ScanDelFileOperation operation(trace, fs_id, [&](const std::string&, const std::string& value) -> bool {
    delfiles.push_back(MetaCodec::DecodeDelFileValue(value));
    ++count;
    return true;
  });
  operation.SetIsolationLevel(Txn::kReadCommitted);

  return RunOperation(&operation);
}

Status FileSystemSet::GetDelSlices(uint32_t fs_id, std::vector<TrashSliceList>& delslices) {
  Trace trace;
  uint32_t count = 0;
  ScanDelSliceOperation operation(trace, fs_id, [&](const std::string&, const std::string& value) -> bool {
    delslices.push_back(MetaCodec::DecodeDelSliceValue(value));
    ++count;
    return true;
  });
  operation.SetIsolationLevel(Txn::kReadCommitted);

  return RunOperation(&operation);
}

Status FileSystemSet::GetFsOpLogs(uint32_t fs_id, std::vector<FsOpLog>& fs_op_logs) {
  Trace trace;
  uint32_t count = 0;
  ScanFsOpLogOperation operation(trace, fs_id, [&](const FsOpLog& oplog) -> bool {
    fs_op_logs.push_back(oplog);
    ++count;
    return true;
  });
  operation.SetIsolationLevel(Txn::kReadCommitted);

  return RunOperation(&operation);
}

Status FileSystemSet::GetSliceRefs(std::vector<SliceRefEntry>& slice_refs) {
  Trace trace;
  ScanSliceRefOperation operation(trace);
  operation.SetIsolationLevel(Txn::kReadCommitted);

  auto status = RunOperation(&operation);
  if (!status.ok()) return status;

  slice_refs = std::move(operation.GetResult().slice_refs);
  return Status::OK();
}

bool FileSystemSet::LoadFileSystems() {
  Context ctx;
  std::vector<FsInfoEntry> fs_infoes;
  auto status = GetAllFsInfo(ctx, true, fs_infoes);
  if (!status.ok()) {
    LOG(ERROR) << fmt::format("[fsset] get all fs info fail, error({}).", status.error_str());
    return false;
  }

  for (const auto& fs_info : fs_infoes) {
    if (fs_info.is_deleted()) {
      if (IsExistFileSystem(fs_info.fs_id())) {
        LOG(INFO) << fmt::format("[fsset.{}.{}] fs is deleted, clean up.", fs_info.fs_name(), fs_info.fs_id());

        DeleteFileSystem(fs_info.fs_id());
      }
      continue;
    }

    auto fs = GetFileSystem(fs_info.fs_id());
    if (fs != nullptr) {
      if (fs->UUID() == fs_info.uuid()) {
        // existing fs, just refresh info
        fs->RefreshFsInfo(fs_info, "load_fs");
        continue;

      } else {
        // delete old fs, maybe recreated
        DeleteFileSystem(fs_info.fs_id());
        LOG(INFO) << fmt::format("[fsset.{}] fs uuid not match, maybe fs deleted and recreated, uuid({}->{})",
                                 fs_info.fs_name(), fs_info.fs_id(), fs->UUID(), fs_info.uuid());
      }
    }

    // add new fs
    LOG(INFO) << fmt::format("[fsset.{}.{}] add new fs.", fs_info.fs_name(), fs_info.fs_id());

    auto ino_id_generator = NewInoGenerator(fs_info.fs_id());
    CHECK(ino_id_generator != nullptr) << "new id generator fail.";

    fs = FileSystem::New(self_mds_meta_.ID(), FsInfo::New(fs_info), std::move(ino_id_generator), slice_id_generator_,
                         operation_processor_, warmup_processor_, mds_meta_map_, quota_worker_set_,
                         dir_stat_worker_set_, notify_buddy_);
    if (!fs->Init()) {
      LOG(ERROR) << fmt::format("[fsset.{}.{}] init filesystem fail.", fs_info.fs_name(), fs_info.fs_id());
      continue;
    }

    if (!AddFileSystem(fs)) {
      LOG(WARNING) << fmt::format("[fsset.{}.{}] add filesystem fail, already exist.", fs_info.fs_name(), fs->FsId());
    }
  }

  return true;
}

void FileSystemSet::CleanExpiredCache() {
  auto fses = GetAllFileSystem();
  for (const auto& fs : fses) {
    fs->CleanExpiredCache();
  }
}

void FileSystemSet::DescribeByJson(Json::Value& value) {
  auto fses = GetAllFileSystem();

  value["count"] = fses.size();

  Json::Value fsset_value(Json::arrayValue);
  for (const auto& fs : fses) {
    Json::Value fs_value;
    fs->DescribeByJson(fs_value);
    fsset_value.append(fs_value);
  }
  value["filesystems"] = fsset_value;
}

void FileSystemSet::Summary(Json::Value& value) {
  CHECK(value.isArray()) << "value is not array.";

  auto fses = GetAllFileSystem();
  for (auto& fs : fses) {
    Json::Value fs_value(Json::objectValue);
    fs->Summary(fs_value);
    value.append(fs_value);
  }
}

IdGeneratorUPtr FileSystemSet::NewInoGenerator(uint32_t fs_id) {
  return FLAGS_mds_ino_generator_share_enable ? NewInodeIdGenerator(fs_id, kv_storage_)
                                              : NewInodeIdGenerator(fs_id, self_mds_meta_.ID(), kv_storage_);
}

void FileSystemSet::DestroyInoGenerator(uint32_t fs_id) { DestroyInodeIdGenerator(fs_id, kv_storage_); }

Status FileSystemSet::GenFsId(uint32_t& fs_id) {
  uint64_t temp_fs_id;
  bool ret = fs_id_generator_->GenID(2, temp_fs_id);
  fs_id = static_cast<uint32_t>(temp_fs_id);
  return ret ? Status::OK() : Status(pb::error::EALLOC_ID, "generate fs id fail");
}

// gerenate parent hash partition
static std::map<uint64_t, BucketSetEntry> GenParentHashDistribution(const std::vector<MDSMeta>& mds_metas,
                                                                    uint32_t bucket_num) {
  std::map<uint64_t, BucketSetEntry> mds_bucket_map;
  for (const auto& mds_meta : mds_metas) {
    mds_bucket_map[mds_meta.ID()] = BucketSetEntry();
  }

  for (uint32_t i = 0; i < bucket_num; ++i) {
    const auto& mds_meta = mds_metas[i % mds_metas.size()];
    mds_bucket_map[mds_meta.ID()].add_bucket_ids(i);
  }

  return mds_bucket_map;
}

FsInfoEntry FileSystemSet::GenFsInfo(uint32_t fs_id, const CreateFsParam& param) {
  FsInfoEntry fs_info;
  fs_info.set_fs_id(fs_id);
  fs_info.set_fs_name(param.fs_name);
  fs_info.set_fs_type(param.fs_type);
  fs_info.set_root_ino(kRootIno);
  fs_info.set_status(pb::mds::FsStatus::NORMAL);
  fs_info.set_block_size(param.block_size);
  fs_info.set_chunk_size(param.chunk_size);
  fs_info.set_enable_dir_stats(param.enable_dir_stats);
  fs_info.set_owner(param.owner);
  fs_info.set_capacity(param.capacity);
  fs_info.set_recycle_time_hour(param.recycle_time_hour > 0 ? param.recycle_time_hour
                                                            : FLAGS_mds_filesystem_recycle_time_hour);
  fs_info.set_trash_days(param.trash_days);
  fs_info.set_immediate_trash_quota(param.immediate_trash_quota);
  fs_info.set_enable_uid_gid_map(param.enable_uid_gid_map);
  fs_info.mutable_extra()->CopyFrom(param.fs_extra);
  fs_info.set_uuid(utils::GenerateUUID());

  auto mds_metas = mds_meta_map_->GetAllMDSMeta();
  auto* partition_policy = fs_info.mutable_partition_policy();
  partition_policy->set_type(param.partition_type);
  partition_policy->set_epoch(1);
  if (param.partition_type == pb::mds::PartitionType::MONOLITHIC_PARTITION) {
    auto* mono = partition_policy->mutable_mono();
    if (param.candidate_mds_ids.empty()) {
      int select_offset = ::dingofs::Helper::GenerateRealRandomInteger(0, 1000) % mds_metas.size();
      mono->set_mds_id(mds_metas.at(select_offset).ID());
    } else {
      mono->set_mds_id(param.candidate_mds_ids.front());
    }

  } else if (param.partition_type == pb::mds::PartitionType::PARENT_ID_HASH_PARTITION) {
    auto* parent_hash = partition_policy->mutable_parent_hash();
    parent_hash->set_bucket_num(FLAGS_mds_filesystem_hash_bucket_num);
    parent_hash->set_expect_mds_num(param.expect_mds_num == 0 ? FLAGS_mds_filesystem_hash_mds_num_default
                                                              : param.expect_mds_num);

    auto candidate_mds_metas = MdsHelper::RandomSelectMds(mds_metas, parent_hash->expect_mds_num());
    CHECK(!candidate_mds_metas.empty()) << "candidate_mds_metas is empty.";
    auto mds_bucket_map = GenParentHashDistribution(candidate_mds_metas, FLAGS_mds_filesystem_hash_bucket_num);
    for (const auto& [mds_id, bucket_set] : mds_bucket_map) {
      parent_hash->mutable_distributions()->insert({mds_id, bucket_set});
    }
  }

  fs_info.set_create_time_s(utils::Timestamp());
  fs_info.set_last_update_time_ns(utils::TimestampNs());

  return fs_info;
}

bool FileSystemSet::IsExistMetaTable() {
  auto range = MetaCodec::GetMetaTableRange();
  LOG_DEBUG << fmt::format("[fsset] check meta table, {}.", range.ToString());

  auto status = kv_storage_->IsExistTable(range.start, range.end);
  if (!status.ok()) {
    if (status.error_code() != pb::error::ENOT_FOUND) {
      LOG(ERROR) << fmt::format("[fsset] check meta table exist fail, error({}).", status.error_str());
    }
    return false;
  }

  return true;
}

Status FileSystemSet::CreateFsMetaTable(uint32_t fs_id, const std::string& fs_name, int64_t& table_id) {
  auto range = MetaCodec::GetFsMetaTableRange(fs_id);
  KVStorage::TableOption option = {.start_key = range.start, .end_key = range.end};

  std::string table_name = GenFsMetaTableName(MetaCodec::GetClusterID(), fs_name);
  Status status = kv_storage_->CreateTable(table_name, option, table_id);
  if (!status.ok()) {
    return Status(pb::error::EINTERNAL, fmt::format("create fsmeta table fail, {}", status.error_str()));
  }

  return Status::OK();
}

Status FileSystemSet::DropFsMetaTable(uint32_t fs_id) {
  auto range = MetaCodec::GetFsMetaTableRange(fs_id);
  LOG(INFO) << fmt::format("[fsset.{}] drop fsmeta table, range{}.", fs_id, range.ToString());

  return kv_storage_->DropTable(range);
}

bool FileSystemSet::AddFileSystem(FileSystemSPtr fs, bool is_force) {
  return is_force ? fs_map_.Put(fs->FsId(), fs) : fs_map_.PutIfAbsent(fs->FsId(), fs);
}

void FileSystemSet::DeleteFileSystem(uint32_t fs_id) { fs_map_.Erase(fs_id); }

Status FileSystemSet::DestroyFsResource(uint32_t fs_id) {
  // fsmeta table
  auto status = DropFsMetaTable(fs_id);
  if (!status.ok()) {
    LOG(ERROR) << fmt::format("[fsset.{}] drop fsmeta table fail, status({}).", fs_id, status.error_str());
    return status;
  }

  // inode id generator (also covers sub-trash ino, which is derived from this)
  DestroyInoGenerator(fs_id);

  return Status::OK();
}

Status FileSystemSet::RunOperation(Operation* operation) {
  CHECK(operation != nullptr) << "operation is null.";

  if (!operation->IsBatchRun()) {
    return operation_processor_->RunAlone(operation);
  }

  bthread::CountdownEvent count_down(1);

  operation->SetEvent(&count_down);

  if (!operation_processor_->RunBatched(operation)) {
    return Status(pb::error::EINTERNAL, "commit mutation fail");
  }

  CHECK(count_down.wait() == 0) << "count down wait fail.";

  return operation->GetStatus();
}

}  // namespace mds
}  // namespace dingofs
