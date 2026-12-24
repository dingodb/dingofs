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

#ifndef DINGOFS_MDS_FILESYSTEM_STORE_OPERATION_H_
#define DINGOFS_MDS_FILESYSTEM_STORE_OPERATION_H_

#include <absl/container/flat_hash_map.h>
#include <absl/container/flat_hash_set.h>

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

#include "bthread/countdown_event.h"
#include "butil/containers/mpsc_queue.h"
#include "dingofs/error.pb.h"
#include "dingofs/mds.pb.h"
#include "mds/common/runnable.h"
#include "mds/common/status.h"
#include "mds/common/tracing.h"
#include "mds/common/trash.h"
#include "mds/common/type.h"
#include "mds/filesystem/dentry.h"
#include "mds/filesystem/inode.h"
#include "mds/storage/storage.h"
#include "utils/shards.h"

namespace dingofs {
namespace mds {

class ParentMemo;

using FileSessionSPtr = std::shared_ptr<FileSessionEntry>;

class Operation;
using OperationSPtr = std::shared_ptr<Operation>;

class OperationProcessor;
using OperationProcessorSPtr = std::shared_ptr<OperationProcessor>;

const uint32_t kStoreOperationBatchSize = 64;

DECLARE_bool(mds_check_before_create_enable);

class Operation {
 public:
  Operation(Trace& trace) : trace_(trace) { time_ns_ = utils::TimestampNs(); }
  virtual ~Operation() = default;

  enum class OpType : uint8_t {
    kCreateFs = 0,
    kGetFs = 1,
    kMountFs = 2,
    kUmountFs = 3,
    kDeleteFs = 4,
    kCleanFs = 5,
    kUpdateFs = 6,
    kUpdateFsPartition = 7,
    kUpdateFsState = 8,
    kUpdateFsRecycleProgress = 9,

    kCreateRoot = 20,
    kMkDir = 21,
    kBatchMkDir = 22,
    kMkNod = 23,
    kBatchMkNod = 24,
    kBatchCreateFile = 25,
    kHardLink = 26,
    kSymLink = 27,
    kUpdateAttr = 28,
    kUpdateXAttr = 29,
    kRemoveXAttr = 30,
    kUpdateShardBoundaries = 31,
    kFallocate = 32,
    kOpenFile = 33,
    kCloseFile = 34,
    kFlushFile = 35,
    kRmDir = 36,
    kUnlink = 37,
    kBatchUnlink = 38,
    kRename = 39,
    kBatchTrashUnlink = 40,
    kCleanTrashBucket = 41,
    kRestoreFromTrash = 42,
    kRollbackFile = 43,

    kCompactChunk = 45,
    kUpsertChunk = 46,
    kGetChunk = 47,
    kBatchGetChunk = 48,
    kBatchGetFirstChunk = 49,
    kScanChunk = 50,
    kCleanChunk = 51,

    kGetSliceRef = 55,
    kDecSliceRef = 56,
    kScanSliceRef = 57,

    kCopyFileRange = 58,

    kSetFsQuota = 60,
    kGetFsQuota = 61,
    kFlushFsUsage = 62,
    kDeleteFsQuota = 63,
    kSetDirQuota = 64,
    kDeleteDirQuota = 65,
    kLoadDirQuotas = 66,
    kFlushDirUsages = 67,
    kGetDirQuota = 68,

    kUpsertMds = 80,
    kDeleteMds = 81,
    kScanMds = 82,
    kUpsertClient = 83,
    kDeleteClient = 84,
    kScanClient = 85,

    kGetFileSession = 100,
    kScanFileSession = 101,
    kKeepAliveFileSession = 102,
    kDeleteFileSession = 103,

    kCleanDelSlice = 110,
    kGetDelFile = 111,
    kCleanDelFile = 112,

    kScanLock = 120,
    kScanFs = 121,
    kScanDentry = 122,
    kScanDirShard = 123,
    kScanDelFile = 124,
    kScanDelSlice = 125,
    kScanTrashDentry = 126,

    kScanMetaTable = 140,
    kScanFsMetaTable = 141,
    kScanFsOpLog = 142,

    kSaveFsStats = 150,
    kScanFsStats = 151,
    kGetAndCompactFsStats = 152,

    kGetInodeAttr = 160,
    kBatchGetInodeAttr = 161,
    kGetDentry = 162,

    kImportKV = 170,

    kUpsertCacheMember = 180,
    kDeleteCacheMember = 181,
    kScanCacheMember = 182,
    kGetCacheMember = 183,

    kDeleteDirStat = 190,
    kGetDirStat = 191,
    kFlushDirStats = 192,
    kBatchSetDirStat = 193,
    kScanDirStat = 194,
  };

  const char* OpName() const;

  bool IsCreateType() const {
    switch (GetOpType()) {
      case OpType::kMkDir:
      case OpType::kBatchMkDir:
      case OpType::kMkNod:
      case OpType::kBatchMkNod:
      case OpType::kBatchCreateFile:
      case OpType::kHardLink:
      case OpType::kSymLink:
      case OpType::kUnlink:
      case OpType::kBatchUnlink:
        return true;

      default:
        return false;
    }
  }

  bool IsSetAttrType() const {
    switch (GetOpType()) {
      case OpType::kUpdateAttr:
      case OpType::kUpdateXAttr:
      case OpType::kRemoveXAttr:
      case OpType::kUpdateShardBoundaries:
      case OpType::kUpsertChunk:
      case OpType::kOpenFile:
      case OpType::kFallocate:
      case OpType::kFlushFile:
      case OpType::kRollbackFile:
        return true;

      default:
        return false;
    }
  }

  bool IsBatchRun() const {
    switch (GetOpType()) {
      case OpType::kMkDir:
      case OpType::kBatchMkDir:
      case OpType::kMkNod:
      case OpType::kBatchMkNod:
      case OpType::kBatchCreateFile:
      case OpType::kHardLink:
      case OpType::kSymLink:
      case OpType::kUnlink:
      case OpType::kBatchUnlink:
      case OpType::kUpdateAttr:
      case OpType::kUpdateXAttr:
      case OpType::kRemoveXAttr:
      case OpType::kUpdateShardBoundaries:
      case OpType::kUpsertChunk:
      case OpType::kOpenFile:
      case OpType::kFallocate:
      case OpType::kFlushFile:
      case OpType::kRollbackFile:
        return true;

      default:
        return false;
    }
  }

  // Virtual so trash-aware ops (e.g. UnlinkOperation in trash mode) can opt
  // out of the mutation fast path when they need full parent_attr loaded.
  virtual bool IsDirMutationOperation() const {
    if (!HasDirAttrMutation()) return false;

    switch (GetOpType()) {
      case OpType::kMkNod:
      case OpType::kBatchMkNod:
      case OpType::kBatchCreateFile:
      case OpType::kHardLink:
      case OpType::kSymLink:
      case OpType::kUnlink:
      case OpType::kBatchUnlink:
        return true;

      default:
        return false;
    }
  }

  struct Key {
    uint32_t fs_id{0};
    Ino ino{0};

    bool operator<(const Key& other) const {
      if (fs_id != other.fs_id) {
        return fs_id < other.fs_id;
      }

      return ino < other.ino;
    }

    struct Hash {
      std::size_t operator()(const Operation::Key& key) const {
        std::size_t seed = 0;
        seed ^= std::hash<uint32_t>()(key.fs_id) + 0x9e3779b9 + (seed << 6) + (seed >> 2);
        seed ^= std::hash<uint64_t>()(key.ino) + 0x9e3779b9 + (seed << 6) + (seed >> 2);
        return seed;
      }
    };

    struct Eq {
      bool operator()(const dingofs::mds::Operation::Key& lhs, const dingofs::mds::Operation::Key& rhs) const {
        return lhs.fs_id == rhs.fs_id && lhs.ino == rhs.ino;
      }
    };
  };

  virtual OpType GetOpType() const = 0;

  virtual uint32_t GetFsId() const { return 0; };
  virtual Ino GetIno() const { return 0; };
  virtual uint64_t GetTime() const { return time_ns_; }

  virtual Key GroupingKey() const { return {.fs_id = GetFsId(), .ino = GetIno()}; }

  std::string Describe() const { return fmt::format("{}.{}.{}", GetFsId(), GetIno(), OpName()); }

  void SetIsolationLevel(Txn::IsolationLevel level) { isolation_level_ = level; }
  Txn::IsolationLevel GetIsolationLevel() const { return isolation_level_; }

  void SetEvent(bthread::CountdownEvent* event) { event_ = event; }
  void NotifyEvent() {
    if (event_) event_->signal();
  }

  virtual InodeSPtr GetParentInode() const { return nullptr; }

  virtual void PrefetchKey(std::vector<std::string>& keys) {}
  static void DeduplicatePrefetchKeys(std::vector<std::string>& keys);

  struct BatchSharedParam {
    AttrEntry attr;
    AttrMutationEntry attr_mutation;
    std::vector<KeyValue> prefetch_kvs;
    // Index over prefetch_kvs for O(1) value lookup. The string_views point
    // into the entries of prefetch_kvs and remain valid as long as that
    // vector is not mutated. Call RebuildIndex() after every BatchGet that
    // (re)populates prefetch_kvs (including transaction retries).
    absl::flat_hash_map<std::string_view, std::string_view> prefetch_index;

    // Map from chunk index to ChunkEntry for O(1) lookup. The ChunkEntry
    // key: chunk index, value: ChunkEntry.
    bool is_prefetched_chunk{false};
    std::map<uint64_t, ChunkEntry> chunk_map;
    std::set<uint64_t> changed_chunk_indexes;

    bool UseMutation() const { return attr.ino() == 0; }

    void AddPrefetchKV(const std::string& key, const std::string& value) {
      prefetch_kvs.push_back({KeyValue::OpType::kPut, key, value});
      RebuildIndex();
    }

    void RebuildIndex() {
      prefetch_index.clear();
      prefetch_index.reserve(prefetch_kvs.size());
      for (const auto& kv : prefetch_kvs) {
        prefetch_index.emplace(kv.key, kv.value);
      }
    }

    void Reset() {
      attr.Clear();
      attr_mutation.Clear();
      prefetch_kvs.clear();
      prefetch_index.clear();

      is_prefetched_chunk = false;
      chunk_map.clear();
      changed_chunk_indexes.clear();
    }
  };

  // for openfile|setattr prefetch all chunks
  virtual Status PreProcess(TxnUPtr&, BatchSharedParam&) { return Status::OK(); }
  // for fill chunks of result
  virtual void PostProcess(BatchSharedParam&) {}

  virtual Status RunInBatch(TxnUPtr&, BatchSharedParam&) { return Status(pb::error::ENOT_SUPPORT, "not support."); }
  virtual Status Run(TxnUPtr&) { return Status(pb::error::ENOT_SUPPORT, "not support."); }

  void SetBatchIndex(uint32_t index) { batch_index_ = index; }
  uint32_t GetBatchIndex() const { return batch_index_; }

  void SetStatus(const Status& status) { status_ = status; }
  const Status& GetStatus() const { return status_; }

  virtual void SetResultAttr(BatchSharedParam&) { LOG(FATAL) << "set result attr not supported."; }

  Trace& GetTrace() { return trace_; }

  bool IsCheckBeforeCreate() {
    if (!trace_.IsNormalReq()) return true;

    return FLAGS_mds_check_before_create_enable;
  }

 private:
  uint64_t time_ns_{0};

  uint32_t batch_index_{0};

  Status status_;

  bthread::CountdownEvent* event_{nullptr};
  Trace& trace_;

  Txn::IsolationLevel isolation_level_{Txn::kSnapshotIsolation};
};

class CreateFsOperation : public Operation {
 public:
  CreateFsOperation(Trace& trace, const FsInfoEntry& fs_info) : Operation(trace), fs_info_(fs_info) {}
  ~CreateFsOperation() override = default;

  OpType GetOpType() const override { return OpType::kCreateFs; }

  uint32_t GetFsId() const override { return fs_info_.fs_id(); }

  Status Run(TxnUPtr& txn) override;

 private:
  FsInfoEntry fs_info_;
};

class GetFsOperation : public Operation {
 public:
  GetFsOperation(Trace& trace, const std::string& fs_name) : Operation(trace), fs_name_(fs_name) {}
  ~GetFsOperation() override = default;

  struct Result {
    FsInfoEntry fs_info;
  };

  OpType GetOpType() const override { return OpType::kGetFs; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  const std::string fs_name_;

  Result result_;
};

class MountFsOperation : public Operation {
 public:
  MountFsOperation(Trace& trace, std::string fs_name, pb::mds::MountPoint mountpoint)
      : Operation(trace), fs_name_(fs_name), mount_point_(mountpoint) {};
  ~MountFsOperation() override = default;

  OpType GetOpType() const override { return OpType::kMountFs; }

  Status Run(TxnUPtr& txn) override;

 private:
  std::string fs_name_;
  pb::mds::MountPoint mount_point_;
};

class UmountFsOperation : public Operation {
 public:
  UmountFsOperation(Trace& trace, std::string fs_name, const std::string& client_id)
      : Operation(trace), fs_name_(fs_name), client_id_(client_id) {};
  ~UmountFsOperation() override = default;

  OpType GetOpType() const override { return OpType::kUmountFs; }

  Status Run(TxnUPtr& txn) override;

 private:
  std::string fs_name_;
  std::string client_id_;
};

class DeleteFsOperation : public Operation {
 public:
  DeleteFsOperation(Trace& trace, std::string fs_name, bool is_force, bool keep_data)
      : Operation(trace), fs_name_(fs_name), is_force_(is_force), keep_data_(keep_data) {};
  ~DeleteFsOperation() override = default;

  struct Result {
    FsInfoEntry fs_info;
  };

  OpType GetOpType() const override { return OpType::kDeleteFs; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  std::string fs_name_;
  bool is_force_{false};
  bool keep_data_{false};

  Result result_;
};

class CleanFsOperation : public Operation {
 public:
  CleanFsOperation(Trace& trace, std::string fs_name, uint32_t fs_id)
      : Operation(trace), fs_name_(fs_name), fs_id_(fs_id) {};
  ~CleanFsOperation() override = default;

  OpType GetOpType() const override { return OpType::kCleanFs; }

  uint32_t GetFsId() const override { return fs_id_; }

  Status Run(TxnUPtr& txn) override;

 private:
  std::string fs_name_;
  uint32_t fs_id_{0};
};

class UpdateFsOperation : public Operation {
 public:
  UpdateFsOperation(Trace& trace, const std::string& fs_name, const FsInfoEntry& fs_info)
      : Operation(trace), fs_name_(fs_name), fs_info_(fs_info) {};
  ~UpdateFsOperation() override = default;

  OpType GetOpType() const override { return OpType::kUpdateFs; }

  uint32_t GetFsId() const override { return fs_info_.fs_id(); }

  Status Run(TxnUPtr& txn) override;

 private:
  const std::string fs_name_;
  FsInfoEntry fs_info_;
};

class UpdateFsPartitionOperation : public Operation {
 public:
  using HandlerType = std::function<Status(PartitionPolicy&, FsOpLog&)>;

  UpdateFsPartitionOperation(Trace& trace, const std::string& fs_name, HandlerType handler)
      : Operation(trace), fs_name_(fs_name), handler_(handler) {};
  ~UpdateFsPartitionOperation() override = default;

  struct Result {
    FsInfoEntry fs_info;
  };

  OpType GetOpType() const override { return OpType::kUpdateFsPartition; }

  uint32_t GetFsId() const override { return 0; }
  Ino GetIno() const override { return 0; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  const std::string fs_name_;
  HandlerType handler_;

  Result result_;
};

class UpdateFsStateOperation : public Operation {
 public:
  UpdateFsStateOperation(Trace& trace, const std::string& fs_name, pb::mds::FsStatus status)
      : Operation(trace), fs_name_(fs_name), status_(status) {};
  ~UpdateFsStateOperation() override = default;

  OpType GetOpType() const override { return OpType::kUpdateFsState; }

  Status Run(TxnUPtr& txn) override;

 private:
  const std::string fs_name_;
  pb::mds::FsStatus status_;
};

class UpdateFsRecycleProgressOperation : public Operation {
 public:
  UpdateFsRecycleProgressOperation(Trace& trace, const std::string& fs_name, Ino ino)
      : Operation(trace), fs_name_(fs_name), ino_(ino) {};
  ~UpdateFsRecycleProgressOperation() override = default;

  OpType GetOpType() const override { return OpType::kUpdateFsRecycleProgress; }

  Status Run(TxnUPtr& txn) override;

 private:
  const std::string fs_name_;
  Ino ino_;
};

class CreateRootOperation : public Operation {
 public:
  CreateRootOperation(Trace& trace, const Dentry& dentry, const AttrEntry& attr)
      : Operation(trace), dentry_(dentry), attr_(attr) {};
  ~CreateRootOperation() override = default;

  OpType GetOpType() const override { return OpType::kCreateRoot; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return dentry_.INo(); }

  Status Run(TxnUPtr& txn) override;

 private:
  uint32_t fs_id_;
  const Dentry& dentry_;
  AttrEntry attr_;
};

class MkDirOperation : public Operation {
 public:
  MkDirOperation(Trace& trace, const Dentry& dentry, AttrEntry& attr)
      : Operation(trace), dentry_(dentry), attr_(attr) {};
  ~MkDirOperation() override = default;

  // no use mutation, because mkdir need update parent nlink
  struct Result {
    AttrEntry parent_attr;
  };

  OpType GetOpType() const override { return OpType::kMkDir; }

  uint32_t GetFsId() const override { return dentry_.FsId(); }
  Ino GetIno() const override { return dentry_.ParentIno(); }

  void PrefetchKey(std::vector<std::string>& keys) override;

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override { result_.parent_attr = shared_param.attr; }

  Result& GetResult() { return result_; }

 private:
  const Dentry& dentry_;
  AttrEntry& attr_;

  Result result_;
};

class BatchMkDirOperation : public Operation {
 public:
  BatchMkDirOperation(Trace& trace, const std::vector<Dentry>& dentries, std::vector<AttrEntry>& attrs)
      : Operation(trace), dentries_(dentries), attrs_(attrs) {};
  ~BatchMkDirOperation() override = default;

  // no use mutation, because mkdir need update parent nlink
  struct Result {
    AttrEntry parent_attr;
  };

  OpType GetOpType() const override { return OpType::kBatchMkDir; }
  uint32_t GetFsId() const override { return dentries_[0].FsId(); }
  Ino GetIno() const override { return dentries_[0].ParentIno(); }

  void PrefetchKey(std::vector<std::string>& keys) override;

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override { result_.parent_attr = shared_param.attr; }

  Result& GetResult() { return result_; }

 private:
  const std::vector<Dentry>& dentries_;
  std::vector<AttrEntry>& attrs_;

  Result result_;
};

class MkNodOperation : public Operation {
 public:
  MkNodOperation(Trace& trace, InodeSPtr parent_inode, const Dentry& dentry, AttrEntry& attr)
      : Operation(trace), parent_inode_(parent_inode), dentry_(dentry), attr_(attr) {};
  ~MkNodOperation() override = default;

  struct Result {
    AttrOrMutation parent_attr_or_mutation;
  };

  OpType GetOpType() const override { return OpType::kMkNod; }

  uint32_t GetFsId() const override { return dentry_.FsId(); }
  Ino GetIno() const override { return dentry_.ParentIno(); }

  void PrefetchKey(std::vector<std::string>& keys) override;
  InodeSPtr GetParentInode() const override { return parent_inode_; }

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override {
    result_.parent_attr_or_mutation.attr = shared_param.attr;
    result_.parent_attr_or_mutation.mutation = shared_param.attr_mutation;
  }

  Result& GetResult() { return result_; }

 private:
  InodeSPtr parent_inode_;
  const Dentry& dentry_;
  AttrEntry& attr_;

  Result result_;
};

class BatchMkNodOperation : public Operation {
 public:
  BatchMkNodOperation(Trace& trace, InodeSPtr parent_inode, const std::vector<Dentry>& dentries,
                      std::vector<AttrEntry>& attrs)
      : Operation(trace), parent_inode_(parent_inode), dentries_(dentries), attrs_(attrs) {};
  ~BatchMkNodOperation() override = default;

  struct Result {
    AttrOrMutation parent_attr_or_mutation;
  };

  OpType GetOpType() const override { return OpType::kBatchMkNod; }

  uint32_t GetFsId() const override { return dentries_[0].FsId(); }
  Ino GetIno() const override { return dentries_[0].ParentIno(); }

  void PrefetchKey(std::vector<std::string>& keys) override;
  InodeSPtr GetParentInode() const override { return parent_inode_; }

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override {
    result_.parent_attr_or_mutation.attr = shared_param.attr;
    result_.parent_attr_or_mutation.mutation = shared_param.attr_mutation;
  }

  Result& GetResult() { return result_; }

 private:
  InodeSPtr parent_inode_;
  const std::vector<Dentry>& dentries_;
  std::vector<AttrEntry>& attrs_;

  Result result_;
};

class BatchCreateFileOperation : public Operation {
 public:
  BatchCreateFileOperation(Trace& trace, InodeSPtr parent_inode, const std::vector<Dentry>& dentries,
                           std::vector<AttrEntry>& attrs, const std::vector<FileSessionSPtr>& file_sessions)
      : Operation(trace),
        parent_inode_(parent_inode),
        dentries_(dentries),
        attrs_(attrs),
        file_sessions_(file_sessions) {};
  ~BatchCreateFileOperation() override = default;

  struct Result {
    AttrOrMutation parent_attr_or_mutation;
  };

  OpType GetOpType() const override { return OpType::kBatchCreateFile; }

  uint32_t GetFsId() const override { return dentries_.front().FsId(); }
  Ino GetIno() const override { return dentries_.front().ParentIno(); }

  void PrefetchKey(std::vector<std::string>& keys) override;
  InodeSPtr GetParentInode() const override { return parent_inode_; }

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override {
    result_.parent_attr_or_mutation.attr = shared_param.attr;
    result_.parent_attr_or_mutation.mutation = shared_param.attr_mutation;
  }

  Result& GetResult() { return result_; }

 private:
  InodeSPtr parent_inode_;
  const std::vector<Dentry>& dentries_;
  std::vector<AttrEntry>& attrs_;
  const std::vector<FileSessionSPtr>& file_sessions_;

  Result result_;
};

class HardLinkOperation : public Operation {
 public:
  HardLinkOperation(Trace& trace, InodeSPtr parent_inode, const Dentry& dentry)
      : Operation(trace), parent_inode_(parent_inode), dentry_(dentry) {};
  ~HardLinkOperation() override = default;

  struct Result {
    AttrOrMutation parent_attr_or_mutation;
    AttrEntry child_attr;
  };

  OpType GetOpType() const override { return OpType::kHardLink; }

  uint32_t GetFsId() const override { return dentry_.FsId(); }
  Ino GetIno() const override { return dentry_.ParentIno(); }

  InodeSPtr GetParentInode() const override { return parent_inode_; }

  void PrefetchKey(std::vector<std::string>& keys) override;

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override {
    result_.parent_attr_or_mutation.attr = shared_param.attr;
    result_.parent_attr_or_mutation.mutation = shared_param.attr_mutation;
  }

  Result& GetResult() { return result_; }

 private:
  InodeSPtr parent_inode_;
  const Dentry& dentry_;

  Result result_;
};

class SymLinkOperation : public Operation {
 public:
  SymLinkOperation(Trace& trace, InodeSPtr parent_inode, const Dentry& dentry, const AttrEntry& attr)
      : Operation(trace), parent_inode_(parent_inode), dentry_(dentry), attr_(attr) {};
  ~SymLinkOperation() override = default;

  struct Result {
    AttrOrMutation parent_attr_or_mutation;
  };

  OpType GetOpType() const override { return OpType::kSymLink; }

  uint32_t GetFsId() const override { return dentry_.FsId(); }
  Ino GetIno() const override { return dentry_.ParentIno(); }

  void PrefetchKey(std::vector<std::string>& keys) override;
  InodeSPtr GetParentInode() const override { return parent_inode_; }

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override {
    result_.parent_attr_or_mutation.attr = shared_param.attr;
    result_.parent_attr_or_mutation.mutation = shared_param.attr_mutation;
  }

  Result& GetResult() { return result_; }

 private:
  InodeSPtr parent_inode_;
  const Dentry& dentry_;
  const AttrEntry& attr_;

  Result result_;
};

class UpdateAttrOperation : public Operation {
 public:
  struct ExtraParam {
    uint64_t chunk_size{0};
    uint64_t block_size{0};
  };

  UpdateAttrOperation(Trace& trace, Ino ino, uint32_t to_set, const AttrEntry& attr, ExtraParam& extra_param)
      : Operation(trace), ino_(ino), to_set_(to_set), attr_(attr), extra_param_(extra_param) {};
  ~UpdateAttrOperation() override = default;

  // not use mutation
  struct Result {
    AttrEntry attr;
    int64_t delta_bytes{0};
    std::vector<ChunkEntry> effected_chunks;
  };
  OpType GetOpType() const override { return OpType::kUpdateAttr; }

  uint32_t GetFsId() const override { return attr_.fs_id(); }
  Ino GetIno() const override { return ino_; }

  // for openfile|setattr prefetch all chunks
  Status PreProcess(TxnUPtr&, BatchSharedParam&) override;
  // for fill chunks of result
  void PostProcess(BatchSharedParam&) override;

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override { result_.attr = shared_param.attr; }

  Result& GetResult() { return result_; }

 private:
  Ino ino_;
  const uint32_t to_set_;
  const AttrEntry& attr_;

  const ExtraParam extra_param_;

  Result result_;
};

class UpdateXAttrOperation : public Operation {
 public:
  UpdateXAttrOperation(Trace& trace, uint32_t fs_id, Ino ino, const Inode::XAttrMap& xattrs)
      : Operation(trace), fs_id_(fs_id), ino_(ino), xattrs_(xattrs) {};
  ~UpdateXAttrOperation() override = default;

  // not use mutation
  struct Result {
    AttrEntry attr;
  };

  OpType GetOpType() const override { return OpType::kUpdateXAttr; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override { result_.attr = shared_param.attr; }

  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  Ino ino_;
  const Inode::XAttrMap& xattrs_;

  Result result_;
};

class RemoveXAttrOperation : public Operation {
 public:
  RemoveXAttrOperation(Trace& trace, uint32_t fs_id, Ino ino, const std::string& name)
      : Operation(trace), fs_id_(fs_id), ino_(ino), name_(name) {};
  ~RemoveXAttrOperation() override = default;

  // not use mutation
  struct Result {
    AttrEntry attr;
  };

  OpType GetOpType() const override { return OpType::kRemoveXAttr; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override { result_.attr = shared_param.attr; }

  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  Ino ino_;
  std::string name_;

  Result result_;
};

class UpdateShardBoundariesOperation : public Operation {
 public:
  UpdateShardBoundariesOperation(Trace& trace, uint32_t fs_id, Ino ino,
                                 const std::vector<std::string>& shard_boundaries)
      : Operation(trace), fs_id_(fs_id), ino_(ino), shard_boundaries_(shard_boundaries) {};
  ~UpdateShardBoundariesOperation() override = default;

  struct Result {
    AttrEntry attr;
  };

  OpType GetOpType() const override { return OpType::kUpdateShardBoundaries; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override { result_.attr = shared_param.attr; }

  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  Ino ino_;
  const std::vector<std::string>& shard_boundaries_;
  Result result_;
};

class UpsertChunkOperation : public Operation {
 public:
  UpsertChunkOperation(Trace& trace, const FsInfoEntry fs_info, Ino ino,
                       const std::vector<DeltaSliceEntry>& delta_slices)
      : Operation(trace), fs_info_(fs_info), ino_(ino), delta_slices_(delta_slices) {};
  ~UpsertChunkOperation() override = default;

  struct Result {
    AttrEntry attr;
    std::vector<ChunkEntry> effected_chunks;
    int64_t delta_bytes{0};
  };

  OpType GetOpType() const override { return OpType::kUpsertChunk; }

  uint32_t GetFsId() const override { return fs_info_.fs_id(); }
  Ino GetIno() const override { return ino_; }

  void PrefetchKey(std::vector<std::string>& keys) override;

  Status PreProcess(TxnUPtr& txn, BatchSharedParam&) override;
  void PostProcess(BatchSharedParam& shared_param) override;

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override { result_.attr = shared_param.attr; }

  Result& GetResult() { return result_; }

 private:
  const FsInfoEntry fs_info_;
  const Ino ino_;

  const std::vector<DeltaSliceEntry> delta_slices_;

  Result result_;
};

class GetChunkOperation : public Operation {
 public:
  GetChunkOperation(Trace& trace, uint32_t fs_id, Ino ino, const std::vector<uint32_t>& chunk_indexes)
      : Operation(trace), fs_id_(fs_id), ino_(ino), chunk_indexes_(chunk_indexes) {};
  ~GetChunkOperation() override = default;

  struct Result {
    std::vector<ChunkEntry> chunks;
  };

  OpType GetOpType() const override { return OpType::kGetChunk; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  Ino ino_;
  std::vector<uint32_t> chunk_indexes_;

  Result result_;
};

class BatchGetFirstChunkOperation : public Operation {
 public:
  BatchGetFirstChunkOperation(Trace& trace, uint32_t fs_id, std::vector<Ino> inoes)
      : Operation(trace), fs_id_(fs_id), inoes_(inoes) {};
  ~BatchGetFirstChunkOperation() override = default;

  struct Result {
    std::vector<Ino> inoes;
    std::vector<ChunkEntry> chunks;
  };

  OpType GetOpType() const override { return OpType::kBatchGetFirstChunk; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return inoes_.front(); }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  std::vector<Ino> inoes_;

  Result result_;
};

class BatchGetChunkOperation : public Operation {
 public:
  struct Entry {
    Ino ino;
    uint32_t chunk_index;
  };
  BatchGetChunkOperation(Trace& trace, uint32_t fs_id, const std::vector<Entry>& entries)
      : Operation(trace), fs_id_(fs_id), entries_(entries) {};
  ~BatchGetChunkOperation() override = default;

  struct Result {
    struct Entry {
      Ino ino;
      ChunkEntry chunk;
    };
    std::vector<Entry> entries;
  };

  OpType GetOpType() const override { return OpType::kBatchGetChunk; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return entries_.front().ino; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  std::vector<Entry> entries_;

  Result result_;
};

class ScanChunkOperation : public Operation {
 public:
  ScanChunkOperation(Trace& trace, uint32_t fs_id, Ino ino, uint32_t max_slice_num = 0)
      : Operation(trace), fs_id_(fs_id), ino_(ino), max_slice_num_(max_slice_num) {};
  ~ScanChunkOperation() override = default;

  struct Result {
    std::vector<ChunkEntry> chunks;
  };

  OpType GetOpType() const override { return OpType::kScanChunk; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  Ino ino_;
  uint32_t max_slice_num_{0};

  Result result_;
};

class CleanChunkOperation : public Operation {
 public:
  CleanChunkOperation(Trace& trace, uint32_t fs_id, Ino ino, const std::vector<uint64_t>& chunk_indexs)
      : Operation(trace), fs_id_(fs_id), ino_(ino), chunk_indexs_(chunk_indexs) {};
  ~CleanChunkOperation() override = default;

  struct Result {
    AttrEntry attr;
  };

  OpType GetOpType() const override { return OpType::kCleanChunk; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status Run(TxnUPtr& txn) override;

 private:
  uint32_t fs_id_;
  Ino ino_;
  std::vector<uint64_t> chunk_indexs_{0};

  Result result_;
};

class GetSliceRefOperation : public Operation {
 public:
  GetSliceRefOperation(Trace& trace, uint32_t fs_id, uint64_t slice_id)
      : Operation(trace), fs_id_(fs_id), slice_id_(slice_id) {};
  ~GetSliceRefOperation() override = default;

  struct Result {
    SliceRefEntry slice_ref;
  };

  OpType GetOpType() const override { return OpType::kGetSliceRef; }

  uint32_t GetFsId() const override { return fs_id_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  uint64_t slice_id_{0};

  Result result_;
};

class DecSliceRefOperation : public Operation {
 public:
  DecSliceRefOperation(Trace& trace, Ino ino, uint64_t slice_id) : Operation(trace), ino_(ino), slice_id_(slice_id) {};
  ~DecSliceRefOperation() override = default;

  struct Result {
    SliceRefEntry slice_ref;
  };

  OpType GetOpType() const override { return OpType::kDecSliceRef; }

  Ino GetIno() const override { return ino_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  Ino ino_;
  uint64_t slice_id_{0};

  Result result_;
};

class ScanSliceRefOperation : public Operation {
 public:
  ScanSliceRefOperation(Trace& trace) : Operation(trace) {};
  ~ScanSliceRefOperation() override = default;

  struct Result {
    std::vector<SliceRefEntry> slice_refs;
  };

  OpType GetOpType() const override { return OpType::kScanSliceRef; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  Result result_;
};

class FallocateOperation : public Operation {
 public:
  struct Param {
    uint32_t fs_id;
    Ino ino;
    int32_t mode;
    uint64_t offset;
    uint64_t len;

    uint64_t chunk_size{0};
    uint64_t block_size{0};
  };

  FallocateOperation(Trace& trace, const Param& param) : Operation(trace), param_(param) {};
  ~FallocateOperation() override = default;

  struct Result {
    AttrEntry attr;
    std::vector<ChunkEntry> effected_chunks;
    // File-size growth (signed) computed in the txn from the authoritative
    // pre-image so callers need not re-read the inode (a cached inode is mutated
    // in-place on upsert, which would zero a re-read delta). Drives the
    // shrink/expand flags and the quota + parent dir-stat charge.
    int64_t delta_bytes{0};
  };

  OpType GetOpType() const override { return OpType::kFallocate; }

  uint32_t GetFsId() const override { return param_.fs_id; }
  Ino GetIno() const override { return param_.ino; }

  Status PreProcess(TxnUPtr& txn, BatchSharedParam&) override;
  void PostProcess(BatchSharedParam&) override;

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override { result_.attr = shared_param.attr; }

  Result& GetResult() { return result_; }

 private:
  void PreAlloc(AttrEntry& attr, uint64_t offset, uint64_t len, bool keep_size);
  void SetZero(BatchSharedParam& shared_param, AttrEntry& attr, uint64_t offset, uint64_t len, bool keep_size);
  Status CollapseRange(TxnUPtr& txn, BatchSharedParam& shared_param, AttrEntry& attr);

  Param param_;

  Result result_;
};

class OpenFileOperation : public Operation {
 public:
  OpenFileOperation(Trace& trace, uint32_t flags, const FileSessionEntry& file_session, uint64_t chunk_size,
                    const std::vector<uint32_t>& prefetch_chunks)
      : Operation(trace),
        flags_(flags),
        file_session_(file_session),
        chunk_size_(chunk_size),
        prefetch_chunks_(prefetch_chunks) {};
  ~OpenFileOperation() override = default;

  struct Result {
    AttrEntry attr;
    int64_t delta_bytes{0};
    std::vector<ChunkEntry> chunks;
  };

  OpType GetOpType() const override { return OpType::kOpenFile; }

  uint32_t GetFsId() const override { return file_session_.fs_id(); }
  Ino GetIno() const override { return file_session_.ino(); }

  void PrefetchKey(std::vector<std::string>& keys) override;

  Status PreProcess(TxnUPtr& txn, BatchSharedParam&) override;
  void PostProcess(BatchSharedParam&) override;

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override { result_.attr = shared_param.attr; }

  Result& GetResult() { return result_; }

 private:
  uint32_t flags_;
  FileSessionEntry file_session_;
  uint64_t chunk_size_{0};

  const std::vector<uint32_t>& prefetch_chunks_;

  Result result_;
};

class CloseFileOperation : public Operation {
 public:
  CloseFileOperation(Trace& trace, uint32_t fs_id, Ino ino, const std::string& session_id)
      : Operation(trace), fs_id_(fs_id), ino_(ino), session_id_(session_id) {};
  ~CloseFileOperation() override = default;

  OpType GetOpType() const override { return OpType::kCloseFile; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status Run(TxnUPtr& txn) override;

 private:
  uint32_t fs_id_;
  Ino ino_;
  const std::string session_id_;
};

class FlushFileOperation : public Operation {
 public:
  struct ExtraParam {
    uint64_t length;
    uint64_t chunk_size{0};
  };

  FlushFileOperation(Trace& trace, uint32_t fs_id, Ino ino, ExtraParam& param)
      : Operation(trace), fs_id_(fs_id), ino_(ino), param_(param) {};
  ~FlushFileOperation() override = default;

  struct Result {
    AttrEntry attr;
    int64_t delta_bytes{0};
  };

  OpType GetOpType() const override { return OpType::kFlushFile; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override { result_.attr = shared_param.attr; }

  Result& GetResult() { return result_; }

 private:
  const uint32_t fs_id_;
  const Ino ino_;
  ExtraParam& param_;

  Result result_;
};

// Conditional length rollback (ADR-0003): shrink to rollback_to_length iff
// rollback_to_length < current length <= last_write_length. Otherwise it is a
// no-op (conservative for concurrent writers) and the current inode is kept.
class RollbackFileOperation : public Operation {
 public:
  struct ExtraParam {
    uint64_t last_write_length{0};
    uint64_t rollback_to_length{0};
    uint64_t chunk_size{0};
  };

  RollbackFileOperation(Trace& trace, uint32_t fs_id, Ino ino, ExtraParam& param)
      : Operation(trace), fs_id_(fs_id), ino_(ino), param_(param) {};
  ~RollbackFileOperation() override = default;

  struct Result {
    AttrEntry attr;
    int64_t delta_bytes{0};
    std::vector<ChunkEntry> effected_chunks;
  };

  OpType GetOpType() const override { return OpType::kRollbackFile; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status PreProcess(TxnUPtr& txn, BatchSharedParam&) override;
  void PostProcess(BatchSharedParam&) override;

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override { result_.attr = shared_param.attr; }

  Result& GetResult() { return result_; }

 private:
  const uint32_t fs_id_;
  const Ino ino_;
  ExtraParam& param_;

  Result result_;
};

// TrashMove carries the trash-move configuration for an op that may redirect a
// child into the hour-bucket sub-trash. Two modes:
//   - Hot path (cache hit): trash_ino is set. The op uses it directly; bucket
//     inode existence is implied by the SubTrashCache invariant (current-hour
//     buckets are out of trash-GC scope) and is not re-checked.
//   - Cold path (cache miss): trash_ino == 0, bucket_name and
//     candidate_bucket_ino are set. The op reads bucket_dentry inside its own
//     txn; if present it adopts the winner's ino (candidate is wasted), else it
//     creates the bucket using candidate_bucket_ino. All in one txn.
//
// For Unlink/RmDir the caller fills trash_entry_name (name of the entry written
// under sub_trash). RenameOperation rebuilds the name from the overwritten
// dentry inside its Run and ignores this field.
struct TrashMove {
  bool enable{false};
  bool already_exist{false};

  Ino bucket_ino{0};
  std::string bucket_name;

  bool Enabled() const { return enable; }
  bool IsAlreadyExist() const { return already_exist; }
};

// RmDirOperation handles plain rmdir and rmdir-to-trash. Trash-mode preserves
// the directory inode and writes a trash dentry. Cold-path TrashMove additionally
// Get-or-creates the hour bucket within the same txn.
class RmDirOperation : public Operation {
 public:
  RmDirOperation(Trace& trace, uint32_t fs_id, Ino parent, const std::string& name, Ino child_ino, TrashMove trash = {})
      : Operation(trace),
        fs_id_(fs_id),
        parent_(parent),
        name_(name),
        child_ino_(child_ino),
        trash_(std::move(trash)) {}
  ~RmDirOperation() override = default;

  struct Result {
    AttrEntry parent_attr;
    DentryEntry dentry;
    // populated only when trash_.Enabled() (trash branch rewrites parents)
    AttrEntry child_attr;
  };

  OpType GetOpType() const override { return OpType::kRmDir; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return parent_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  const uint32_t fs_id_;
  const Ino parent_;
  const std::string name_;
  const Ino child_ino_;
  TrashMove trash_;

  Result result_;
};

// UnlinkOperation handles plain unlink and unlink-to-trash. When TrashMove is
// Enabled, the inode is preserved (nlink untouched, no DelFile entry) and a
// new dentry is written under sub_trash. Cold-path TrashMove additionally
// Get-or-creates the hour bucket within the same txn.
class UnlinkOperation : public Operation {
 public:
  UnlinkOperation(Trace& trace, InodeSPtr parent_inode, const Dentry& dentry, TrashMove trash = {})
      : Operation(trace), parent_inode_(parent_inode), dentry_(dentry), trash_(std::move(trash)) {}
  ~UnlinkOperation() override = default;

  struct Result {
    AttrOrMutation parent_attr_or_mutation;
    AttrEntry child_attr;
  };

  OpType GetOpType() const override { return OpType::kUnlink; }

  uint32_t GetFsId() const override { return dentry_.FsId(); }
  Ino GetIno() const override { return dentry_.ParentIno(); }

  InodeSPtr GetParentInode() const override { return parent_inode_; }

  void PrefetchKey(std::vector<std::string>& keys) override;

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override {
    result_.parent_attr_or_mutation.attr = shared_param.attr;
    result_.parent_attr_or_mutation.mutation = shared_param.attr_mutation;
  }

  // Trash mode needs the full parent attr (parents_) for BuildQuotaChain;
  // forces direct path. Plain mode keeps mutation optimization.
  bool IsDirMutationOperation() const override {
    if (IsTrashInode(GetIno())) return false;
    return Operation::IsDirMutationOperation();
  }

  Result& GetResult() { return result_; }

 private:
  InodeSPtr parent_inode_;
  const Dentry& dentry_;
  TrashMove trash_;

  Result result_;
};

class BatchUnlinkOperation : public Operation {
 public:
  BatchUnlinkOperation(Trace& trace, InodeSPtr parent_inode, const std::vector<Dentry>& dentries, TrashMove trash = {})
      : Operation(trace), parent_inode_(parent_inode), dentries_(dentries), trash_(std::move(trash)) {};
  ~BatchUnlinkOperation() override = default;

  struct Result {
    AttrOrMutation parent_attr_or_mutation;
    std::vector<AttrEntry> child_attrs;
  };

  OpType GetOpType() const override { return OpType::kBatchUnlink; }

  uint32_t GetFsId() const override { return dentries_.front().FsId(); }
  Ino GetIno() const override { return dentries_.front().ParentIno(); }

  InodeSPtr GetParentInode() const override { return parent_inode_; }

  void PrefetchKey(std::vector<std::string>& keys) override;

  Status RunInBatch(TxnUPtr& txn, BatchSharedParam& shared_param) override;

  void SetResultAttr(BatchSharedParam& shared_param) override {
    result_.parent_attr_or_mutation.attr = shared_param.attr;
    result_.parent_attr_or_mutation.mutation = shared_param.attr_mutation;
  }

  // Trash mode needs the full parent attr (parents_) for BuildQuotaChain;
  // forces direct path. Plain mode keeps mutation optimization.
  bool IsDirMutationOperation() const override {
    if (IsTrashInode(GetIno())) return false;
    return Operation::IsDirMutationOperation();
  }

  Result& GetResult() { return result_; }

 private:
  InodeSPtr parent_inode_;
  const std::vector<Dentry>& dentries_;
  TrashMove trash_;

  Result result_;
};

// Restore a file or directory from trash to a target directory.
class RestoreFromTrashOperation : public Operation {
 public:
  RestoreFromTrashOperation(Trace& trace, uint32_t fs_id, Ino trash_parent, const std::string& trash_name,
                            Ino dst_parent, const std::string& dst_name, bool allow_trash_parent, Ino expected_file_ino)
      : Operation(trace),
        fs_id_(fs_id),
        trash_parent_(trash_parent),
        trash_name_(trash_name),
        dst_parent_(dst_parent),
        dst_name_(dst_name),
        allow_trash_parent_(allow_trash_parent),
        expected_file_ino_(expected_file_ino) {}
  ~RestoreFromTrashOperation() override = default;

  struct Result {
    AttrEntry dst_parent_attr;
    AttrEntry file_attr;

    Ino file_ino{0};
    pb::mds::FileType file_type{pb::mds::FileType::FILE};
  };

  OpType GetOpType() const override { return OpType::kRestoreFromTrash; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return trash_parent_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  Ino trash_parent_;
  std::string trash_name_;
  Ino dst_parent_;
  std::string dst_name_;
  bool allow_trash_parent_;
  Ino expected_file_ino_;

  Result result_;
};

// Batched unlink for trash cleanup.
//
// Differs from BatchUnlinkOperation in two ways:
//   * Tolerates entries whose dentry or child inode is already gone (retry-safe);
//     such entries are counted via skipped_count instead of failing the batch.
//   * Does not touch the parent inode (no ctime/mtime/version bump). The parent
//     here is a sub-trash bucket that is about to be deleted wholesale by
//     CleanTrashBucketOperation, so writing to it is pure overhead and becomes
//     a write hotspot when the batch is large.
class BatchTrashUnlinkOperation : public Operation {
 public:
  BatchTrashUnlinkOperation(Trace& trace, const std::vector<Dentry>& dentries)
      : Operation(trace), dentries_(dentries) {};
  ~BatchTrashUnlinkOperation() override = default;

  struct Result {
    std::vector<AttrEntry> child_attrs;  // entries actually processed
    uint32_t skipped_count{0};           // entries already gone (idempotent)
  };

  OpType GetOpType() const override { return OpType::kBatchTrashUnlink; }

  uint32_t GetFsId() const override { return dentries_[0].FsId(); }
  Ino GetIno() const override { return dentries_[0].ParentIno(); }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  const std::vector<Dentry>& dentries_;

  Result result_;
};

// Atomically remove a sub-trash bucket: deletes the sub-trash inode and its
// dentry under kTrashInodeId in a single txn. Caller must ensure the bucket
// is empty before calling.
class CleanTrashBucketOperation : public Operation {
 public:
  CleanTrashBucketOperation(Trace& trace, uint32_t fs_id, Ino sub_trash_ino, const std::string& bucket_name)
      : Operation(trace), fs_id_(fs_id), sub_trash_ino_(sub_trash_ino), bucket_name_(bucket_name) {}
  ~CleanTrashBucketOperation() override = default;

  OpType GetOpType() const override { return OpType::kCleanTrashBucket; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return sub_trash_ino_; }

  Status Run(TxnUPtr& txn) override;

 private:
  const uint32_t fs_id_;
  const Ino sub_trash_ino_;
  const std::string bucket_name_;
};

class RenameOperation : public Operation {
 public:
  RenameOperation(Trace& trace, uint32_t fs_id, Ino old_parent, const std::string& old_name, Ino new_parent_ino,
                  const std::string& new_name, TrashMove trash = {})
      : Operation(trace),
        fs_id_(fs_id),
        old_parent_(old_parent),
        old_name_(old_name),
        new_parent_(new_parent_ino),
        new_name_(new_name),
        trash_(std::move(trash)) {};
  ~RenameOperation() override = default;

  enum class OverwrittenOutcome : uint8_t {
    kNone,
    kMovedToTrash,
    kSurvivedHardlink,
    kPhysicallyDeleted,
  };

  struct Result {
    AttrWithMutation old_parent_attr_with_mutation;
    AttrWithMutation new_parent_attr_with_mutation;
    DentryEntry old_dentry;
    DentryEntry prev_new_dentry;
    AttrEntry prev_new_attr;
    DentryEntry new_dentry;
    AttrEntry old_attr;

    bool is_same_parent{false};
    bool is_exist_new_dentry{false};
    OverwrittenOutcome prev_new_outcome{OverwrittenOutcome::kNone};
  };

  OpType GetOpType() const override { return OpType::kRename; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return new_parent_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_{0};

  Ino old_parent_{0};
  std::string old_name_;

  Ino new_parent_{0};
  std::string new_name_;
  TrashMove trash_;  // Overwrite target moves to trash when Enabled.

  Result result_;
};

class CompactChunkOperation : public Operation {
 public:
  struct Param {
    uint32_t chunk_index;
    uint64_t version;

    // old slices in [start_slice_id, end_slice_id) will be replaced by new_slices
    uint32_t start_pos;
    uint64_t start_slice_id;

    uint32_t end_pos;
    uint64_t end_slice_id;

    std::vector<SliceEntry> new_slices;
  };
  CompactChunkOperation(Trace& trace, uint32_t fs_id, Ino ino, const Param& param)
      : Operation(trace), fs_id_(fs_id), ino_(ino), param_(param) {};
  ~CompactChunkOperation() override = default;

  struct Result {
    ChunkEntry chunk;
  };

  OpType GetOpType() const override { return OpType::kCompactChunk; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  const uint32_t fs_id_;
  const Ino ino_;

  const Param param_;

  Result result_;
};

// Reflink-style copy_file_range: within a single txn, slice references owned
// by `src_ino` over the byte range [src_off, src_off + len) are replicated
// into `dst_ino` at [dst_off, dst_off + len). Physical slice data is shared;
// only chunk metadata and SliceReferrer reverse-index rows are written.
class CopyFileRangeOperation : public Operation {
 public:
  struct Param {
    Ino src_ino;
    Ino dst_ino;
    uint64_t src_off;
    uint64_t dst_off;
    uint64_t len;
  };

  CopyFileRangeOperation(Trace& trace, FsInfoEntry fs_info, const Param& param)
      : Operation(trace), fs_info_(std::move(fs_info)), param_(param) {};
  ~CopyFileRangeOperation() override = default;

  struct Result {
    uint64_t bytes_copied{0};
    AttrEntry dst_attr;
    int64_t length_delta{0};  // for quota accounting
    std::vector<ChunkEntry> effected_chunks;
  };

  OpType GetOpType() const override { return OpType::kCopyFileRange; }

  uint32_t GetFsId() const override { return fs_info_.fs_id(); }
  Ino GetIno() const override { return param_.dst_ino; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

  absl::flat_hash_map<uint64_t, std::vector<SliceEntry>> TestCloneSlice(
      absl::flat_hash_map<uint64_t, ChunkEntry> src_chunks, uint64_t src_off, uint64_t dst_off, uint64_t len,
      uint32_t chunk_size);

 private:
  const FsInfoEntry fs_info_;
  const Param param_;

  Result result_;
};

class SetFsQuotaOperation : public Operation {
 public:
  SetFsQuotaOperation(Trace& trace, uint32_t fs_id, const QuotaEntry& quota)
      : Operation(trace), fs_id_(fs_id), quota_(quota) {};
  ~SetFsQuotaOperation() override = default;

  struct Result {
    QuotaEntry quota;
  };

  OpType GetOpType() const override { return OpType::kSetFsQuota; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return 0; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  QuotaEntry quota_;
  Result result_;
};

class GetFsQuotaOperation : public Operation {
 public:
  GetFsQuotaOperation(Trace& trace, uint32_t fs_id) : Operation(trace), fs_id_(fs_id) {};
  ~GetFsQuotaOperation() override = default;

  struct Result {
    QuotaEntry quota;
  };

  OpType GetOpType() const override { return OpType::kGetFsQuota; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return 0; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  const uint32_t fs_id_;

  Result result_;
};

class FlushFsUsageOperation : public Operation {
 public:
  FlushFsUsageOperation(Trace& trace, uint32_t fs_id, const std::vector<UsageEntry>& usages)
      : Operation(trace), fs_id_(fs_id), usages_(usages) {};
  ~FlushFsUsageOperation() override = default;

  struct Result {
    QuotaEntry quota;
  };

  OpType GetOpType() const override { return OpType::kFlushFsUsage; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return 0; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  const uint32_t fs_id_;
  const std::vector<UsageEntry> usages_;

  Result result_;
};

class DeleteFsQuotaOperation : public Operation {
 public:
  DeleteFsQuotaOperation(Trace& trace, uint32_t fs_id) : Operation(trace), fs_id_(fs_id) {};
  ~DeleteFsQuotaOperation() override = default;

  OpType GetOpType() const override { return OpType::kDeleteFsQuota; }

  uint32_t GetFsId() const override { return fs_id_; }

  Status Run(TxnUPtr& txn) override;

 private:
  uint32_t fs_id_;
};

class SetDirQuotaOperation : public Operation {
 public:
  SetDirQuotaOperation(Trace& trace, uint32_t fs_id, Ino ino, const QuotaEntry& quota)
      : Operation(trace), fs_id_(fs_id), ino_(ino), quota_(quota) {};
  ~SetDirQuotaOperation() override = default;

  struct Result {
    QuotaEntry quota;
  };

  OpType GetOpType() const override { return OpType::kSetDirQuota; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  Ino ino_;
  QuotaEntry quota_;

  Result result_;
};

class GetDirQuotaOperation : public Operation {
 public:
  GetDirQuotaOperation(Trace& trace, uint32_t fs_id, Ino ino) : Operation(trace), fs_id_(fs_id), ino_(ino) {};
  ~GetDirQuotaOperation() override = default;

  struct Result {
    QuotaEntry quota;
  };

  OpType GetOpType() const override { return OpType::kGetDirQuota; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  const uint32_t fs_id_;
  const Ino ino_;

  Result result_;
};

class DeleteDirQuotaOperation : public Operation {
 public:
  DeleteDirQuotaOperation(Trace& trace, uint32_t fs_id, Ino ino) : Operation(trace), fs_id_(fs_id), ino_(ino) {};
  ~DeleteDirQuotaOperation() override = default;

  struct Result {
    QuotaEntry quota;
  };

  OpType GetOpType() const override { return OpType::kDeleteDirQuota; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  Ino ino_;

  Result result_;
};

class LoadDirQuotasOperation : public Operation {
 public:
  LoadDirQuotasOperation(Trace& trace, uint32_t fs_id) : Operation(trace), fs_id_(fs_id) {};
  ~LoadDirQuotasOperation() override = default;

  struct Result {
    std::unordered_map<Ino, QuotaEntry> quotas;
  };

  OpType GetOpType() const override { return OpType::kLoadDirQuotas; }

  uint32_t GetFsId() const override { return fs_id_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  const uint32_t fs_id_;

  Result result_;
};

class FlushDirUsagesOperation : public Operation {
 public:
  using UsageEntrySet = std::vector<UsageEntry>;
  FlushDirUsagesOperation(Trace& trace, uint32_t fs_id, const std::map<uint64_t, UsageEntrySet>& usage_map)
      : Operation(trace), fs_id_(fs_id), usage_map_(usage_map) {};
  ~FlushDirUsagesOperation() override = default;

  struct Result {
    // ino -> Quota
    std::map<uint64_t, QuotaEntry> quotas;
  };

  OpType GetOpType() const override { return OpType::kFlushDirUsages; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return 0; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  // ino -> UsageEntrySet
  std::map<uint64_t, UsageEntrySet> usage_map_;

  Result result_;
};

// Write a single dir stat entry (overwrite).
// Delete a directory's dir-stat record (used when a directory is hard-deleted).
class DeleteDirStatOperation : public Operation {
 public:
  DeleteDirStatOperation(Trace& trace, uint32_t fs_id, Ino ino) : Operation(trace), fs_id_(fs_id), ino_(ino) {}
  ~DeleteDirStatOperation() override = default;

  OpType GetOpType() const override { return OpType::kDeleteDirStat; }
  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }
  Status Run(TxnUPtr& txn) override;

 private:
  uint32_t fs_id_;
  Ino ino_;
};

// Write multiple dir stat entries (overwrite) in a single transaction.
class BatchSetDirStatOperation : public Operation {
 public:
  BatchSetDirStatOperation(Trace& trace, uint32_t fs_id, std::map<uint64_t, DirStatEntry> dir_stats)
      : Operation(trace), fs_id_(fs_id), dir_stats_(std::move(dir_stats)) {}
  ~BatchSetDirStatOperation() override = default;

  OpType GetOpType() const override { return OpType::kBatchSetDirStat; }
  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return 0; }
  Status Run(TxnUPtr& txn) override;

 private:
  uint32_t fs_id_;
  std::map<uint64_t, DirStatEntry> dir_stats_;
};

// Read a single dir stat entry.
class GetDirStatOperation : public Operation {
 public:
  GetDirStatOperation(Trace& trace, uint32_t fs_id, Ino ino) : Operation(trace), fs_id_(fs_id), ino_(ino) {}
  ~GetDirStatOperation() override = default;

  struct Result {
    bool found{false};
    DirStatEntry dir_stat;
  };

  OpType GetOpType() const override { return OpType::kGetDirStat; }
  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }
  Status Run(TxnUPtr& txn) override;
  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  Ino ino_;
  Result result_;
};

// Batch read-add-write dir stat deltas; missing keys are reported, not created.
class FlushDirStatsOperation : public Operation {
 public:
  FlushDirStatsOperation(Trace& trace, uint32_t fs_id, const std::map<uint64_t, DirStatDelta>& delta_map)
      : Operation(trace), fs_id_(fs_id), delta_map_(delta_map) {}
  ~FlushDirStatsOperation() override = default;

  struct Result {
    std::vector<uint64_t> missing_inos;
  };

  OpType GetOpType() const override { return OpType::kFlushDirStats; }
  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return 0; }
  Status Run(TxnUPtr& txn) override;
  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  std::map<uint64_t, DirStatDelta> delta_map_;
  Result result_;
};

// Create a dir-stat record only if it does not already exist, seeding it with
// version 1. Implemented as Get-then-conditional-Put in one SI txn (not the
// store's PutIfAbsent, whose "already exists" only surfaces at commit on the
// real backend): if the snapshot shows the key present we skip the write; if a
// concurrent writer creates it between our read and commit, SI write-conflict
// forces a retry that re-reads and then skips. Used by the GetDirStat read path
// when a record is missing so a stale just-scanned value never clobbers a newer
// one written by a concurrent flush/recompute.
class SeedDirStatOperation : public Operation {
 public:
  SeedDirStatOperation(Trace& trace, uint32_t fs_id, Ino ino, DirStatEntry dir_stat)
      : Operation(trace), fs_id_(fs_id), ino_(ino), dir_stat_(std::move(dir_stat)) {}
  ~SeedDirStatOperation() override = default;

  struct Result {
    bool seeded{false};  // true if this op created the record; false if it already existed
  };

  OpType GetOpType() const override { return OpType::kBatchSetDirStat; }
  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }
  Status Run(TxnUPtr& txn) override;
  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  Ino ino_;
  DirStatEntry dir_stat_;
  Result result_;
};

// Read a dir-stat record, compare against a freshly recomputed absolute value,
// and (when repair) overwrite a mismatch in the same transaction. Single SI txn
// under RunAlone: a flush committing between the read and the write forces a
// retry that re-reads, so the recomputed absolute is never lost-updated against
// a concurrent flush. A check (repair=false) issues only the read.
class RepairDirStatOperation : public Operation {
 public:
  RepairDirStatOperation(Trace& trace, uint32_t fs_id, Ino ino, DirStatEntry calc, bool repair)
      : Operation(trace), fs_id_(fs_id), ino_(ino), calc_(std::move(calc)), repair_(repair) {}
  ~RepairDirStatOperation() override = default;

  struct Result {
    bool found{false};     // whether a stored record existed
    DirStatEntry stored;   // the stored record (valid when found)
    bool mismatch{false};  // whether stored differs from calc (or was absent)
    bool wrote{false};     // whether this op wrote a new absolute value
  };

  OpType GetOpType() const override { return OpType::kBatchSetDirStat; }
  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }
  Status Run(TxnUPtr& txn) override;
  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  Ino ino_;
  DirStatEntry calc_;
  bool repair_;
  Result result_;
};

class UpsertMdsOperation : public Operation {
 public:
  UpsertMdsOperation(Trace& trace, const MdsEntry& mds_meta) : Operation(trace), mds_meta_(mds_meta) {};
  ~UpsertMdsOperation() override = default;

  OpType GetOpType() const override { return OpType::kUpsertMds; }

  Status Run(TxnUPtr& txn) override;

 private:
  MdsEntry mds_meta_;
};

class DeleteMdsOperation : public Operation {
 public:
  DeleteMdsOperation(Trace& trace, uint64_t mds_id) : Operation(trace), mds_id_(mds_id) {};
  ~DeleteMdsOperation() override = default;

  OpType GetOpType() const override { return OpType::kDeleteMds; }

  Status Run(TxnUPtr& txn) override;

 private:
  const uint64_t mds_id_;
};

class ScanMdsOperation : public Operation {
 public:
  ScanMdsOperation(Trace& trace) : Operation(trace) {};
  ~ScanMdsOperation() override = default;

  struct Result {
    std::vector<MdsEntry> mds_entries;
  };

  OpType GetOpType() const override { return OpType::kScanMds; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  Result result_;
};

class UpsertClientOperation : public Operation {
 public:
  UpsertClientOperation(Trace& trace, const ClientEntry& client) : Operation(trace), client_(client) {};
  ~UpsertClientOperation() override = default;

  OpType GetOpType() const override { return OpType::kUpsertClient; }

  Status Run(TxnUPtr& txn) override;

 private:
  ClientEntry client_;
};

class DeleteClientOperation : public Operation {
 public:
  DeleteClientOperation(Trace& trace, const std::string& client_id) : Operation(trace), client_id_(client_id) {};
  ~DeleteClientOperation() override = default;

  OpType GetOpType() const override { return OpType::kDeleteClient; }

  Status Run(TxnUPtr& txn) override;

 private:
  std::string client_id_;
};

class ScanClientOperation : public Operation {
 public:
  ScanClientOperation(Trace& trace) : Operation(trace) {};
  ~ScanClientOperation() override = default;

  struct Result {
    std::vector<ClientEntry> client_entries;
  };

  OpType GetOpType() const override { return OpType::kScanClient; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  Result result_;
};

class GetFileSessionOperation : public Operation {
 public:
  GetFileSessionOperation(Trace& trace, uint32_t fs_id, Ino ino, const std::string& session_id)
      : Operation(trace), fs_id_(fs_id), ino_(ino), session_id_(session_id) {};
  ~GetFileSessionOperation() override = default;

  struct Result {
    FileSessionEntry file_session;
  };

  OpType GetOpType() const override { return OpType::kGetFileSession; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  const uint32_t fs_id_;
  const Ino ino_;
  const std::string session_id_;

  Result result_;
};

class ScanFileSessionOperation : public Operation {
 public:
  using HandlerType = std::function<bool(const FileSessionEntry&)>;

  ScanFileSessionOperation(Trace& trace, uint32_t fs_id, Ino ino, HandlerType handler)
      : Operation(trace), fs_id_(fs_id), ino_(ino), handler_(handler) {};
  ScanFileSessionOperation(Trace& trace, uint32_t fs_id, HandlerType handler)
      : Operation(trace), fs_id_(fs_id), handler_(handler) {};
  ~ScanFileSessionOperation() override = default;

  struct Result {
    std::vector<FileSessionEntry> file_sessions;
  };

  OpType GetOpType() const override { return OpType::kScanFileSession; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  const uint32_t fs_id_{0};
  const Ino ino_{0};
  HandlerType handler_;

  Result result_;
};

class DeleteFileSessionOperation : public Operation {
 public:
  DeleteFileSessionOperation(Trace& trace, const std::vector<FileSessionEntry>& file_sessions)
      : Operation(trace), file_sessions_(file_sessions) {};
  ~DeleteFileSessionOperation() override = default;

  OpType GetOpType() const override { return OpType::kDeleteFileSession; }

  Status Run(TxnUPtr& txn) override;

 private:
  std::vector<FileSessionEntry> file_sessions_;
};

class KeepAliveFileSessionOperation : public Operation {
 public:
  struct Param {
    struct FileSession {
      Ino ino;
      std::vector<std::string> session_ids;
    };

    std::vector<FileSession> file_sessions;
  };

  KeepAliveFileSessionOperation(Trace& trace, uint32_t fs_id, const Param& param)
      : Operation(trace), fs_id_(fs_id), param_(param) {};
  ~KeepAliveFileSessionOperation() override = default;

  OpType GetOpType() const override { return OpType::kKeepAliveFileSession; }

  uint32_t GetFsId() const override { return fs_id_; }

  Status Run(TxnUPtr& txn) override;

 private:
  uint32_t fs_id_;

  const Param& param_;
};

class CleanDelSliceOperation : public Operation {
 public:
  CleanDelSliceOperation(Trace& trace, const std::string& key) : Operation(trace), key_(key) {};
  ~CleanDelSliceOperation() override = default;

  OpType GetOpType() const override { return OpType::kCleanDelSlice; }

  Status Run(TxnUPtr& txn) override;

 private:
  std::string key_;
};

class GetDelFileOperation : public Operation {
 public:
  GetDelFileOperation(Trace& trace, uint32_t fs_id, Ino ino) : Operation(trace), fs_id_(fs_id), ino_(ino) {};
  ~GetDelFileOperation() override = default;

  struct Result {
    AttrEntry attr;
  };

  OpType GetOpType() const override { return OpType::kGetDelFile; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  uint32_t fs_id_;
  Ino ino_;

  Result result_;
};

class CleanDelFileOperation : public Operation {
 public:
  CleanDelFileOperation(Trace& trace, uint32_t fs_id, Ino ino) : Operation(trace), fs_id_(fs_id), ino_(ino) {};
  ~CleanDelFileOperation() override = default;

  OpType GetOpType() const override { return OpType::kCleanDelFile; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status Run(TxnUPtr& txn) override;

 private:
  const uint32_t fs_id_;
  const Ino ino_;
};

class ScanLockOperation : public Operation {
 public:
  ScanLockOperation(Trace& trace) : Operation(trace) {};
  ~ScanLockOperation() override = default;

  struct Result {
    std::vector<KeyValue> kvs;
  };

  OpType GetOpType() const override { return OpType::kScanLock; }

  uint32_t GetFsId() const override { return 0; }
  Ino GetIno() const override { return 0; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  Result result_;
};

class ScanFsOperation : public Operation {
 public:
  ScanFsOperation(Trace& trace) : Operation(trace) {};
  ~ScanFsOperation() override = default;

  struct Result {
    std::vector<FsInfoEntry> fs_infoes;
  };

  OpType GetOpType() const override { return OpType::kScanFs; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  Result result_;
};

class ScanDentryOperation : public Operation {
 public:
  using HandlerType = std::function<bool(const DentryEntry&)>;

  ScanDentryOperation(Trace& trace, uint32_t fs_id, Ino ino, const std::string& last_name, HandlerType handler)
      : Operation(trace), fs_id_(fs_id), ino_(ino), last_name_(last_name), handler_(handler) {};
  ScanDentryOperation(Trace& trace, uint32_t fs_id, Ino ino, HandlerType handler)
      : Operation(trace), fs_id_(fs_id), ino_(ino), last_name_(""), handler_(handler) {};
  ~ScanDentryOperation() override = default;

  OpType GetOpType() const override { return OpType::kScanDentry; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status Run(TxnUPtr& txn) override;

 private:
  const uint32_t fs_id_{0};
  const Ino ino_{0};
  const std::string last_name_;
  HandlerType handler_;
};

// Scan dentries under a sub-trash hour bucket. Same Dentry encoding as
// ScanDentryOperation; kept as a distinct op for OpType-based observability.
class ScanTrashDentryOperation : public Operation {
 public:
  using HandlerType = std::function<bool(const DentryEntry&)>;

  ScanTrashDentryOperation(Trace& trace, uint32_t fs_id, Ino ino, const std::string& last_name, HandlerType handler)
      : Operation(trace), fs_id_(fs_id), ino_(ino), last_name_(last_name), handler_(handler) {};
  ScanTrashDentryOperation(Trace& trace, uint32_t fs_id, Ino ino, HandlerType handler)
      : Operation(trace), fs_id_(fs_id), ino_(ino), last_name_(""), handler_(handler) {};
  ~ScanTrashDentryOperation() override = default;

  OpType GetOpType() const override { return OpType::kScanTrashDentry; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status Run(TxnUPtr& txn) override;

 private:
  const uint32_t fs_id_{0};
  const Ino ino_{0};
  const std::string last_name_;
  HandlerType handler_;
};

class ScanDirShardOperation : public Operation {
 public:
  using HandlerType = std::function<bool(const DentryEntry&)>;

  ScanDirShardOperation(Trace& trace, uint32_t fs_id, Ino ino, const Range& range, HandlerType handler)
      : Operation(trace), fs_id_(fs_id), ino_(ino), range_(range), handler_(handler) {};

  struct Result {
    AttrWithMutation attr_with_mutation;
  };

  OpType GetOpType() const override { return OpType::kScanDirShard; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  const uint32_t fs_id_{0};
  const Ino ino_{0};
  const Range range_;

  HandlerType handler_;
  Result result_;
};

class ScanDelSliceOperation : public Operation {
 public:
  ScanDelSliceOperation(Trace& trace, uint32_t fs_id, Ino ino, uint64_t chunk_index, Txn::ScanHandlerType handler)
      : Operation(trace), fs_id_(fs_id), ino_(ino), chunk_index_(chunk_index), handler_(handler) {};
  ScanDelSliceOperation(Trace& trace, uint32_t fs_id, Txn::ScanHandlerType handler)
      : Operation(trace), fs_id_(fs_id), handler_(handler) {};
  ~ScanDelSliceOperation() override = default;

  OpType GetOpType() const override { return OpType::kScanDelSlice; }

  Status Run(TxnUPtr& txn) override;

 private:
  const uint32_t fs_id_{0};
  const Ino ino_{0};
  const uint64_t chunk_index_{0};
  Txn::ScanHandlerType handler_;
};

class ScanDelFileOperation : public Operation {
 public:
  ScanDelFileOperation(Trace& trace, uint32_t fs_id, Txn::ScanHandlerType scan_handler)
      : Operation(trace), fs_id_(fs_id), scan_handler_(scan_handler) {};
  ~ScanDelFileOperation() override = default;

  OpType GetOpType() const override { return OpType::kScanDelFile; }

  uint32_t GetFsId() const override { return fs_id_; }

  Status Run(TxnUPtr& txn) override;

 private:
  const uint32_t fs_id_{0};
  Txn::ScanHandlerType scan_handler_;
};

class ScanDirStatOperation : public Operation {
 public:
  ScanDirStatOperation(Trace& trace, uint32_t fs_id, Txn::ScanHandlerType scan_handler)
      : Operation(trace), fs_id_(fs_id), scan_handler_(scan_handler) {};
  ~ScanDirStatOperation() override = default;

  OpType GetOpType() const override { return OpType::kScanDirStat; }

  uint32_t GetFsId() const override { return fs_id_; }

  Status Run(TxnUPtr& txn) override;

 private:
  const uint32_t fs_id_{0};
  Txn::ScanHandlerType scan_handler_;
};

class ScanMetaTableOperation : public Operation {
 public:
  ScanMetaTableOperation(Trace& trace, Txn::ScanHandlerType scan_handler)
      : Operation(trace), scan_handler_(scan_handler) {};
  ~ScanMetaTableOperation() override = default;

  OpType GetOpType() const override { return OpType::kScanMetaTable; }

  Status Run(TxnUPtr& txn) override;

 private:
  Txn::ScanHandlerType scan_handler_;
};

class ScanFsMetaTableOperation : public Operation {
 public:
  ScanFsMetaTableOperation(Trace& trace, uint32_t fs_id, Txn::ScanHandlerType scan_handler)
      : Operation(trace), fs_id_(fs_id), scan_handler_(scan_handler) {};
  ScanFsMetaTableOperation(Trace& trace, uint32_t fs_id, const std::string& start_key,
                           Txn::ScanHandlerType scan_handler)
      : Operation(trace), fs_id_(fs_id), start_key_(start_key), scan_handler_(scan_handler) {};
  ~ScanFsMetaTableOperation() override = default;

  OpType GetOpType() const override { return OpType::kScanFsMetaTable; }

  Status Run(TxnUPtr& txn) override;

 private:
  const uint32_t fs_id_{0};
  std::string start_key_;
  Txn::ScanHandlerType scan_handler_;
};

class ScanFsOpLogOperation : public Operation {
 public:
  using HandlerType = std::function<bool(const FsOpLog&)>;
  ScanFsOpLogOperation(Trace& trace, uint32_t fs_id, HandlerType handler)
      : Operation(trace), fs_id_(fs_id), handler_(handler) {};
  ~ScanFsOpLogOperation() override = default;

  OpType GetOpType() const override { return OpType::kScanFsOpLog; }

  uint32_t GetFsId() const override { return fs_id_; }

  Status Run(TxnUPtr& txn) override;

 private:
  const uint32_t fs_id_{0};
  HandlerType handler_;
};

class SaveFsStatsOperation : public Operation {
 public:
  SaveFsStatsOperation(Trace& trace, uint32_t fs_id, const FsStatsDataEntry& fs_stats)
      : Operation(trace), fs_id_(fs_id), fs_stats_(fs_stats) {};
  ~SaveFsStatsOperation() override = default;

  OpType GetOpType() const override { return OpType::kSaveFsStats; }

  uint32_t GetFsId() const override { return fs_id_; }

  Status Run(TxnUPtr& txn) override;

 private:
  const uint32_t fs_id_{0};
  const FsStatsDataEntry fs_stats_;
};

class ScanFsStatsOperation : public Operation {
 public:
  ScanFsStatsOperation(Trace& trace, uint32_t fs_id, uint64_t start_time_ns, Txn::ScanHandlerType handler)
      : Operation(trace), fs_id_(fs_id), start_time_ns_(start_time_ns), handler_(handler) {};
  ~ScanFsStatsOperation() override = default;

  OpType GetOpType() const override { return OpType::kScanFsStats; }

  uint32_t GetFsId() const override { return fs_id_; }

  Status Run(TxnUPtr& txn) override;

 private:
  const uint32_t fs_id_;
  const uint64_t start_time_ns_{0};
  Txn::ScanHandlerType handler_;
};

class GetAndCompactFsStatsOperation : public Operation {
 public:
  GetAndCompactFsStatsOperation(Trace& trace, uint32_t fs_id, uint64_t mark_time_ns)
      : Operation(trace), fs_id_(fs_id), mark_time_ns_(mark_time_ns) {};
  ~GetAndCompactFsStatsOperation() override = default;

  struct Result {
    FsStatsDataEntry fs_stats;
  };

  OpType GetOpType() const override { return OpType::kGetAndCompactFsStats; }

  uint32_t GetFsId() const override { return fs_id_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  const uint32_t fs_id_;
  const uint64_t mark_time_ns_{0};

  Result result_;
};

class GetInodeAttrOperation : public Operation {
 public:
  GetInodeAttrOperation(Trace& trace, uint32_t fs_id, Ino ino) : Operation(trace), fs_id_(fs_id), ino_(ino) {};
  ~GetInodeAttrOperation() override = default;

  struct Result {
    AttrWithMutation attr_with_mutation;
  };

  OpType GetOpType() const override { return OpType::kGetInodeAttr; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return ino_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  const uint32_t fs_id_;
  const Ino ino_;

  Result result_;
};

class BatchGetInodeAttrOperation : public Operation {
 public:
  BatchGetInodeAttrOperation(Trace& trace, uint32_t fs_id, const std::vector<Ino>& inoes)
      : Operation(trace), fs_id_(fs_id), inoes_(inoes) {};
  ~BatchGetInodeAttrOperation() override = default;

  struct Result {
    std::vector<AttrWithMutation> attr_with_mutations;
  };

  OpType GetOpType() const override { return OpType::kBatchGetInodeAttr; }

  uint32_t GetFsId() const override { return fs_id_; }
  Ino GetIno() const override { return 0; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  const uint32_t fs_id_;
  const std::vector<Ino> inoes_;

  Result result_;
};

class GetDentryOperation : public Operation {
 public:
  GetDentryOperation(Trace& trace, uint32_t fs_id, Ino parent, const std::string& name)
      : Operation(trace), fs_id_(fs_id), parent_(parent), name_(name) {};
  ~GetDentryOperation() override = default;

  struct Result {
    DentryEntry dentry;
  };

  OpType GetOpType() const override { return OpType::kGetDentry; }

  uint32_t GetFsId() const override { return fs_id_; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  const uint32_t fs_id_;
  const Ino parent_;
  const std::string name_;

  Result result_;
};

class ImportKVOperation : public Operation {
 public:
  ImportKVOperation(Trace& trace, std::vector<KeyValue> kvs) : Operation(trace), kvs_(std::move(kvs)) {};
  ~ImportKVOperation() override = default;

  OpType GetOpType() const override { return OpType::kImportKV; }

  Status Run(TxnUPtr& txn) override;

 private:
  std::vector<KeyValue> kvs_;
};

class UpsertCacheMemberOperation : public Operation {
 public:
  using HandlerType = std::function<Status(CacheMemberEntry&, const Status&)>;
  UpsertCacheMemberOperation(Trace& trace, const std::string& cache_member_id, HandlerType handler)
      : Operation(trace), cache_member_id_(cache_member_id), handler_(handler) {};
  ~UpsertCacheMemberOperation() override = default;

  struct Result {
    CacheMemberEntry cache_member;
  };

  OpType GetOpType() const override { return OpType::kUpsertCacheMember; }

  uint32_t GetFsId() const override { return 0; }
  Ino GetIno() const override { return 0; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  const std::string cache_member_id_;
  HandlerType handler_;

  Result result_;
};

class DeleteCacheMemberOperation : public Operation {
 public:
  DeleteCacheMemberOperation(Trace& trace, const std::string& cache_member_id)
      : Operation(trace), cache_member_id_(cache_member_id) {};
  ~DeleteCacheMemberOperation() override = default;

  OpType GetOpType() const override { return OpType::kDeleteCacheMember; }

  Status Run(TxnUPtr& txn) override;

 private:
  std::string cache_member_id_;
};

class ScanCacheMemberOperation : public Operation {
 public:
  ScanCacheMemberOperation(Trace& trace) : Operation(trace) {};
  ~ScanCacheMemberOperation() override = default;

  struct Result {
    std::vector<CacheMemberEntry> cache_member_entries;
  };

  OpType GetOpType() const override { return OpType::kScanCacheMember; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  Result result_;
};

class GetCacheMemberOperation : public Operation {
 public:
  GetCacheMemberOperation(Trace& trace, const std::string& cache_member_id)
      : Operation(trace), cache_member_id_(cache_member_id) {};
  ~GetCacheMemberOperation() override = default;

  struct Result {
    CacheMemberEntry cache_member;
  };

  OpType GetOpType() const override { return OpType::kGetCacheMember; }

  Status Run(TxnUPtr& txn) override;

  Result& GetResult() { return result_; }

 private:
  std::string cache_member_id_;
  Result result_;
};

struct BatchOperation {
  uint32_t fs_id{0};
  Ino ino;

  // set attr/xattr/chunk
  absl::InlinedVector<Operation*, kStoreOperationBatchSize> setattr_operations;
  // mkdir/mknod/symlink/hardlink
  absl::InlinedVector<Operation*, kStoreOperationBatchSize> create_operations;
};

class OperationTask : public TaskRunnable {
 public:
  using PostHandler = std::function<void(OperationSPtr operation)>;

  OperationTask(OperationSPtr operation, OperationProcessorSPtr processor, PostHandler post_handler)
      : operation_(operation), processor_(processor), post_handler_(post_handler) {}
  ~OperationTask() override = default;

  static TaskRunnablePtr New(OperationSPtr operation, OperationProcessorSPtr processor, PostHandler post_handler) {
    return std::make_shared<OperationTask>(operation, processor, post_handler);
  }

  std::string Type() override { return "STORE_OPERATION"; }

  void Run() override;

 private:
  OperationSPtr operation_;
  OperationProcessorSPtr processor_;

  PostHandler post_handler_{nullptr};
};

// for dispatching dir inode update index
class ConflictController {
 public:
  ConflictController() = default;
  ~ConflictController() = default;

  bool GetIndexAndIncRunningCount(uint32_t fs_id, Ino ino, uint32_t& index);
  bool IncRunningCount(uint32_t fs_id, Ino ino);
  void DecRunningCount(uint32_t fs_id, Ino ino);

 private:
  struct Key {
    uint32_t fs_id;
    Ino ino;

    bool operator==(const Key& other) const { return fs_id == other.fs_id && ino == other.ino; }
  };
  struct KeyHash {
    size_t operator()(const Key& key) const noexcept { return butil::HashPair(key.fs_id, key.ino); }
  };  // namespace mds
  struct Value {
    uint32_t dir_mutation_index{0};
    uint32_t running_count{0};
  };

  // fs_id,ino -> running count
  using Map = absl::flat_hash_map<Key, Value, KeyHash>;

  constexpr static size_t kShardNum = 256;
  utils::Shards<Map, kShardNum> running_map_;
};  // namespace dingofs

class OperationProcessor : public std::enable_shared_from_this<OperationProcessor> {
 public:
  OperationProcessor(KVStorageSPtr kv_storage);
  ~OperationProcessor() = default;

  OperationProcessor(const OperationProcessor&) = delete;
  OperationProcessor& operator=(const OperationProcessor&) = delete;
  OperationProcessor(OperationProcessor&&) = delete;
  OperationProcessor& operator=(OperationProcessor&&) = delete;

  static OperationProcessorSPtr New(KVStorageSPtr kv_storage) {
    return std::make_shared<OperationProcessor>(kv_storage);
  }

  OperationProcessorSPtr GetSelfPtr() { return shared_from_this(); }

  KVStorageSPtr GetKVStorage() const { return kv_storage_; }

  bool Init();
  bool Stop();

  bool RunBatched(Operation* operation);
  Status RunAlone(Operation* operation);
  bool AsyncRun(OperationSPtr operation, OperationTask::PostHandler post_handler);

  // Must be set before Init(). Invoked once after a dispatcher dequeues the
  // first operation of a batch and before it drains further operations.
  void SetBeforeBatchDrainHookForTest(std::function<void()> hook) {
    CHECK(dispatchers_.empty()) << "test hook must be set before Init.";
    before_batch_drain_hook_for_test_ = std::move(hook);
  }

  Status CheckTable(const Range& range);
  Status CreateTable(const std::string& table_name, const Range& range, int64_t& table_id);

 private:
  using BatchOperationMap =
      absl::flat_hash_map<Operation::Key, BatchOperation, Operation::Key::Hash, Operation::Key::Eq>;

  struct Dispatcher {
    std::thread thread;
    std::mutex thread_mutex;
    std::condition_variable thread_cond;

    butil::MPSCQueue<Operation*> operations;

    struct ParkEntry {
      // number of in-flight transactions for this key
      uint32_t inflight{0};
      // parked operations for this key
      std::vector<Operation*> operations;
    };

    // Group commit: a bounded number of in-flight transactions per grouping
    // key. Operations arriving for a saturated key are parked and merged into
    // the next batch, so batch size grows with load instead of degenerating
    // to 1.
    using Map = absl::flat_hash_map<Operation::Key, ParkEntry, Operation::Key::Hash, Operation::Key::Eq>;

    constexpr static size_t kShardNum = 8;
    utils::Shards<Map, kShardNum> parked_map_;

    Dispatcher() = default;
  };

  static void Grouping(std::vector<Operation*>& operations, BatchOperationMap& batch_operation_map);

  uint32_t GetDispatcherIndex(const Operation::Key& key) const { return (key.ino + key.fs_id) % dispatchers_.size(); }

  void ProcessOperation(Dispatcher& dispatcher);
  void LaunchOrParkBatchOperation(Dispatcher& dispatcher, const Operation::Key& key, BatchOperation&& batch_operation);
  void LaunchExecuteBatchOperation(Dispatcher& dispatcher, const Operation::Key& key, BatchOperation&& batch_operation);
  static bool TakeParkedOperations(Dispatcher& dispatcher, const Operation::Key& key, BatchOperation& batch_operation);
  void ExecuteBatchOperation(BatchOperation& batch_operation);

  // use unique_ptr because Dispatcher holds non-movable members (mutex/condition_variable).
  std::vector<std::unique_ptr<Dispatcher>> dispatchers_;

  std::atomic<bool> is_stop_{false};

  std::function<void()> before_batch_drain_hook_for_test_;
  std::once_flag before_batch_drain_hook_once_for_test_;

  ConflictController conflict_controller_;

  WorkerSPtr async_worker_;

  // persistence store
  KVStorageSPtr kv_storage_;
};

}  // namespace mds
}  // namespace dingofs

#endif  // DINGOFS_MDS_FILESYSTEM_STORE_OPERATION_H_
