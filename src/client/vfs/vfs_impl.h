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

#ifndef DINGOFS_CLIENT_VFS_IMPL_H_
#define DINGOFS_CLIENT_VFS_IMPL_H_

#include <brpc/server.h>

#include <cstdint>
#include <memory>

#include "client/vfs/common/client_id.h"
#include "client/vfs/data_buffer.h"
#include "client/vfs/handle/handle_manager.h"
#include "client/vfs/hub/vfs_hub.h"
#include "client/vfs/service/client_stat_service.h"
#include "client/vfs/service/compact_service.h"
#include "client/vfs/service/inode_blocks_service.h"
#include "client/vfs/vfs.h"
#include "common/meta.h"
#include "common/trace/context.h"

namespace dingofs {
namespace client {
class ClientSessionLifecycleTest;
namespace vfs {

class VFSImpl : public VFS {
 public:
  VFSImpl(const VFSConfig& vfs_conf, const ClientId& client_id,
          TraceManager& trace_manager);

  ~VFSImpl() override;

  Status Start(bool skip_mount) override;

  Status Stop(bool skip_unmount) override;

  bool Dump(ContextSPtr ctx, Json::Value& value) override;

  bool Load(ContextSPtr ctx, const Json::Value& value) override;

  Status Lookup(ContextSPtr ctx, Ino parent, const std::string& name,
                Attr* attr) override;

  Status GetAttr(ContextSPtr ctx, Ino ino, Attr* attr) override;

  Status SetAttr(ContextSPtr ctx, Ino ino, int set, const Attr& in_attr,
                 Attr* out_attr) override;

  Status Fallocate(ContextSPtr ctx, Ino ino, int mode, uint64_t offset,
                   uint64_t length) override;

  Status CopyFileRange(ContextSPtr ctx, Ino src_ino, uint64_t src_off,
                       uint64_t src_fh, Ino dst_ino, uint64_t dst_off,
                       uint64_t dst_fh, uint64_t len, uint32_t flags,
                       uint64_t* bytes_copied) override;

  Status ReadLink(ContextSPtr ctx, Ino ino, std::string* link) override;

  Status MkNod(ContextSPtr ctx, Ino parent, const std::string& name,
               uint32_t uid, uint32_t gid, uint32_t mode, uint64_t dev,
               Attr* attr) override;

  Status Unlink(ContextSPtr ctx, Ino parent, const std::string& name) override;

  Status Symlink(ContextSPtr ctx, Ino parent, const std::string& name,
                 uint32_t uid, uint32_t gid, const std::string& link,
                 Attr* attr) override;

  Status Rename(ContextSPtr ctx, Ino old_parent, const std::string& old_name,
                Ino new_parent, const std::string& new_name) override;

  Status Link(ContextSPtr ctx, Ino ino, Ino new_parent,
              const std::string& new_name, Attr* attr) override;

  Status Open(ContextSPtr ctx, Ino ino, int flags, uint64_t* fh,
              bool* keep_cache) override;

  Status Create(ContextSPtr ctx, Ino parent, const std::string& name,
                uint32_t uid, uint32_t gid, uint32_t mode, int flags,
                uint64_t* fh, Attr* attr) override;

  Status Read(ContextSPtr ctx, Ino ino, DataBuffer* data_buffer, uint64_t size,
              uint64_t offset, uint64_t fh, uint64_t* out_rsize) override;

  Status Write(ContextSPtr ctx, Ino ino, const char* buf, uint64_t size,
               uint64_t offset, uint64_t fh, uint64_t* out_wsize) override;

  Status Flush(ContextSPtr ctx, Ino ino, uint64_t fh) override;

  // best-effort length rollback on flush failure (ADR-0003)
  void RollbackFile(ContextSPtr ctx, Ino ino, uint64_t fh);

  // User-visible flush halves: both roll back on failure and leave the writer
  // sticky-broken. writer may be null (read-only fh).
  Status FlushData(ContextSPtr ctx, Ino ino, uint64_t fh, FileWriter* writer);
  Status FlushMeta(ContextSPtr ctx, Ino ino, uint64_t fh, FileWriter* writer);

  Status Release(ContextSPtr ctx, Ino ino, uint64_t fh) override;

  Status Fsync(ContextSPtr ctx, Ino ino, int datasync, uint64_t fh) override;

  Status SetXattr(ContextSPtr ctx, Ino ino, const std::string& name,
                  const std::string& value, int flags) override;

  Status GetXattr(ContextSPtr ctx, Ino ino, const std::string& name,
                  std::string* value) override;

  Status RemoveXattr(ContextSPtr ctx, Ino ino,
                     const std::string& name) override;

  Status ListXattr(ContextSPtr ctx, Ino ino,
                   std::vector<std::string>* xattrs) override;

  Status MkDir(ContextSPtr ctx, Ino parent, const std::string& name,
               uint32_t uid, uint32_t gid, uint32_t mode, Attr* attr) override;

  Status OpenDir(ContextSPtr ctx, Ino ino, uint64_t* fh,
                 bool& need_cache) override;

  Status ReadDir(ContextSPtr ctx, Ino ino, uint64_t fh, uint64_t offset,
                 bool with_attr, ReadDirHandler handler,
                 uint32_t& count) override;

  Status ReleaseDir(ContextSPtr ctx, Ino ino, uint64_t fh) override;

  Status RmDir(ContextSPtr ctx, Ino parent, const std::string& name) override;

  Status StatFs(ContextSPtr ctx, Ino ino, FsStat* fs_stat) override;

  Status Ioctl(ContextSPtr ctx, Ino ino, uint32_t uid, unsigned int cmd,
               unsigned flags, const void* in_buf, size_t in_bufsz,
               char* out_buf, size_t out_bufsz) override;

  Status GetInfo(std::string* info) override;

 private:
  friend class VFSImplTest;
  friend class ::dingofs::client::ClientSessionLifecycleTest;

  // Test-only constructor: inject a pre-built VFSHub.
  VFSImpl(std::unique_ptr<VFSHub> hub, TraceManager& trace_manager);

  Status StartBrpcServer();

  void StopBrpcServer();

  // Resolve `mount_root_path_` to a real directory inode by walking the
  // filesystem. Must be called after `vfs_hub_->Start()` so that
  // `meta_system_` is available. On success, sets `mount_root_ino_`.
  Status ResolveMountRoot();

  // Translate an inode coming from FUSE/VFS callers into the real underlying
  // inode. When the caller targets the FUSE-visible root (`kRootIno`) we
  // substitute the resolved subdir inode; descendant inodes pass through.
  Ino TranslateIno(Ino ino) const {
    return (ino == kRootIno) ? mount_root_ino_ : ino;
  }

  // Translate a host-local uid/gid to the hashed id used by MDS, using this
  // mount's UidGidMapper. Identity when uid/gid mapping is disabled.
  uint32_t LocalUidToHashed(uint32_t uid) const;
  uint32_t LocalGidToHashed(uint32_t gid) const;

  // Translate a (uid, gid) outbound pair under a single read lock.
  void LocalPairToHashed(uint32_t uid, uint32_t gid, uint32_t& out_uid,
                         uint32_t& out_gid) const;

  // Rewrite an Attr's uid/gid from MDS hashed ids back to host-local, using
  // this mount's UidGidMapper. No-op when uid/gid mapping is disabled.
  void TranslateAttrToLocal(Attr* attr) const;

  // If `ino` matches the real mount-root inode in subdir mode, rewrite
  // `attr->ino` back to `kRootIno` so FUSE sees a stable root.
  void RewriteRootAttr(Ino req_ino, Attr* attr) const {
    if (req_ino == kRootIno && mount_root_ino_ != kRootIno && attr != nullptr) {
      attr->ino = kRootIno;
    }
  }

  bool IsSubdirMount() const { return mount_root_ino_ != kRootIno; }

  // Number of synthesized entries at the head of `ino`'s readdir stream:
  // "."/".." for every directory, plus ".stats"/".trash" for the
  // FUSE-visible root. Synthesized entries share one cookie space with real
  // dentries (stream position p has cookie p+1); see
  // docs/adr/0001-readdir-synthesized-entries.md.
  uint64_t SynthesizedDirEntryCount(Ino ino) const;

  // Kernel-space ino to report for the ".." entry of directory `ino`, given
  // its already-fetched attr. Covers the mount-root self-loop, the
  // synthesized ".trash" dir, and the mount_root_ino_ -> kRootIno rewrite
  // (the reverse of TranslateIno).
  Ino ResolveDotDotIno(Ino ino, const Attr& dir_attr) const;

  // True when the filesystem has trash enabled (`trash_days > 0`). Pinned to
  // the mount-time fs_info; runtime `updatefs --trash_days` requires remount.
  bool IsTrashVisible() const { return vfs_hub_->GetFsInfo().trash_days > 0; }

  TraceManager& trace_manager_;
  const ClientId client_id_;

  // Filesystem-internal path mounted as the local mountpoint root.
  // "/" means the whole filesystem.
  std::string mount_root_path_{"/"};
  // Real inode of `mount_root_path_`. Equals `kRootIno` for whole-FS mounts.
  Ino mount_root_ino_{kRootIno};

  std::unique_ptr<VFSHub> vfs_hub_;
  MetaWrapper* meta_system_{nullptr};
  HandleManager* handle_manager_{nullptr};
  ReaderRegistry* reader_registry_{nullptr};

  // Services are non-owned by brpc_server_. Declare the server last so it is
  // destroyed first and drains callbacks before either the services or hub.
  InodeBlocksServiceImpl inode_blocks_service_;
  CompactServiceImpl compact_service_;
  ClientStatServiceImpl client_stat_service_;
  brpc::Server brpc_server_;
};

}  // namespace vfs
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_VFS_IMPL_H_
