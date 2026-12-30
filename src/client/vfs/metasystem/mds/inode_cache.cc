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

#include "client/vfs/metasystem/mds/inode_cache.h"

#include <atomic>
#include <cstdint>
#include <string>
#include <utility>

#include "client/vfs/metasystem/mds/helper.h"
#include "common/logging.h"
#include "common/options/client.h"
#include "fmt/format.h"
#include "utils/concurrent/concurrent.h"
#include "utils/time.h"

namespace dingofs {
namespace client {
namespace vfs {
namespace meta {

Inode::MetaSnapshot Inode::Snapshot() const {
  utils::ReadLockGuard lk(lock_);
  return {version_, mtime_, ctime_, length_};
}

Inode::PutResult Inode::PutIf(const AttrEntry& attr) {
  utils::WriteLockGuard lk(lock_);

  LOG_DEBUG << fmt::format(
      "[meta.icache.{}] update attr,this({}) version({}->{}).", ino_,
      (void*)this, version_, attr.version());

  const MetaSnapshot prev{version_, mtime_, ctime_, length_};
  UpdateLastAccessTime();
  // attr comes from mds, reset freshness even if version is unchanged
  UpdateLastRefreshTime();

  if (attr.version() <= version_) {
    return {false, false, prev};
  }

  // Only non-truncating Open / CopyFileRange(src) advance version and atime
  // without changing file content. Treat any other version bump (including a
  // same-length overwrite whose mtime/ctime was clamped by clock skew) as a
  // content change so chunk caches are conservatively invalidated.
  const bool atime_only = attr.atime() != atime_ && attr.length() == length_ &&
                          attr.mtime() == mtime_ && attr.ctime() == ctime_ &&
                          !(attr.nlink() == 0 && nlink_ != 0);
  const bool content_changed = !atime_only;

  length_ = attr.length();
  ctime_ = attr.ctime();
  mtime_ = attr.mtime();
  atime_ = attr.atime();
  uid_ = attr.uid();
  gid_ = attr.gid();
  mode_ = attr.mode();
  nlink_ = attr.nlink();
  symlink_ = attr.symlink();
  rdev_ = attr.rdev();
  flags_ = attr.flags();

  parents_.clear();
  parents_.insert(parents_.end(), attr.parents().begin(), attr.parents().end());

  xattrs_.clear();
  for (const auto& xattr : attr.xattrs()) {
    xattrs_.emplace(xattr.first, xattr.second);
  }

  version_ = attr.version();

  return {true, content_changed, prev};
}

Attr Inode::ToAttr() const {
  utils::ReadLockGuard lk(lock_);

  Attr attr;
  attr.ino = ino_;
  attr.mode = mode_;
  attr.nlink = nlink_;
  attr.uid = uid_;
  attr.gid = gid_;
  attr.length = length_;
  attr.rdev = rdev_;
  attr.atime = atime_;
  attr.mtime = mtime_;
  attr.ctime = ctime_;
  attr.type = Helper::ToFileType(type_);
  attr.flags = flags_;

  attr.parents = std::vector<mds::Ino>(parents_.begin(), parents_.end());
  for (const auto& [key, value] : xattrs_) {
    attr.xattrs.push_back(std::make_pair(key, value));
  }

  attr.version = version_;

  return attr;
}

Inode::AttrEntry Inode::ToAttrEntry() const {
  utils::ReadLockGuard lk(lock_);

  Inode::AttrEntry attr;
  attr.set_fs_id(fs_id_);
  attr.set_ino(ino_);
  attr.set_length(length_);
  attr.set_ctime(ctime_);
  attr.set_mtime(mtime_);
  attr.set_atime(atime_);
  attr.set_uid(uid_);
  attr.set_gid(gid_);
  attr.set_mode(mode_);
  attr.set_nlink(nlink_);
  attr.set_type(type_);
  attr.set_symlink(symlink_);
  attr.set_rdev(rdev_);
  attr.set_flags(flags_);
  for (const auto& parent : parents_) {
    attr.add_parents(parent);
  }
  for (const auto& [key, value] : xattrs_) {
    (*attr.mutable_xattrs())[key] = value;
  }
  attr.set_version(version_);

  return attr;
}

void Inode::UpdateLastAccessTime() {
  last_active_time_s_.store(utils::Timestamp(), std::memory_order_relaxed);
}

uint64_t Inode::GetlastActiveTime() {
  return last_active_time_s_.load(std::memory_order_relaxed);
}

void Inode::UpdateLastRefreshTime() {
  last_refresh_time_s_.store(utils::Timestamp(), std::memory_order_relaxed);
}

uint64_t Inode::GetLastRefreshTime() const {
  return last_refresh_time_s_.load(std::memory_order_relaxed);
}

bool Inode::IsAttrFresh() const {
  return GetLastRefreshTime() + FLAGS_vfs_meta_inode_attr_ttl_s >
         utils::Timestamp();
}

void InodeCache::SetOnInodeChange(OnInodeChangeCallback cb) {
  struct AllStripesGuard {
    explicit AllStripesGuard(decltype(callback_locks_)& stripes)
        : stripes_(stripes) {
      for (auto& stripe : stripes_) stripe.lock.WRLock();
    }
    AllStripesGuard(const AllStripesGuard&) = delete;
    AllStripesGuard& operator=(const AllStripesGuard&) = delete;
    ~AllStripesGuard() {
      for (auto it = stripes_.rbegin(); it != stripes_.rend(); ++it)
        it->lock.Unlock();
    }
    decltype(callback_locks_)& stripes_;
  } guard(callback_locks_);
  on_inode_change_ = std::move(cb);
}

void InodeCache::ClearOnInodeChange() { SetOnInodeChange({}); }

void InodeCache::NotifyInodeChange(Ino ino) const {
  // Keep the lock through invocation so Clear waits for in-flight callbacks.
  utils::ReadLockGuard lk(callback_locks_[ino % kCallbackLockStripes].lock);
  if (on_inode_change_) on_inode_change_(ino);
}

InodeSPtr InodeCache::Put(Ino ino, const AttrEntry& attr, bool notify) {
  return PutWithResult(ino, attr, notify).inode;
}

InodeCache::PutResult InodeCache::PutWithResult(Ino ino, const AttrEntry& attr,
                                                bool notify) {
  PutResult res;
  auto update = [&](const InodeSPtr& current) {
    const auto r = current->PutIf(attr);
    const PutOutcome outcome =
        !r.updated ? PutOutcome::kUnchanged
                   : (r.content_changed ? PutOutcome::kContentUpdated
                                        : PutOutcome::kMetaOnlyUpdated);
    res = {current, outcome, r.prev};
  };
  InodeSPtr inode = Get(ino);
  if (inode != nullptr) {
    update(inode);
  } else {
    inode = Inode::New(attr);
    shard_map_.withWLock(
        [&](Map& map) {
          auto [it, inserted] = map.try_emplace(ino, inode);
          if (inserted) {
            total_count_ << 1;
            res = {inode, PutOutcome::kInserted, {}};
          } else {
            update(it->second);
          }
        },
        ino);
  }

  // Callbacks may acquire session locks. Release shard and inode locks first.
  if (notify &&
      (res.outcome == PutOutcome::kInserted ||
       res.outcome == PutOutcome::kContentUpdated) &&
      attr.type() == pb::mds::FileType::FILE) {
    NotifyInodeChange(ino);
  }
  return res;
}

void InodeCache::Delete(Ino ino) {
  LOG_DEBUG << fmt::format("[meta.icache.{}] delete inode.", ino);

  shard_map_.withWLock([ino](Map& map) { map.erase(ino); }, ino);
}

InodeSPtr InodeCache::Get(Ino ino) {
  InodeSPtr inode;
  shard_map_.withRLock(
      [ino, &inode](Map& map) {
        auto it = map.find(ino);
        if (it != map.end()) inode = it->second;
      },
      ino);

  if (inode != nullptr) inode->UpdateLastAccessTime();

  return inode;
}

std::vector<InodeSPtr> InodeCache::Get(const std::vector<uint64_t>& inos) {
  std::vector<InodeSPtr> inodes;
  for (const auto& ino : inos) {
    shard_map_.withRLock(
        [ino, &inodes](Map& map) {
          auto it = map.find(ino);
          if (it != map.end()) inodes.push_back(it->second);
        },
        ino);
  }

  for (auto& inode : inodes) inode->UpdateLastAccessTime();

  return inodes;
}

void InodeCache::CleanExpired(uint64_t expire_s) {
  if (Size() < FLAGS_vfs_meta_clean_threshold_count) return;

  std::vector<InodeSPtr> inodes;
  shard_map_.iterate([&](const Map& map) {
    for (const auto& [_, inode] : map) {
      if (inode->GetlastActiveTime() < expire_s) {
        inodes.push_back(inode);
      }
    }
  });

  for (const auto& inode : inodes) {
    Delete(inode->Ino());
    clean_count_ << 1;
    LOG_DEBUG << fmt::format("[meta.icache.{}] clean expired inode.",
                             inode->Ino());
  }
}

size_t InodeCache::Size() {
  size_t size = 0;
  shard_map_.iterate([&size](Map& map) { size += map.size(); });
  return size;
}

size_t InodeCache::Bytes() {
  return Size() * (sizeof(Ino) + sizeof(InodeSPtr) + sizeof(Inode));
}

void InodeCache::Summary(Json::Value& value) {
  value["name"] = "inodecache";
  value["count"] = Size();
  value["bytes"] = Bytes();
  value["total_count"] = total_count_.get_value();
  value["clean_count"] = clean_count_.get_value();
}

bool InodeCache::Dump(Json::Value& value) {
  std::vector<InodeSPtr> inodes;

  shard_map_.iterate([&inodes](const Map& map) {
    for (const auto& [_, inode] : map) {
      inodes.push_back(inode);
    }
  });

  Json::Value inode_array = Json::arrayValue;
  for (const auto& inode : inodes) {
    Json::Value item;
    item["ino"] = inode->Ino();
    item["type"] = pb::mds::FileType_Name(inode->Type());
    item["length"] = inode->Length();
    item["uid"] = inode->Uid();
    item["gid"] = inode->Gid();
    item["mode"] = inode->Mode();
    item["nlink"] = inode->Nlink();
    item["symlink"] = inode->Symlink();
    item["rdev"] = inode->Rdev();
    item["ctime"] = inode->Ctime();
    item["mtime"] = inode->Mtime();
    item["atime"] = inode->Atime();
    item["version"] = inode->Version();

    // parents
    Json::Value parent_array = Json::arrayValue;
    for (const auto& parent : inode->Parents()) {
      parent_array.append(parent);
    }
    item["parents"] = parent_array;

    // xattrs
    Json::Value xattr_array = Json::arrayValue;
    for (const auto& pair : inode->ListXAttrs()) {
      Json::Value xattr_item;
      xattr_item["name"] = pair.first;
      xattr_item["value"] = pair.second;
      xattr_array.append(xattr_item);
    }
    item["xattrs"] = xattr_array;

    inode_array.append(item);
  }
  value["inodes"] = inode_array;

  LOG(INFO) << fmt::format("[meta.icache] dump inode count({}).",
                           inodes.size());

  return true;
}

bool InodeCache::Load(const Json::Value& value) {
  size_t count = 0;
  for (const auto& item : value["inodes"]) {
    AttrEntry attr;
    attr.set_ino(item["ino"].asUInt64());
    Inode::FileType type;
    pb::mds::FileType_Parse(item["type"].asString(), &type);
    attr.set_type(type);
    attr.set_length(item["length"].asUInt64());
    attr.set_uid(item["uid"].asUInt());
    attr.set_gid(item["gid"].asUInt());
    attr.set_mode(item["mode"].asUInt());
    attr.set_nlink(item["nlink"].asUInt());
    attr.set_symlink(item["symlink"].asString());
    attr.set_rdev(item["rdev"].asUInt64());
    attr.set_ctime(item["ctime"].asUInt64());
    attr.set_mtime(item["mtime"].asUInt64());
    attr.set_atime(item["atime"].asUInt64());
    attr.set_version(item["version"].asUInt64());

    // parents
    for (const auto& parent : item["parents"]) {
      attr.add_parents(parent.asUInt64());
    }

    // xattrs
    for (const auto& xattr_item : item["xattrs"]) {
      (*attr.mutable_xattrs())[xattr_item["name"].asString()] =
          xattr_item["value"].asString();
    }

    Put(attr.ino(), attr, /*notify=*/false);
    ++count;
  }

  LOG(INFO) << fmt::format("[meta.icache] load inode count({}).", count);

  return true;
}

}  // namespace meta
}  // namespace vfs
}  // namespace client
}  // namespace dingofs