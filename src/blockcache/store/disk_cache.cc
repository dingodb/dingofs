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

#include "blockcache/store/disk_cache.h"

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <unistd.h>

#include <filesystem>
#include <fstream>
#include <optional>
#include <utility>

#include "blockcache/core/runtime/smp.h"
#include "blockcache/utils/align.h"
#include "blockcache/utils/string.h"
#include "blockcache/utils/time.h"
#include "common/directory.h"
#include "common/options/cache.h"
#include "utils/uuid.h"

namespace dingofs {
namespace blockcache {

DEFINE_string(cache_dir, GetDefaultDir(kCacheDir),
              "cache directories, comma-separated path[:size_mb]");
DEFINE_string(cache_dir_uuid, "",
              "uuid suffix appended to each cache directory; set internally");
DEFINE_uint32(cache_size_mb, 102400, "cache size in mb");

std::vector<DiskOption> ParseDiskOptions(const std::string& value) {
  std::vector<DiskOption> options;
  for (std::string& item : SplitStr(value, ',')) {
    DiskOption option;
    option.index = options.size();
    option.capacity_bytes = static_cast<uint64_t>(FLAGS_cache_size_mb) * kMiB;
    const size_t colon = item.find(':');
    if (colon != std::string::npos) {
      uint64_t size_mb = 0;
      std::string_view size_sv = std::string_view(item).substr(colon + 1);
      CHECK(ConsumeUint(&size_sv, '\0', &size_mb) && size_mb > 0)
          << "bad disk size in cache_dir item: " << item;
      option.capacity_bytes = size_mb * kMiB;
      item.resize(colon);
    }

    option.dir = std::move(item);
    if (!FLAGS_cache_dir_uuid.empty()) {
      option.dir += "/" + FLAGS_cache_dir_uuid;
    }

    options.push_back(std::move(option));
  }
  CHECK(!options.empty()) << "no cache dirs in: " << value;
  return options;
}

DiskCache::DiskCache(DiskOption option)
    : option_(std::move(option)),
      layout_(option_.dir),
      health_(std::make_unique<HealthChecker>(layout_)),
      manager_(std::make_unique<CacheManager>(
          layout_, option_.capacity_bytes / ShardCount())),
      loader_(std::make_unique<DiskCacheLoader>(layout_, manager_.get())),
      localfs_(std::make_unique<LocalFileSystem>(health_.get())) {
  vars_.index = option_.index;
  vars_.dir = option_.dir;
  vars_.capacity_bytes = option_.capacity_bytes / ShardCount();
}

DiskCache::~DiskCache() { UnregisterDiskCacheVars(&vars_); }

Future<Status> DiskCache::Start(UploadFunc uploader, RecoverFunc on_recover) {
  CHECK(!running_) << "disk cache already started";
  CHECK(uploader != nullptr) << "a disk cache needs somewhere to send staged "
                                "blocks";

  running_ = true;

  LOG(INFO) << "DiskCache{dir=" << option_.dir << "} is starting...";

  Status status = CreateDirs();
  if (!status.ok()) {
    LOG(ERROR) << "Fail to create cache dir=`" << option_.dir
               << "': " << status.ToString();
    co_return status;
  }

  status = GetOrCreateLockFile();
  if (!status.ok()) {
    LOG(ERROR) << "Fail to load or create lock file of cache dir=`"
               << option_.dir << "': " << status.ToString();
    co_return status;
  }
  vars_.uuid = uuid_;
  RegisterDiskCacheVars(&vars_);

  (void)loader_->Start(std::move(uploader));
  (void)manager_->Start();
  (void)health_->Start(std::move(on_recover));
  (void)PublishGauges();
  vars_.running = 1;

  LOG(INFO) << "Successfully start DiskCache: dir=" << option_.dir
            << " uuid=" << uuid_ << " shard=" << ThisShardId() << "/"
            << ShardCount()
            << " capacity_mb=" << (option_.capacity_bytes / kMiB);
  co_return Status::OK();
}

Future<> DiskCache::Shutdown() {
  LOG(INFO) << "DiskCache{dir=" << option_.dir << "} is shutting down...";

  running_ = false;
  vars_.running = 0;
  co_await gate_.Close();
  co_await loader_->Shutdown();
  co_await manager_->Shutdown();
  co_await health_->Shutdown();

  LOG(INFO) << "Successfully shutdown DiskCache{dir=" << option_.dir << "}";
}

Future<Status> DiskCache::Stage(BlockHandle handle, BufferViews block) {
  if (manager_->Exist(handle)) {
    co_return Status::OK();
  }

  const Status check = Check(kWantExec | kWantStage);
  if (!check.ok()) {
    co_return check;
  }

  const std::string stage_path = GetStagePath(handle);
  const std::string cache_path = GetCachePath(handle);
  const Status status = co_await localfs_->WriteFile(stage_path, block);
  if (!status.ok()) {
    LOG(ERROR) << "Fail to write stage file: path=" << stage_path
               << ", status=" << status.ToString();
    co_return status;
  }

  const Status linked = co_await localfs_->Link(stage_path, cache_path);
  LOG_IF(ERROR, !linked.ok())
      << "Fail to link stage file to cache file, ignore error: stage_path="
      << stage_path << ", cache_path=" << cache_path
      << ", status=" << linked.ToString();

  manager_->Insert(handle, TimestampSec(), true);
  ThisLocalCacheVars().stage_bytes += handle.size;
  co_return Status::OK();
}

namespace {
Future<Status> ProbeStageDisk(HealthChecker& health) {
  const LockProbe probe = co_await health.ProbeLockFile();
  if (probe == LockProbe::kMissing) {
    co_return Status::CacheDown("disk lock file missing");
  }
  if (probe == LockProbe::kError) {
    co_return Status::IoError("failed to verify disk lock file");
  }
  if (!health.IsNormal()) co_return Status::CacheDown("disk cache is down");
  co_return Status::OK();
}

Future<Status> CheckStageParent(HealthChecker& health,
                                const std::string& path) {
  const auto parent = std::filesystem::path(path).parent_path().string();
  const auto dir = co_await FileSystem::StatPath(parent);
  if (dir.ok()) co_return Status::OK();
  if (dir.status().Errno() == ENODEV) {
    health.MarkDown("device unavailable on stage parent dir stat");
    co_return Status::CacheDown("disk device unavailable");
  }
  if (dir.status().IsNotExist()) {
    co_return Status::CacheDown("stage parent directory missing");
  }
  health.IoError();
  co_return Status::IoError("cannot stat stage parent dir: " +
                            dir.status().ToString());
}
}  // namespace

Future<Status> DiskCache::RemoveStage(BlockHandle handle) {
  const auto entry = manager_->Find(handle);
  if (!entry) co_return Status::NotFound("no such block");
  if (!entry->staged) co_return Status::OK();

  const Status check = Check(kWantExec);
  if (!check.ok()) co_return check;

  const auto path = GetStagePath(entry->handle);
  bool unlinked = false;
  // The directory may have returned between unlink and the lock probe.
  for (int attempt = 0; attempt < 2; ++attempt) {
    const Status status = co_await localfs_->Unlink(path);
    if (status.ok()) {
      unlinked = true;
      break;
    }
    if (!status.IsNotExist()) co_return status;
    const auto cur = manager_->Find(handle);
    if (!cur || !cur->staged) co_return Status::OK();
    if (status.Errno() == ENODEV) {
      health_->MarkDown("device unavailable on stage unlink");
      co_return Status::CacheDown("disk device unavailable");
    }
    const Status probe = co_await ProbeStageDisk(*health_);
    if (!probe.ok()) co_return probe;
    const Status parent = co_await CheckStageParent(*health_, path);
    if (!parent.ok()) co_return parent;
  }
  if (!unlinked) {
    const auto st = co_await FileSystem::StatPath(path);
    if (st.ok()) {
      co_return Status::CacheDown("stage file reappeared during unlink");
    }
    if (!st.status().IsNotExist()) co_return st.status();
    if (st.status().Errno() == ENODEV) {
      health_->MarkDown("device unavailable on stage stat");
      co_return Status::CacheDown("disk device unavailable");
    }
    if (!health_->IsNormal()) co_return Status::CacheDown("disk cache is down");
  }

  manager_->EraseStage(handle);
  co_return Status::OK();
}

Future<Status> DiskCache::Cache(BlockHandle handle, BufferViews block) {
  if (manager_->Exist(handle)) {
    co_return Status::OK();
  }

  const Status check = Check(kWantExec | kWantCache);
  if (!check.ok()) {
    co_return check;
  }

  const Status status =
      co_await localfs_->WriteFile(GetCachePath(handle), block);
  if (!status.ok()) {
    co_return status;
  }

  manager_->Insert(handle, TimestampSec(), false);
  ThisLocalCacheVars().cache_bytes += handle.size;
  co_return Status::OK();
}

Future<Status> DiskCache::Load(BlockHandle handle, uint64_t offset,
                               uint32_t length, char* buffer) {
  CHECK_LE(offset + length, AlignUp<uint64_t>(handle.size, kIoAlign));

  const Status check = Check(kWantExec);
  if (!check.ok()) co_return check;

  auto miss = [this](Status status) {
    vars_.misses += 1;
    return status;
  };
  const auto entry = manager_->Touch(handle);
  if (!entry && !loader_->IsLoading()) {
    co_return miss(Status::NotFound("block not cached"));
  }

  if (entry && entry->staged) {
    const auto path = GetStagePath(entry->handle);
    for (int attempt = 0; attempt < 2; ++attempt) {
      const Status status =
          co_await localfs_->ReadFile(path, offset, length, buffer);
      if (status.ok()) {
        vars_.hits += 1;
        ThisLocalCacheVars().load_bytes += length;
        co_return Status::OK();
      }
      if (!status.IsNotExist()) {
        LOG_EVERY_SECOND(WARNING)
            << "Fail to read staged block " << handle << " at " << path << ": "
            << status.ToString();
        co_return miss(status);
      }
      // RemoveStage can leave only the cache link while we await I/O.
      auto cur = manager_->Find(handle);
      if (!cur) co_return miss(Status::NotFound("block not cached"));
      if (!cur->staged) break;
      if (status.Errno() == ENODEV) {
        health_->MarkDown("device unavailable on stage read");
        co_return miss(Status::CacheDown("disk device unavailable"));
      }
      const Status probe = co_await ProbeStageDisk(*health_);
      if (!probe.ok()) co_return miss(probe);
      cur = manager_->Find(handle);
      if (!cur) co_return miss(Status::NotFound("block not cached"));
      if (!cur->staged) break;
      const Status parent = co_await CheckStageParent(*health_, path);
      if (!parent.ok()) co_return miss(parent);
      if (attempt == 0) continue;
      LOG_EVERY_SECOND(ERROR)
          << "Staged block missing on healthy disk: " << handle << " at "
          << path << ": " << status.ToString();
      co_return miss(status);
    }
  }

  const auto path = GetCachePath(handle);
  const Status status =
      co_await localfs_->ReadFile(path, offset, length, buffer);
  if (!status.ok()) {
    LOG_IF(WARNING, !status.IsNotExist())
        << "Drop unreadable cached block " << handle << " at " << path << ": "
        << status.ToString();
    manager_->EraseCache(handle);
    co_return miss(Status::NotFound("block not cached"));
  }
  vars_.hits += 1;
  ThisLocalCacheVars().load_bytes += length;
  co_return Status::OK();
}

Future<Status> DiskCache::Delete(BlockHandle handle) {
  const Status check = Check(kWantExec);
  if (!check.ok()) {
    co_return check;
  }

  const std::optional<CacheManager::Entry> entry = manager_->Find(handle);
  if (!entry) {
    if (loader_->IsLoading()) {
      const Status status = co_await localfs_->Unlink(GetCachePath(handle));
      co_return status.IsNotExist() ? Status::OK() : status;
    }
    co_return Status::OK();
  } else if (entry->staged) {
    co_return Status::OK();
  }

  manager_->EraseCache(handle);
  const Status status = co_await localfs_->Unlink(GetCachePath(handle));
  co_return status.IsNotExist() ? Status::OK() : status;
}

Future<bool> DiskCache::Exists(BlockHandle handle) {
  if (manager_->Exist(handle)) {
    co_return true;
  } else if (loader_->IsLoading()) {
    co_return co_await localfs_->FileExists(GetCachePath(handle));
  }
  co_return false;
}

Future<CacheStats> DiskCache::GetStats() {
  CacheStats stats = manager_->GetStats();
  stats.hits += vars_.hits.Get();
  stats.misses += vars_.misses.Get();
  stats.io_errors += health_->io_errors();
  stats.disks.push_back(DiskStats{.index = option_.index,
                                  .uuid = uuid_,
                                  .dir = layout_.RootDir(),
                                  .capacity_bytes = stats.capacity_bytes,
                                  .used_bytes = stats.used_bytes,
                                  .cached_blocks = stats.cached_blocks,
                                  .staged_blocks = stats.staged_blocks,
                                  .hits = vars_.hits.Get(),
                                  .misses = vars_.misses.Get(),
                                  .health = health_->state(),
                                  .stage_full = manager_->StageFull(),
                                  .cache_full = manager_->CacheFull(),
                                  .running = running_});
  return MakeReadyFuture<CacheStats>(std::move(stats));
}

Status DiskCache::CreateDirs() {
  std::error_code ec;
  for (const std::string& dir :
       {layout_.StageDir(), layout_.CacheDir(), layout_.ProbeDir()}) {
    std::filesystem::create_directories(dir, ec);
    if (ec) {
      return Status::IoError("create " + dir + ": " + ec.message());
    }
  }
  return Status::OK();
}

Status DiskCache::GetOrCreateLockFile() {
  const std::string path = layout_.LockPath();

  // read uuid from file
  {
    std::ifstream in(path);
    std::getline(in, uuid_);
    if (!uuid_.empty()) {
      return Status::OK();
    }
  }

  // write uuid to file
  {
    const std::string tmp = path + ".i" + std::to_string(ThisShardId());
    std::ofstream out(tmp, std::ios::trunc);
    out << utils::GenerateUUID();
    out.close();
    if (!out.good()) {
      return Status::IoError("write " + tmp);
    }

    ::link(tmp.c_str(), path.c_str());
    ::unlink(tmp.c_str());

    std::ifstream in(path);
    std::getline(in, uuid_);
  }

  return uuid_.empty() ? Status::IoError("read uuid failed") : Status::OK();
}

Status DiskCache::Check(uint8_t want) const {
  if (!health_->IsNormal()) {
    return Status::CacheDown("disk cache is down");
  } else if ((want & kWantStage) && manager_->StageFull()) {
    return Status::CacheFull("disk stage full");
  } else if ((want & kWantCache) && manager_->CacheFull()) {
    return Status::CacheFull("disk cache full");
  }
  return Status::OK();
}

Future<> DiskCache::PublishGauges() {
  Gate::Holder holder(gate_);
  CHECK(holder.ok());

  while (running_) {
    const CacheStats stats = manager_->GetStats();
    vars_.used_bytes = stats.used_bytes;
    vars_.cached_blocks = stats.cached_blocks;
    vars_.staged_blocks = stats.staged_blocks;
    vars_.stage_full = manager_->StageFull();
    vars_.cache_full = manager_->CacheFull();
    vars_.health = static_cast<uint64_t>(health_->state());
    co_await SleepWhile([this] { return running_; }, 1000);
  }
}

}  // namespace blockcache
}  // namespace dingofs
