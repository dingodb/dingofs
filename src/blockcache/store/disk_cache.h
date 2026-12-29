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

#ifndef DINGOFS_BLOCKCACHE_STORE_DISK_CACHE_H_
#define DINGOFS_BLOCKCACHE_STORE_DISK_CACHE_H_

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "blockcache/common/block_handle.h"
#include "blockcache/common/metrics.h"
#include "blockcache/core/reactor/coroutine.h"
#include "blockcache/core/reactor/gate.h"
#include "blockcache/store/cache_manager.h"
#include "blockcache/store/cache_store.h"
#include "blockcache/store/disk_cache_loader.h"
#include "blockcache/store/health.h"
#include "blockcache/store/layout.h"
#include "blockcache/store/local_filesystem.h"
#include "common/status.h"

namespace dingofs {
namespace blockcache {

struct DiskOption {
  uint32_t index = 0;
  std::string dir;
  uint64_t capacity_bytes = 0;
};

std::vector<DiskOption> ParseDiskOptions(const std::string& value);

class DiskCache final : public CacheStore {
 public:
  explicit DiskCache(DiskOption option);
  ~DiskCache() override;

  DiskCache(const DiskCache&) = delete;
  DiskCache& operator=(const DiskCache&) = delete;

  Future<Status> Start(UploadFunc uploader,
                       RecoverFunc on_recover = {}) override;
  Future<> Shutdown() override;

  Future<Status> Stage(BlockHandle handle, BufferViews block) override;
  Future<Status> RemoveStage(BlockHandle handle) override;
  Future<Status> Cache(BlockHandle handle, BufferViews block) override;
  Future<Status> Load(BlockHandle handle, uint64_t offset, uint32_t length,
                      char* buffer) override;
  Future<Status> Delete(BlockHandle handle) override;
  Future<bool> Exists(BlockHandle handle) override;
  Future<CacheStats> GetStats() override;

  const std::string& uuid() const { return uuid_; }
  uint64_t capacity_bytes() const { return option_.capacity_bytes; }

 private:
  enum WantType : uint8_t {
    kWantExec = 1,
    kWantStage = 2,
    kWantCache = 4,
  };

  Status CreateDirs();
  Status GetOrCreateLockFile();
  Status Check(uint8_t want) const;

  std::string GetStagePath(BlockHandle handle) const {
    return layout_.StagePath(handle);
  }

  std::string GetCachePath(BlockHandle handle) const {
    return layout_.CachePath(handle);
  }

  Future<> PublishGauges();

  bool running_ = false;
  const DiskOption option_;
  const DiskCacheLayout layout_;
  std::string uuid_;
  HealthCheckerUPtr health_;
  CacheManagerUPtr manager_;
  DiskCacheLoaderUPtr loader_;
  LocalFileSystemUPtr localfs_;
  Gate gate_;
  DiskCacheVars vars_;
};

using DiskCacheUPtr = std::unique_ptr<DiskCache>;

}  // namespace blockcache
}  // namespace dingofs

#endif  // DINGOFS_BLOCKCACHE_STORE_DISK_CACHE_H_
