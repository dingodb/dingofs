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

#include "client/vfs/metasystem/mds/modify_time_memo.h"

#include "common/logging.h"
#include "common/options/client.h"
#include "fmt/format.h"
#include "utils/time.h"

namespace dingofs {
namespace client {
namespace vfs {
namespace meta {

void ModifyTimeMemo::Remember(Ino ino) {
  shard_map_.withWLock(
      [ino](Map& map) mutable {
        const uint64_t now_ns = utils::TimestampNs();
        auto [it, inserted] =
            map.try_emplace(ino, Entry{.last_modify_time_ns = now_ns});
        if (!inserted) it->second.last_modify_time_ns = now_ns;
      },
      ino);
}

void ModifyTimeMemo::DeleteIf(Ino ino, uint64_t expire_time_ns) {
  shard_map_.withWLock(
      [ino, expire_time_ns](Map& map) mutable {
        auto it = map.find(ino);
        if (it != map.end() &&
            it->second.last_modify_time_ns < expire_time_ns &&
            it->second.last_stamp_active_time_ns < expire_time_ns) {
          map.erase(it);
        }
      },
      ino);
}

void ModifyTimeMemo::CleanExpired(uint64_t expire_time_s) {
  if (Size() < FLAGS_vfs_meta_clean_threshold_count) return;

  uint64_t expire_time_ns = expire_time_s * 1000 * 1000 * 1000;
  std::vector<Ino> expired_inos;
  shard_map_.iterate([this, expire_time_ns, &expired_inos](Map& map) {
    for (auto& [ino, entry] : map) {
      if (entry.last_modify_time_ns < expire_time_ns &&
          entry.last_stamp_active_time_ns < expire_time_ns) {
        expired_inos.push_back(ino);
      }
    }
  });

  // erase
  for (const auto& ino : expired_inos) {
    DeleteIf(ino, expire_time_ns);
    clean_count_ << 1;

    LOG_DEBUG << fmt::format(
        "[meta.modify_time_memo] clean expired modify time memo ino({}).", ino);
  }
}

uint64_t ModifyTimeMemo::Get(Ino ino) {
  uint64_t modify_time_ns = 0;
  shard_map_.withRLock(
      [ino, &modify_time_ns](Map& map) {
        auto it = map.find(ino);
        if (it != map.end()) modify_time_ns = it->second.last_modify_time_ns;
      },
      ino);

  return modify_time_ns;
}

bool ModifyTimeMemo::ModifiedSince(Ino ino, uint64_t timestamp) {
  return Get(ino) > timestamp;
}

void ModifyTimeMemo::UpdatePageCacheStamp(Ino ino,
                                          const PageCacheStamp& stamp) {
  CheckAndUpdatePageCacheStamp(ino, stamp, /*force_invalidate=*/true);
}

bool ModifyTimeMemo::AdvancePageCacheStamp(Ino ino,
                                           const PageCacheStamp& expected,
                                           const PageCacheStamp& next) {
  return shard_map_.withWLock(
      [&](Map& map) {
        auto it = map.find(ino);
        if (it == map.end() || !it->second.has_page_cache_stamp ||
            it->second.page_cache_stamp != expected)
          return false;
        it->second.page_cache_stamp = next;
        it->second.last_stamp_active_time_ns = utils::TimestampNs();
        return true;
      },
      ino);
}

bool ModifyTimeMemo::CheckAndUpdatePageCacheStamp(Ino ino,
                                                  const PageCacheStamp& current,
                                                  bool force_invalidate) {
  return shard_map_.withWLock(
      [&](Map& map) {
        const uint64_t now_ns = utils::TimestampNs();
        auto& entry = map[ino];
        const bool can_keep = !force_invalidate && entry.has_page_cache_stamp &&
                              entry.page_cache_stamp == current;
        entry.has_page_cache_stamp = true;
        entry.page_cache_stamp = current;
        entry.last_stamp_active_time_ns = now_ns;
        return can_keep;
      },
      ino);
}

void ModifyTimeMemo::ForgetPageCacheStamp(Ino ino) {
  shard_map_.withWLock(
      [ino](Map& map) {
        auto it = map.find(ino);
        if (it == map.end()) return;
        auto& entry = it->second;
        entry.has_page_cache_stamp = false;
        entry.page_cache_stamp = {};
        entry.last_stamp_active_time_ns = 0;
        if (entry.last_modify_time_ns == 0) map.erase(it);
      },
      ino);
}

size_t ModifyTimeMemo::Size() {
  size_t size = 0;
  shard_map_.iterate([&size](Map& map) { size += map.size(); });
  return size;
}

size_t ModifyTimeMemo::Bytes() {
  return Size() * (sizeof(Ino) + sizeof(ModifyTimeMemo::Entry));
}

void ModifyTimeMemo::Summary(Json::Value& value) {
  value["name"] = "modifytimememo";
  value["count"] = Size();
  value["bytes"] = Bytes();
  value["clean_count"] = clean_count_.get_value();
}

bool ModifyTimeMemo::Dump(Json::Value& value) {
  Json::Value items = Json::arrayValue;
  shard_map_.iterate([&value, &items](const Map& map) {
    for (const auto& [ino, entry] : map) {
      Json::Value item;
      item["ino"] = ino;
      item["modify_time_ns"] = entry.last_modify_time_ns;
      item["has_page_cache_stamp"] = entry.has_page_cache_stamp;
      if (entry.has_page_cache_stamp) {
        auto& stamp = item["page_cache_stamp"];
        stamp["mtime"] = entry.page_cache_stamp.mtime;
        stamp["ctime"] = entry.page_cache_stamp.ctime;
        stamp["length"] = entry.page_cache_stamp.length;
        item["last_stamp_active_time_ns"] = entry.last_stamp_active_time_ns;
      }

      items.append(item);
    }
  });

  value["modify_time_memo"] = items;

  LOG(INFO) << fmt::format(
      "[meta.modify_time_memo] dump modify time memo count({}).", items.size());

  return true;
}

bool ModifyTimeMemo::Load(const Json::Value& value) {
  if (value.isNull()) return true;

  const Json::Value& items = value["modify_time_memo"];
  if (!items.isArray()) {
    LOG(ERROR) << "[meta.modify_time_memo] value is not an array.";
    return false;
  }

  for (const auto& item : items) {
    Ino ino = item["ino"].asUInt64();
    Entry entry;
    entry.last_modify_time_ns = item["modify_time_ns"].asUInt64();
    const auto& stamp = item["page_cache_stamp"];
    if (item["has_page_cache_stamp"].isBool() &&
        item["has_page_cache_stamp"].asBool() && stamp.isObject() &&
        stamp["mtime"].isUInt64() && stamp["ctime"].isUInt64() &&
        stamp["length"].isUInt64()) {
      entry.has_page_cache_stamp = true;
      entry.page_cache_stamp = {.mtime = stamp["mtime"].asUInt64(),
                                .ctime = stamp["ctime"].asUInt64(),
                                .length = stamp["length"].asUInt64()};
      const auto& active = item["last_stamp_active_time_ns"];
      entry.last_stamp_active_time_ns =
          active.isUInt64() && active.asUInt64() != 0 ? active.asUInt64()
                                                      : utils::TimestampNs();
    }
    if (entry.last_modify_time_ns == 0 && !entry.has_page_cache_stamp) continue;
    shard_map_.withWLock([&](Map& map) { map[ino] = entry; }, ino);
  }

  LOG(INFO) << fmt::format(
      "[meta.modify_time_memo] load modify time memo count({}).", items.size());

  return true;
}

}  // namespace meta
}  // namespace vfs
}  // namespace client
}  // namespace dingofs