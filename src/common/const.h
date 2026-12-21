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

/*
 * Project: DingoFS
 * Created Date: 2025-06-03
 * Author: Jingli Chen (Wine93)
 */

#ifndef DINGOFS_SRC_COMMON_CONST_H_
#define DINGOFS_SRC_COMMON_CONST_H_

#include <butil/file_util.h>
#include <fmt/format.h>
#include <unistd.h>

#include <cstdint>
#include <string>

#include "common/meta.h"

namespace dingofs {

const uint64_t kRootParentIno = 0;

const uint64_t kStatsIno = 0x7FFFFFFF00000001;
const char kStatsName[] = ".stats";

const uint64_t kTrashIno = 0x7FFFFFFF00000003;
const char kTrashDirName[] = ".trash";

inline bool IsInternalNode(uint64_t ino) {
  return ino == kStatsIno || ino == kRootIno || ino == kTrashIno;
}

inline bool IsInternalIno(uint64_t ino) {
  return ino == kStatsIno || ino == kTrashIno;
}

inline bool IsInternalName(const std::string& name) {
  return name == kStatsName || name == kTrashDirName;
}

inline bool IsDir(Ino ino) { return (ino & 1) == 1; }
inline bool IsFile(Ino ino) { return (ino & 1) == 0; }

const int kEmptyDirMinLinkNum = 2;

// meta table names
const std::string kMetaTableName = "dingofs-meta";
const std::string kFsStatsTableName = "dingofs-fsstats";

inline std::string GenFsMetaTableName(const std::string& fs_name) {
  return "dingofs-fsmeta[" + fs_name + "]";
}

inline std::string GenFsMetaTableName(uint32_t cluster_id,
                                      const std::string& fs_name) {
  return "dingofs-fsmeta[" + std::to_string(cluster_id) + "][" + fs_name + "]";
}

static constexpr uint64_t kKiB = 1024ULL;
static constexpr uint64_t kMiB = 1024ULL * kKiB;
static constexpr uint64_t kGiB = 1024ULL * kMiB;
static constexpr uint64_t kTiB = 1024ULL * kGiB;

static constexpr uint32_t kDirAttrMutationNum = 32;

constexpr bool HasDirAttrMutation() { return kDirAttrMutationNum != 0; }

const uint32_t kMaxMDSId = 65535;

constexpr uint32_t kInoShiftBits = 42;
constexpr uint32_t kInoBucketBits = 8;
constexpr uint32_t kInoMdsIdBits = kInoShiftBits + kInoBucketBits;
constexpr uint64_t kInoMask = (1ULL << kInoShiftBits) - 1;
constexpr uint64_t kInoBucketMask = (1ULL << kInoBucketBits) - 1;

// 64TB
constexpr uint64_t kMaxFileLength = 1024ULL * 1024 * 1024 * 1024 * 64;
inline bool IsValidFileSize(uint64_t size) { return size <= kMaxFileLength; }
inline bool IsValidFileRange(uint64_t offset, uint64_t size) {
  return offset <= kMaxFileLength && size <= kMaxFileLength - offset;
}

}  // namespace dingofs

#endif  // DINGOFS_SRC_COMMON_CONST_H_
