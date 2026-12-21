/*
 *  Copyright (c) 2021 NetEase Inc.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

/*
 * Project: dingo
 * Created Date: Thur May 27 2021
 * Author: xuchaojie
 */

#ifndef DINGOFS_SRC_CLIENT_FUSE_COMMON_H_
#define DINGOFS_SRC_CLIENT_FUSE_COMMON_H_

#define FUSE_USE_VERSION 317

#include <fcntl.h>
#include <poll.h>
#include <sys/mount.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/vfs.h>
#include <unistd.h>

#include <cerrno>
#include <charconv>
#include <csignal>
#include <cstddef>
#include <sstream>
#include <string>
#include <unordered_map>

#include "butil/files/scoped_file.h"
#include "common/const.h"
#include "common/types.h"
#include "fuse3/fuse_opt.h"
#include "glog/logging.h"
#include "utils/string.h"

using dingofs::utils::TrimChars;
using dingofs::utils::TrimSpace;

const std::string kFdCommPathKey = "fd_comm_path";

struct MountOption {
  std::string mount_point;
  std::string fs_name;
  dingofs::MetaSystemType metasystem_type;
  std::string mds_addrs;
  std::string storage_info;
  std::string meta_url;
  // Filesystem-internal directory exposed as the local mountpoint root.
  // "/" means the whole filesystem (default).
  std::string subdir = "/";
};

inline int FuseAddOpts(struct fuse_args* args, const char* arg_value) {
  if (fuse_opt_add_arg(args, "-o") == -1) return 1;
  if (fuse_opt_add_arg(args, arg_value) == -1) return 1;
  return 0;
}

inline int StatMountpointInode(const std::string& path, ino_t* out_ino) {
  struct stat sb;
  if (stat(path.c_str(), &sb) == -1) return -1;

  // Cached root attributes can outlive a crashed FUSE daemon. Force a fresh
  // lookup before treating the mount as a candidate for handover.
  if (sb.st_ino == dingofs::kRootIno) {
    struct statx stx {};
    // glibc's statx emulation can translate ENOSYS to EINVAL for FORCE_SYNC.
    if (::syscall(SYS_statx, AT_FDCWD, path.c_str(), AT_STATX_FORCE_SYNC,
                  STATX_INO, &stx) == 0) {
      if (out_ino) {
        *out_ino = (stx.stx_mask & STATX_INO) != 0
                       ? static_cast<ino_t>(stx.stx_ino)
                       : sb.st_ino;
      }
      return 0;
    }
    if (errno != ENOSYS) return -1;

    // Without statx, statfs still probes the connection.
    struct statfs sfs;
    if (statfs(path.c_str(), &sfs) == -1) return -1;
  }
  if (out_ino) *out_ino = sb.st_ino;
  return 0;
}

/**
 * Read dingo-client runtime information from .stats file
 * At present, the purpose is to obtain the PID of old dingo-client, and in the
 * Subsequent smooth upgrade, send signals old dingo-client
 * Returns key,value map
 *
 * @param filename path of .stats file
 */
inline std::unordered_map<std::string, std::string> LoadDingoRunTimeData(
    const std::string& filename, int* io_errno = nullptr) {
  if (io_errno) *io_errno = 0;
  int raw_fd = -1;
  do {
    raw_fd = ::open(filename.c_str(), O_RDONLY | O_CLOEXEC);
  } while (raw_fd < 0 && errno == EINTR);
  if (raw_fd < 0) {
    if (io_errno) *io_errno = errno;
    return {};
  }
  butil::ScopedFD fd(raw_fd);

  std::string contents;
  char buffer[4096];
  for (;;) {
    const ssize_t n = ::read(fd.get(), buffer, sizeof(buffer));
    if (n == 0) break;
    if (n < 0) {
      if (errno == EINTR) continue;
      if (io_errno) *io_errno = errno;
      return {};
    }
    contents.append(buffer, static_cast<size_t>(n));
  }

  std::unordered_map<std::string, std::string> result;
  std::istringstream file(contents);
  const std::string delimiter = ":";
  std::string line;
  while (std::getline(file, line)) {
    size_t colon_pos = line.find(delimiter);
    if (colon_pos == std::string::npos) {
      continue;
    }
    std::string key = line.substr(0, colon_pos);
    std::string value = line.substr(colon_pos + delimiter.length());
    key = TrimSpace(key);
    value = TrimSpace(value);
    if (!key.empty()) {
      result[key] = value;
    }
  }
  return result;
}

// Both fields must describe the same generation of the mount.
inline int LoadDingoHandoverInfo(const std::string& filename,
                                 std::string* comm_path,
                                 int* io_errno = nullptr) {
  const auto data = LoadDingoRunTimeData(filename, io_errno);
  if (comm_path) {
    const auto path = data.find(kFdCommPathKey);
    *comm_path = path == data.end() ? "" : TrimChars(path->second, "\"");
  }

  const auto it = data.find("pid");
  if (it == data.end()) return -1;
  const auto& value = it->second;
  const char* end = value.data() + value.size();
  int pid = 0;
  const auto result = std::from_chars(value.data(), end, pid);
  return result.ec == std::errc{} && result.ptr == end && pid > 0 ? pid : -1;
}

inline int GetDingoFusePid(const std::string& filename) {
  return LoadDingoHandoverInfo(filename, nullptr);
}

inline std::string GetFdCommFileName(const std::string& filename) {
  std::string path;
  LoadDingoHandoverInfo(filename, &path);
  return path;
}

/**
 * Check dingo-client mountpoint can support  smooth upgrade
 * Smooth upgrade requires new dingo-client mount at same mountpoint as old
 * Returns true,false.
 *
 * @param mountpoint dingo-client mountpoint
 */
inline bool CanShutdownGracefully(const std::string& mountpoint) {
  ino_t ino;
  return StatMountpointInode(mountpoint, &ino) == 0 && ino == dingofs::kRootIno;
}

// Avoid detaching a replacement mount if the original connection is gone
// or its status cannot be established.
inline bool IsFuseDevAborted(int fd) {
  if (fd < 0) return true;
  pollfd pfd{fd, 0, 0};
  int rc;
  do {
    rc = poll(&pfd, 1, 0);
  } while (rc < 0 && errno == EINTR);
  if (rc < 0) return true;
  return rc == 1 && (pfd.revents & (POLLERR | POLLNVAL));
}

inline void DingoSessionUnmount(const std::string& mountpoint) {
  if (umount2(mountpoint.c_str(), MNT_DETACH) != 0) {
    PLOG(WARNING) << "failed to detach adopted mount " << mountpoint;
  }
}

// check process is alive by pid
inline bool CheckProcessAlive(pid_t pid) {
  return (kill(pid, 0) == 0) || (errno != ESRCH);
}

#endif  // DINGOFS_SRC_CLIENT_FUSE_COMMON_H_
