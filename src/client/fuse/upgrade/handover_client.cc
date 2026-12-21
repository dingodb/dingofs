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

#include "client/fuse/upgrade/handover_client.h"

#include <brpc/reloadable_flags.h>
#include <fcntl.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <thread>
#include <utility>

#include "absl/strings/str_format.h"
#include "butil/files/scoped_file.h"
#include "client/fuse/fuse_common.h"
#include "client/fuse/upgrade/handover_channel.h"
#include "client/fuse/upgrade/state_store.h"
#include "common/const.h"
#include "fuse_lowlevel.h"
#include "glog/logging.h"

namespace dingofs {
namespace client {
namespace fuse {

// Declared in common/options/client.h.
DEFINE_uint32(fuse_fd_get_max_retries, 100,
              "the max retries that get fuse fd from old dingo-client during "
              "smooth upgrade");
DEFINE_validator(fuse_fd_get_max_retries, brpc::PassValidate);

DEFINE_uint32(fuse_fd_get_retry_interval_ms, 100,
              "the interval in millseconds that get fuse fd from old "
              "dingo-client during smooth upgrade");
DEFINE_validator(fuse_fd_get_retry_interval_ms, brpc::PassValidate);

HandoverClient::HandoverClient(std::function<bool()> cancel_requested,
                               EndpointLoader endpoint_loader)
    : cancel_requested_(std::move(cancel_requested)),
      endpoint_loader_(endpoint_loader ? std::move(endpoint_loader)
                                       : LoadDingoHandoverInfo) {}

bool HandoverClient::CancelRequested() const {
  if (!cancel_requested_ || !cancel_requested_()) return false;
  errno = ECANCELED;
  return true;
}

bool HandoverClient::SleepRetryInterval() const {
  uint32_t remaining = FLAGS_fuse_fd_get_retry_interval_ms;
  while (remaining > 0) {
    if (CancelRequested()) return false;
    const auto slice = std::min(remaining, 25u);
    std::this_thread::sleep_for(std::chrono::milliseconds(slice));
    remaining -= slice;
  }
  return true;
}

int HandoverClient::FindOldEndpoint(const std::string& stats_file,
                                    std::string* comm_path) {
  for (uint32_t retry = 0;; ++retry) {
    if (CancelRequested()) return -1;
    int io_errno = 0;
    const int pid = endpoint_loader_(stats_file, comm_path, &io_errno);
    if (pid > 0) return pid;
    if (io_errno == ENOTCONN) {
      errno = ENOTCONN;
      return -1;
    }
    if (retry >= FLAGS_fuse_fd_get_max_retries) {
      errno = ESRCH;
      return -1;
    }
    if (!SleepRetryInterval()) return -1;
  }
}

int HandoverClient::ReceiveFuseFd(const std::string& comm_path,
                                  struct fuse_buf* init_msg, int* comm_fd) {
  for (uint32_t retry = 0;; ++retry) {
    if (CancelRequested()) return -1;
    int fd = GetFuseFd(comm_path.c_str(), init_msg->mem, init_msg->mem_size,
                       &init_msg->size, comm_fd, cancel_requested_);
    if (fd > STDERR_FILENO) return fd;
    if (fd >= 0) {
      const int relocated = fcntl(fd, F_DUPFD_CLOEXEC, STDERR_FILENO + 1);
      const int error = errno;
      close(fd);
      if (relocated >= 0) return relocated;
      close(std::exchange(*comm_fd, -1));
      errno = error;
      return -1;
    }
    if (errno == ECANCELED || CancelRequested()) return -1;
    if (errno == ENAMETOOLONG || errno == EPROTO) return -1;
    if (retry >= FLAGS_fuse_fd_get_max_retries || !SleepRetryInterval()) {
      return -1;
    }
  }
}

bool HandoverClient::Handshake(int comm_fd, int old_pid) {
  if (!SendHandoverMessage(comm_fd, HandoverMessage::kPrepare)) {
    LOG(ERROR) << "hot-upgrade: send kPrepare to old failed, old_pid: "
               << old_pid << ", error: " << std::strerror(errno);
    return false;
  }

  // Once prepared, the old process may already be tearing down the VFS.
  HandoverMessage msg;
  if (!RecvHandoverMessage(comm_fd, &msg)) {
    LOG(ERROR) << "hot-upgrade: wait old handover message failed, old_pid: "
               << old_pid << ", error: " << std::strerror(errno);
    return false;
  }

  if (msg == HandoverMessage::kNack) {
    LOG(ERROR) << "hot-upgrade: old process rejected handover and resumed, "
                  "old_pid: "
               << old_pid;
    return false;
  }

  if (msg != HandoverMessage::kReadyToExit) {
    LOG(ERROR) << "hot-upgrade: unexpected old handover message: "
               << static_cast<uint32_t>(msg) << ", old_pid: " << old_pid;
    return false;
  }

  LOG(INFO) << "hot-upgrade: old process is ready to exit, old_pid: "
            << old_pid;
  return true;
}

int HandoverClient::TakeOver(const std::string& mountpoint,
                             struct fuse_buf* init_msg) {
  const std::string stats_file =
      absl::StrFormat("%s/%s", mountpoint, dingofs::kStatsName);

  std::string comm_path;
  const int pid = FindOldEndpoint(stats_file, &comm_path);
  if (pid <= 0) {
    const int error = errno;
    if (error == ECANCELED) return -1;
    if (error == ENOTCONN) {
      PLOG(ERROR) << "hot-upgrade: mount endpoint disconnected, filepath="
                  << stats_file;
    } else {
      LOG(ERROR) << "hot-upgrade: find old process pid failed, filepath="
                 << stats_file;
    }
    errno = error;
    return -1;
  }
  if (CancelRequested()) return -1;

  LOG(INFO) << "hot-upgrade: found old process, old_pid: " << pid;

  if (comm_path.empty()) {
    LOG(ERROR) << "hot-upgrade: missing fd_comm_path in " << stats_file;
    return -1;
  }
  LOG(INFO) << "hot-upgrade: old process handover socket, comm_path="
            << comm_path;

  int comm_fd = -1;
  butil::ScopedFD fuse_fd(ReceiveFuseFd(comm_path, init_msg, &comm_fd));
  butil::ScopedFD comm(comm_fd);
  if (!fuse_fd.is_valid()) {
    if (errno == ECANCELED) return -1;
    PLOG(ERROR) << "hot-upgrade: recv mount fd failed, old_pid: " << pid
                << ", comm_path=" << comm_path;
    return -1;
  }

  if (CancelRequested()) {
    LOG(INFO) << "hot-upgrade: cancelled before kPrepare, old_pid: " << pid;
    errno = ECANCELED;
    return -1;
  }
  if (!Handshake(comm.get(), pid)) return -1;
  UpgradeStateStore::GetInstance().SetOldFusePid(pid);
  return fuse_fd.release();
}

}  // namespace fuse
}  // namespace client
}  // namespace dingofs
