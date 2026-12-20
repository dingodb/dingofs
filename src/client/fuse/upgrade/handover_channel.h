/*
 * Copyright (c) 2024 dingodb.com, Inc. All Rights Reserved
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

#ifndef DINGOFS_SRC_CLIENT_FUSE_UPGRADE_HANDOVER_CHANNEL_H_
#define DINGOFS_SRC_CLIENT_FUSE_UPGRADE_HANDOVER_CHANNEL_H_

#include <sys/socket.h>
#include <sys/un.h>

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <functional>

#include "butil/files/scoped_file.h"

namespace dingofs {
namespace client {
namespace fuse {

// Build a 4-byte ASCII magic, e.g. MakeMagic('D','R','D','Y') == 'DRDY'.
constexpr uint32_t MakeMagic(char a, char b, char c, char d) {
  return (static_cast<uint32_t>(static_cast<unsigned char>(a)) << 24) |
         (static_cast<uint32_t>(static_cast<unsigned char>(b)) << 16) |
         (static_cast<uint32_t>(static_cast<unsigned char>(c)) << 8) |
         static_cast<uint32_t>(static_cast<unsigned char>(d));
}

// Handover handshake messages exchanged over the UDS after the /dev/fuse fd is
// passed. ASCII magic (not 1/2/3) so a version-mismatched or stray peer is
// rejected as "unexpected" instead of silently matching a small integer.
// Cross-version wire contract: never renumber existing values.
enum class HandoverMessage : uint32_t {
  kPrepare = MakeMagic('D', 'P', 'R', 'P'),  // new -> old: start the handover
  kReadyToExit = MakeMagic('D', 'R', 'D', 'Y'),
  kAck = MakeMagic('D', 'A', 'C', 'K'),
  kNack = MakeMagic('D', 'N', 'A', 'K'),
};

inline bool SendAll(int fd, const void* data, size_t size) {
  const char* p = static_cast<const char*>(data);
  while (size > 0) {
    ssize_t n = send(fd, p, size, MSG_NOSIGNAL);
    if (n < 0) {
      if (errno == EINTR) continue;
      return false;
    }
    if (n == 0) {
      errno = EPIPE;
      return false;
    }
    p += n;
    size -= n;
  }
  return true;
}

inline bool RecvAll(int fd, void* data, size_t size) {
  char* p = static_cast<char*>(data);
  while (size > 0) {
    ssize_t n = recv(fd, p, size, 0);
    if (n < 0) {
      if (errno == EINTR) continue;
      return false;
    }
    if (n == 0) {
      errno = ECONNRESET;
      return false;
    }
    p += n;
    size -= n;
  }
  return true;
}

inline bool SendHandoverMessage(int fd, HandoverMessage msg) {
  uint32_t raw = static_cast<uint32_t>(msg);
  return SendAll(fd, &raw, sizeof(raw));
}

inline bool RecvHandoverMessage(int fd, HandoverMessage* msg) {
  uint32_t raw = 0;
  if (!RecvAll(fd, &raw, sizeof(raw))) return false;
  *msg = static_cast<HandoverMessage>(raw);
  return true;
}

// Returns the number of payload bytes sent. A short write cannot be retried
// with the same control message, since it would transfer the fd twice.
inline int SendFd(int socket, int fd, void* data, size_t data_size) {
  alignas(cmsghdr) char control[CMSG_SPACE(sizeof(int))]{};
  iovec iov{data, data_size};
  msghdr msg{};
  msg.msg_iov = &iov;
  msg.msg_iovlen = 1;
  msg.msg_control = control;
  msg.msg_controllen = sizeof(control);
  auto* cmsg = CMSG_FIRSTHDR(&msg);
  cmsg->cmsg_level = SOL_SOCKET;
  cmsg->cmsg_type = SCM_RIGHTS;
  cmsg->cmsg_len = CMSG_LEN(sizeof(int));
  memcpy(CMSG_DATA(cmsg), &fd, sizeof(fd));

  ssize_t n;
  do {
    n = sendmsg(socket, &msg, MSG_NOSIGNAL);
  } while (n < 0 && errno == EINTR);
  return n;
}

inline bool RetryHandoverOnEintr(const std::function<bool()>& cancel) {
  if (errno != EINTR) return false;
  if (!cancel || !cancel()) return true;
  errno = ECANCELED;
  return false;
}

inline int GetFd(int socket, void* data_buf, size_t data_bufsize,
                 size_t* real_size,
                 const std::function<bool()>& cancel_requested = {}) {
  alignas(cmsghdr) char control[CMSG_SPACE(sizeof(int))]{};
  iovec iov{data_buf, data_bufsize};
  msghdr msg{};
  msg.msg_iov = &iov;
  msg.msg_iovlen = 1;
  msg.msg_control = control;
  ssize_t n;
  do {
    msg.msg_controllen = sizeof(control);
    n = recvmsg(socket, &msg, MSG_CMSG_CLOEXEC);
  } while (n < 0 && RetryHandoverOnEintr(cancel_requested));
  if (n < 0) return -1;

  // Even truncated ancillary data can install descriptors. Padding in
  // CMSG_SPACE(sizeof(int)) can hold a second fd on 64-bit systems.
  butil::ScopedFD received;
  bool valid = !(msg.msg_flags & MSG_CTRUNC);
  for (auto* c = CMSG_FIRSTHDR(&msg); c; c = CMSG_NXTHDR(&msg, c)) {
    if (c->cmsg_level != SOL_SOCKET || c->cmsg_type != SCM_RIGHTS ||
        c->cmsg_len < CMSG_LEN(0)) {
      valid = false;
      continue;
    }
    const size_t bytes = c->cmsg_len - CMSG_LEN(0);
    if (bytes != sizeof(int)) valid = false;
    for (size_t i = 0; i < bytes / sizeof(int); ++i) {
      int fd;
      memcpy(&fd, CMSG_DATA(c) + i * sizeof(fd), sizeof(fd));
      if (received.is_valid()) valid = false;
      received.reset(fd);
    }
  }
  if (n == 0 || !valid || !received.is_valid()) {
    errno = n == 0 ? ECONNRESET : EPROTO;
    return -1;
  }
  *real_size = n;
  return received.release();
}

inline int GetFuseFd(const char* fd_comm_path, void* data_buf,
                     size_t data_bufsize, size_t* real_size,
                     int* comm_fd = nullptr,
                     const std::function<bool()>& cancel_requested = {}) {
  sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  if (strlen(fd_comm_path) >= sizeof(addr.sun_path)) {
    errno = ENAMETOOLONG;
    return -1;
  }
  strcpy(addr.sun_path, fd_comm_path);
  butil::ScopedFD client(socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0));
  if (!client.is_valid()) return -1;
  const auto* address = reinterpret_cast<const sockaddr*>(&addr);
  while (connect(client.get(), address, sizeof(addr)) < 0) {
    if (!RetryHandoverOnEintr(cancel_requested)) return -1;
  }

  int fd =
      GetFd(client.get(), data_buf, data_bufsize, real_size, cancel_requested);
  if (fd >= 0 && comm_fd) *comm_fd = client.release();
  return fd;
}

}  // namespace fuse
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_SRC_CLIENT_FUSE_UPGRADE_HANDOVER_CHANNEL_H_
