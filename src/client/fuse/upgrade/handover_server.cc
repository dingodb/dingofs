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

#include "client/fuse/upgrade/handover_server.h"

#include <fcntl.h>
#include <poll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <utility>

#include "client/fuse/fuse_common.h"
#include "client/fuse/upgrade/handover_channel.h"
#include "fuse_lowlevel.h"
#include "glog/logging.h"

namespace dingofs {
namespace client {
namespace fuse {
namespace {

bool IsStaleSocket(const sockaddr_un& addr) {
  // A non-socket can also refuse connect(). Never reclaim such a path or
  // one whose inode changed while we probed it.
  struct stat before {};
  if (lstat(addr.sun_path, &before) != 0 || !S_ISSOCK(before.st_mode)) {
    return false;
  }
  butil::ScopedFD probe(
      socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
  if (!probe.is_valid()) return false;
  const auto* address = reinterpret_cast<const sockaddr*>(&addr);
  if (connect(probe.get(), address, sizeof(addr)) == 0 ||
      errno != ECONNREFUSED) {
    return false;
  }
  struct stat after {};
  return lstat(addr.sun_path, &after) == 0 && before.st_dev == after.st_dev &&
         before.st_ino == after.st_ino;
}

}  // namespace

HandoverServer::HandoverServer(std::string socket_path,
                               std::function<int()> get_dev_fd,
                               const struct fuse_buf* init_msg)
    : socket_path_(std::move(socket_path)),
      get_dev_fd_(std::move(get_dev_fd)),
      init_msg_(init_msg) {}

HandoverServer::~HandoverServer() {
  Stop();
  FinishStop();
}

void HandoverServer::SetOnHandoverReady(
    std::function<void()> on_handover_ready) {
  on_handover_ready_ = std::move(on_handover_ready);
}

void HandoverServer::Start() {
  if (running_.load()) return;

  sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  if (socket_path_.size() >= sizeof(addr.sun_path)) {
    LOG(ERROR) << "handover socket path too long: " << socket_path_;
    return;
  }
  strcpy(addr.sun_path, socket_path_.c_str());
  butil::ScopedFD listener(
      socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0));
  butil::ScopedFD event(eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC));
  if (!listener.is_valid() || !event.is_valid()) {
    PLOG(ERROR) << "create handover endpoint failed: " << socket_path_;
    return;
  }

  const auto* address = reinterpret_cast<const sockaddr*>(&addr);
  if (bind(listener.get(), address, sizeof(addr)) < 0) {
    const int bind_errno = errno;
    if (bind_errno != EADDRINUSE || !IsStaleSocket(addr)) {
      LOG(ERROR) << "cannot bind handover socket: " << socket_path_
                 << ", error: " << std::strerror(bind_errno);
      return;
    }
    if (unlink(socket_path_.c_str()) < 0 ||
        bind(listener.get(), address, sizeof(addr)) < 0) {
      PLOG(ERROR) << "recover stale handover socket failed: " << socket_path_;
      return;
    }
  }
  bound_socket_ = true;
  if (listen(listener.get(), 1) < 0) {
    PLOG(ERROR) << "listen on handover socket failed: " << socket_path_;
    Stop();
    return;
  }

  server_fd_.swap(listener);
  stop_event_fd_.swap(event);
  {
    std::lock_guard<std::mutex> lock(mutex_);
    client_fd_.reset();
    client_pid_ = -1;
    phase_ = PeerPhase::kIdle;
    stop_.store(false);
    admission_closed_ = false;
  }
  running_.store(true);
  thread_ = std::thread(&HandoverServer::AcceptLoop, this);
}

void HandoverServer::Stop() {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    admission_closed_ = true;
    stop_.store(true);
    // Wake all duplicates, but leave a prepared peer for the controller's
    // final NACK or READY, even if the session loop has already exited.
    if (phase_ == PeerPhase::kSending || phase_ == PeerPhase::kOffered) {
      ClosePendingPeerLocked();
    }
  }

  if (running_.load()) {
    uint64_t one = 1;
    if (write(stop_event_fd_.get(), &one, sizeof(one)) != sizeof(one)) {
      shutdown(server_fd_.get(), SHUT_RDWR);
    }
    if (thread_.joinable()) thread_.join();
    server_fd_.reset();
    stop_event_fd_.reset();
    running_.store(false);
  }
  if (bound_socket_) {
    unlink(socket_path_.c_str());
    bound_socket_ = false;
  }
}

void HandoverServer::FinishStop() {
  std::lock_guard<std::mutex> lock(mutex_);
  client_fd_.reset();
  client_pid_ = -1;
  if (phase_ != PeerPhase::kCommitted) phase_ = PeerPhase::kIdle;
}

pid_t HandoverServer::PeerPid() {
  std::lock_guard<std::mutex> lock(mutex_);
  return client_pid_;
}

HandoverServer::PeerLiveness HandoverServer::ProbePeerLocked() const {
  if (!client_fd_.is_valid()) return PeerLiveness::kDead;
  pollfd pfd{client_fd_.get(), POLLIN | POLLRDHUP, 0};
  int rc;
  do {
    rc = poll(&pfd, 1, 0);
  } while (rc < 0 && errno == EINTR);
  if (rc < 0) {
    return errno == EBADF ? PeerLiveness::kDead : PeerLiveness::kUnknown;
  }
  if (pfd.revents & (POLLRDHUP | POLLHUP | POLLERR | POLLNVAL)) {
    return PeerLiveness::kDead;
  }
  if (pfd.revents & POLLIN) {
    char peek;
    ssize_t n;
    do {
      n = recv(pfd.fd, &peek, 1, MSG_PEEK | MSG_DONTWAIT);
    } while (n < 0 && errno == EINTR);
    if (n == 0 || (n < 0 && errno != EAGAIN && errno != EWOULDBLOCK)) {
      return PeerLiveness::kDead;
    }
  }
  return PeerLiveness::kAlive;
}

void HandoverServer::ClosePendingPeerLocked() {
  if (client_fd_.is_valid()) shutdown(client_fd_.get(), SHUT_RDWR);
  client_fd_.reset();
  client_pid_ = -1;
  phase_ = PeerPhase::kIdle;
}

bool HandoverServer::WaitHandoverPrepare() {
  butil::ScopedFD fd;
  uint64_t gen;
  pid_t new_pid;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (admission_closed_ || stop_.load() || phase_ != PeerPhase::kOffered ||
        !client_fd_.is_valid()) {
      return false;
    }
    fd.reset(fcntl(client_fd_.get(), F_DUPFD_CLOEXEC, 3));
    gen = client_gen_;
    new_pid = client_pid_;
  }

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  pollfd pfd{fd.get(), POLLIN, 0};
  uint32_t raw = 0;
  size_t received = 0;
  while (fd.is_valid() && received < sizeof(raw) && !stop_.load()) {
    const auto now = std::chrono::steady_clock::now();
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now).count();
    if (remaining <= 0) break;
    int rc = poll(&pfd, 1, std::min<int64_t>(remaining, 200));
    if (rc == 0 || (rc < 0 && errno == EINTR)) continue;
    if (rc < 0) break;

    ssize_t n = recv(fd.get(), reinterpret_cast<char*>(&raw) + received,
                     sizeof(raw) - received, MSG_DONTWAIT);
    if (n < 0 && (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK)) {
      continue;
    }
    if (n <= 0) break;
    received += n;
  }

  const bool valid =
      received == sizeof(raw) &&
      static_cast<HandoverMessage>(raw) == HandoverMessage::kPrepare;
  if (!valid) {
    LOG(ERROR) << "hot-upgrade: missing or invalid handover prepare, new_pid: "
               << new_pid;
  }

  std::lock_guard<std::mutex> lock(mutex_);
  if (valid && !admission_closed_ && !stop_.load() &&
      phase_ == PeerPhase::kOffered && client_gen_ == gen &&
      client_fd_.is_valid()) {
    phase_ = PeerPhase::kPrepared;
    return true;
  }
  if (phase_ == PeerPhase::kOffered && gen == client_gen_) {
    ClosePendingPeerLocked();
  }
  return false;
}

bool HandoverServer::TryBeginCheckpoint() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (admission_closed_ || stop_.load() || phase_ != PeerPhase::kPrepared ||
      ProbePeerLocked() != PeerLiveness::kAlive) {
    return false;
  }
  phase_ = PeerPhase::kCheckpoint;
  return true;
}

bool HandoverServer::NotifyReadyToExit() {
  butil::ScopedFD fd;
  pid_t new_pid;
  {
    std::unique_lock<std::mutex> lock(mutex_);
    if (phase_ != PeerPhase::kCheckpoint) {
      lock.unlock();
      LOG(ERROR) << "hot-upgrade: READY_TO_EXIT requires an active checkpoint";
      return false;
    }
    phase_ = PeerPhase::kCommitted;
    admission_closed_ = true;
    fd.swap(client_fd_);
    new_pid = std::exchange(client_pid_, -1);
  }
  if (!fd.is_valid()) {
    LOG(ERROR) << "hot-upgrade: no handover client fd when notifying ready";
    return false;
  }
  if (!SendHandoverMessage(fd.get(), HandoverMessage::kReadyToExit)) {
    PLOG(ERROR) << "hot-upgrade: send READY_TO_EXIT failed, new_pid: "
                << new_pid;
    return false;
  }
  return true;
}

void HandoverServer::NotifyHandoverAbort() {
  butil::ScopedFD fd;
  pid_t new_pid;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (phase_ == PeerPhase::kCommitted) return;
    fd.swap(client_fd_);
    new_pid = std::exchange(client_pid_, -1);
    phase_ = PeerPhase::kIdle;
  }
  if (fd.is_valid() && !SendHandoverMessage(fd.get(), HandoverMessage::kNack)) {
    PLOG(ERROR) << "hot-upgrade: send kNack failed, new_pid: " << new_pid;
  }
}

void HandoverServer::AcceptLoop() {
  pollfd fds[] = {{server_fd_.get(), POLLIN, 0},
                  {stop_event_fd_.get(), POLLIN, 0}};
  while (!stop_.load()) {
    if (poll(fds, 2, -1) < 0) {
      if (errno == EINTR) continue;
      PLOG(ERROR) << "handover server poll failed";
      break;
    }
    if (stop_.load()) break;
    if (!(fds[0].revents & POLLIN)) continue;

    butil::ScopedFD client(
        accept4(server_fd_.get(), nullptr, nullptr, SOCK_CLOEXEC));
    if (!client.is_valid()) {
      if (errno == EINTR || errno == EAGAIN || errno == EWOULDBLOCK) continue;
      PLOG(ERROR) << "handover accept failed";
      continue;
    }

    ucred cred{};
    socklen_t len = sizeof(cred);
    const pid_t new_pid =
        getsockopt(client.get(), SOL_SOCKET, SO_PEERCRED, &cred, &len) == 0
            ? cred.pid
            : -1;
    butil::ScopedFD send_fd;
    uint64_t gen;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (admission_closed_ || init_msg_->size == 0) continue;
      const bool stale_offer = phase_ == PeerPhase::kOffered &&
                               ProbePeerLocked() == PeerLiveness::kDead;
      if (phase_ != PeerPhase::kIdle && !stale_offer) continue;
      client_fd_.reset(client.release());
      client_pid_ = new_pid;
      phase_ = PeerPhase::kSending;
      gen = ++client_gen_;
      send_fd.reset(fcntl(client_fd_.get(), F_DUPFD_CLOEXEC, 3));
    }

    const int fuse_fd = get_dev_fd_();
    const bool sent =
        send_fd.is_valid() &&
        SendFd(send_fd.get(), fuse_fd, init_msg_->mem, init_msg_->size) ==
            static_cast<ssize_t>(init_msg_->size);
    send_fd.reset();
    if (!sent) {
      LOG(ERROR) << "hot-upgrade: failed to send fd and INIT, new_pid: "
                 << new_pid;
    }
    // A stale controller wakeup must not consume kPrepare until the entire
    // INIT payload has been sent to this generation.
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (phase_ != PeerPhase::kSending || client_gen_ != gen) continue;
      if (!sent || admission_closed_ || stop_.load() ||
          !client_fd_.is_valid()) {
        ClosePendingPeerLocked();
        continue;
      }
      phase_ = PeerPhase::kOffered;
    }
    if (on_handover_ready_) on_handover_ready_();
  }
}

}  // namespace fuse
}  // namespace client
}  // namespace dingofs
