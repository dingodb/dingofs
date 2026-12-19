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

#include <fcntl.h>
#include <gtest/gtest.h>
#include <pthread.h>
#include <signal.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <future>
#include <set>
#include <string>
#include <thread>

#include "butil/files/scoped_file.h"
#include "client/fuse/fuse_common.h"
#include "client/fuse/upgrade/handover_channel.h"
#include "utils/scoped_cleanup.h"

namespace dingofs {
namespace client {
namespace fuse {

TEST(HandoverChannelTest, IsFuseDevAbortedHandlesInvalidAndClosedFd) {
  EXPECT_TRUE(IsFuseDevAborted(-1));
  butil::ScopedFD fd(open("/dev/null", O_RDONLY | O_CLOEXEC));
  ASSERT_TRUE(fd.is_valid());
  EXPECT_FALSE(IsFuseDevAborted(fd.get()));
  const int closed = fd.get();
  fd.reset();
  EXPECT_TRUE(IsFuseDevAborted(closed));
}

TEST(HandoverChannelTest, MakeMagicIsBigEndianAscii) {
  EXPECT_EQ(MakeMagic('A', 'B', 'C', 'D'), 0x41424344u);
  // High bit set must not sign-extend.
  EXPECT_EQ(MakeMagic('\xFF', '\x00', '\x00', '\x00'), 0xFF000000u);
}

TEST(HandoverChannelTest, MessageMagicsAreDistinct) {
  std::set<uint32_t> magics = {
      static_cast<uint32_t>(HandoverMessage::kPrepare),
      static_cast<uint32_t>(HandoverMessage::kReadyToExit),
      static_cast<uint32_t>(HandoverMessage::kAck),
      static_cast<uint32_t>(HandoverMessage::kNack),
  };
  EXPECT_EQ(magics.size(), 4u) << "handover message magics must be unique";
}

TEST(HandoverChannelTest, MessageRoundTrip) {
  int sv[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sv), 0);

  ASSERT_TRUE(SendHandoverMessage(sv[0], HandoverMessage::kReadyToExit));
  HandoverMessage got;
  ASSERT_TRUE(RecvHandoverMessage(sv[1], &got));
  EXPECT_EQ(got, HandoverMessage::kReadyToExit);

  close(sv[0]);
  close(sv[1]);
}

TEST(HandoverChannelTest, RecvFromClosedPeerFails) {
  int sv[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sv), 0);
  close(sv[0]);  // peer hung up -> EOF on the other end

  HandoverMessage got;
  EXPECT_FALSE(RecvHandoverMessage(sv[1], &got));
  close(sv[1]);
}

// SendFd/GetFd pass a real fd (SCM_RIGHTS) plus an inline data payload; the
// received fd must refer to the SAME open file description as the sent one.
TEST(HandoverChannelTest, SendFdPassesFdAndData) {
  int sv[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, sv), 0);
  int pipefd[2];
  ASSERT_EQ(pipe(pipefd), 0);

  const std::string payload = "INIT-MESSAGE-BYTES";
  int sent = SendFd(sv[0], pipefd[0], const_cast<char*>(payload.data()),
                    payload.size());
  ASSERT_EQ(sent, static_cast<int>(payload.size()));

  char buf[64] = {0};
  size_t real_size = 0;
  int recv_fd = GetFd(sv[1], buf, sizeof(buf), &real_size);
  ASSERT_GT(recv_fd, 2);
  EXPECT_EQ(real_size, payload.size());
  EXPECT_EQ(std::string(buf, real_size), payload);

  // Prove recv_fd is a dup of pipefd[0]: write to the pipe, read via recv_fd.
  ASSERT_EQ(write(pipefd[1], "Z", 1), 1);
  char z = 0;
  ASSERT_EQ(read(recv_fd, &z, 1), 1);
  EXPECT_EQ(z, 'Z');

  close(recv_fd);
  close(pipefd[0]);
  close(pipefd[1]);
  close(sv[0]);
  close(sv[1]);
}

TEST(HandoverChannelTest, GetFdReturnsCanceledOnEintrWhenCancelRequested) {
  int pair[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, pair), 0);
  butil::ScopedFD sender(pair[0]), receiver(pair[1]);
  struct sigaction action {};
  struct sigaction previous {};
  sigemptyset(&action.sa_mask);
  action.sa_handler = [](int) {};
  ASSERT_EQ(sigaction(SIGUSR1, &action, &previous), 0);
  auto restore = MakeScopedCleanup(
      [&] { EXPECT_EQ(sigaction(SIGUSR1, &previous, nullptr), 0); });

  std::atomic<bool> cancel{false};
  std::promise<void> entering;
  auto ready = entering.get_future();
  std::promise<int> result;
  auto done = result.get_future();
  std::thread reader([&] {
    sigset_t signals;
    sigemptyset(&signals);
    sigaddset(&signals, SIGUSR1);
    EXPECT_EQ(pthread_sigmask(SIG_UNBLOCK, &signals, nullptr), 0);
    char data;
    size_t size;
    entering.set_value();
    int fd =
        GetFd(receiver.get(), &data, 1, &size, [&] { return cancel.load(); });
    result.set_value(fd == -1 ? errno : 0);
  });
  auto join = MakeScopedCleanup([&] {
    shutdown(sender.get(), SHUT_WR);
    reader.join();
  });
  using namespace std::chrono_literals;
  ASSERT_EQ(ready.wait_for(2s), std::future_status::ready);
  cancel = true;
  // A signal can arrive between the latch and recvmsg. Retry until the
  // reader reports interruption, with shutdown above as a failure escape.
  const auto deadline = std::chrono::steady_clock::now() + 2s;
  do {
    const int rc = pthread_kill(reader.native_handle(), SIGUSR1);
    ASSERT_TRUE(rc == 0 || rc == ESRCH);
    ASSERT_LT(std::chrono::steady_clock::now(), deadline);
  } while (done.wait_for(5ms) != std::future_status::ready);
  EXPECT_EQ(done.get(), ECANCELED);
}

TEST(HandoverChannelTest, GetFdRejectsTruncatedOrMultipleFdsWithoutLeak) {
  int pair[2];
  ASSERT_EQ(socketpair(AF_UNIX, SOCK_STREAM, 0, pair), 0);
  butil::ScopedFD sender(pair[0]);
  butil::ScopedFD receiver(pair[1]);
  char data = 0;
  size_t size = 0;
  for (size_t count : {2, 8}) {
    int pipefd[2];
    ASSERT_EQ(pipe2(pipefd, O_NONBLOCK), 0);
    butil::ScopedFD reader(pipefd[0]);
    butil::ScopedFD writer(pipefd[1]);
    alignas(cmsghdr) char control[CMSG_SPACE(8 * sizeof(int))]{};
    iovec iov{&data, 1};
    msghdr msg{};
    msg.msg_iov = &iov;
    msg.msg_iovlen = 1;
    msg.msg_control = control;
    msg.msg_controllen = CMSG_SPACE(count * sizeof(int));
    auto* c = CMSG_FIRSTHDR(&msg);
    c->cmsg_level = SOL_SOCKET;
    c->cmsg_type = SCM_RIGHTS;
    c->cmsg_len = CMSG_LEN(count * sizeof(int));
    for (size_t i = 0; i < count; ++i) {
      memcpy(CMSG_DATA(c) + i * sizeof(int), &pipefd[1], sizeof(int));
    }
    ASSERT_EQ(sendmsg(sender.get(), &msg, MSG_NOSIGNAL), 1);
    writer.reset();
    EXPECT_EQ(GetFd(receiver.get(), &data, 1, &size), -1);
    EXPECT_EQ(errno, EPROTO);
    // A leaked writer would leave the empty pipe at EAGAIN instead of EOF.
    EXPECT_EQ(read(reader.get(), &data, 1), 0);
  }
}

}  // namespace fuse
}  // namespace client
}  // namespace dingofs
