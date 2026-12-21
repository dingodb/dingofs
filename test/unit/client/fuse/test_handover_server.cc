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

#include <gtest/gtest.h>
#include <poll.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <future>
#include <memory>
#include <string>
#include <thread>

#include "butil/files/scoped_file.h"
#include "butil/synchronization/waitable_event.h"
#include "butil/time/time.h"
#include "client/fuse/upgrade/handover_channel.h"
#include "client/fuse/upgrade/handover_server.h"
#include "glog/logging.h"
#include "utils/scoped_cleanup.h"

#define FUSE_USE_VERSION 317
#include "fuse_lowlevel.h"  // struct fuse_buf

namespace dingofs {
namespace client {
namespace fuse {

class HandoverServerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    socket_path_ =
        "/tmp/handover-server-test." + std::to_string(getpid()) + ".sock";
    unlink(socket_path_.c_str());

    // A stand-in for the /dev/fuse fd to hand off: the read end of a pipe. The
    // server only passes the int across SCM_RIGHTS; it never calls libfuse on
    // it, so any real fd works and lets the test prove the handoff.
    ASSERT_EQ(pipe(pipefd_), 0);

    init_data_ = "FAKE-INIT-MESSAGE";
    init_buf_.mem = init_data_.data();
    init_buf_.mem_size = init_data_.size();
    init_buf_.size = init_data_.size();
  }

  void TearDown() override {
    close(pipefd_[0]);
    close(pipefd_[1]);
    unlink(socket_path_.c_str());
  }

  std::unique_ptr<HandoverServer> MakeServer() {
    auto server = std::make_unique<HandoverServer>(
        socket_path_, [this]() { return pipefd_[0]; }, &init_buf_);
    server->SetOnHandoverReady([this] { offered_.Signal(); });
    return server;
  }

  // recvmsg can return before the accept loop publishes the offer.
  bool WaitForOffer() {
    return offered_.TimedWait(butil::TimeDelta::FromSeconds(5));
  }

  int Connect(butil::ScopedFD* comm) {
    char buf[128];
    size_t size;
    int comm_fd = -1;
    int fd = GetFuseFd(socket_path_.c_str(), buf, sizeof(buf), &size, &comm_fd);
    comm->reset(comm_fd);
    return fd;
  }

  void Prepare(HandoverServer* server, butil::ScopedFD* comm) {
    butil::ScopedFD fd(Connect(comm));
    ASSERT_GT(fd.get(), 2);
    ASSERT_TRUE(SendHandoverMessage(comm->get(), HandoverMessage::kPrepare));
    ASSERT_TRUE(WaitForOffer());
    ASSERT_TRUE(server->WaitHandoverPrepare());
  }

  butil::WaitableEvent offered_{false, false};
  std::string socket_path_;
  int pipefd_[2];
  std::string init_data_;
  struct fuse_buf init_buf_ {};
};

// A connector receives the /dev/fuse fd and the INIT payload, and the fd refers
// to the same open file the server handed off.
TEST_F(HandoverServerTest, TakeoverDeliversFdAndInit) {
  auto server = MakeServer();
  server->Start();

  char buf[128] = {0};
  size_t real_size = 0;
  int comm_fd = -1;
  int fuse_fd =
      GetFuseFd(socket_path_.c_str(), buf, sizeof(buf), &real_size, &comm_fd);

  ASSERT_GT(fuse_fd, 2);
  EXPECT_EQ(std::string(buf, real_size), init_data_);

  ASSERT_EQ(write(pipefd_[1], "Z", 1), 1);
  char z = 0;
  ASSERT_EQ(read(fuse_fd, &z, 1), 1);
  EXPECT_EQ(z, 'Z');

  close(fuse_fd);
  if (comm_fd >= 0) close(comm_fd);
  server->Stop();
}

TEST_F(HandoverServerTest, OnHandoverReadyFiresAfterSendFd) {
  std::promise<void> received;
  std::promise<void> ready;
  auto server = MakeServer();
  server->SetOnHandoverReady([&]() {
    // A callback issued before SendFd would prevent Connect from returning.
    EXPECT_EQ(received.get_future().wait_for(std::chrono::seconds(2)),
              std::future_status::ready);
    ready.set_value();
  });
  server->Start();

  butil::ScopedFD comm;
  butil::ScopedFD fd(Connect(&comm));
  ASSERT_GT(fd.get(), 2);
  received.set_value();
  EXPECT_EQ(ready.get_future().wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
}

TEST_F(HandoverServerTest,
       WaitPrepareRejectedWhileSendingAndFailedSendClosesPeer) {
  std::promise<void> sending;
  std::promise<void> release;
  HandoverServer server(
      socket_path_,
      [&] {
        sending.set_value();
        EXPECT_EQ(release.get_future().wait_for(std::chrono::seconds(5)),
                  std::future_status::ready);
        return -1;
      },
      &init_buf_);
  server.Start();

  sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  ASSERT_LT(socket_path_.size(), sizeof(addr.sun_path));
  strcpy(addr.sun_path, socket_path_.c_str());
  butil::ScopedFD peer(socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0));
  ASSERT_TRUE(peer.is_valid());
  ASSERT_EQ(
      connect(peer.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  ASSERT_EQ(sending.get_future().wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  auto prepare = std::async(std::launch::async,
                            [&] { return server.WaitHandoverPrepare(); });
  EXPECT_EQ(prepare.wait_for(std::chrono::seconds(1)),
            std::future_status::ready);
  release.set_value();
  EXPECT_FALSE(prepare.get());

  pollfd pfd{peer.get(), POLLIN, 0};
  ASSERT_EQ(poll(&pfd, 1, 1000), 1);
  char byte;
  EXPECT_EQ(recv(peer.get(), &byte, 1, MSG_DONTWAIT), 0);
  EXPECT_EQ(server.PeerPid(), -1);
}

TEST_F(HandoverServerTest, CloseClientFdDoesNotCloseNewerConnection) {
  auto server = MakeServer();
  server->Start();

  butil::ScopedFD comm1;
  butil::ScopedFD fd1(Connect(&comm1));
  ASSERT_GT(fd1.get(), 2);
  ASSERT_TRUE(WaitForOffer());
  comm1.reset();

  // Pause the old waiter at its error log, just before it closes its fd.
  // WaitTillSent runs outside glog's message lock, so AcceptLoop can proceed.
  struct FailedPrepareSink : google::LogSink {
    void WaitTillSent() override {
      if (std::this_thread::get_id() != waiter) return;
      if (triggered.exchange(true)) return;
      failed.set_value();
      EXPECT_EQ(replaced.get_future().wait_for(std::chrono::seconds(3)),
                std::future_status::ready);
    }

    std::thread::id waiter;
    std::atomic<bool> triggered{false};
    std::promise<void> failed;
    std::promise<void> replaced;
  } sink;

  auto old_prepare = std::async(std::launch::async, [&]() {
    sink.waiter = std::this_thread::get_id();
    google::AddLogSink(&sink);
    bool prepared = server->WaitHandoverPrepare();
    google::RemoveLogSink(&sink);
    return prepared;
  });
  ASSERT_EQ(sink.failed.get_future().wait_for(std::chrono::seconds(3)),
            std::future_status::ready);

  butil::ScopedFD comm2;
  butil::ScopedFD fd2(Connect(&comm2));
  sink.replaced.set_value();
  ASSERT_GT(fd2.get(), 2);
  ASSERT_FALSE(old_prepare.get());

  ASSERT_TRUE(SendHandoverMessage(comm2.get(), HandoverMessage::kPrepare));
  ASSERT_TRUE(WaitForOffer());
  ASSERT_TRUE(server->WaitHandoverPrepare());
  ASSERT_TRUE(server->TryBeginCheckpoint());
  ASSERT_TRUE(server->NotifyReadyToExit());
  HandoverMessage reply;
  ASSERT_TRUE(RecvHandoverMessage(comm2.get(), &reply));
  EXPECT_EQ(reply, HandoverMessage::kReadyToExit);
}

TEST_F(HandoverServerTest, StopInterruptsPartialPrepare) {
  auto server = MakeServer();
  server->Start();
  butil::ScopedFD comm;
  butil::ScopedFD fd(Connect(&comm));
  ASSERT_GT(fd.get(), 2);
  ASSERT_TRUE(WaitForOffer());
  ASSERT_TRUE(SendAll(comm.get(), "D", 1));

  auto prepare = std::async(std::launch::async,
                            [&]() { return server->WaitHandoverPrepare(); });
  EXPECT_EQ(prepare.wait_for(std::chrono::milliseconds(50)),
            std::future_status::timeout);
  server->Stop();
  EXPECT_EQ(prepare.wait_for(std::chrono::seconds(1)),
            std::future_status::ready);
  comm.reset();
  EXPECT_FALSE(prepare.get());
}

// A second connector while the first handover is still live (fail-closed):
// The live offer prevents a second connector from receiving the device fd.
TEST_F(HandoverServerTest, ConcurrentConnectionRejected) {
  auto server = MakeServer();
  server->Start();

  // First connector stays open -> in flight (do not close comm1 yet).
  char buf1[128] = {0};
  size_t real1 = 0;
  int comm1 = -1;
  int fd1 = GetFuseFd(socket_path_.c_str(), buf1, sizeof(buf1), &real1, &comm1);
  ASSERT_GT(fd1, 2);

  // Second connector: server rejects (closes without SendFd) -> GetFd EOF ->
  // -1.
  char buf2[128] = {0};
  size_t real2 = 0;
  int comm2 = -1;
  int fd2 = GetFuseFd(socket_path_.c_str(), buf2, sizeof(buf2), &real2, &comm2);
  EXPECT_EQ(fd2, -1) << "concurrent upgrade must be rejected";

  close(fd1);
  if (comm1 >= 0) close(comm1);
  if (comm2 >= 0) close(comm2);
  server->Stop();
}

// H1: once the handover is committed (NotifyReadyToExit succeeded),
// the server rejects ALL further connectors -- even after the committed peer's
// fd is cleared -- so the /dev/fuse fd is never handed out twice.
TEST_F(HandoverServerTest, CommittedRejectsLateConnection) {
  auto server = MakeServer();
  server->Start();

  std::promise<void> connected;
  std::thread peer([&] {
    butil::ScopedFD comm;
    butil::ScopedFD fd(Connect(&comm));
    ASSERT_GT(fd.get(), 2);
    connected.set_value();
    ASSERT_TRUE(SendHandoverMessage(comm.get(), HandoverMessage::kPrepare));
    HandoverMessage msg;
    ASSERT_TRUE(RecvHandoverMessage(comm.get(), &msg));
    EXPECT_EQ(msg, HandoverMessage::kReadyToExit);
  });
  auto join_peer = MakeScopedCleanup([&] {
    // Release a blocked reader even if a controller assertion fails.
    server->Stop();
    server->FinishStop();
    peer.join();
  });

  ASSERT_EQ(connected.get_future().wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  ASSERT_TRUE(WaitForOffer());
  ASSERT_TRUE(server->WaitHandoverPrepare());
  ASSERT_TRUE(server->TryBeginCheckpoint());
  ASSERT_TRUE(server->NotifyReadyToExit());

  // A committed server must reject every subsequent connection.
  char buf2[128] = {0};
  size_t real2 = 0;
  int comm2 = -1;
  int fd2 = GetFuseFd(socket_path_.c_str(), buf2, sizeof(buf2), &real2, &comm2);
  EXPECT_EQ(fd2, -1) << "post-commit connection must be rejected";

  if (comm2 >= 0) close(comm2);
  server->Stop();
}

TEST_F(HandoverServerTest, RestartAfterCommitAcceptsNewHandover) {
  auto server = MakeServer();
  for (int i = 0; i < 2; ++i) {
    server->Start();
    butil::ScopedFD comm;
    ASSERT_NO_FATAL_FAILURE(Prepare(server.get(), &comm));
    ASSERT_TRUE(server->TryBeginCheckpoint());
    ASSERT_TRUE(server->NotifyReadyToExit());
    HandoverMessage msg;
    ASSERT_TRUE(RecvHandoverMessage(comm.get(), &msg));
    EXPECT_EQ(msg, HandoverMessage::kReadyToExit);
    server->Stop();
  }
}

TEST_F(HandoverServerTest, StopClosesOfferedPeerWithoutDestructor) {
  auto server = MakeServer();
  server->Start();
  butil::ScopedFD comm;
  butil::ScopedFD fd(Connect(&comm));
  ASSERT_GT(fd.get(), 2);
  ASSERT_TRUE(WaitForOffer());
  server->Stop();
  char byte;
  EXPECT_EQ(recv(comm.get(), &byte, 1, MSG_DONTWAIT), 0);
}

TEST_F(HandoverServerTest,
       StopUnlinksOwnedSocketAndDestructorDoesNotUnlinkReplacement) {
  auto first = MakeServer();
  first->Start();
  ASSERT_EQ(access(socket_path_.c_str(), F_OK), 0);
  first->Stop();
  ASSERT_EQ(access(socket_path_.c_str(), F_OK), -1);
  EXPECT_EQ(errno, ENOENT);
  auto replacement = MakeServer();
  replacement->Start();
  first.reset();
  butil::ScopedFD comm;
  butil::ScopedFD fd(Connect(&comm));
  EXPECT_GT(fd.get(), 2);
}

TEST_F(HandoverServerTest, StartRecoversStaleUnlistenedSocket) {
  sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  ASSERT_LT(socket_path_.size(), sizeof(addr.sun_path));
  strcpy(addr.sun_path, socket_path_.c_str());
  butil::ScopedFD stale(socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0));
  ASSERT_TRUE(stale.is_valid());
  ASSERT_EQ(bind(stale.get(), reinterpret_cast<sockaddr*>(&addr), sizeof(addr)),
            0);
  stale.reset();
  ASSERT_EQ(access(socket_path_.c_str(), F_OK), 0);

  auto server = MakeServer();
  server->Start();
  butil::ScopedFD comm;
  butil::ScopedFD fd(Connect(&comm));
  ASSERT_GT(fd.get(), 2);
  EXPECT_EQ(server->PeerPid(), getpid());
}

TEST_F(HandoverServerTest, FailedBindLeavesExistingListenerIntact) {
  auto owner = MakeServer();
  owner->Start();
  {
    auto contender = MakeServer();
    contender->Start();
  }
  butil::ScopedFD comm;
  butil::ScopedFD fd(Connect(&comm));
  EXPECT_GT(fd.get(), 2);
  EXPECT_EQ(owner->PeerPid(), getpid());
}

TEST_F(HandoverServerTest, PreparedDeadPeerCannotBeReplacedBySecondConnector) {
  auto server = MakeServer();
  server->Start();
  butil::ScopedFD comm;
  ASSERT_NO_FATAL_FAILURE(Prepare(server.get(), &comm));
  comm.reset();
  butil::ScopedFD rejected(Connect(&comm));
  EXPECT_FALSE(rejected.is_valid());
  server->NotifyHandoverAbort();
  butil::ScopedFD next(Connect(&comm));
  EXPECT_GT(next.get(), 2);
}

TEST_F(HandoverServerTest, TryBeginCheckpointRejectsDeadPeerAndShutdown) {
  auto server = MakeServer();
  server->Start();
  butil::ScopedFD comm;
  ASSERT_NO_FATAL_FAILURE(Prepare(server.get(), &comm));
  comm.reset();
  EXPECT_FALSE(server->TryBeginCheckpoint());
  server->NotifyHandoverAbort();

  ASSERT_NO_FATAL_FAILURE(Prepare(server.get(), &comm));
  server->Stop();
  EXPECT_FALSE(server->TryBeginCheckpoint());
  server->NotifyHandoverAbort();
  HandoverMessage msg;
  ASSERT_TRUE(RecvHandoverMessage(comm.get(), &msg));
  EXPECT_EQ(msg, HandoverMessage::kNack);
}

TEST_F(HandoverServerTest, PreparedPeerCannotCommitWithoutCheckpoint) {
  auto server = MakeServer();
  server->Start();
  butil::ScopedFD comm;
  ASSERT_NO_FATAL_FAILURE(Prepare(server.get(), &comm));
  EXPECT_FALSE(server->NotifyReadyToExit());
  ASSERT_TRUE(server->TryBeginCheckpoint());
  ASSERT_TRUE(server->NotifyReadyToExit());
  HandoverMessage msg;
  ASSERT_TRUE(RecvHandoverMessage(comm.get(), &msg));
  EXPECT_EQ(msg, HandoverMessage::kReadyToExit);
}

TEST_F(HandoverServerTest, CheckpointPeerSurvivesStopAndDeliversReady) {
  auto server = MakeServer();
  server->Start();
  butil::ScopedFD comm;
  ASSERT_NO_FATAL_FAILURE(Prepare(server.get(), &comm));
  ASSERT_TRUE(server->TryBeginCheckpoint());
  server->Stop();
  ASSERT_TRUE(server->NotifyReadyToExit());
  HandoverMessage msg;
  ASSERT_TRUE(RecvHandoverMessage(comm.get(), &msg));
  EXPECT_EQ(msg, HandoverMessage::kReadyToExit);
}

TEST_F(HandoverServerTest, ReadySendFailureDoesNotLeavePeerOpen) {
  auto server = MakeServer();
  server->Start();
  butil::ScopedFD comm;
  ASSERT_NO_FATAL_FAILURE(Prepare(server.get(), &comm));
  ASSERT_TRUE(server->TryBeginCheckpoint());
  server->Stop();
  // Refuse READY but keep our write half usable to detect a leaked peer.
  ASSERT_EQ(shutdown(comm.get(), SHUT_RD), 0);
  EXPECT_FALSE(server->NotifyReadyToExit());
  EXPECT_EQ(server->PeerPid(), -1);
  EXPECT_EQ(send(comm.get(), "x", 1, MSG_NOSIGNAL), -1);
  EXPECT_EQ(errno, EPIPE);
}

}  // namespace fuse
}  // namespace client
}  // namespace dingofs
