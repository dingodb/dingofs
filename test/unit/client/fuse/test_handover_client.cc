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
#include <gflags/gflags_declare.h>
#include <gtest/gtest.h>
#include <signal.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <future>
#include <string>
#include <utility>

#include "butil/files/scoped_file.h"
#include "butil/files/scoped_temp_dir.h"
#include "client/fuse/fuse_common.h"
#include "client/fuse/upgrade/handover_client.h"
#include "client/fuse/upgrade/handover_controller.h"
#include "client/fuse/upgrade/handover_server.h"
#include "client/fuse/upgrade/state_store.h"
#include "common/const.h"
#include "fuse_lowlevel.h"
#include "utils/scoped_cleanup.h"

namespace dingofs {
namespace client {
namespace fuse {

DECLARE_uint32(fuse_fd_get_max_retries);
DECLARE_uint32(fuse_fd_get_retry_interval_ms);

namespace {

std::atomic<unsigned> sighup_count{0};
static_assert(decltype(sighup_count)::is_always_lock_free);

class FakeHandoverSession : public HandoverSession {
 public:
  void PauseReceive() override {}
  void ResumeReceive() override { resumed = true; }
  int WaitDrained(uint32_t) override { return drain_result; }
  void Exit() override { exited = true; }

  int drain_result = 0;
  bool exited = false;
  bool resumed = false;
};

class HandoverClientTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ASSERT_TRUE(mount_.CreateUniqueTempDir());
    init_.mem = init_data_.data();
    init_.size = init_.mem_size = init_data_.size();
    socket_path_ = mount_.path().Append("handover.sock").value();
    received_.mem = buffer_;
    received_.mem_size = sizeof(buffer_);
  }

  void TearDown() override {
    auto& state = UpgradeStateStore::GetInstance();
    state.SetOldFusePid(previous_pid_);
    state.UpdateFuseState(previous_state_);
  }

  void WriteStats(const std::string& socket_path = {}) {
    std::ofstream stats(mount_.path().Append(kStatsName).value());
    stats << "pid : " << getpid() << '\n';
    if (!socket_path.empty()) {
      stats << "fd_comm_path : \"" << socket_path << "\"\n";
    }
    stats.close();
    ASSERT_TRUE(stats.good());
  }

  void RunHandover() {
    ASSERT_NO_FATAL_FAILURE(WriteStats(socket_path_));
    butil::ScopedFD dev_fd(open("/dev/null", O_RDONLY));
    ASSERT_GE(dev_fd.get(), 0);

    struct sigaction action {};
    struct sigaction previous_action;
    action.sa_handler = [](int) { sighup_count.fetch_add(1); };
    sigemptyset(&action.sa_mask);
    sighup_count.store(0);
    ASSERT_EQ(sigaction(SIGHUP, &action, &previous_action), 0);
    auto restore_signal = MakeScopedCleanup(
        [&]() { EXPECT_EQ(sigaction(SIGHUP, &previous_action, nullptr), 0); });

    std::future<int> takeover;
    {
      HandoverServer server(
          socket_path_, [&]() { return dev_fd.get(); }, &init_);
      HandoverOptions options;
      options.mountpoint = mount_.path().value();
      options.statfs_interval_ms = 10;
      HandoverController controller(options, &server, &session_);
      controller.SetCheckpoint([]() { return Status::OK(); });
      controller.Start();
      server.SetOnHandoverReady([&]() { controller.RequestHandover(); });
      server.Start();

      takeover = std::async(std::launch::async, [&]() {
        return HandoverClient().TakeOver(mount_.path().value(), &received_);
      });
      EXPECT_EQ(takeover.wait_for(std::chrono::seconds(5)),
                std::future_status::ready);
      server.Stop();
      controller.Stop();
    }
    fuse_fd_.reset(takeover.get());
  }

  butil::ScopedTempDir mount_;
  FakeHandoverSession session_;
  std::string init_data_{"FUSE\0INIT", 9};
  struct fuse_buf init_ {};
  std::string socket_path_;
  char buffer_[128]{};
  struct fuse_buf received_ {};
  butil::ScopedFD fuse_fd_;

 private:
  int previous_pid_ = UpgradeStateStore::GetInstance().GetOldFusePid();
  FuseUpgradeState previous_state_ =
      UpgradeStateStore::GetInstance().GetFuseState();
};

TEST_F(HandoverClientTest, MountpointInodeMatchesStat) {
  const std::string& path = mount_.path().value();
  struct stat sb;
  ASSERT_EQ(stat(path.c_str(), &sb), 0);
  ino_t ino = 0;
  ASSERT_EQ(StatMountpointInode(path, &ino), 0);
  EXPECT_EQ(ino, sb.st_ino);
  EXPECT_EQ(StatMountpointInode(path, nullptr), 0);

  const auto missing = mount_.path().Append("missing").value();
  EXPECT_EQ(StatMountpointInode(missing, &ino), -1);
  EXPECT_EQ(errno, ENOENT);
}

TEST_F(HandoverClientTest, StatsLoadersReportOpenAndReadErrors) {
  const auto stats = mount_.path().Append(kStatsName).value();
  std::string comm_path;
  auto check_error = [&](const std::string& path, int expected) {
    int error = 0;
    EXPECT_TRUE(LoadDingoRunTimeData(path, &error).empty());
    EXPECT_EQ(error, expected);
    error = 0;
    comm_path = "stale";
    EXPECT_EQ(LoadDingoHandoverInfo(path, &comm_path, &error), -1);
    EXPECT_EQ(error, expected);
    EXPECT_TRUE(comm_path.empty());
  };
  check_error(stats, ENOENT);
  check_error(mount_.path().value(), EISDIR);

  ASSERT_NO_FATAL_FAILURE(WriteStats(socket_path_));
  int error = ENOENT;
  const auto data = LoadDingoRunTimeData(stats, &error);
  EXPECT_EQ(error, 0);
  EXPECT_EQ(data.at("pid"), std::to_string(getpid()));
  EXPECT_EQ(data.at(kFdCommPathKey), "\"" + socket_path_ + "\"");
  error = EISDIR;
  EXPECT_EQ(LoadDingoHandoverInfo(stats, &comm_path, &error), getpid());
  EXPECT_EQ(error, 0);
  EXPECT_EQ(comm_path, socket_path_);
}

auto SetImmediateRetries(uint32_t max_retries) {
  const auto retries =
      std::exchange(FLAGS_fuse_fd_get_max_retries, max_retries);
  const auto interval_ms =
      std::exchange(FLAGS_fuse_fd_get_retry_interval_ms, 0);
  return MakeScopedCleanup([=] {
    FLAGS_fuse_fd_get_max_retries = retries;
    FLAGS_fuse_fd_get_retry_interval_ms = interval_ms;
  });
}

TEST_F(HandoverClientTest, TakeOverFailsFastOnEnotconn) {
  auto restore = SetImmediateRetries(1000);
  int calls = 0;
  HandoverClient client({}, [&](const std::string&, std::string*, int* error) {
    ++calls;
    *error = ENOTCONN;
    return -1;
  });
  EXPECT_EQ(client.TakeOver(mount_.path().value(), &received_), -1);
  EXPECT_EQ(errno, ENOTCONN);
  EXPECT_EQ(calls, 1);
}

TEST_F(HandoverClientTest, TakeOverRetriesOnTransientEnoent) {
  auto restore = SetImmediateRetries(2);
  int calls = 0;
  HandoverClient client({}, [&](const std::string&, std::string*, int* error) {
    ++calls;
    *error = ENOENT;
    return -1;
  });
  EXPECT_EQ(client.TakeOver(mount_.path().value(), &received_), -1);
  EXPECT_EQ(errno, ESRCH);
  EXPECT_EQ(calls, 3);
}

TEST_F(HandoverClientTest, EmptyCommPathFailsCleanlyWithoutCrash) {
  ASSERT_NO_FATAL_FAILURE(WriteStats());
  EXPECT_EQ(HandoverClient().TakeOver(mount_.path().value(), &received_), -1);
}

TEST_F(HandoverClientTest, TakeOverSucceedsOverUdsWithoutSighup) {
  ASSERT_NO_FATAL_FAILURE(RunHandover());
  EXPECT_GT(fuse_fd_.get(), 2);
  ASSERT_EQ(received_.size, init_data_.size());
  EXPECT_EQ(std::string(buffer_, received_.size), init_data_);
  EXPECT_TRUE(session_.exited);
  EXPECT_EQ(UpgradeStateStore::GetInstance().GetOldFusePid(), getpid());
  EXPECT_EQ(sighup_count.load(), 0u);
}

TEST_F(HandoverClientTest, TakeOverReturnsErrorOnNack) {
  auto& store = UpgradeStateStore::GetInstance();
  store.SetOldFusePid(-1);
  session_.drain_result = -1;
  ASSERT_NO_FATAL_FAILURE(RunHandover());
  EXPECT_EQ(store.GetOldFusePid(), -1);
  EXPECT_EQ(fuse_fd_.get(), -1);
  EXPECT_TRUE(session_.resumed);
  EXPECT_FALSE(session_.exited);
}

TEST_F(HandoverClientTest, CancelDuringFindOldPidRetryReturnsQuickly) {
  // An invalid pid should keep discovery retryable until cancellation.
  std::ofstream stats(mount_.path().Append(kStatsName).value());
  stats << "pid : 42x\n";
  stats.close();
  ASSERT_TRUE(stats.good());
  int checks = 0;
  HandoverClient client([&] { return ++checks >= 3; });
  const auto start = std::chrono::steady_clock::now();
  EXPECT_EQ(client.TakeOver(mount_.path().value(), &received_), -1);
  EXPECT_EQ(errno, ECANCELED);
  EXPECT_LT(std::chrono::steady_clock::now() - start, std::chrono::seconds(1));
}

TEST_F(HandoverClientTest, CancelAfterFdBeforePrepareClosesFdsAndSkipsPrepare) {
  ASSERT_NO_FATAL_FAILURE(WriteStats(socket_path_));
  int pipefd[2];
  ASSERT_EQ(pipe2(pipefd, O_NONBLOCK), 0);
  butil::ScopedFD reader(pipefd[0]);
  butil::ScopedFD writer(pipefd[1]);
  std::promise<bool> prepared;
  HandoverServer server(
      socket_path_, [&] { return writer.get(); }, &init_);
  server.SetOnHandoverReady([&] {
    bool sent = server.WaitHandoverPrepare();
    if (sent) server.NotifyHandoverAbort();
    prepared.set_value(sent);
  });
  server.Start();
  HandoverClient client([&] { return received_.size > 0; });
  EXPECT_EQ(client.TakeOver(mount_.path().value(), &received_), -1);
  EXPECT_EQ(errno, ECANCELED);
  EXPECT_EQ(received_.size, init_data_.size());
  auto result = prepared.get_future();
  ASSERT_EQ(result.wait_for(std::chrono::seconds(2)),
            std::future_status::ready);
  EXPECT_FALSE(result.get());
  server.Stop();
  writer.reset();
  char byte;
  EXPECT_EQ(read(reader.get(), &byte, 1), 0);
}

}  // namespace
}  // namespace fuse
}  // namespace client
}  // namespace dingofs
