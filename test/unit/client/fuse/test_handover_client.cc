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
#include <signal.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <fstream>
#include <future>
#include <string>

#include "butil/files/scoped_file.h"
#include "butil/files/scoped_temp_dir.h"
#include "client/fuse/upgrade/handover_client.h"
#include "client/fuse/upgrade/handover_controller.h"
#include "client/fuse/upgrade/handover_server.h"
#include "client/fuse/upgrade/state_store.h"
#include "common/const.h"
#include "utils/scoped_cleanup.h"

#define FUSE_USE_VERSION 317
#include "fuse_lowlevel.h"

namespace dingofs {
namespace client {
namespace fuse {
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
    const auto socket_path = mount_.path().Append("handover.sock").value();
    ASSERT_NO_FATAL_FAILURE(WriteStats(socket_path));
    butil::ScopedFD dev_fd(open("/dev/null", O_RDONLY));
    ASSERT_GE(dev_fd.get(), 0);
    struct fuse_buf init {};
    init.mem = init_data_.data();
    init.size = init_data_.size();
    init.mem_size = init.size;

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
          socket_path, [&]() { return dev_fd.get(); }, &init);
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
  char buffer_[128]{};
  struct fuse_buf received_ {};
  butil::ScopedFD fuse_fd_;

 private:
  int previous_pid_ = UpgradeStateStore::GetInstance().GetOldFusePid();
  FuseUpgradeState previous_state_ =
      UpgradeStateStore::GetInstance().GetFuseState();
};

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
  EXPECT_EQ(sighup_count.load(), 0u);
}

TEST_F(HandoverClientTest, TakeOverReturnsErrorOnNack) {
  session_.drain_result = -1;
  ASSERT_NO_FATAL_FAILURE(RunHandover());
  EXPECT_EQ(fuse_fd_.get(), -1);
  EXPECT_TRUE(session_.resumed);
  EXPECT_FALSE(session_.exited);
}

}  // namespace
}  // namespace fuse
}  // namespace client
}  // namespace dingofs
