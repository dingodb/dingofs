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

/*
 * Project: DingoFS
 * Created Date: 2026-12-24
 * Author: AI
 */

#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include <memory>
#include <string>
#include <utility>

#include "blockcache/common/status.h"
#include "blockcache/core/reactor/coroutine.h"
#include "blockcache/infiniband/client/channel.h"
#include "blockcache/infiniband/client/context.h"
#include "blockcache/infiniband/common/protocol.h"
#include "blockcache/infiniband/connection/connection.h"
#include "common/options/cache.h"
#include "dingofs/cache.pb.h"
#include "test/unit/blockcache/base/runtime.h"
#include "test/unit/blockcache/infiniband/rdma.h"

namespace dingofs {
namespace blockcache {
namespace infiniband {

// RunOnShard keeps each coroutine lambda alive until its coroutine ends.
// NOLINTBEGIN(cppcoreguidelines-avoid-capturing-lambda-coroutines)

// A channel over one end of a loopback pair, as if it had dialed the other,
// which the server holds.
class ChannelTest : public ::testing::Test {
 protected:
  static constexpr unsigned kShard = 0;

  void SetUp() override {
    if (test::OpenRdmaDevice().empty()) {
      GTEST_SKIP() << "no rdma device with an active port";
    }
    FLAGS_rdma_max_connections = 8;
    const Status status = RunOnShard(kShard, [this]() -> Future<Status> {
      Status status = InfinibandContext::Create(test::OpenRdmaDevice());
      if (!status.ok()) {
        co_return status;
      }
      StatusOr<test::ConnectionPair> pair = test::ConnectLoopback();
      if (!pair.ok()) {
        co_return pair.status();
      }
      server_ = std::move(pair.value().second);
      status = co_await server_->Start(test::Sink(server_.get()));
      if (!status.ok()) {
        co_return status;
      }
      // what Init does once it dialed
      channel_ = std::make_unique<Channel>();
      channel_->conn_ = std::move(pair.value().first);
      co_return co_await channel_->conn_->Start(channel_->handler_);
    });
    ASSERT_TRUE(status.ok()) << status.ToString();
  }

  void TearDown() override {
    RunOnShard(kShard, [this]() -> Future<> {
      if (channel_ != nullptr) {
        co_await channel_->Shutdown();
        channel_.reset();
      }
      if (server_ != nullptr) {
        (void)co_await test::ShutdownUntilAtRest(
            [this] { return server_->Shutdown(); });
        server_.reset();
      }
      co_await InfinibandContext::Destroy();
    });
  }

  // Shuts the channel's connection down until it has every receive buffer
  // back; returns whether it got them.
  Future<bool> ShutdownConnection() {
    return test::ShutdownUntilAtRest(
        [this] { return channel_->conn_->Shutdown(); });
  }

  // Starts a call the server never answers: it parks on the reply.
  Future<Status> StartCall() {
    return channel_->CallMethod({.request = &request_, .response = &response_});
  }

  // Breaks the channel's connection, as a dead peer would.
  void FailConnection() { channel_->conn_->FailIfIdle(0); }

  gflags::FlagSaver flag_saver_;
  test::InPlacePolling polling_;
  ScopedRuntime runtime_;
  ConnectionUPtr server_;
  std::unique_ptr<Channel> channel_;
  pb::blockcache::GetNodeInfoRequest request_;
  pb::blockcache::GetNodeInfoResponse response_;
};

TEST_F(ChannelTest, OnMessageReceived) {
  // a request at the dialing end breaks the connection, and its receive
  // buffer is given back
  const Status status = RunOnShard(kShard, [this] {
    return test::SendMessage(server_.get(), MessageType::kRequest);
  });
  ASSERT_TRUE(status.ok()) << status.ToString();
  EXPECT_TRUE(WaitUntil(kShard, [this] { return !channel_->Alive(); }));
  EXPECT_TRUE(RunOnShard(kShard, [this] { return ShutdownConnection(); }));
}

TEST_F(ChannelTest, Shutdown) {
  // A call the connection's failure woke, but that has not resumed yet,
  // holds the shutdown even when the connection has nothing left to drain:
  // the channel must outlive it.
  const auto [early, status] =
      RunOnShard(kShard, [this]() -> Future<std::pair<bool, Status>> {
        Future<Status> call = StartCall();
        FailConnection();
        test::PollCompletions();  // drains the connection; the call stays
                                  // queued behind this task
        Future<> shutdown = channel_->Shutdown();
        const bool early = shutdown.Available() && !call.Available();
        co_await std::move(shutdown);
        const Status status = co_await std::move(call);
        co_return std::pair<bool, Status>{early, status};
      });
  EXPECT_FALSE(early) << "the channel shut down under a call";
  EXPECT_FALSE(status.ok());
}

// NOLINTEND(cppcoreguidelines-avoid-capturing-lambda-coroutines)

}  // namespace infiniband
}  // namespace blockcache
}  // namespace dingofs
