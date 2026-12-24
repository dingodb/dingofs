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

#include <cstdint>
#include <memory>
#include <utility>
#include <vector>

#include "blockcache/common/status.h"
#include "blockcache/core/reactor/coroutine.h"
#include "blockcache/infiniband/client/context.h"
#include "blockcache/infiniband/common/protocol.h"
#include "blockcache/infiniband/connection/connection.h"
#include "blockcache/infiniband/connection/send_buffer.h"
#include "common/options/cache.h"
#include "test/unit/blockcache/base/runtime.h"
#include "test/unit/blockcache/infiniband/rdma.h"

namespace dingofs {
namespace blockcache {
namespace infiniband {

// RunOnShard keeps each coroutine lambda alive until its coroutine ends.
// NOLINTBEGIN(cppcoreguidelines-avoid-capturing-lambda-coroutines)

// Both ends of a loopback pair: the one under test and its peer.
class ConnectionTest : public ::testing::Test {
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
      conn_ = std::move(pair.value().first);
      peer_ = std::move(pair.value().second);
      status = co_await conn_->Start(test::Sink(conn_.get()));
      if (!status.ok()) {
        co_return status;
      }
      co_return co_await peer_->Start(test::Sink(peer_.get()));
    });
    ASSERT_TRUE(status.ok()) << status.ToString();
  }

  void TearDown() override {
    RunOnShard(kShard, [this]() -> Future<> {
      for (ConnectionUPtr* conn : {&conn_, &peer_}) {
        if (*conn != nullptr) {
          (void)co_await test::ShutdownUntilAtRest(
              [conn] { return (*conn)->Shutdown(); });
          conn->reset();
        }
      }
      co_await InfinibandContext::Destroy();
    });
  }

  // Takes every free send buffer of the connection under test.
  std::vector<SendBuffer*> TakeSendBuffers() {
    std::vector<SendBuffer*> taken;
    while (SendBuffer* buffer = conn_->send_buffers_->TryAcquire()) {
      taken.push_back(buffer);
    }
    return taken;
  }

  void GiveSendBuffers(const std::vector<SendBuffer*>& taken) {
    for (SendBuffer* buffer : taken) {
      conn_->send_buffers_->Release(buffer);
    }
  }

  // Sends the connection under test enough messages from its peer that, once
  // it gives their buffers back, it returns their credits.
  Future<Status> SendCreditsWorth() {
    const uint32_t count = (Protocol::MsgRecvWr() + 1) / 2;
    for (uint32_t i = 0; i < count; ++i) {
      const Status status =
          co_await test::SendMessage(peer_.get(), MessageType::kResponse);
      if (!status.ok()) {
        co_return status;
      }
    }
    co_return Status::OK();
  }

  bool ReturningCredits() const { return conn_->return_credit_inflight_; }

  gflags::FlagSaver flag_saver_;
  test::InPlacePolling polling_;
  ScopedRuntime runtime_;
  ConnectionUPtr conn_;
  ConnectionUPtr peer_;
};

TEST_F(ConnectionTest, Shutdown) {
  // A credit return waiting for a send buffer, which the connection's failure
  // woke but has not resumed yet, holds the shutdown even when the connection
  // has nothing left to drain: the connection must outlive it.
  const std::vector<SendBuffer*> taken =
      CallOn(kShard, [this] { return TakeSendBuffers(); });
  const Status sent = RunOnShard(kShard, [this] { return SendCreditsWorth(); });
  ASSERT_TRUE(sent.ok()) << sent.ToString();
  ASSERT_TRUE(WaitUntil(kShard, [this] { return ReturningCredits(); }));

  const auto [early, returning] =
      RunOnShard(kShard, [this]() -> Future<std::pair<bool, bool>> {
        conn_->FailIfIdle(0);
        test::PollCompletions();  // drains the connection; the credit
                                  // return stays queued behind this task
        Future<bool> shutdown = conn_->Shutdown();
        const bool early = shutdown.Available() && ReturningCredits();
        (void)co_await std::move(shutdown);
        co_return std::pair<bool, bool>{early, ReturningCredits()};
      });
  EXPECT_FALSE(early) << "the connection shut down under a credit return";
  EXPECT_FALSE(returning);
  CallOn(kShard, [this, &taken] { GiveSendBuffers(taken); });
}

// NOLINTEND(cppcoreguidelines-avoid-capturing-lambda-coroutines)

}  // namespace infiniband
}  // namespace blockcache
}  // namespace dingofs
