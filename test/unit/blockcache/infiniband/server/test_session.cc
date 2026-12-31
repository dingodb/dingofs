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
#include <utility>

#include "blockcache/common/status.h"
#include "blockcache/core/reactor/coroutine.h"
#include "blockcache/core/reactor/gate.h"
#include "blockcache/infiniband/client/context.h"
#include "blockcache/infiniband/common/protocol.h"
#include "blockcache/infiniband/connection/connection.h"
#include "blockcache/infiniband/server/session.h"
#include "blockcache/net/service.h"
#include "common/options/cache.h"
#include "test/unit/blockcache/base/runtime.h"
#include "test/unit/blockcache/infiniband/rdma.h"

namespace dingofs {
namespace blockcache {
namespace infiniband {

// RunOnShard keeps each coroutine lambda alive until its coroutine ends.
// NOLINTBEGIN(cppcoreguidelines-avoid-capturing-lambda-coroutines)

// A session over one end of a loopback pair; the client holds the other.
class SessionTest : public ::testing::Test {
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
      client_ = std::move(pair.value().first);
      session_ =
          std::make_unique<Session>(std::move(pair.value().second), &registry_,
                                    [this] { return Gate::Holder(gate_); });
      status = co_await client_->Start(test::Sink(client_.get()));
      if (!status.ok()) {
        co_return status;
      }
      co_return co_await session_->Start();
    });
    ASSERT_TRUE(status.ok()) << status.ToString();
  }

  void TearDown() override {
    RunOnShard(kShard, [this]() -> Future<> {
      if (session_ != nullptr) {
        // one still lending out a receive buffer would abort the binary
        if (co_await ShutdownSession()) {
          session_.reset();
        } else {
          ADD_FAILURE() << "the session still lends out a receive buffer";
          (void)session_.release();
        }
      }
      if (client_ != nullptr) {
        (void)co_await test::ShutdownUntilAtRest(
            [this] { return client_->Shutdown(); });
        client_.reset();
      }
      co_await InfinibandContext::Destroy();
    });
  }

  Future<bool> ShutdownSession() {
    return test::ShutdownUntilAtRest([this] { return session_->Shutdown(); });
  }

  gflags::FlagSaver flag_saver_;
  ScopedRuntime runtime_;
  ServiceRegistry registry_;
  Gate gate_;
  ConnectionUPtr client_;
  SessionUPtr session_;
};

TEST_F(SessionTest, OnMessageReceived) {
  // a response at the serving end breaks the connection, and its receive
  // buffer is given back
  const Status status = RunOnShard(kShard, [this] {
    return test::SendMessage(client_.get(), MessageType::kResponse);
  });
  ASSERT_TRUE(status.ok()) << status.ToString();
  EXPECT_TRUE(WaitUntil(kShard, [this] { return !session_->Alive(); }));
  EXPECT_TRUE(RunOnShard(kShard, [this] { return ShutdownSession(); }));
}

// NOLINTEND(cppcoreguidelines-avoid-capturing-lambda-coroutines)

}  // namespace infiniband
}  // namespace blockcache
}  // namespace dingofs
