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
 * Created Date: 2026-12-18
 * Author: AI
 */

#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include <infiniband/verbs.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>
#include <tuple>
#include <utility>
#include <vector>

#include "blockcache/common/status.h"
#include "blockcache/core/reactor/coroutine.h"
#include "blockcache/core/reactor/gate.h"
#include "blockcache/infiniband/base/device.h"
#include "blockcache/infiniband/client/context.h"
#include "blockcache/infiniband/common/protocol.h"
#include "blockcache/infiniband/connection/connection.h"
#include "blockcache/infiniband/connection/queue_pairs.h"
#include "blockcache/infiniband/server/listener.h"
#include "blockcache/infiniband/server/session.h"
#include "blockcache/infiniband/server/session_manager.h"
#include "blockcache/net/service.h"
#include "common/options/cache.h"
#include "test/unit/blockcache/base/runtime.h"

namespace dingofs {
namespace blockcache {
namespace infiniband {

namespace test {

constexpr unsigned kShard = 0;

// The first rdma device with an active port, "" if none.
const std::string& OpenRdmaDevice() {
  static const std::string device = [] {
    std::string found;
    int num = 0;
    ibv_device** devices = ibv_get_device_list(&num);
    for (int i = 0; i < num && found.empty(); ++i) {
      const char* name = ibv_get_device_name(devices[i]);
      if (Device::Open(name).ok()) {
        found = name;
      }
    }
    if (devices != nullptr) {
      ibv_free_device_list(devices);
    }
    return found;
  }();
  return device;
}

// What a dialing end over `qps` sends in its handshake.
HandshakeMsg GetHandshakeMsg(const Device& device, const QueuePairGroup& qps) {
  HandshakeMsg msg{
      .version = Protocol::kHandshakeVersion,
      .num_qps = qps.qp_count(),
      .link_layer = static_cast<uint8_t>(device.port_info().link_layer),
      .rpc_credits = static_cast<uint16_t>(Protocol::MsgRecvWr()),
      .message_bytes = static_cast<uint16_t>(FLAGS_rdma_message_bytes),
  };
  const std::vector<QueuePairInfo> infos = qps.GetInfos();
  std::ranges::copy(infos, msg.qp_infos);
  return msg;
}

}  // namespace test

// RunOnShard keeps each coroutine lambda alive until its coroutine ends.
// NOLINTBEGIN(cppcoreguidelines-avoid-capturing-lambda-coroutines)

class SessionManagerTest : public ::testing::Test {
 protected:
  void SetUp() override {
    if (test::OpenRdmaDevice().empty()) {
      GTEST_SKIP() << "no rdma device with an active port";
    }
    FLAGS_rdma_max_connections = 8;
    // a dead session's drain then spans a few poller batches (64 completions
    // each), and outlasts what the races below do while it runs
    FLAGS_rdma_max_inflight_rpcs = 128;
    FLAGS_rdma_idle_timeout_s = 3600;
    const Status status = RunOnShard(test::kShard, [] {
      return MakeReadyFuture<Status>(
          InfinibandContext::Create(test::OpenRdmaDevice()));
    });
    ASSERT_TRUE(status.ok()) << status.ToString();
  }

  void TearDown() override {
    RunOnShard(test::kShard, [this]() -> Future<> {
      for (const std::unique_ptr<SessionManager>& manager : managers_) {
        if (manager->cleanup_timer_ != nullptr) {
          co_await manager->Shutdown();
        }
      }
      managers_.clear();
      clients_.clear();
      co_await InfinibandContext::Destroy();
    });
  }

  SessionManager* NewManager() {
    return CallOn(test::kShard, [this] {
      const InfinibandContext* context = ThisInfinibandContext();
      managers_.push_back(std::make_unique<SessionManager>(
          context->device, context->completion_queue.get()));
      return managers_.back().get();
    });
  }

  static void StartManager(SessionManager* manager) {
    CallOn(test::kShard, [manager] { manager->Start(); });
  }

  static void ShutdownManager(SessionManager* manager) {
    RunOnShard(test::kShard, [manager] { return manager->Shutdown(); });
  }

  // A session over a connection accepted from a new local queue pair group,
  // nullptr if that fails.
  SessionUPtr Accept(SessionManager* manager) {
    return CallOn(test::kShard, [this, manager]() -> SessionUPtr {
      const InfinibandContext* context = ThisInfinibandContext();
      StatusOr<QueuePairGroup> qps = QueuePairGroup::Create(
          context->device, context->completion_queue.get());
      if (!qps.ok()) {
        ADD_FAILURE() << qps.status().ToString();
        return nullptr;
      }
      const HandshakeMsg peer =
          test::GetHandshakeMsg(*context->device, qps.value());
      clients_.push_back(std::move(qps).value());

      Listener listener(context->device, context->buffer_pool.get(),
                        context->completion_queue.get());
      HandshakeMsg local;
      StatusOr<ConnectionUPtr> conn = listener.Accept(peer, &local);
      if (!conn.ok()) {
        ADD_FAILURE() << conn.status().ToString();
        return nullptr;
      }
      return std::make_unique<Session>(
          std::move(conn).value(), &registry_,
          [manager] { return manager->EnterGate(); });
    });
  }

  static Status AddSession(SessionManager* manager, SessionUPtr session) {
    return RunOnShard(test::kShard, [manager, &session] {
      return manager->AddSession(std::move(session));
    });
  }

  Session* AddNewSession(SessionManager* manager) {
    SessionUPtr session = Accept(manager);
    Session* added = session.get();
    if (added != nullptr) {
      const Status status = AddSession(manager, std::move(session));
      EXPECT_TRUE(status.ok()) << status.ToString();
    }
    return added;
  }

  static void FailSession(Session* session) {
    CallOn(test::kShard, [session] { session->FailIfIdle(0); });
  }

  static void CleanupSessions(SessionManager* manager) {
    RunOnShard(test::kShard, [manager] { return manager->CleanupSessions(); });
  }

  static size_t GetSessionCount(const SessionManager* manager) {
    return CallOn(test::kShard,
                  [manager] { return manager->sessions_.size(); });
  }

  static size_t GetSessionCapacity(const SessionManager* manager) {
    return CallOn(test::kShard,
                  [manager] { return manager->sessions_.capacity(); });
  }

  static bool IsListed(const SessionManager* manager, const Session* session) {
    return CallOn(test::kShard, [manager, session] {
      return std::ranges::any_of(manager->sessions_,
                                 [session](const SessionUPtr& listed) {
                                   return listed.get() == session;
                                 });
    });
  }

  static bool WaitForSessionCount(const SessionManager* manager, size_t count) {
    return WaitUntil(test::kShard, [manager, count] {
      return manager->sessions_.size() == count;
    });
  }

  static std::tuple<bool, bool, bool> CleanupTwice(SessionManager* manager,
                                                   Session* dead,
                                                   Session* live) {
    using Result = std::tuple<bool, bool, bool>;
    return RunOnShard(test::kShard, [=]() -> Future<Result> {
      dead->FailIfIdle(0);
      Future<> first = manager->CleanupSessions();
      const bool cleaning = manager->cleanuping_;
      FLAGS_rdma_idle_timeout_s = 0;
      Future<> second = manager->CleanupSessions();
      const bool returned = second.Available();
      const bool untouched = live->Alive();
      FLAGS_rdma_idle_timeout_s = 3600;
      co_await std::move(second);
      co_await std::move(first);
      co_return Result{cleaning, returned, untouched};
    });
  }

  static std::pair<bool, Status> AddWhileCleaning(SessionManager* manager,
                                                  Session* dead,
                                                  SessionUPtr fresh) {
    return RunOnShard(
        test::kShard,
        [manager, dead, &fresh]() -> Future<std::pair<bool, Status>> {
          dead->FailIfIdle(0);
          Future<> cleanup = manager->CleanupSessions();
          const Status status = co_await manager->AddSession(std::move(fresh));
          const bool cleaning = manager->cleanuping_;
          co_await std::move(cleanup);
          co_return std::pair<bool, Status>{cleaning, status};
        });
  }

  static std::pair<bool, bool> ShutdownWhileCleaning(SessionManager* manager,
                                                     Session* live,
                                                     Session* dead) {
    return RunOnShard(test::kShard, [=]() -> Future<std::pair<bool, bool>> {
      dead->FailIfIdle(0);
      Future<> cleanup = manager->CleanupSessions();
      const bool cleaning = manager->cleanuping_;
      Future<> shutdown = manager->Shutdown();
      const bool untouched = live->Alive();
      co_await std::move(cleanup);
      co_await std::move(shutdown);
      co_return std::pair<bool, bool>{cleaning, untouched};
    });
  }

  // Starts shutting `manager` down, which suspends in the drain of its first
  // session; starts a cleanup meanwhile. Returns whether it returned at once.
  static bool CleanupWhileShuttingDown(SessionManager* manager) {
    return RunOnShard(test::kShard, [manager]() -> Future<bool> {
      Future<> shutdown = manager->Shutdown();
      Future<> cleanup = manager->CleanupSessions();
      const bool returned = cleanup.Available();
      co_await std::move(cleanup);
      co_await std::move(shutdown);
      co_return returned;
    });
  }

  gflags::FlagSaver flag_saver_;
  ScopedRuntime runtime_;
  ServiceRegistry registry_;
  std::vector<QueuePairGroup> clients_;
  std::vector<std::unique_ptr<SessionManager>> managers_;
};

TEST_F(SessionManagerTest, Start) {
  SessionManager* manager = NewManager();
  FLAGS_rdma_idle_timeout_s = 1;  // a cleanup every 250ms
  StartManager(manager);
  AddNewSession(manager);
  EXPECT_TRUE(WaitForSessionCount(manager, 0));
}

TEST_F(SessionManagerTest, Shutdown) {
  {  // every session is shut down at once, and let go once the gate is clear
    SessionManager* manager = NewManager();
    StartManager(manager);
    Session* first = AddNewSession(manager);
    Session* second = AddNewSession(manager);

    std::unique_ptr<Gate::Holder> holder;
    std::unique_ptr<Future<>> shutdown;
    CallOn(test::kShard, [&] {
      holder = std::make_unique<Gate::Holder>(manager->EnterGate());
      shutdown = std::make_unique<Future<>>(manager->Shutdown());
    });
    EXPECT_TRUE(WaitUntil(test::kShard, [first, second] {
      return !first->Alive() && !second->Alive();
    }));
    EXPECT_FALSE(CallOn(test::kShard, [&] { return shutdown->Available(); }));
    EXPECT_EQ(GetSessionCount(manager), 2);

    CallOn(test::kShard, [&] { holder.reset(); });
    ASSERT_TRUE(WaitUntil(test::kShard, [&] { return shutdown->Available(); }));
    RunOnShard(test::kShard,
               [&]() -> Future<> { co_await std::move(*shutdown); });
    EXPECT_EQ(GetSessionCount(manager), 0);
  }

  {  // one that starts while a cleanup reaps waits for it before it touches a
     // session
    SessionManager* manager = NewManager();
    StartManager(manager);
    Session* live = AddNewSession(manager);
    Session* dead = AddNewSession(manager);
    const auto [cleaning, untouched] =
        ShutdownWhileCleaning(manager, live, dead);
    EXPECT_TRUE(cleaning);
    EXPECT_TRUE(untouched);
    EXPECT_EQ(GetSessionCount(manager), 0);
  }
}

TEST_F(SessionManagerTest, AddSession) {
  {  // added
    SessionManager* manager = NewManager();
    StartManager(manager);
    Session* session = AddNewSession(manager);
    EXPECT_TRUE(IsListed(manager, session));
  }

  {  // refused once the manager shut down
    SessionManager* manager = NewManager();
    StartManager(manager);
    ShutdownManager(manager);
    const Status status = AddSession(manager, Accept(manager));
    EXPECT_EQ(status.Errno(), ECANCELED) << status.ToString();
    EXPECT_EQ(GetSessionCount(manager), 0);
  }
}

TEST_F(SessionManagerTest, EnterGate) {
  SessionManager* manager = NewManager();
  StartManager(manager);

  {  // open while it runs
    EXPECT_TRUE(
        CallOn(test::kShard, [manager] { return manager->EnterGate().ok(); }));
  }

  {  // closed once it shut down
    ShutdownManager(manager);
    EXPECT_FALSE(
        CallOn(test::kShard, [manager] { return manager->EnterGate().ok(); }));
  }
}

TEST_F(SessionManagerTest, CleanupSessions) {
  {  // a dead session is let go, a live one kept
    SessionManager* manager = NewManager();
    StartManager(manager);
    Session* dead = AddNewSession(manager);
    Session* live = AddNewSession(manager);
    FailSession(dead);
    CleanupSessions(manager);
    EXPECT_FALSE(IsListed(manager, dead));
    EXPECT_TRUE(IsListed(manager, live));
  }

  {  // one silent for the idle timeout is failed and let go, one that started
     // within it kept
    SessionManager* manager = NewManager();
    StartManager(manager);
    FLAGS_rdma_idle_timeout_s = 1;
    Session* silent = AddNewSession(manager);
    std::this_thread::sleep_for(std::chrono::milliseconds(1100));
    Session* fresh = AddNewSession(manager);
    CleanupSessions(manager);
    EXPECT_FALSE(IsListed(manager, silent));
    EXPECT_TRUE(IsListed(manager, fresh));
    FLAGS_rdma_idle_timeout_s = 3600;
  }

  {  // one that starts while another reaps returns at once, before it looks at
     // any session
    SessionManager* manager = NewManager();
    StartManager(manager);
    Session* dead = AddNewSession(manager);
    Session* live = AddNewSession(manager);
    const auto [cleaning, returned, untouched] =
        CleanupTwice(manager, dead, live);
    EXPECT_TRUE(cleaning);
    EXPECT_TRUE(returned);
    EXPECT_TRUE(untouched);
    EXPECT_FALSE(IsListed(manager, dead));
    EXPECT_TRUE(IsListed(manager, live));
  }

  {  // a session added while a cleanup reaps is kept, though the add moves the
     // list: it is full
    SessionManager* manager = NewManager();
    StartManager(manager);
    Session* dead = AddNewSession(manager);
    SessionUPtr fresh = Accept(manager);
    Session* added = fresh.get();
    EXPECT_EQ(GetSessionCapacity(manager), 1);
    const auto [cleaning, status] =
        AddWhileCleaning(manager, dead, std::move(fresh));
    EXPECT_TRUE(cleaning);
    EXPECT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(GetSessionCount(manager), 1);
    EXPECT_TRUE(IsListed(manager, added));
  }

  {  // one that starts while the manager shuts down returns at once
    SessionManager* manager = NewManager();
    StartManager(manager);
    AddNewSession(manager);
    EXPECT_TRUE(CleanupWhileShuttingDown(manager));
  }
}

// NOLINTEND(cppcoreguidelines-avoid-capturing-lambda-coroutines)

}  // namespace infiniband
}  // namespace blockcache
}  // namespace dingofs
