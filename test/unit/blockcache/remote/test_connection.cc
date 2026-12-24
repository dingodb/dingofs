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

#include <brpc/closure_guard.h>
#include <brpc/server.h>
#include <gflags/gflags.h>
#include <google/protobuf/service.h>
#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <string>
#include <utility>

#include "blockcache/common/status.h"
#include "blockcache/core/reactor/coroutine.h"
#include "blockcache/remote/connection.h"
#include "dingofs/cache.pb.h"
#include "dingofs/error.pb.h"
#include "test/unit/blockcache/base/runtime.h"

namespace dingofs {
namespace blockcache {

// RunOnShard keeps each coroutine lambda alive until its coroutine ends.
// NOLINTBEGIN(cppcoreguidelines-avoid-capturing-lambda-coroutines)

namespace {

// A cache node that reports `shards` shards.
class FakeCacheService : public pb::blockcache::CacheService {
 public:
  void GetNodeInfo(google::protobuf::RpcController* /*controller*/,
                   const pb::blockcache::GetNodeInfoRequest* /*request*/,
                   pb::blockcache::GetNodeInfoResponse* response,
                   google::protobuf::Closure* done) override {
    brpc::ClosureGuard done_guard(done);
    response->set_status(pb::error::OK);
    response->set_id("node");
    response->set_shards(shards.load());
  }

  std::atomic<uint32_t> shards{1};
};

}  // namespace

class NodeProberTest : public ::testing::Test {
 protected:
  static constexpr unsigned kShard = 0;

  void SetUp() override {
    ASSERT_EQ(server_.AddService(&service_, brpc::SERVER_DOESNT_OWN_SERVICE),
              0);
    brpc::ServerOptions options;
    ASSERT_EQ(server_.Start("127.0.0.1:0", &options), 0);
  }

  void TearDown() override {
    server_.Stop(0);
    server_.Join();
  }

  // Probes the node, which reports `shards` shards; returns the status and
  // the shard count the prober took.
  std::pair<Status, uint32_t> Probe(uint32_t shards) {
    service_.shards = shards;
    const std::string address =
        "127.0.0.1:" + std::to_string(server_.listen_address().port);
    using Result = std::pair<Status, uint32_t>;
    return RunOnShard(kShard, [&address]() -> Future<Result> {
      NodeProber prober("node", address);
      const Status status = co_await prober.Start();
      co_await prober.Shutdown();
      co_return Result{status, prober.remote_shard_count()};
    });
  }

  gflags::FlagSaver flag_saver_;
  ScopedRuntime runtime_;
  FakeCacheService service_;
  brpc::Server server_;  // after service_: torn down first
};

TEST_F(NodeProberTest, Start) {
  {  // takes the node's shard count
    const auto [status, shards] = Probe(4);
    EXPECT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(shards, 4);
  }

  {  // refuses one no node runs, which would size this shard's connections
    const auto [status, shards] = Probe(100 * 1000 * 1000);
    EXPECT_FALSE(status.ok());
    EXPECT_EQ(shards, 1);
  }
}

// NOLINTEND(cppcoreguidelines-avoid-capturing-lambda-coroutines)

}  // namespace blockcache
}  // namespace dingofs
