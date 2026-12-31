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
#include <brpc/controller.h>
#include <brpc/server.h>
#include <gflags/gflags.h>
#include <google/protobuf/service.h>
#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>

#include "blockcache/common/status.h"
#include "blockcache/core/memory/buffer_view.h"
#include "blockcache/core/reactor/coroutine.h"
#include "blockcache/net/brpc/brpc_channel.h"
#include "blockcache/net/channel.h"
#include "dingofs/cache.pb.h"
#include "dingofs/error.pb.h"
#include "test/unit/blockcache/base/runtime.h"

namespace dingofs {
namespace blockcache {

namespace {

constexpr unsigned kShard = 0;
constexpr uint32_t kBytes = 4096;  // what each call asks for

// A cache node that replies to a Get with `reply_bytes` attachment bytes.
class FakeCacheService : public pb::blockcache::CacheService {
 public:
  void Get(google::protobuf::RpcController* controller,
           const pb::blockcache::GetRequest* /*request*/,
           pb::blockcache::GetResponse* response,
           google::protobuf::Closure* done) override {
    brpc::ClosureGuard done_guard(done);
    response->set_status(pb::error::OK);
    static_cast<brpc::Controller*>(controller)
        ->response_attachment()
        .append(std::string(reply_bytes.load(), 'x'));
  }

  std::atomic<uint32_t> reply_bytes{0};
};

}  // namespace

class BrpcChannelTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ASSERT_EQ(server_.AddService(&service_, brpc::SERVER_DOESNT_OWN_SERVICE),
              0);
    brpc::ServerOptions options;
    ASSERT_EQ(server_.Start("127.0.0.1:0", &options), 0);

    const std::string address =
        "127.0.0.1:" + std::to_string(server_.listen_address().port);
    const Status status = RunOnShard(kShard, [this, &address] {
      channel_ = std::make_unique<BrpcChannel>(kShard);
      return channel_->Init({.server = address, .tag = "test"});
    });
    ASSERT_TRUE(status.ok()) << status.ToString();
  }

  void TearDown() override {
    RunOnShard(kShard, [this] {
      Future<> shutdown = channel_->Shutdown();
      channel_.reset();
      return shutdown;
    });
    server_.Stop(0);
    server_.Join();
  }

  // Asks for kBytes into a buffer of 'z' and has the node reply with
  // `reply_bytes`; returns the call's status and the buffer.
  std::pair<Status, std::string> Get(uint32_t reply_bytes) {
    service_.reply_bytes = reply_bytes;
    std::string buffer(kBytes, 'z');
    pb::blockcache::GetRequest request;
    pb::blockcache::GetResponse response;
    const Status status = RunOnShard(kShard, [&] {
      return channel_->CallMethod(blockcache::Call{
          .method =
              pb::blockcache::CacheService::descriptor()->FindMethodByName(
                  "Get"),
          .request = &request,
          .response = &response,
          .recv = BufferView(buffer.data(), kBytes),
      });
    });
    return {status, buffer};
  }

  gflags::FlagSaver flag_saver_;
  ScopedRuntime runtime_;
  FakeCacheService service_;
  brpc::Server server_;  // after service_: torn down first
  std::unique_ptr<BrpcChannel> channel_;
};

TEST_F(BrpcChannelTest, CallMethod) {
  {  // the range asked for lands in the buffer
    const auto [status, buffer] = Get(kBytes);
    EXPECT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(buffer, std::string(kBytes, 'x'));
  }

  {  // a call that failed on the node carries none: its status says so
    const auto [status, buffer] = Get(0);
    EXPECT_TRUE(status.ok()) << status.ToString();
    EXPECT_EQ(buffer, std::string(kBytes, 'z'));
  }

  {  // a short reply would leave the buffer's tail unfilled
    const auto [status, buffer] = Get(kBytes - 1);
    EXPECT_FALSE(status.ok());
  }

  {  // and a long one is as wrong
    const auto [status, buffer] = Get(kBytes + 1);
    EXPECT_FALSE(status.ok());
  }
}

}  // namespace blockcache
}  // namespace dingofs
