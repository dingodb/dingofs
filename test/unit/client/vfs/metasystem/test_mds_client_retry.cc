// Copyright (c) 2026 dingodb.com, Inc. All Rights Reserved
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <atomic>

#include "client/vfs/metasystem/mds/mds_client.h"
#include "common/trace/trace_manager.h"
#include "test/unit/blockcache/base/mock_mds_server.h"

namespace dingofs {
namespace client {
namespace vfs {
namespace meta {

using ::dingofs::blockcache::Counting;
using ::dingofs::blockcache::MockMDSServer;
using ::dingofs::blockcache::Reply;
using ::testing::_;

TEST(MDSClientRetryTest, ServiceStoppedRefreshesBeforeResend) {
  MockMDSServer server;
  ASSERT_NO_FATAL_FAILURE(server.Start());
  server.ServeMDSList({server.Entry(1001)});

  pb::mds::FsInfo pb_fs_info;
  pb_fs_info.set_fs_id(1);
  pb_fs_info.set_fs_name("retry_test");
  auto* policy = pb_fs_info.mutable_partition_policy();
  policy->set_type(pb::mds::PartitionType::MONOLITHIC_PARTITION);
  policy->mutable_mono()->set_mds_id(1001);

  mds::FsInfo fs_info(pb_fs_info);
  TraceManager trace_manager;
  MDSClient client(ClientId("retry-test-uuid", "test-host", 0, "/mnt/test"),
                   fs_info, RPC(StrToEndpoint("127.0.0.1", server.port())),
                   trace_manager);
  ASSERT_TRUE(client.Init());

  std::atomic<int> lookups{0};
  std::atomic<int> refreshes{0};
  EXPECT_CALL(server.service(), Lookup(_, _, _, _))
      .WillOnce(Counting(
          &lookups, Reply(pb::error::ESERVICE_STOPPED, "service is stopped")))
      .WillOnce(Counting(&lookups, Reply(pb::error::OK)));
  EXPECT_CALL(server.service(), GetFsInfo(_, _, _, _))
      .WillOnce(Counting(&refreshes,
                         [&](auto*, const auto*, auto* response, auto* done) {
                           brpc::ClosureGuard done_guard(done);
                           *response->mutable_fs_info() = pb_fs_info;
                         }));

  AttrEntry attr;
  auto ctx = std::make_shared<Context>("service_stopped_test");
  const Status status = client.Lookup(ctx, 1, "file", attr);
  EXPECT_TRUE(status.ok()) << status.ToString();
  EXPECT_EQ(lookups, 2);
  // an rpc level resend to the same mds would succeed without a refresh
  EXPECT_EQ(refreshes, 1);

  client.Stop();
}

}  // namespace meta
}  // namespace vfs
}  // namespace client
}  // namespace dingofs
