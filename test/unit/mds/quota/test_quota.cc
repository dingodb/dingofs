// Copyright (c) 2024 dingodb.com, Inc. All Rights Reserved
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
// http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <cstdint>
#include <memory>
#include <string>
#include <unordered_map>

#include "common/const.h"
#include "gtest/gtest.h"
#include "mds/filesystem/filesystem.h"
#include "mds/filesystem/parent_memo.h"
#include "mds/quota/quota.h"
#include "mds/storage/dummy_storage.h"

namespace dingofs {
namespace mds {
namespace unit_test {
namespace {

QuotaEntry MakeQuota(int64_t max_bytes, int64_t max_inodes,
                     int64_t used_bytes = 0, int64_t used_inodes = 0,
                     uint64_t version = 1, const std::string& uuid = "quota",
                     uint64_t config_version = 0) {
  QuotaEntry quota;
  quota.set_max_bytes(max_bytes);
  quota.set_max_inodes(max_inodes);
  quota.set_used_bytes(used_bytes);
  quota.set_used_inodes(used_inodes);
  quota.set_uuid(uuid);
  quota.set_version(version);
  quota.set_create_time_ns(1);
  quota.set_config_version(config_version);
  return quota;
}

TEST(QuotaTest, RefreshKeepsNewerConfigWhenUsageSnapshotIsStale) {
  constexpr int64_t kGiB = int64_t{1} << 30;
  quota::Quota quota(1, 10, MakeQuota(2 * kGiB, 100, kGiB, 2, 2, "same", 2));

  // Usage flush prepared before the expansion: newer row version, older config.
  auto stale_flush = MakeQuota(kGiB, 100, kGiB + 4096, 3, 3, "same", 1);
  quota.Refresh(stale_flush, 0, "flush-fs-usage");

  auto accumulated = quota.GetAccumulatedQuota();
  EXPECT_EQ(accumulated.max_bytes(), 2 * kGiB);
  EXPECT_EQ(accumulated.max_inodes(), 100);
  EXPECT_EQ(accumulated.used_bytes(), kGiB + 4096);
  EXPECT_EQ(accumulated.used_inodes(), 3);
  EXPECT_EQ(accumulated.version(), 3u);
  EXPECT_EQ(accumulated.config_version(), 2u);
  EXPECT_TRUE(quota.Check(4096, 0));
}

TEST(QuotaTest, RefreshAcceptsStoreSnapshotWithEqualConfigVersion) {
  constexpr int64_t kGiB = int64_t{1} << 30;
  quota::Quota quota(1, 10, MakeQuota(kGiB, 100, kGiB, 2, 5, "same", 2));

  auto store_snapshot = MakeQuota(2 * kGiB, 100, kGiB, 2, 5, "same", 2);
  quota.Refresh(store_snapshot, 0, "load-fs-quota");

  auto accumulated = quota.GetAccumulatedQuota();
  EXPECT_EQ(accumulated.max_bytes(), 2 * kGiB);
  EXPECT_EQ(accumulated.used_bytes(), kGiB);
  EXPECT_TRUE(quota.Check(4096, 0));
}

TEST(QuotaTest, RefreshOlderSnapshotDoesNotDowngradeConfig) {
  constexpr int64_t kGiB = int64_t{1} << 30;
  quota::Quota quota(1, 10, MakeQuota(2 * kGiB, 100, kGiB, 2, 5, "same", 2));
  quota.UpdateUsage(128, 0, "write");
  auto usages = quota.GetUsage();
  ASSERT_EQ(usages.size(), 1u);

  auto older = MakeQuota(kGiB, 100, kGiB - 128, 2, 4, "same", 1);
  quota.Refresh(older, usages.back().time_ns(), "stale");

  EXPECT_TRUE(quota.GetUsage().empty());
  auto accumulated = quota.GetAccumulatedQuota();
  EXPECT_EQ(accumulated.max_bytes(), 2 * kGiB);
  EXPECT_EQ(accumulated.used_bytes(), kGiB);
  EXPECT_EQ(accumulated.config_version(), 2u);
}

TEST(QuotaSyncTest, TwoMdsConvergeAfterExpansion) {
  constexpr int64_t kGiB = int64_t{1} << 30;

  auto storage = DummyStorage::New();
  ASSERT_TRUE(storage->Init(""));

  FsInfoEntry fs_info_a;
  fs_info_a.set_fs_id(1);
  fs_info_a.set_fs_name("quota_sync_test_a");
  FsInfoEntry fs_info_b;
  fs_info_b.set_fs_id(1);
  fs_info_b.set_fs_name("quota_sync_test_b");
  auto fs_info_a_ptr = FsInfo::New(fs_info_a);
  auto fs_info_b_ptr = FsInfo::New(fs_info_b);

  ParentMemo parent_memo_a(1);
  ParentMemo parent_memo_b(1);
  auto processor_a = OperationProcessor::New(storage);
  auto processor_b = OperationProcessor::New(storage);
  ASSERT_TRUE(processor_a->Init());
  ASSERT_TRUE(processor_b->Init());

  quota::QuotaManager manager_a(fs_info_a_ptr, parent_memo_a, processor_a,
                                nullptr, nullptr);
  quota::QuotaManager manager_b(fs_info_b_ptr, parent_memo_b, processor_b,
                                nullptr, nullptr);
  ASSERT_TRUE(manager_a.Init());
  ASSERT_TRUE(manager_b.Init());

  Trace trace;
  QuotaEntry initial;
  initial.set_max_bytes(kGiB);
  initial.set_max_inodes(100);
  initial.set_used_inodes(1);
  ASSERT_TRUE(manager_a.SetFsQuota(trace, initial).ok());
  ASSERT_TRUE(manager_b.LoadQuota().ok());

  // Writer extends to 1 GiB on MDS A; dest inode creation is pending on MDS B.
  manager_a.UpdateFsUsage(kGiB, 1, "writer");
  ASSERT_TRUE(manager_a.FlushUsage().ok());
  manager_b.UpdateFsUsage(0, 1, "dest");
  ASSERT_TRUE(manager_b.LoadQuota().ok());
  EXPECT_FALSE(manager_b.CheckQuota(trace, kRootIno, 4096, 0));

  QuotaEntry expanded;
  expanded.set_max_bytes(2 * kGiB);
  expanded.set_max_inodes(100);
  ASSERT_TRUE(manager_a.SetFsQuota(trace, expanded).ok());

  QuotaEntry store_quota;
  ASSERT_TRUE(manager_a.GetFsQuota(trace, true, store_quota).ok());
  EXPECT_EQ(store_quota.version(), 3u);
  EXPECT_EQ(store_quota.config_version(), 2u);

  // Repeating the limits is not a config change.
  ASSERT_TRUE(manager_a.SetFsQuota(trace, expanded).ok());
  ASSERT_TRUE(manager_a.GetFsQuota(trace, true, store_quota).ok());
  EXPECT_EQ(store_quota.version(), 4u);
  EXPECT_EQ(store_quota.config_version(), 2u);

  // B flushes its pending inode delta after the expansion; the flush must keep
  // the new config rather than reviving the pre-expansion max_bytes.
  ASSERT_TRUE(manager_b.FlushUsage().ok());
  EXPECT_TRUE(manager_b.CheckQuota(trace, kRootIno, 4096, 0));

  manager_b.UpdateFsUsage(4096, 0, "dest-write");
  ASSERT_TRUE(manager_b.FlushUsage().ok());
  ASSERT_TRUE(manager_a.LoadQuota().ok());

  for (auto* manager : {&manager_a, &manager_b}) {
    QuotaEntry local_quota;
    ASSERT_TRUE(manager->GetFsQuota(trace, false, local_quota).ok());
    EXPECT_EQ(local_quota.max_bytes(), 2 * kGiB);
    EXPECT_EQ(local_quota.max_inodes(), 100);
    EXPECT_EQ(local_quota.used_bytes(), kGiB + 4096);
    EXPECT_EQ(local_quota.used_inodes(), 3);
    EXPECT_EQ(local_quota.config_version(), 2u);

    QuotaEntry persisted;
    ASSERT_TRUE(manager->GetFsQuota(trace, true, persisted).ok());
    EXPECT_EQ(persisted.max_bytes(), 2 * kGiB);
    EXPECT_EQ(persisted.used_bytes(), kGiB + 4096);
    EXPECT_EQ(persisted.used_inodes(), 3);
    EXPECT_EQ(persisted.config_version(), 2u);
  }

  processor_b->Stop();
  processor_a->Stop();
}
}  // namespace

TEST(QuotaTest, AccumulatedUsageParticipatesInLimitCheck) {
  quota::Quota quota(1, 10, MakeQuota(100, 10, 30, 2));

  EXPECT_TRUE(quota.Check(70, 8));
  EXPECT_FALSE(quota.Check(71, 0));
  EXPECT_FALSE(quota.Check(0, 9));

  quota.UpdateUsage(20, 3, "write");
  auto accumulated = quota.GetAccumulatedQuota();
  EXPECT_EQ(accumulated.used_bytes(), 50);
  EXPECT_EQ(accumulated.used_inodes(), 5);
  EXPECT_TRUE(quota.Check(50, 5));
  EXPECT_FALSE(quota.Check(51, 0));
  EXPECT_FALSE(quota.Check(0, 6));
}

TEST(QuotaTest, RefreshCompactsAcknowledgedDeltaUsage) {
  quota::Quota quota(1, 10, MakeQuota(1000, 100, 10, 1, 1, "same"));
  quota.UpdateUsage(7, 2, "write");

  auto usages = quota.GetUsage();
  ASSERT_EQ(usages.size(), 1u);

  auto refreshed = MakeQuota(1000, 100, 17, 3, 2, "same");
  quota.Refresh(refreshed, usages.back().time_ns(), "flush");

  EXPECT_TRUE(quota.GetUsage().empty());
  auto accumulated = quota.GetAccumulatedQuota();
  EXPECT_EQ(accumulated.used_bytes(), 17);
  EXPECT_EQ(accumulated.used_inodes(), 3);
  EXPECT_EQ(accumulated.version(), 2u);
}

TEST(DirQuotaMapTest, ChecksNearestAndAncestorQuotaByParentMemo) {
  ParentMemo parent_memo(1);
  parent_memo.Remeber(100, kRootIno);
  parent_memo.Remeber(200, 100);

  quota::DirQuotaMap quota_map(1, parent_memo, nullptr);
  quota_map.UpsertQuota(kRootIno, MakeQuota(1000, 3, 0, 1, 1, "root"), "root");
  quota_map.UpsertQuota(100, MakeQuota(100, 100, 30, 0, 1, "dir"), "dir");

  ASSERT_NE(quota_map.GetNearestQuota(200), nullptr);
  EXPECT_EQ(quota_map.GetNearestQuota(200)->INo(), 100u);
  EXPECT_TRUE(quota_map.CheckQuota(200, 70, 2));
  EXPECT_FALSE(quota_map.CheckQuota(200, 71, 0));
  EXPECT_FALSE(quota_map.CheckQuota(200, 0, 3));

  quota_map.UpdateUsage(200, 60, 1, "create");
  EXPECT_FALSE(quota_map.CheckQuota(200, 41, 0));
  EXPECT_FALSE(quota_map.CheckQuota(200, 0, 2));
}

TEST(DirQuotaMapTest, RefreshAddsUpdatesAndEventuallyDropsMissingQuota) {
  ParentMemo parent_memo(1);
  parent_memo.Remeber(100, kRootIno);
  quota::DirQuotaMap quota_map(1, parent_memo, nullptr);
  quota_map.UpsertQuota(100, MakeQuota(100, 10, 0, 0, 1, "old"), "old");

  std::unordered_map<Ino, QuotaEntry> refreshed;
  refreshed[200] = MakeQuota(200, 20, 1, 2, 1, "new");
  quota_map.Refresh(refreshed, "refresh");

  EXPECT_NE(quota_map.GetNearestQuota(100), nullptr);
  ASSERT_NE(quota_map.GetNearestQuota(200), nullptr);

  for (int i = 0; i < 30; ++i) {
    quota_map.Refresh(refreshed, "refresh");
  }

  EXPECT_EQ(quota_map.GetNearestQuota(100), nullptr);
  EXPECT_NE(quota_map.GetNearestQuota(200), nullptr);
}

}  // namespace unit_test
}  // namespace mds
}  // namespace dingofs
