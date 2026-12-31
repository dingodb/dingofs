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

#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include <chrono>
#include <future>
#include <vector>

#include "client/vfs/metasystem/mds/chunk.h"
#include "common/options/client.h"

namespace dingofs {
namespace client {
namespace vfs {
namespace meta {
DECLARE_uint32(vfs_meta_chunk_fresh_time_s);

namespace test {

using namespace std::chrono_literals;

TEST(ReadChunkCacheTest, DeleteByInoRemovesOnlyTargetInode) {
  ReadChunkCache cache;
  ChunkEntry first;
  first.set_index(0);
  ChunkEntry second;
  second.set_index(1);

  cache.Put(1, first);
  cache.Put(1, second);
  cache.Put(2, first);
  cache.DeleteByIno(1);

  ChunkEntry out;
  EXPECT_FALSE(cache.Get(1, 0, out));
  EXPECT_FALSE(cache.Get(1, 1, out));
  EXPECT_TRUE(cache.Get(2, 0, out));
}

TEST(ReadChunkCacheTest, ZeroFreshTimeNeverHitsWithinSameSecond) {
  gflags::FlagSaver flags;
  FLAGS_vfs_meta_chunk_fresh_time_s = 0;
  ReadChunkCache cache;
  ChunkEntry chunk;
  cache.Put(1, chunk);
  EXPECT_FALSE(cache.Get(1, 0, chunk));
}

TEST(ReadChunkCacheTest, DeleteByInoMultipleChunksAndSizeAccurate) {
  gflags::FlagSaver flags;
  FLAGS_vfs_meta_clean_threshold_count = 0;
  ReadChunkCache cache;
  ChunkEntry chunk;
  cache.DeleteByIno(1);
  EXPECT_EQ(cache.Size(), 0u);
  for (uint32_t index : {0, 1, 2}) {
    chunk.set_index(index);
    cache.Put(1, chunk);
  }
  cache.Put(1, chunk);
  cache.Put(65, chunk);
  EXPECT_EQ(cache.Size(), 4u);
  cache.Delete(1, 1);
  cache.Delete(1, 1);
  EXPECT_EQ(cache.Size(), 3u);
  cache.DeleteByIno(1);
  EXPECT_EQ(cache.Size(), 1u);
  cache.DeleteByIno(65);
  cache.DeleteByIno(65);
  EXPECT_EQ(cache.Size(), 0u);
  cache.Put(1, chunk);
  cache.CleanExpired(UINT64_MAX);
  EXPECT_EQ(cache.Size(), 0u);
}

TEST(ChunkSetTest, MarkCommitedInvalidatesOnlyOnVersionJump) {
  auto set = ChunkSet::New(100, 1 << 20);
  for (uint32_t version : {2u, 3u}) {
    ChunkEntry entry;
    entry.set_index(version);
    entry.set_version(1);
    set->Put(entry, "test");
    auto chunk = set->Get(version);
    ASSERT_NE(chunk, nullptr);
    ASSERT_TRUE(chunk->IsCompleted());
    chunk->MarkCommited(version);
    EXPECT_EQ(chunk->IsCompleted(), version == 2u);
  }
}

TEST(ChunkSetTest, InvalidateReadCacheSkipsWhenUncommittedSlicesExist) {
  auto set = ChunkSet::New(100, 1 << 20);
  ChunkEntry entry;
  entry.set_version(1);
  set->Put(entry, "test");
  auto chunk0 = set->Get(0);
  entry.set_index(1);
  set->Put(entry, "test");
  auto chunk = set->Get(1);
  ASSERT_NE(chunk0, nullptr);
  ASSERT_TRUE(chunk0->IsCompleted());
  ASSERT_NE(chunk, nullptr);
  set->Append(1,
              {Slice{.id = 1, .size = 4096, .off = 0, .len = 4096, .pos = 0}});
  ASSERT_TRUE(set->HasStage());
  set->InvalidateReadCache(true);
  EXPECT_FALSE(chunk0->IsCompleted());
  EXPECT_TRUE(chunk->IsCompleted());
  EXPECT_TRUE(chunk->HasStage());

  set->TryCommitSlice(true);
  auto tasks = set->ListCommitTask();
  ASSERT_EQ(tasks.size(), 1u);
  ASSERT_TRUE(set->HasCommitting());
  set->InvalidateReadCache(true);
  EXPECT_TRUE(chunk->IsCompleted());

  entry.set_version(2);
  entry.set_just_descriptor(true);
  ASSERT_TRUE(set->FinishCommitTask(tasks.front(), {entry}).ok());
  tasks.front()->SetDone(Status::OK());
  set->InvalidateReadCache(true);
  EXPECT_FALSE(chunk->IsCompleted());
}

TEST(ChunkSetTest, FlushGuardDefersConcurrentWrites) {
  auto chunk_set = ChunkSet::New(100, 1 << 20);
  auto flush_guard = chunk_set->AcquireFlushGuard();

  std::promise<void> started;
  auto write = std::async(std::launch::async, [&]() {
    started.set_value();
    chunk_set->Append(
        0, {Slice{.id = 1, .size = 4096, .off = 0, .len = 4096, .pos = 0}});
  });

  started.get_future().wait();
  EXPECT_EQ(write.wait_for(20ms), std::future_status::timeout);
  EXPECT_FALSE(chunk_set->HasStage());

  flush_guard.unlock();

  EXPECT_EQ(write.wait_for(1s), std::future_status::ready);
  write.get();
  EXPECT_TRUE(chunk_set->HasStage());
}

TEST(ChunkSetTest, FlushGuardDefersWriteLengthUpdates) {
  auto chunk_set = ChunkSet::New(100, 1 << 20);
  auto flush_guard = chunk_set->AcquireFlushGuard();

  std::promise<void> started;
  auto write = std::async(std::launch::async, [&]() {
    started.set_value();
    chunk_set->SetLastWriteLength(0, 4096);
  });

  started.get_future().wait();
  EXPECT_EQ(write.wait_for(20ms), std::future_status::timeout);
  EXPECT_EQ(chunk_set->GetLastWriteLength(), 0);

  flush_guard.unlock();

  EXPECT_EQ(write.wait_for(1s), std::future_status::ready);
  write.get();
  EXPECT_EQ(chunk_set->GetLastWriteLength(), 4096);
}

TEST(ChunkSetTest, FlushCheckpointSurvivesResetAndHotUpgrade) {
  constexpr Ino kIno = 100;
  constexpr uint32_t kChunkSize = 1 << 20;

  auto chunk_set = ChunkSet::New(kIno, kChunkSize);
  chunk_set->InitFlushCheckpoint(4096);
  chunk_set->SetLastWriteLength(4096, 4096);
  // a later open must not move the target of writes already in progress
  chunk_set->InitFlushCheckpoint(8192);
  EXPECT_EQ(chunk_set->GetFlushCheckpoint(), 4096u);

  Json::Value dump;
  ASSERT_TRUE(chunk_set->Dump(dump));
  auto loaded = ChunkSet::New(kIno, kChunkSize);
  ASSERT_TRUE(loaded->Load(dump));
  EXPECT_EQ(loaded->GetFlushCheckpoint(), 4096u);

  // A dump from an older client has no checkpoint: never roll back on a guess.
  dump.removeMember("flush_checkpoint_length");
  auto loaded_old = ChunkSet::New(kIno, kChunkSize);
  ASSERT_TRUE(loaded_old->Load(dump));
  EXPECT_GE(loaded_old->GetFlushCheckpoint(), loaded_old->GetLastWriteLength());

  chunk_set->Reset();
  EXPECT_EQ(chunk_set->GetFlushCheckpoint(), 4096u);
}

}  // namespace test
}  // namespace meta
}  // namespace vfs
}  // namespace client
}  // namespace dingofs
