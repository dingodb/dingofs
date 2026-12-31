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

#include <gtest/gtest.h>

#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iterator>
#include <memory>
#include <string>

#include "blockcache/core/memory/buffer_view.h"
#include "blockcache/store/health.h"
#include "blockcache/store/layout.h"
#include "blockcache/store/local_filesystem.h"
#include "blockcache/utils/align.h"
#include "common/status.h"
#include "test/unit/blockcache/base/runtime.h"
#include "test/unit/blockcache/base/temp_dir.h"

namespace dingofs {
namespace blockcache {

namespace {

constexpr unsigned kShard = 0;

std::string ReadWholeFile(const std::string& path) {
  std::ifstream in(path, std::ios::binary);
  return {std::istreambuf_iterator<char>(in), std::istreambuf_iterator<char>()};
}

}  // namespace

class LocalFileSystemTest : public ::testing::Test {
 protected:
  // Writes `size` bytes at `offset` of a page-aligned buffer whose other
  // bytes are all 'S' (stale), and returns what the file then holds.
  std::string WriteBlock(uint32_t offset, uint32_t size) {
    std::unique_ptr<char, decltype(&std::free)> buffer(
        AlignedAlloc(offset + size + kIoAlign), &std::free);
    std::memset(buffer.get(), 'S',
                AlignUp<size_t>(offset + size + kIoAlign, kIoAlign));
    for (uint32_t i = 0; i < size; ++i) {
      buffer.get()[offset + i] = static_cast<char>('a' + (i % 26));
    }

    const std::string path = dir_.path() / "cache" / std::to_string(seq_++);
    const BufferView block(buffer.get() + offset, size);
    const Status status = RunOnShard(
        kShard, [&] { return fs_.WriteFile(path, BufferViews(&block, 1)); });
    EXPECT_TRUE(status.ok()) << status.ToString();
    return ReadWholeFile(path);
  }

  // `size` block bytes, then zeros up to the page boundary.
  static std::string Padded(uint32_t size) {
    std::string expected(AlignUp<uint32_t>(size, kIoAlign), '\0');
    for (uint32_t i = 0; i < size; ++i) {
      expected[i] = static_cast<char>('a' + (i % 26));
    }
    return expected;
  }

  ScopedRuntime runtime_;
  TempDir dir_;
  HealthChecker health_{DiskCacheLayout(dir_.path().string())};
  LocalFileSystem fs_{&health_};
  int seq_ = 0;
};

TEST_F(LocalFileSystemTest, WriteFile) {
  // an aligned buffer goes out with O_DIRECT, in whole pages: what pads the
  // last one is zeros, not the buffer's bytes past the block
  EXPECT_EQ(WriteBlock(0, 100), Padded(100));
  EXPECT_EQ(WriteBlock(0, kIoAlign + 100), Padded(kIoAlign + 100));
  EXPECT_EQ(WriteBlock(0, 2 * kIoAlign), Padded(2 * kIoAlign));

  // an unaligned one goes through the page cache, padded the same way
  EXPECT_EQ(WriteBlock(1, 100), Padded(100));
}

}  // namespace blockcache
}  // namespace dingofs
