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

#include <memory>
#include <vector>

#include "blockcache/infiniband/connection/plug.h"

namespace dingofs {
namespace blockcache {
namespace infiniband {

namespace {

class FakePlug final : public Pluggable {
 public:
  FakePlug(int id, std::vector<int>* unplugged)
      : id_(id), unplugged_(unplugged) {}

  void Unplug() override { unplugged_->push_back(id_); }

 private:
  int id_;
  std::vector<int>* unplugged_;
};

}  // namespace

class PlugTest : public ::testing::Test {
 protected:
  // the list is this thread's: leave it empty for whoever runs here next
  void TearDown() override { ThisPlugs().head = nullptr; }

  std::vector<int> unplugged_;
};

TEST_F(PlugTest, Destroy) {
  // a plug that dies plugged leaves the list
  std::make_unique<FakePlug>(1, &unplugged_)->Plug();
  ASSERT_EQ(ThisPlugs().head, nullptr);

  // wherever it sits in it
  FakePlug first(1, &unplugged_);
  auto middle = std::make_unique<FakePlug>(2, &unplugged_);
  FakePlug last(3, &unplugged_);
  first.Plug();
  middle->Plug();
  last.Plug();
  middle.reset();

  ThisPlugs().UnplugAll();
  EXPECT_EQ(unplugged_, (std::vector<int>{3, 1}));
  EXPECT_EQ(ThisPlugs().head, nullptr);
}

}  // namespace infiniband
}  // namespace blockcache
}  // namespace dingofs
