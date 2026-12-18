# Copyright (c) 2026 dingodb.com, Inc. All Rights Reserved
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

file(GLOB_RECURSE TEST_BLOCKCACHE_INFINIBAND_SRCS CONFIGURE_DEPENDS "*.cc")

add_library(test_blockcache_infiniband OBJECT
  ${TEST_BLOCKCACHE_INFINIBAND_SRCS}
)
target_compile_features(test_blockcache_infiniband PRIVATE cxx_std_20)

target_link_libraries(test_blockcache_infiniband
  ibverbs::ibverbs

  PROTO_OBJS

  blockcache_infiniband
  blockcache_net
  blockcache_core

  protobuf::libprotobuf
  ${TEST_DEPS_WITHOUT_MAIN}
)
