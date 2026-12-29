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

file(GLOB_RECURSE TEST_BLOCKCACHE_UTILS_SRCS "*.cc")

add_library(test_blockcache_utils OBJECT
  ${TEST_BLOCKCACHE_UTILS_SRCS}
)
target_compile_features(test_blockcache_utils PRIVATE cxx_std_20)

target_link_libraries(test_blockcache_utils
  PROTO_OBJS

  blockcache_flags
  blockcache_utils
  blockcache_core

  protobuf::libprotobuf
  ${TEST_DEPS_WITHOUT_MAIN}
)

add_executable(test_daemonize_fork_fallback
  ${PROJECT_SOURCE_DIR}/src/blockcache/utils/daemonize.cc
  test_daemonize.cc
)
target_compile_features(test_daemonize_fork_fallback PRIVATE cxx_std_20)
target_compile_definitions(test_daemonize_fork_fallback PRIVATE
  DINGOFS_DAEMONIZE_FORCE_FORK_FALLBACK
)
target_link_libraries(test_daemonize_fork_fallback ${TEST_DEPS})
set_target_properties(test_daemonize_fork_fallback PROPERTIES
  RUNTIME_OUTPUT_DIRECTORY ${TEST_EXECUTABLE_OUTPUT_PATH}
)
