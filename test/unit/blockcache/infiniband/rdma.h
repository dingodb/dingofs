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

#ifndef DINGOFS_TEST_UNIT_BLOCKCACHE_INFINIBAND_RDMA_H_
#define DINGOFS_TEST_UNIT_BLOCKCACHE_INFINIBAND_RDMA_H_

#include <infiniband/verbs.h>

#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "blockcache/common/status.h"
#include "blockcache/core/reactor/coroutine.h"
#include "blockcache/infiniband/base/device.h"
#include "blockcache/infiniband/client/context.h"
#include "blockcache/infiniband/common/protocol.h"
#include "blockcache/infiniband/connection/connection.h"
#include "blockcache/infiniband/connection/poller.h"
#include "blockcache/infiniband/connection/queue_pairs.h"
#include "common/options/cache.h"

namespace dingofs {
namespace blockcache {
namespace infiniband {
namespace test {

// The first rdma device with an active port, "" if none.
inline const std::string& OpenRdmaDevice() {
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

using ConnectionPair = std::pair<ConnectionUPtr, ConnectionUPtr>;

// Two connections over this shard's infiniband context, each the other's
// peer. Neither is started.
inline StatusOr<ConnectionPair> ConnectLoopback() {
  const InfinibandContext* context = ThisInfinibandContext();
  StatusOr<QueuePairGroup> first =
      QueuePairGroup::Create(context->device, context->completion_queue.get());
  if (!first.ok()) {
    return first.status();
  }
  StatusOr<QueuePairGroup> second =
      QueuePairGroup::Create(context->device, context->completion_queue.get());
  if (!second.ok()) {
    return second.status();
  }

  const std::vector<QueuePairInfo> first_infos = first.value().GetInfos();
  const std::vector<QueuePairInfo> second_infos = second.value().GetInfos();
  Status status = first.value().ModifyToReady(second_infos);
  if (!status.ok()) {
    return status;
  }
  status = second.value().ModifyToReady(first_infos);
  if (!status.ok()) {
    return status;
  }

  const ConnectionOption option{
      .max_send_credits = static_cast<uint16_t>(Protocol::MsgRecvWr())};
  return ConnectionPair{
      std::make_unique<Connection>(std::move(first).value(),
                                   context->buffer_pool.get(), option),
      std::make_unique<Connection>(std::move(second).value(),
                                   context->buffer_pool.get(), option)};
}

// A handler that takes every message and gives its buffer straight back.
inline EventHandler Sink(Connection* conn) {
  return EventHandler{
      .on_message_received =
          [conn](ReceiveBuffer* buffer, const MessageView& /*message*/) {
            conn->ReleaseRecvBuffer(buffer);
            return Status::OK();
          },
  };
}

// Sends a message of `type` with no body over `conn`.
inline Future<Status> SendMessage(Connection* conn, MessageType type) {
  // a response spends no send credit, whatever `type` goes out as
  SendBuffer* buffer = co_await conn->AcquireSendBuffer(MessageType::kResponse);
  if (buffer == nullptr) {
    co_return Status::NetError("the connection is broken");
  }
  buffer->length =
      Protocol::EncodeMessage(MessageBuffer{buffer->data, buffer->capacity},
                              {.type = type}, /*body=*/nullptr);
  co_return conn->RDMASend(buffer);
}

// Keeps a task that reaps completions in place (PollCompletions) from being
// preempted, which makes it yield even at a ready future: raises the task
// quota to 100ms, and busy-polls, so no completion wakes an idle reactor
// through the io_uring. The pollers run at preemption ticks while a task
// yields in a loop, so a drain then takes up to a tick. Declare it after any
// FlagSaver and before the ScopedRuntime, which reads these when it starts.
struct InPlacePolling {
  InPlacePolling() {
    FLAGS_task_quota_us = 100 * 1000;
    FLAGS_poll_mode = true;
  }
};

// Reaps this shard's completions in place, without yielding, until none has
// come for 1ms (for 2ms to 20ms): the tasks they wake stay queued behind the
// caller. Under InPlacePolling.
inline void PollCompletions() {
  using Clock = std::chrono::steady_clock;
  InfinibandPoller* poller = ThisInfinibandContext()->poller.get();
  const Clock::time_point start = Clock::now();
  Clock::time_point last = start;
  for (Clock::time_point now = start;
       now - start < std::chrono::milliseconds(20); now = Clock::now()) {
    if (poller->Poll()) {
      last = now;
    } else if (now - last >= std::chrono::milliseconds(1) &&
               now - start >= std::chrono::milliseconds(2)) {
      break;
    }
  }
}

// Shuts `shutdown` (a callable returning Future<bool>: whether it is at
// rest) down again every millisecond until it is at rest, for up to 1s;
// returns whether it got there.
template <typename Shutdown>
Future<bool> ShutdownUntilAtRest(Shutdown shutdown) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(1);
  while (!co_await shutdown()) {
    if (std::chrono::steady_clock::now() >= deadline) {
      co_return false;
    }
    co_await Sleep(std::chrono::milliseconds(1));
  }
  co_return true;
}

}  // namespace test
}  // namespace infiniband
}  // namespace blockcache
}  // namespace dingofs

#endif  // DINGOFS_TEST_UNIT_BLOCKCACHE_INFINIBAND_RDMA_H_
