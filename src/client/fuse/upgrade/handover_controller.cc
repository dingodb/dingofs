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

#include "client/fuse/upgrade/handover_controller.h"

#include <sys/vfs.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <thread>
#include <utility>

#include "client/fuse/upgrade/state_store.h"
#include "fmt/format.h"
#include "glog/logging.h"

namespace dingofs {
namespace client {
namespace fuse {

class HandoverController::HandoverRequestEvent {
 public:
  explicit HandoverRequestEvent(std::atomic<bool>& shutdown)
      : shutdown_(shutdown) {}

  void Reset() {
    std::lock_guard<std::mutex> lock(mutex_);
    notified_ = false;
    shutdown_.store(false);
  }

  bool Notify() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (shutdown_.load()) return false;
      notified_ = true;
    }
    cond_.notify_one();
    return true;
  }

  void Shutdown() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      shutdown_.store(true);
    }
    cond_.notify_all();
  }

  bool Wait() {
    std::unique_lock<std::mutex> lock(mutex_);
    cond_.wait(lock, [this]() { return notified_ || shutdown_.load(); });
    notified_ = false;
    return !shutdown_.load();
  }

 private:
  // Drain reads this flag without locking. All writes hold the wait mutex
  // so shutdown cannot race the transition from predicate check to sleep.
  std::atomic<bool>& shutdown_;
  std::mutex mutex_;
  std::condition_variable cond_;
  bool notified_{false};
};

namespace {

class StatfsWakeupLoop {
 public:
  void Start(const std::string& mountpoint, uint32_t interval_ms,
             HandoverOptions::StatfsWakeupFn wakeup_fn) {
    if (!wakeup_fn) {
      wakeup_fn = [](const std::string& mountpoint, const std::atomic<bool>&) {
        struct statfs buf;
        (void)statfs(mountpoint.c_str(), &buf);
      };
    }

    stop_ = std::make_shared<std::atomic<bool>>(false);
    auto stop = stop_;
    thread_ = std::thread(
        [stop, mountpoint, interval_ms, wakeup_fn = std::move(wakeup_fn)]() {
          while (!stop->load()) {
            // Drive a FUSE round-trip to pop a worker blocked in read() back to
            // the recv_paused check. pause_receive() does not wake a blocked
            // reader.
            wakeup_fn(mountpoint, *stop);
            std::this_thread::sleep_for(std::chrono::milliseconds(interval_ms));
          }
        });
  }

  void StopAndDetach() {
    Stop();
    if (thread_.joinable()) thread_.detach();
  }

  ~StatfsWakeupLoop() {
    Stop();
    if (thread_.joinable()) thread_.detach();
  }

 private:
  void Stop() {
    if (stop_) stop_->store(true);
  }

  std::shared_ptr<std::atomic<bool>> stop_;
  std::thread thread_;
};

}  // namespace

HandoverController::HandoverController(HandoverOptions options,
                                       HandoverPeer* peer,
                                       HandoverSession* session)
    : options_(std::move(options)),
      peer_(peer),
      session_(session),
      request_event_(std::make_unique<HandoverRequestEvent>(shutdown_)) {
  CHECK(peer_ != nullptr) << "handover peer must not be null";
  CHECK(session_ != nullptr) << "handover session must not be null";
}

HandoverController::~HandoverController() { Stop(); }

void HandoverController::SetCheckpoint(HandoverCheckpoint checkpoint) {
  std::lock_guard<std::mutex> lock(checkpoint_mutex_);
  checkpoint_ = std::move(checkpoint);
}

void HandoverController::Start() {
  if (started_) return;
  request_event_->Reset();
  started_.store(true);
  thread_ = std::thread(&HandoverController::Run, this);
}

void HandoverController::RequestStop() { request_event_->Shutdown(); }

void HandoverController::Stop() {
  RequestStop();
  if (thread_.joinable()) thread_.join();
  started_.store(false);
}

bool HandoverController::RequestHandover() {
  if (!started_.load() || shutdown_.load()) return false;
  return request_event_->Notify();
}

bool HandoverController::WaitForRequest() { return request_event_->Wait(); }

void HandoverController::Run() {
  while (WaitForRequest()) {
    // The UDS callback wakes us after fd transfer. Only a valid kPrepare
    // authorizes draining the session.
    if (!peer_->WaitHandoverPrepare()) {
      if (StopRequested()) return;
      LOG(ERROR) << "hot-upgrade: invalid handover request, keep serving";
      continue;
    }

    if (StopRequested()) {
      peer_->NotifyHandoverAbort();
      return;
    }

    // Reject an early request before pausing I/O if FuseOpInit has not
    // registered the checkpoint.
    bool has_checkpoint;
    {
      std::lock_guard<std::mutex> lock(checkpoint_mutex_);
      has_checkpoint = static_cast<bool>(checkpoint_);
    }

    if (!has_checkpoint) {
      LOG(ERROR) << "hot-upgrade: handover checkpoint not registered yet; "
                    "rejecting request, keep serving";
      peer_->NotifyHandoverAbort();
      continue;
    }

    LOG(INFO) << "hot-upgrade: begin controlled drain, new_pid: "
              << peer_->PeerPid();
    Status s = DrainSessionForHandover();
    if (!s.ok()) {
      AbortHandover(s);
      if (StopRequested()) return;
      continue;
    }

    // A session with all workers exiting can report a successful drain.
    // Check the session itself before authorizing irreversible teardown.
    if (StopRequested()) {
      AbortHandover(Status::Abort(ECANCELED, "shutdown during drain"));
      return;
    }
    if (!peer_->TryBeginCheckpoint()) {
      AbortHandover(Status::Abort(
          ECANCELED, "handover checkpoint authorization rejected"));
      if (StopRequested()) return;
      continue;
    }

    // A previously adopted mount must retain its provenance on rollback.
    auto& store = UpgradeStateStore::GetInstance();
    const auto prev_state = store.GetFuseState();
    store.UpdateFuseState(FuseUpgradeState::kFuseUpgradeOld);
    s = RunCheckpoint();
    if (!s.ok()) {
      store.UpdateFuseState(prev_state);
      AbortHandover(s);
      if (StopRequested()) return;
      continue;
    }

    CommitHandover();
    return;
  }
}

Status HandoverController::DrainSessionForHandover() {
  if (StopRequested()) return Status::Abort(ECANCELED, "shutdown before drain");
  session_->PauseReceive();

  StatfsWakeupLoop wakeup;
  wakeup.Start(options_.mountpoint, options_.statfs_interval_ms,
               options_.statfs_wakeup_fn);
  uint32_t remaining = options_.drain_timeout_ms;
  int rc = -1;
  while (!StopRequested()) {
    const auto slice = std::min(remaining, 200u);
    rc = session_->WaitDrained(slice);
    if (rc != -1 || remaining == slice) break;
    remaining -= slice;
  }

  // statfs may be queued behind the paused session until resume or takeover.
  // Joining here would deadlock both paths.
  wakeup.StopAndDetach();
  if (rc != 0) {
    if (StopRequested())
      return Status::Abort(ECANCELED, "shutdown during drain");
    return Status::Internal(
        fmt::format("wait_drained failed rc={} (0=ok, -1=timeout)", rc));
  }
  return Status::OK();
}

Status HandoverController::RunCheckpoint() {
  HandoverCheckpoint checkpoint;
  {
    std::lock_guard<std::mutex> lock(checkpoint_mutex_);
    checkpoint = checkpoint_;
  }
  if (!checkpoint) {
    return Status::InvalidParam(
        "hot-upgrade handover checkpoint is not registered");
  }
  return checkpoint();
}

void HandoverController::AbortHandover(const Status& status) {
  const pid_t new_pid = peer_->PeerPid();  // cleared by NotifyHandoverAbort
  peer_->NotifyHandoverAbort();
  session_->ResumeReceive();
  LOG(ERROR) << "hot-upgrade: abort handover, old process keeps serving, "
             << "new_pid: " << new_pid << ", status: " << status.ToString();
}

void HandoverController::CommitHandover() {
  // NotifyReadyToExit() sends kReadyToExit ONCE. We are past the checkpoint
  // here: the VFS is already stopped + dumped and cannot be resumed, so there
  // is no rollback if the new is gone or cannot receive the notification.
  //
  // On notify failure (new died after kPrepare or closed the UDS), log and exit
  // anyway: hanging forever holding a drained mount is worse than exiting, and
  // exiting lets the kernel abort the orphaned mount so a remount/restart can
  // recover. Do NOT loop-retry NotifyReadyToExit(): it would re-send
  // kReadyToExit, which the new reads only once. A stronger handover needs the
  // checkpoint to dump-without-teardown and wait for a post-load ACK.
  const pid_t new_pid = peer_->PeerPid();  // cleared by NotifyReadyToExit
  if (!peer_->NotifyReadyToExit()) {
    LOG(ERROR) << "hot-upgrade: failed to notify new after teardown; exiting "
                  "anyway, mount may be orphaned until remount, new_pid: "
               << new_pid;
  } else {
    LOG(INFO) << "hot-upgrade: new notified ready, exit session for handover, "
                 "new_pid: "
              << new_pid;
  }

  session_->Exit();
}

}  // namespace fuse
}  // namespace client
}  // namespace dingofs
