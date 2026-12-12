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

#include "client/sn/mds_lease.h"

#include <glog/logging.h>
#include <pthread.h>
#include <sched.h>

#include <algorithm>
#include <cerrno>
#include <chrono>

namespace dingofs {
namespace client {
namespace sn {

uint64_t MdsLeaseMonitor::SteadyNowMs() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

MdsLeaseMonitor::MdsLeaseMonitor(Config cfg, Hooks hooks)
    : cfg_(std::move(cfg)), hooks_(std::move(hooks)) {}

MdsLeaseMonitor::~MdsLeaseMonitor() { Stop(); }

int MdsLeaseMonitor::Start() {
  if (!cfg_.Validate()) {
    LOG(ERROR) << "Invalid MdsLeaseMonitor config: mds_offline_period_ms="
               << cfg_.mds_offline_period_ms
               << " self_fence_ms=" << cfg_.self_fence_ms
               << " safety_margin_ms=" << cfg_.safety_margin_ms;
    return -EINVAL;
  }
  if (running_.exchange(true, std::memory_order_acq_rel)) {
    return 0;
  }
  stop_requested_.store(false, std::memory_order_release);
  self_fenced_.store(false, std::memory_order_release);
  recovering_.store(false, std::memory_order_release);
  hb_inflight_.store(0, std::memory_order_release);
  last_ok_hb_send_ms_.store(SteadyNowMs(), std::memory_order_release);
  thread_ = std::thread([this]() { ThreadLoop(); });
  return 0;
}

void MdsLeaseMonitor::Stop() {
  stop_requested_.store(true, std::memory_order_release);
  if (thread_.joinable()) {
    thread_.join();
  }
  {
    std::lock_guard<std::mutex> rlock(recovery_mu_);
    if (recovery_thread_.joinable()) {
      recovery_thread_.join();
    }
  }
  running_.store(false, std::memory_order_release);
  // Drain any in-flight async heartbeat callbacks before returning so hooks_
  // referencing caller state cannot race teardown.
  for (int i = 0; i < 200; ++i) {
    if (hb_inflight_.load(std::memory_order_acquire) == 0 &&
        !recovering_.load(std::memory_order_acquire)) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
}

void MdsLeaseMonitor::RegisterOpenSession(Ino ino,
                                          const std::string& session_id) {
  std::lock_guard<std::mutex> lock(sessions_mu_);
  auto& vec = open_sessions_[ino];
  if (std::find(vec.begin(), vec.end(), session_id) == vec.end()) {
    vec.push_back(session_id);
  }
}

void MdsLeaseMonitor::UnregisterOpenSession(Ino ino,
                                            const std::string& session_id) {
  std::lock_guard<std::mutex> lock(sessions_mu_);
  auto it = open_sessions_.find(ino);
  if (it == open_sessions_.end()) return;
  auto& vec = it->second;
  vec.erase(std::remove(vec.begin(), vec.end(), session_id), vec.end());
  if (vec.empty()) {
    open_sessions_.erase(it);
  }
}

std::map<Ino, std::vector<std::string>>
MdsLeaseMonitor::SnapshotOpenSessions() const {
  std::lock_guard<std::mutex> lock(sessions_mu_);
  return open_sessions_;
}

size_t MdsLeaseMonitor::OpenSessionCount() const {
  std::lock_guard<std::mutex> lock(sessions_mu_);
  size_t total = 0;
  for (const auto& [ino, sids] : open_sessions_) {
    (void)ino;
    total += sids.size();
  }
  return total;
}

bool MdsLeaseMonitor::CheckLeaseNow() {
  if (self_fenced_.load(std::memory_order_acquire)) {
    return true;
  }
  const uint64_t now_ms = SteadyNowMs();
  const uint64_t last_send =
      last_ok_hb_send_ms_.load(std::memory_order_acquire);
  if (now_ms >= last_send && (now_ms - last_send) >= cfg_.self_fence_ms) {
    TriggerSelfFenceNow();
    return true;
  }
  return false;
}

void MdsLeaseMonitor::TriggerSelfFenceNow() {
  std::lock_guard<std::mutex> lock(fence_mu_);
  if (self_fenced_.load(std::memory_order_acquire)) {
    return;
  }
  self_fenced_.store(true, std::memory_order_release);
  self_fence_count_.fetch_add(1, std::memory_order_relaxed);
  LOG(WARNING) << "MdsLeaseMonitor tripped self-fence (mds_offline_period_ms="
               << cfg_.mds_offline_period_ms
               << ", self_fence_ms=" << cfg_.self_fence_ms << ")";
  if (hooks_.on_self_fence) {
    hooks_.on_self_fence();
  }
}

void MdsLeaseMonitor::ThreadLoop() {
  if (cfg_.pin_cpu >= 0) {
    cpu_set_t cpuset;
    CPU_ZERO(&cpuset);
    CPU_SET(static_cast<unsigned>(cfg_.pin_cpu), &cpuset);
    (void)::pthread_setaffinity_np(::pthread_self(), sizeof(cpuset), &cpuset);
  }
  if (cfg_.try_realtime_priority) {
    struct sched_param sp {};
    sp.sched_priority = 10;
    (void)::pthread_setschedparam(::pthread_self(), SCHED_FIFO, &sp);
  }

  const uint64_t tick_ms = std::min<uint64_t>(
      std::max<uint64_t>(cfg_.heartbeat_interval_ms / 4, 5), 100);
  uint64_t next_send_ms = SteadyNowMs();

  while (!stop_requested_.load(std::memory_order_acquire)) {
    const uint64_t now_ms = SteadyNowMs();
    CheckLeaseNow();

    const bool inflight_idle =
        hb_inflight_.load(std::memory_order_acquire) == 0;
    const uint64_t last_disp =
        last_dispatch_ms_.load(std::memory_order_acquire);
    const bool stale_probe_due =
        self_fenced_.load(std::memory_order_acquire) &&
        now_ms >= last_disp &&
        (now_ms - last_disp) >= cfg_.self_fence_ms;

    if (now_ms >= next_send_ms && (inflight_idle || stale_probe_due) &&
        !recovering_.load(std::memory_order_acquire)) {
      next_send_ms = now_ms + cfg_.heartbeat_interval_ms;
      DispatchHeartbeat(now_ms);
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(tick_ms));
  }
}

void MdsLeaseMonitor::DispatchHeartbeat(uint64_t now_ms) {
  if (!hooks_.send_heartbeat) {
    return;
  }
  last_dispatch_ms_.store(now_ms, std::memory_order_release);
  hb_inflight_.fetch_add(1, std::memory_order_acq_rel);
  auto sessions = SnapshotOpenSessions();
  hooks_.send_heartbeat(
      sessions, [this, now_ms](int rc, uint64_t last_fs_version) {
        OnHeartbeatDone(now_ms, rc, last_fs_version);
      });
}

void MdsLeaseMonitor::OnHeartbeatDone(uint64_t send_ms, int rc,
                                      uint64_t last_fs_version) {
  const uint64_t reply_ms = SteadyNowMs();
  if (rc == 0) {
    const uint64_t rtt_ms = (reply_ms >= send_ms) ? (reply_ms - send_ms) : 0;
    // E4: Lease validity is anchored strictly at send_ms. If a reply took >=
    // self_fence_ms to return, ignore it completely so stale replies cannot
    // prevent or falsely clear self-fencing.
    if (rtt_ms >= cfg_.self_fence_ms) {
      stale_replies_ignored_.fetch_add(1, std::memory_order_relaxed);
    } else {
      uint64_t prev = last_ok_hb_send_ms_.load(std::memory_order_acquire);
      while (send_ms > prev && !last_ok_hb_send_ms_.compare_exchange_weak(
                                   prev, send_ms, std::memory_order_acq_rel)) {
      }
      hb_ok_count_.fetch_add(1, std::memory_order_relaxed);
      if (last_fs_version != 0) {
        last_fs_version_.store(last_fs_version, std::memory_order_release);
        if (hooks_.on_fs_version_update) {
          hooks_.on_fs_version_update(last_fs_version);
        }
      }

      if (self_fenced_.load(std::memory_order_acquire) &&
          !stop_requested_.load(std::memory_order_acquire) &&
          !recovering_.exchange(true, std::memory_order_acq_rel)) {
        std::lock_guard<std::mutex> rlock(recovery_mu_);
        if (recovery_thread_.joinable()) {
          recovery_thread_.join();
        }
        if (!stop_requested_.load(std::memory_order_acquire)) {
          recovery_thread_ = std::thread([this]() { TryRunRecovery(); });
        } else {
          recovering_.store(false, std::memory_order_release);
        }
      }
    }
  }
  hb_inflight_.fetch_sub(1, std::memory_order_acq_rel);
}

void MdsLeaseMonitor::TryRunRecovery(bool) {
  struct ResetGuard {
    std::atomic<bool>* flag;
    ~ResetGuard() { flag->store(false, std::memory_order_release); }
  } guard{&recovering_};

  if (stop_requested_.load(std::memory_order_acquire)) {
    return;
  }

  // D2 3-step recovery protocol:
  // 1) Check if journal owner was taken over by another node.
  const bool taken_over = hooks_.on_recover_check_taken_over
                              ? hooks_.on_recover_check_taken_over()
                              : false;
  // 2) Treat all uncommitted slices as lost / record sticky EIO on affected
  //    inodes and stop touching old ranges if taken over.
  if (hooks_.on_recover_invalidate_uncommitted) {
    hooks_.on_recover_invalidate_uncommitted(taken_over);
  }
  // 3) Allocate a fresh slice_id range before resuming writes.
  if (hooks_.on_recover_alloc_fresh_range) {
    const int arc = hooks_.on_recover_alloc_fresh_range();
    if (arc != 0) {
      LOG(WARNING) << "D2 recovery alloc fresh range failed rc=" << arc;
      return;
    }
  }

  std::lock_guard<std::mutex> lock(fence_mu_);
  const uint64_t now_ms = SteadyNowMs();
  const uint64_t last_send =
      last_ok_hb_send_ms_.load(std::memory_order_acquire);
  if (now_ms >= last_send && (now_ms - last_send) < cfg_.self_fence_ms) {
    self_fenced_.store(false, std::memory_order_release);
    recovery_count_.fetch_add(1, std::memory_order_relaxed);
    if (hooks_.on_recover_complete) {
      hooks_.on_recover_complete(taken_over);
    }
  }
}

}  // namespace sn
}  // namespace client
}  // namespace dingofs
