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

#ifndef DINGOFS_CLIENT_SN_MDS_LEASE_H_
#define DINGOFS_CLIENT_SN_MDS_LEASE_H_

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "client/sn/types.h"

namespace dingofs {
namespace client {
namespace sn {

// E4 + E5 + N5 + D2 + P0-10:
// High-priority client heartbeat + send-timestamp dynamic lease self-fencing +
// active file_session tracking + D2 3-step recovery monitor.
class MdsLeaseMonitor {
 public:
  struct Config {
    uint64_t mds_offline_period_ms{30000};
    uint64_t self_fence_ms{20000};
    uint64_t safety_margin_ms{5000};
    uint64_t heartbeat_interval_ms{5000};
    uint64_t compacted_slice_ttl_ms{180000};
    uint64_t reconcile_extra_margin_ms{30000};
    bool try_realtime_priority{true};
    int pin_cpu{-1};

    // E5: Deployment invariant check & dynamic reconciliation wait derivation.
    bool Validate() const noexcept {
      if (mds_offline_period_ms == 0 || self_fence_ms == 0) return false;
      if (heartbeat_interval_ms == 0) return false;
      if (self_fence_ms > mds_offline_period_ms) return false;
      if (mds_offline_period_ms - self_fence_ms < safety_margin_ms) {
        return false;
      }
      return true;
    }

    uint64_t ReconcileWaitMs() const noexcept {
      return mds_offline_period_ms + compacted_slice_ttl_ms +
             reconcile_extra_margin_ms;
    }
  };

  using HeartbeatDoneCb =
      std::function<void(int rc, uint64_t last_fs_version)>;
  using SendHeartbeatAsyncFn = std::function<void(
      const std::map<Ino, std::vector<std::string>>& sessions,
      HeartbeatDoneCb done)>;

  struct Hooks {
    SendHeartbeatAsyncFn send_heartbeat;
    std::function<void()> on_self_fence;
    std::function<bool()> on_recover_check_taken_over;
    std::function<void(bool taken_over)> on_recover_invalidate_uncommitted;
    std::function<int()> on_recover_alloc_fresh_range;
    std::function<void(bool taken_over)> on_recover_complete;
    std::function<void(uint64_t last_fs_version)> on_fs_version_update;
  };

  MdsLeaseMonitor(Config cfg, Hooks hooks);
  ~MdsLeaseMonitor();

  MdsLeaseMonitor(const MdsLeaseMonitor&) = delete;
  MdsLeaseMonitor& operator=(const MdsLeaseMonitor&) = delete;

  int Start();
  void Stop();

  // Synchronously checks whether the send-timestamp lease has expired and
  // trips self-fence if needed. Safe from any thread.
  bool CheckLeaseNow();

  // Forces immediate self-fence transition (used for partition simulation).
  void TriggerSelfFenceNow();

  void RegisterOpenSession(Ino ino, const std::string& session_id);
  void UnregisterOpenSession(Ino ino, const std::string& session_id);
  std::map<Ino, std::vector<std::string>> SnapshotOpenSessions() const;
  size_t OpenSessionCount() const;

  bool IsSelfFenced() const {
    return self_fenced_.load(std::memory_order_acquire);
  }
  uint64_t SelfFenceCount() const {
    return self_fence_count_.load(std::memory_order_relaxed);
  }
  uint64_t RecoveryCount() const {
    return recovery_count_.load(std::memory_order_relaxed);
  }
  uint64_t HeartbeatSuccessCount() const {
    return hb_ok_count_.load(std::memory_order_relaxed);
  }
  uint64_t StaleRepliesIgnored() const {
    return stale_replies_ignored_.load(std::memory_order_relaxed);
  }
  uint64_t LastOkSendMs() const {
    return last_ok_hb_send_ms_.load(std::memory_order_acquire);
  }
  const Config& config() const { return cfg_; }

  static uint64_t SteadyNowMs();

 private:
  void ThreadLoop();
  void DispatchHeartbeat(uint64_t now_ms);
  void OnHeartbeatDone(uint64_t send_ms, int rc, uint64_t last_fs_version);
  void TryRunRecovery(bool taken_over_override = false);

  Config cfg_;
  Hooks hooks_;

  mutable std::mutex sessions_mu_;
  std::map<Ino, std::vector<std::string>> open_sessions_;

  std::atomic<bool> running_{false};
  std::atomic<bool> stop_requested_{false};
  std::atomic<bool> self_fenced_{false};
  std::atomic<bool> recovering_{false};
  std::atomic<uint32_t> hb_inflight_{0};
  std::atomic<uint64_t> last_ok_hb_send_ms_{0};
  std::atomic<uint64_t> last_dispatch_ms_{0};
  std::atomic<uint64_t> last_fs_version_{0};
  std::atomic<uint64_t> self_fence_count_{0};
  std::atomic<uint64_t> recovery_count_{0};
  std::atomic<uint64_t> hb_ok_count_{0};
  std::atomic<uint64_t> stale_replies_ignored_{0};

  std::mutex fence_mu_;
  std::mutex recovery_mu_;
  std::thread thread_;
  std::thread recovery_thread_;
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_MDS_LEASE_H_
