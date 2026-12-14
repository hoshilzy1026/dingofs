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

#ifndef DINGOFS_CLIENT_SN_SN_DAEMON_H_
#define DINGOFS_CLIENT_SN_SN_DAEMON_H_

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <thread>

#include "client/sn/async_meta.h"
#include "client/sn/chunk_engine.h"
#include "client/sn/daemon_lock.h"
#include "client/sn/types.h"

namespace dingofs {
namespace client {
namespace sn {

// M2.1 Standalone Shared-Nothing Daemon hosting UDS + multi-segment memfd SHM
// sessions on top of ChunkEngine + IAsyncMeta, with D5 flock exclusion,
// SO_PEERCRED/SO_PEERGROUPS authentication, double-fetch protection, and
// refcounted session drain before memfd munmap.
class SnDaemon {
 public:
  using InodeMutateHook =
      std::function<void(Ino ino, uint64_t off, uint64_t len)>;
  using AsyncInodeMutateHook =
      std::function<void(Ino ino, int64_t off, int64_t len,
                         std::function<void()> on_ready)>;
  using AsyncEntryMutateHook =
      std::function<void(Ino parent, const std::string& name, Ino child_ino,
                         bool is_delete, std::function<void()> on_ready)>;

  struct Config {
    std::string uds_path;
    std::string lock_path;
    std::string client_id{"sn-daemon"};
    uint32_t busy_spin_us{200};
    uint32_t max_sqes_per_poll{32};
    int dispatch_cpu{-1};
    bool trace_latency{false};
    InodeMutateHook on_inode_mutated;
    AsyncInodeMutateHook on_inode_mutated_async;
    AsyncEntryMutateHook on_entry_mutated_async;
  };

  SnDaemon(Config cfg, ChunkEngine* engine, IAsyncMeta* meta);
  ~SnDaemon();

  SnDaemon(const SnDaemon&) = delete;
  SnDaemon& operator=(const SnDaemon&) = delete;

  int Start();
  void Stop();

  bool IsRunning() const noexcept { return running_.load(); }
  size_t ActiveSessionCount() const;
  uint64_t TotalDrainedSessions() const noexcept;
  uint64_t RejectedSqeCount() const noexcept;

  // Test hook to inspect whether a double-fetch override guard fires.
  void SetTestAfterPopDelayUs(uint32_t us);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
  std::atomic<bool> running_{false};
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_SN_DAEMON_H_
