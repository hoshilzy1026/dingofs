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

#ifndef DINGOFS_CLIENT_SN_SN_FUSE_H_
#define DINGOFS_CLIENT_SN_SN_FUSE_H_

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>

#include "client/sn/async_meta.h"
#include "client/sn/chunk_engine.h"
#include "client/sn/fuse_notify.h"
#include "client/sn/sn_daemon.h"
#include "client/sn/types.h"

namespace dingofs {
namespace client {
namespace sn {

// M2.2 Asynchronous libfuse3 low-level mount server backed directly by
// ChunkEngine + IAsyncMeta, paired with an independent nlookup > 0
// FuseNotifyWorker so SDK mutations remain strongly consistent on the host
// without ever blocking CoreReactor or FUSE request threads (N4 + D1).
class SnFuseServer {
 public:
  struct Config {
    std::string mountpoint;
    std::string fsname{"dingofs_sn"};
    bool allow_other{false};
    uint32_t max_threads{16};
    bool clone_fd{true};
    double attr_timeout_s{1.0};
    double entry_timeout_s{1.0};
    bool enable_keep_cache{true};
    bool enable_direct_io{false};
    uint32_t notify_workers{2};
    uint32_t notify_cqe_timeout_ms{50};
    uint32_t notify_retry_backoff_ms{5};
    bool trace_latency{false};
  };

  SnFuseServer(Config cfg, ChunkEngine* engine, IAsyncMeta* meta);
  ~SnFuseServer();

  SnFuseServer(const SnFuseServer&) = delete;
  SnFuseServer& operator=(const SnFuseServer&) = delete;

  int Start();
  void Stop();

  bool IsRunning() const noexcept {
    return running_.load(std::memory_order_acquire);
  }

  InodeLookupTracker* LookupTracker() noexcept;
  FuseNotifyWorker* NotifyWorker() noexcept;

  SnDaemon::AsyncInodeMutateHook MakeDaemonInodeMutateHook();
  SnDaemon::AsyncEntryMutateHook MakeDaemonEntryMutateHook();

  // Test hook to simulate slow FUSE readpage holding kernel page locks during T16.
  void SetReadpageTestDelayUs(uint32_t us);

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
  std::atomic<bool> running_{false};
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_SN_FUSE_H_
