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

#ifndef DINGOFS_CLIENT_SN_DAEMON_LOCK_H_
#define DINGOFS_CLIENT_SN_DAEMON_LOCK_H_

#include <string>

namespace dingofs {
namespace client {
namespace sn {

// D5: Single-instance mutual exclusion per client_id via flock(LOCK_EX|LOCK_NB).
class DaemonLock {
 public:
  DaemonLock() = default;
  ~DaemonLock();

  DaemonLock(const DaemonLock&) = delete;
  DaemonLock& operator=(const DaemonLock&) = delete;

  // Acquires an exclusive non-blocking lock on `lock_path`.
  // Returns 0 on success, -EBUSY if another daemon holds it, or -errno.
  int Acquire(const std::string& lock_path);
  void Release();
  bool IsLocked() const noexcept { return fd_ >= 0; }
  const std::string& path() const noexcept { return path_; }

 private:
  int fd_{-1};
  std::string path_;
};

// P1-6: Logs a warning if FI_MR_CACHE_MONITOR is unset/disabled when libdaos
// RDMA runs with dynamically unmapped memfd segments.
bool CheckFiMrCacheMonitor(std::string* out_value = nullptr);

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_DAEMON_LOCK_H_
