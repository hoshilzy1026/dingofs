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

#include "client/sn/daemon_lock.h"

#include <fcntl.h>
#include <glog/logging.h>
#include <sys/file.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstdlib>
#include <cstring>

namespace dingofs {
namespace client {
namespace sn {

DaemonLock::~DaemonLock() { Release(); }

int DaemonLock::Acquire(const std::string& lock_path) {
  if (fd_ >= 0) {
    return -EALREADY;
  }
  const int fd = ::open(lock_path.c_str(), O_CREAT | O_RDWR | O_CLOEXEC, 0600);
  if (fd < 0) {
    return -errno;
  }
  if (::flock(fd, LOCK_EX | LOCK_NB) != 0) {
    const int err = errno == EWOULDBLOCK ? -EBUSY : -errno;
    ::close(fd);
    return err;
  }
  if (::ftruncate(fd, 0) == 0) {
    char buf[32];
    const int n = std::snprintf(buf, sizeof(buf), "%ld\n",
                                static_cast<long>(::getpid()));
    if (n > 0) {
      ssize_t written = ::pwrite(fd, buf, static_cast<size_t>(n), 0);
      (void)written;
    }
  }
  fd_ = fd;
  path_ = lock_path;
  return 0;
}

void DaemonLock::Release() {
  if (fd_ >= 0) {
    ::close(fd_);
    fd_ = -1;
  }
  path_.clear();
}

bool CheckFiMrCacheMonitor(std::string* out_value) {
  const char* val = std::getenv("FI_MR_CACHE_MONITOR");
  if (val == nullptr || val[0] == '\0') {
    LOG(WARNING)
        << "FI_MR_CACHE_MONITOR is unset; libfabric MR cache invalidation on "
           "memfd munmap relies on OS uffd/memhooks monitor being active";
    if (out_value != nullptr) out_value->clear();
    return false;
  }
  if (out_value != nullptr) *out_value = val;
  if (std::strcmp(val, "disabled") == 0) {
    LOG(WARNING) << "FI_MR_CACHE_MONITOR=disabled";
    return false;
  }
  return true;
}

}  // namespace sn
}  // namespace client
}  // namespace dingofs
