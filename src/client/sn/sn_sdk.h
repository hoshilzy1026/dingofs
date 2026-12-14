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

#ifndef DINGOFS_CLIENT_SN_SN_SDK_H_
#define DINGOFS_CLIENT_SN_SN_SDK_H_

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "client/sn/shm_channel.h"
#include "client/sn/types.h"

namespace dingofs {
namespace client {
namespace sn {

struct ShmBuf {
  uint32_t pool_id{0};
  uint64_t offset{0};
  uint32_t size{0};
  void* ptr{nullptr};

  bool Valid() const noexcept { return ptr != nullptr && size > 0; }
};

// M2.1 Userspace SDK client over UDS + multi-segment memfd(MFD_HUGETLB) SHM
// rings. Features:
//  - Separate 4K control ring + elastic HugePage Arena via ADD_SEGMENT (no
//    mremap, preserving virtual addresses of existing segments).
//  - Leader-follower spin-then-eventfd CQ polling with POLLHUP detection.
//  - Global pthread_atfork handler: forked children detach inherited state
//    without touching parent's ring and lazily open fresh sessions.
//  - N7 reconnect: restores open file descriptors and replays ONLY strictly
//    idempotent read-only operations once; direct/append/mutating operations
//    never replay and return -EIO on mid-flight daemon loss.
class SnSdkClient {
 public:
  struct Config {
    std::string uds_path;
    size_t initial_segment_bytes{kDefaultSegmentBytes};
    size_t expand_segment_bytes{kDefaultSegmentBytes};
    bool prefer_hugepages{true};
    uint64_t hugepage_reserve_pages{kDefaultHugePageReserve};
    uint32_t cq_spin_us{200};
    uint32_t rpc_timeout_ms{10000};
    bool trace_latency{false};
  };

  explicit SnSdkClient(Config cfg);
  ~SnSdkClient();

  SnSdkClient(const SnSdkClient&) = delete;
  SnSdkClient& operator=(const SnSdkClient&) = delete;

  int Connect();
  void Close();
  bool IsConnected() const noexcept;

  // Arena segment allocator.
  int AllocShm(size_t size, ShmBuf* out);
  void FreeShm(const ShmBuf& buf);
  size_t SegmentCount() const;
  bool LastSegmentUsedHugePages() const;

  // Metadata & file handle APIs.
  int Ping();
  int Stat(Ino ino, Attr* out);
  int Fstat(uint32_t fd, Attr* out);
  int Lookup(Ino parent, const std::string& name, Attr* out);
  int Mkdir(Ino parent, const std::string& name, uint32_t mode,
            Attr* out = nullptr);
  int Create(Ino parent, const std::string& name, uint32_t mode,
             int posix_flags, uint32_t* out_fd, Attr* out_attr = nullptr);
  int Open(Ino ino, int posix_flags, uint32_t* out_fd);
  int CloseFd(uint32_t fd);
  int Unlink(Ino parent, const std::string& name);
  int Rmdir(Ino parent, const std::string& name);
  int Rename(Ino old_parent, const std::string& old_name, Ino new_parent,
             const std::string& new_name);
  int Link(Ino ino, Ino new_parent, const std::string& new_name,
           Attr* out = nullptr);
  int Symlink(Ino parent, const std::string& name, const std::string& target,
              Attr* out = nullptr);
  int Readlink(Ino ino, std::string* out);
  int Readdir(Ino dir, std::vector<DirEntry>* out);
  int SetAttr(Ino ino, const SetAttrReq& req, Attr* out = nullptr);
  int Truncate(Ino ino, uint64_t new_len);
  int Fallocate(uint32_t fd, FallocateMode mode, uint64_t off, uint64_t len);
  int Fsync(uint32_t fd);
  int Flock(uint32_t fd, FlockOp op, bool nonblock = false);

  int SetXattr(Ino ino, const std::string& name, const std::string& val,
               XattrFlags flags = XattrFlags::kCreateOrReplace);
  int GetXattr(Ino ino, const std::string& name, std::string* out);
  int RemoveXattr(Ino ino, const std::string& name);
  int ListXattr(Ino ino, std::vector<std::string>* out);

  // Zero-copy SHM I/O.
  int PreadShm(uint32_t fd, uint64_t offset, const ShmBuf& dst, uint32_t len,
               uint32_t* bytes_read = nullptr);
  int PwriteShm(uint32_t fd, uint64_t offset, const ShmBuf& src, uint32_t len,
                bool o_direct = false, bool o_sync = false,
                bool o_append = false, uint32_t* bytes_written = nullptr);

  // Convenience user-buffer I/O (copies via pooled ShmBuf).
  int Pread(uint32_t fd, uint64_t offset, void* dst, uint32_t len,
            uint32_t* bytes_read = nullptr);
  int Pwrite(uint32_t fd, uint64_t offset, const void* src, uint32_t len,
             bool o_direct = false, bool o_sync = false,
             uint32_t* bytes_written = nullptr);
  int WriteAppend(uint32_t fd, const void* src, uint32_t len,
                  bool o_direct = false, uint32_t* bytes_written = nullptr);

  // Metrics & test hooks.
  void ResetLatencyTrace();
  void DumpLatencyTrace(const char* label);
  uint64_t ReplayCount() const noexcept;
  uint64_t SessionId() const noexcept;
  ControlRingMem* RawRingForTest();
  int SubmitRawSqeForTest(const Sqe& sqe, Cqe* out_cqe);
  uint32_t ResolveDaemonFdForTest(uint32_t client_fd) const;
  void NotifyForkChild();

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_SN_SDK_H_
