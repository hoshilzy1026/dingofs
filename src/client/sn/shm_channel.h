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

#ifndef DINGOFS_CLIENT_SN_SHM_CHANNEL_H_
#define DINGOFS_CLIENT_SN_SHM_CHANNEL_H_

#include <atomic>
#include <cstddef>
#include <cstdint>
#include <string>
#include <vector>

#include "client/sn/types.h"

namespace dingofs {
namespace client {
namespace sn {

inline constexpr uint64_t kShmRingMagic = 0x44494E47534E5231ULL;
inline constexpr uint32_t kShmSqCapacity = 256;
inline constexpr uint32_t kShmCqCapacity = 256;
inline constexpr size_t kDefaultSegmentBytes = 2ULL * 1024 * 1024;
inline constexpr uint64_t kDefaultHugePageReserve = 8;

enum class ShmOp : uint16_t {
  kNone = 0,
  kRead = 1,
  kWrite = 2,
  kFsync = 3,
  kTruncate = 4,
  kFallocate = 5,
  kStat = 6,
  kFstat = 7,
  kOpen = 8,
  kClose = 9,
  kCreate = 10,
  kMkdir = 11,
  kRmdir = 12,
  kUnlink = 13,
  kRename = 14,
  kLink = 15,
  kSymlink = 16,
  kReadlink = 17,
  kReaddir = 18,
  kSetAttr = 19,
  kSetXattr = 20,
  kGetXattr = 21,
  kRemoveXattr = 22,
  kListXattr = 23,
  kFlock = 24,
  kLookup = 25,
  kPing = 26,
};

inline constexpr uint16_t kSqFlagDirect = 1U << 0;
inline constexpr uint16_t kSqFlagSync = 1U << 1;
inline constexpr uint16_t kSqFlagExcl = 1U << 2;
inline constexpr uint16_t kSqFlagAppend = 1U << 3;
inline constexpr uint16_t kSqFlagCreat = 1U << 4;
inline constexpr uint16_t kSqFlagRdOnly = 1U << 5;
inline constexpr uint16_t kSqFlagWrOnly = 1U << 6;
inline constexpr uint16_t kSqFlagRdWr = 1U << 7;
inline constexpr uint16_t kSqFlagReopen = 1U << 8;

struct alignas(64) Sqe {
  uint64_t req_id{0};
  uint16_t op{0};
  uint16_t flags{0};
  uint32_t fd{0};
  Ino ino{0};
  union {
    Ino parent2{0};
    uint64_t aux64;
  };
  uint64_t offset{0};
  uint32_t len{0};
  uint32_t pool_id{0};
  uint64_t seg_offset{0};
  uint32_t aux32_a{0};
  uint32_t aux32_b{0};
};
static_assert(sizeof(Sqe) == 64, "Sqe must fit in one cache line");

struct alignas(64) Cqe {
  uint64_t req_id{0};
  int32_t status{0};
  uint32_t bytes_done{0};
  Ino ino{0};
  uint64_t val64{0};
  uint32_t fd{0};
  uint32_t aux32{0};
};
static_assert(sizeof(Cqe) == 64, "Cqe must fit in one cache line");

// Control ring placed on its own 4K-backed memfd (separate budget from Arena).
struct alignas(4096) ControlRingMem {
  uint64_t magic{kShmRingMagic};
  uint32_t version{1};
  uint32_t sq_cap{kShmSqCapacity};
  uint32_t cq_cap{kShmCqCapacity};
  uint32_t reserved0{0};

  alignas(64) std::atomic<uint32_t> sq_head{0};
  alignas(64) std::atomic<uint32_t> sq_tail{0};
  alignas(64) std::atomic<uint32_t> sq_need_wakeup{0};

  alignas(64) std::atomic<uint32_t> cq_head{0};
  alignas(64) std::atomic<uint32_t> cq_tail{0};
  alignas(64) std::atomic<uint32_t> cq_need_wakeup{0};

  alignas(64) Sqe sq[kShmSqCapacity];
  alignas(64) Cqe cq[kShmCqCapacity];
};

enum class UdsCtrlType : uint32_t {
  kHello = 1,
  kHelloAck = 2,
  kAddSegment = 3,
  kAddSegmentAck = 4,
};

struct UdsCtrlMsg {
  uint32_t type{0};
  int32_t status{0};
  uint32_t pool_id{0};
  uint32_t flags{0};
  uint64_t size{0};
  uint64_t session_id{0};
};

struct MappedShmRegion {
  int fd{-1};
  void* addr{nullptr};
  size_t size{0};
  bool used_hugepages{false};

  MappedShmRegion() = default;
  ~MappedShmRegion();
  MappedShmRegion(const MappedShmRegion&) = delete;
  MappedShmRegion& operator=(const MappedShmRegion&) = delete;
  MappedShmRegion(MappedShmRegion&& o) noexcept;
  MappedShmRegion& operator=(MappedShmRegion&& o) noexcept;

  void Reset();
};

// P1-7: Kernel-authenticated UDS credentials (SO_PEERCRED + SO_PEERGROUPS).
int GetPeerCreds(int uds_fd, PeerCred* out);

// Returns current HugePages_Free count from /proc/meminfo (0 if unknown).
uint64_t ReadHugePagesFree();

// P1-5: Allocates control ring memfd (4K pages, separate from Arena quota).
int AllocControlRing(MappedShmRegion* out_region);

// P1-5 / P1-6: Allocates a memfd Arena segment (MFD_HUGETLB when free hugepages
// exceed `reserve_pages`, gracefully falling back to 4K anonymous memfd).
// Never resizes via mremap; callers append new segments for expansion.
int AllocMemfdSegment(size_t bytes, bool prefer_hugepages,
                      uint64_t reserve_pages, MappedShmRegion* out_region);

// Maps an fd received via SCM_RIGHTS.
int MapReceivedMemfd(int fd, size_t bytes, bool used_hugepages,
                     MappedShmRegion* out_region);

// UDS control message + SCM_RIGHTS helpers (with MSG_CMSG_CLOEXEC on recv).
int SendUdsCtrlMsg(int sock, const UdsCtrlMsg& msg, const int* fds,
                   size_t nfds);
int RecvUdsCtrlMsg(int sock, UdsCtrlMsg* msg, std::vector<int>* out_fds);

// Overflow-safe bounds check against mapped session segments.
bool ValidateSegmentBounds(const std::vector<MappedShmRegion>& segs,
                           uint32_t pool_id, uint64_t seg_offset,
                           uint64_t len);

// Packed SetAttr request wire struct (40 bytes).
struct alignas(8) ShmSetAttrWire {
  uint32_t mask{0};
  uint32_t mode{0};
  uint32_t uid{0};
  uint32_t gid{0};
  uint64_t size{0};
  uint64_t atime_ns{0};
  uint64_t mtime_ns{0};
};

inline constexpr uint32_t kSetAttrMode = 1U << 0;
inline constexpr uint32_t kSetAttrUid = 1U << 1;
inline constexpr uint32_t kSetAttrGid = 1U << 2;
inline constexpr uint32_t kSetAttrSize = 1U << 3;
inline constexpr uint32_t kSetAttrAtime = 1U << 4;
inline constexpr uint32_t kSetAttrMtime = 1U << 5;

// Wire encoding for Attr over SHM segment buffer (fixed 80 bytes).
struct alignas(8) ShmAttrWire {
  Ino ino{0};
  uint8_t type{0};
  uint8_t pad[7]{};
  uint64_t length{0};
  uint64_t version{0};
  uint64_t atime_ns{0};
  uint64_t mtime_ns{0};
  uint64_t ctime_ns{0};
  uint32_t mode{0};
  uint32_t uid{0};
  uint32_t gid{0};
  uint32_t nlink{0};
};
void EncodeAttrWire(const Attr& a, void* dst);
void DecodeAttrWire(const void* src, Attr* a);

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_SHM_CHANNEL_H_
