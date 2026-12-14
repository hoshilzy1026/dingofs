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

#ifndef DINGOFS_CLIENT_SN_TYPES_H_
#define DINGOFS_CLIENT_SN_TYPES_H_

#include <cstdint>
#include <string>
#include <vector>

namespace dingofs {
namespace client {
namespace sn {

using Ino = uint64_t;
using SliceId = uint64_t;
using ChunkIdx = uint64_t;
using SeqNo = uint64_t;

inline constexpr Ino kRootIno = 1;

// Distinct internal error indicating a block declared present in MDS slice
// metadata could not be found in DAOS (must NEVER be silently zero-filled).
inline constexpr int kErrBlockMissing = -10001;

// Exact numeric values matching <daos_errno.h> (verified by static_assert in
// libdaos_transport.cc when WITH_LIBDAOS is enabled).
inline constexpr int kDerNoHdl = 1002;
inline constexpr int kDerNonexist = 1005;
inline constexpr int kDerUnreach = 1006;
inline constexpr int kDerTimedout = 1011;
inline constexpr int kDerExcluded = 1032;
inline constexpr int kDerStale = 2007;
inline constexpr int kDerCsum = 2021;

// P1-9: Rebuild pool/container/object handles ONLY on true handle invalidation
// (-DER_NO_HDL). On DAOS 2.6.5, DER_EVICTED is deprecated to DER_EXCLUDED
// (1032); EXCLUDED / STALE / TIMEDOUT / UNREACH must retry with backoff instead
// of triggering a reconnect storm during DAOS target rebuilds.
inline bool IsDaosHandleInvalidError(int rc) { return rc == -kDerNoHdl; }

// B2: Polling mode when I/O requests are in-flight on a shard reactor.
enum class PollMode : uint8_t {
  kLowLatency = 0,  // Spin DAOS_EQ_NOWAIT while inflight > 0; park when 0
  kPowerSave = 1,   // Blocking daos_eq_poll(1000 us) while inflight > 0
};

// B1-4: Supported fallocate modes requiring chunk/inode fence coordination.
enum class FallocateMode : uint8_t {
  kPunchHole = 0,
  kZeroRange = 1,
  kZeroRangeKeepSize = 2,
  kCollapseRange = 3,
};

enum class FileType : uint8_t {
  kFile = 0,
  kDir = 1,
  kSymlink = 2,
};

enum class XattrFlags : uint8_t {
  kCreateOrReplace = 0,
  kCreate = 1,
  kReplace = 2,
};

enum class FlockOp : uint8_t {
  kUnlock = 0,
  kShared = 1,
  kExclusive = 2,
};

inline constexpr int kAccessRead = 4;
inline constexpr int kAccessWrite = 2;
inline constexpr int kAccessExec = 1;

struct Slice {
  SliceId id{0};
  uint32_t pos{0};   // byte offset within chunk
  uint32_t size{0};  // total allocated slice byte length
  uint32_t off{0};   // valid byte offset within slice
  uint32_t len{0};   // valid byte length covered by this descriptor
  bool is_zero{false};
};

struct Attr {
  Ino ino{0};
  FileType type{FileType::kFile};
  uint64_t length{0};
  uint64_t version{0};
  uint64_t atime_ns{0};
  uint64_t mtime_ns{0};
  uint64_t ctime_ns{0};
  uint32_t mode{0644};
  uint32_t uid{0};
  uint32_t gid{0};
  uint32_t nlink{1};
};

struct DirEntry {
  std::string name;
  Ino ino{0};
  FileType type{FileType::kFile};
};

struct SetAttrReq {
  bool has_mode{false};
  uint32_t mode{0};
  bool has_uid{false};
  uint32_t uid{0};
  bool has_gid{false};
  uint32_t gid{0};
  bool has_size{false};
  uint64_t size{0};
  bool has_atime{false};
  uint64_t atime_ns{0};
  bool has_mtime{false};
  uint64_t mtime_ns{0};
};

struct PeerCred {
  uint32_t pid{0};
  uint32_t uid{0};
  uint32_t gid{0};
  std::vector<uint32_t> groups;
};

// Optional 5-stage QD=1 latency breakdown trace (disabled unless requested).
struct IoTrace {
  uint64_t t0_sdk_ns{0};
  uint64_t t1_pop_ns{0};
  uint64_t t2_shard_ns{0};
  uint64_t t_daos_submit_ns{0};
  uint64_t t3_daos_done_ns{0};
  uint64_t t4_cqe_ns{0};
  bool is_write{false};
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_TYPES_H_
