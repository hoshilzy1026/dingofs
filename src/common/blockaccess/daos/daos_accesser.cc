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

#include "common/blockaccess/daos/daos_accesser.h"
#include "common/blockaccess/daos/daos_test_hooks.h"

#include <daos.h>
#include <daos_cont.h>
#include <daos_obj_class.h>
#include <daos_pool.h>
#include <daos_prop.h>
#include <glog/logging.h>

#ifdef __linux__
#include <pthread.h>
#include <sched.h>
#endif

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <limits>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace dingofs {
namespace blockaccess {

namespace {

const DaosClientOps kDefaultDaosClientOps = {
    .init = &daos_init,
    .fini = &daos_fini,
    .pool_connect = &daos_pool_connect,
    .pool_disconnect = &daos_pool_disconnect,
    .pool_query = &daos_pool_query,
    .cont_create = &daos_cont_create,
    .cont_destroy = &daos_cont_destroy,
    .cont_open = &daos_cont_open,
    .cont_close = &daos_cont_close,
    .cont_query = &daos_cont_query,
    .cont_set_attr = &daos_cont_set_attr,
    .cont_get_attr = &daos_cont_get_attr,
    .cont_del_attr = &daos_cont_del_attr,
    .obj_generate_oid = &daos_obj_generate_oid,
    .obj_open = &daos_obj_open,
    .obj_close = &daos_obj_close,
    .obj_update = &daos_obj_update,
    .obj_fetch = &daos_obj_fetch,
    .obj_punch_dkeys = &daos_obj_punch_dkeys,
    .obj_punch_akeys = &daos_obj_punch_akeys,
    .obj_query_key = &daos_obj_query_key,
    .eq_create = &daos_eq_create,
    .eq_destroy = &daos_eq_destroy,
    .eq_poll = &daos_eq_poll,
    .event_init = &daos_event_init,
    .event_fini = &daos_event_fini,
};

const DaosClientOps* g_daos_ops = &kDefaultDaosClientOps;

}  // namespace

const DaosClientOps* GetDefaultDaosClientOps() {
  return &kDefaultDaosClientOps;
}

const DaosClientOps* SetDaosClientOpsForTest(const DaosClientOps* ops) {
  const DaosClientOps* prev = g_daos_ops;
  g_daos_ops = (ops != nullptr) ? ops : &kDefaultDaosClientOps;
  return prev;
}

namespace {

constexpr daos_size_t kCellSize = 1;
// 64 inline iovecs handles 4 MiB blocks composed of 64 KiB VFS write-buffer
// pages with zero heap allocations and zero memcpy (RDMA scatter-gather).
constexpr size_t kInlineIovs = 64;
constexpr size_t kInlineKeyCap = 128;
constexpr size_t kOpPoolCap = 2048;  // power of 2
constexpr size_t kDkeySlice = 1048576;
constexpr char kDataAkey[] = "d";

std::string FormatUuidLower(const uuid_t u) {
  const auto* b = reinterpret_cast<const unsigned char*>(u);
  char buf[37];
  std::snprintf(
      buf, sizeof(buf),
      "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
      b[0], b[1], b[2], b[3], b[4], b[5], b[6], b[7], b[8], b[9], b[10], b[11],
      b[12], b[13], b[14], b[15]);
  return std::string(buf, 36);
}

std::string PieceKey(std::string_view key, size_t piece) {
  if (piece == 0) return std::string(key);
  std::string out;
  out.reserve(key.size() + 4);
  out.append(key);
  out.push_back('#');
  out.append(std::to_string(piece));
  return out;
}

inline size_t EffectiveSliceBytes(size_t slice_cfg) {
  return slice_cfg == 0 ? std::numeric_limits<size_t>::max() : slice_cfg;
}

bool SpansDkeySlices(size_t offset, size_t len, size_t slice_cfg) {
  if (slice_cfg == 0 || len <= 1) return false;
  const size_t first = offset / slice_cfg;
  const size_t last = (offset + len - 1) / slice_cfg;
  return first != last;
}

inline uint64_t SteadyNowNs() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

inline void CpuRelax() {
#if defined(__x86_64__) || defined(__i386__)
  __asm__ volatile("pause" ::: "memory");
#elif defined(__aarch64__)
  __asm__ volatile("yield" ::: "memory");
#endif
}

std::vector<int> GetAllowedCpus() {
  std::vector<int> cpus;
#ifdef __linux__
  cpu_set_t mask;
  CPU_ZERO(&mask);
  if (sched_getaffinity(0, sizeof(mask), &mask) == 0) {
    for (int i = 0; i < CPU_SETSIZE; ++i) {
      if (CPU_ISSET(i, &mask)) {
        cpus.push_back(i);
      }
    }
  }
#endif
  return cpus;
}

void PinCurrentThreadToCpu(int cpu) {
#ifdef __linux__
  if (cpu < 0) return;
  cpu_set_t mask;
  CPU_ZERO(&mask);
  CPU_SET(cpu, &mask);
  pthread_setaffinity_np(pthread_self(), sizeof(mask), &mask);
#else
  (void)cpu;
#endif
}

inline bool IsStaleHandleError(int rc) {
  return rc == -DER_EXCLUDED || rc == -DER_NO_HDL;
}

Status StatusFromDaos(int rc, bool missing_ok) {
  if (rc == 0) {
    return Status::OK();
  }
  const char* desc = d_errdesc(rc);
  if (rc == -DER_NONEXIST) {
    return missing_ok ? Status::OK() : Status::NotFound(ENOENT, desc);
  }
  if (rc == -DER_EXIST) {
    return Status::Exist(EEXIST, desc);
  }
  if (rc == -DER_NOSPACE) {
    return Status::NoSpace(ENOSPC, desc);
  }
  if (rc == -DER_NOMEM) {
    return Status::OutOfMemory(ENOMEM, desc);
  }
  if (rc == -DER_NO_PERM || rc == -DER_EP_RO) {
    return Status::NoPermission(EACCES, desc);
  }
  if (rc == -DER_NOTSUPPORTED || rc == -DER_NOSYS) {
    return Status::NotSupport(EOPNOTSUPP, desc);
  }
  if (rc == -DER_CANCELED || rc == -DER_SHUTDOWN) {
    return Status::Abort(desc);
  }
  if (rc == -DER_INVAL) {
    return Status::InvalidParam(EINVAL, desc);
  }
  if (rc == -DER_TIMEDOUT) {
    return Status::Timeout(ETIMEDOUT, desc);
  }
  if (IsStaleHandleError(rc)) {
    return Status::Stale(ESTALE, desc);
  }
  if (rc == -DER_UNREACH || rc == -DER_HG || rc == -DER_HG_FATAL) {
    return Status::NetError(EIO, desc);
  }
  return Status::IoError(EIO, desc);
}

inline void MurmurHash3_128(const void* data, size_t len, uint64_t seed,
                            uint64_t* out_lo, uint64_t* out_hi) {
  DaosMurmurHash3_128(data, len, seed, out_lo, out_hi);
}

template <typename T>
inline bool ParseUint(std::string_view sv, T* out) {
  if (sv.empty()) return false;
  const char* begin = sv.data();
  const char* end = begin + sv.size();
  auto [ptr, ec] = std::from_chars(begin, end, *out);
  return ec == std::errc() && ptr == end;
}

void DeterministicOid96(std::string_view key, uint64_t* lo, uint32_t* hi32) {
  const size_t slash = key.rfind('/');
  std::string_view base =
      (slash == std::string_view::npos) ? key : key.substr(slash + 1);

  if (base.size() > 6 && base.substr(0, 6) == "block_") {
    std::string_view rest = base.substr(6);
    const size_t sep = rest.find('_');
    if (sep != std::string_view::npos) {
      uint32_t t = 0;
      uint64_t idx = 0;
      if (ParseUint(rest.substr(0, sep), &t) &&
          ParseUint(rest.substr(sep + 1), &idx)) {
        *lo = idx + 1;
        *hi32 = t;
        return;
      }
    }
  }

  const size_t u1 = base.find('_');
  if (u1 != std::string_view::npos) {
    const size_t u2 = base.find('_', u1 + 1);
    if (u2 != std::string_view::npos &&
        base.find('_', u2 + 1) == std::string_view::npos) {
      uint64_t slice_id = 0;
      uint32_t block_index = 0;
      uint32_t block_size = 0;
      if (ParseUint(base.substr(0, u1), &slice_id) &&
          ParseUint(base.substr(u1 + 1, u2 - u1 - 1), &block_index) &&
          ParseUint(base.substr(u2 + 1), &block_size)) {
        *lo = (slice_id == 0 && block_index == 0) ? 1ULL : slice_id;
        *hi32 = block_index;
        return;
      }
    }
  }

  uint64_t h1 = 0, h2 = 0;
  MurmurHash3_128(key.data(), key.size(), 0x44414f53ULL, &h1, &h2);
  *lo = (h1 == 0 && static_cast<uint32_t>(h2) == 0) ? 1ULL : h1;
  *hi32 = static_cast<uint32_t>(h2);
}

inline uint64_t SplitMix64(uint64_t x) {
  x += 0x9e3779b97f4a7c15ULL;
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

inline uint64_t PackBenchKeyU64(std::string_view piece_key) {
  std::string_view base = piece_key;
  uint64_t piece = 0;
  const size_t hash_pos = base.rfind('#');
  if (hash_pos != std::string_view::npos) {
    uint64_t p = 0;
    if (ParseUint(base.substr(hash_pos + 1), &p)) {
      piece = p;
      base = base.substr(0, hash_pos);
    }
  }
  const size_t u_last = base.rfind('_');
  if (u_last != std::string_view::npos && u_last > 0) {
    uint64_t seq = 0;
    if (ParseUint(base.substr(u_last + 1), &seq)) {
      std::string_view head = base.substr(0, u_last);
      const size_t u_prev = head.rfind('_');
      if (u_prev != std::string_view::npos) {
        uint32_t tid = 0;
        if (ParseUint(head.substr(u_prev + 1), &tid)) {
          std::string_view prefix = head.substr(0, u_prev);
          size_t d_end = prefix.size();
          size_t d_beg = d_end;
          while (d_beg > 0 && prefix[d_beg - 1] >= '0' &&
                 prefix[d_beg - 1] <= '9') {
            --d_beg;
          }
          uint32_t cid = 0;
          if (d_beg < d_end &&
              ParseUint(prefix.substr(d_beg, d_end - d_beg), &cid)) {
            cid = (cid & 0x7FFU) + 1U;
          } else {
            uint64_t h1 = 0, h2 = 0;
            MurmurHash3_128(prefix.data(), prefix.size(), 0x434c4e54ULL, &h1,
                            &h2);
            cid = 2049U + static_cast<uint32_t>(h1 % 2047ULL);
          }
          const uint64_t client_tid =
              ((static_cast<uint64_t>(cid) & 0xFFFULL) << 12) |
              (static_cast<uint64_t>(tid) & 0xFFFULL);
          const uint64_t low40 =
              (piece == 0)
                  ? (seq & 0xFFFFFFFFFFULL)
                  : (((piece & 0xFULL) << 36) | (seq & 0xFFFFFFFFFULL));
          return (client_tid << 40) | low40;
        }
      }
    }
  }
  uint64_t h1 = 0, h2 = 0;
  MurmurHash3_128(piece_key.data(), piece_key.size(), 0x5536344bULL, &h1, &h2);
  return h1 == 0 ? 1ULL : h1;
}

inline uint64_t FastShardHash(std::string_view key) {
  uint64_t h1 = 0, h2 = 0;
  MurmurHash3_128(key.data(), key.size(), 0x53485244ULL, &h1, &h2);
  return h1;
}

struct InlineSgl {
  d_iov_t inline_iovs[kInlineIovs]{};
  std::vector<d_iov_t> extra_iovs;
  d_sg_list_t sgl{};

  void SetPayload(const PutPayload& payload) {
    const auto& segs = payload.Segments();
    const size_t n = segs.size();
    if (n <= kInlineIovs) {
      for (size_t i = 0; i < n; ++i) {
        d_iov_set(&inline_iovs[i], const_cast<char*>(segs[i].data),
                  segs[i].size);
      }
      sgl.sg_nr = static_cast<uint32_t>(n);
      sgl.sg_nr_out = 0;
      sgl.sg_iovs = (n == 0) ? nullptr : inline_iovs;
    } else {
      extra_iovs.resize(n);
      for (size_t i = 0; i < n; ++i) {
        d_iov_set(&extra_iovs[i], const_cast<char*>(segs[i].data),
                  segs[i].size);
      }
      sgl.sg_nr = static_cast<uint32_t>(n);
      sgl.sg_nr_out = 0;
      sgl.sg_iovs = extra_iovs.data();
    }
  }

  void SetSingleBuffer(char* buf, size_t len) {
    d_iov_set(&inline_iovs[0], buf, len);
    sgl.sg_nr = 1;
    sgl.sg_nr_out = 0;
    sgl.sg_iovs = inline_iovs;
  }

  void SetPayloadRange(const PutPayload& payload, size_t offset, size_t len) {
    d_iov_t iovs[kInlineIovs];
    size_t n = 0;
    size_t skip = offset;
    size_t need = len;
    for (const auto& seg : payload.Segments()) {
      if (need == 0) break;
      if (skip >= seg.size) {
        skip -= seg.size;
        continue;
      }
      const size_t take = std::min(need, seg.size - skip);
      if (n < kInlineIovs) {
        d_iov_set(&iovs[n], const_cast<char*>(seg.data + skip), take);
      }
      ++n;
      need -= take;
      skip = 0;
    }
    CHECK_EQ(need, 0u);
    if (n <= kInlineIovs) {
      for (size_t i = 0; i < n; ++i) inline_iovs[i] = iovs[i];
      sgl.sg_nr = static_cast<uint32_t>(n);
      sgl.sg_nr_out = 0;
      sgl.sg_iovs = (n == 0) ? nullptr : inline_iovs;
      return;
    }
    extra_iovs.clear();
    extra_iovs.reserve(n);
    skip = offset;
    need = len;
    for (const auto& seg : payload.Segments()) {
      if (need == 0) break;
      if (skip >= seg.size) {
        skip -= seg.size;
        continue;
      }
      const size_t take = std::min(need, seg.size - skip);
      d_iov_t iov{};
      d_iov_set(&iov, const_cast<char*>(seg.data + skip), take);
      extra_iovs.push_back(iov);
      need -= take;
      skip = 0;
    }
    sgl.sg_nr = static_cast<uint32_t>(extra_iovs.size());
    sgl.sg_nr_out = 0;
    sgl.sg_iovs = extra_iovs.data();
  }
};

// Vyukov bounded lock-free MPMC ring buffer for ABA-free Op recycling.
template <typename T, size_t Cap>
class BoundedFreeRing {
  static_assert((Cap & (Cap - 1)) == 0, "Cap must be power of 2");

 public:
  BoundedFreeRing() {
    for (size_t i = 0; i < Cap; ++i) {
      cells_[i].seq.store(i, std::memory_order_relaxed);
      cells_[i].val = nullptr;
    }
  }

  bool Push(T* val) {
    size_t pos = enq_pos_.load(std::memory_order_relaxed);
    for (;;) {
      Cell& cell = cells_[pos & (Cap - 1)];
      size_t seq = cell.seq.load(std::memory_order_acquire);
      intptr_t diff = static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos);
      if (diff == 0) {
        if (enq_pos_.compare_exchange_weak(pos, pos + 1,
                                           std::memory_order_relaxed)) {
          cell.val = val;
          cell.seq.store(pos + 1, std::memory_order_release);
          return true;
        }
      } else if (diff < 0) {
        return false;  // full
      } else {
        pos = enq_pos_.load(std::memory_order_relaxed);
      }
    }
  }

  T* Pop() {
    size_t pos = deq_pos_.load(std::memory_order_relaxed);
    for (;;) {
      Cell& cell = cells_[pos & (Cap - 1)];
      size_t seq = cell.seq.load(std::memory_order_acquire);
      intptr_t diff =
          static_cast<intptr_t>(seq) - static_cast<intptr_t>(pos + 1);
      if (diff == 0) {
        if (deq_pos_.compare_exchange_weak(pos, pos + 1,
                                           std::memory_order_relaxed)) {
          T* val = cell.val;
          cell.seq.store(pos + Cap, std::memory_order_release);
          return val;
        }
      } else if (diff < 0) {
        return nullptr;  // empty
      } else {
        pos = deq_pos_.load(std::memory_order_relaxed);
      }
    }
  }

 private:
  struct alignas(64) Cell {
    std::atomic<size_t> seq{0};
    T* val{nullptr};
  };
  Cell cells_[Cap];
  alignas(64) std::atomic<size_t> enq_pos_{0};
  alignas(64) std::atomic<size_t> deq_pos_{0};
};

enum class DaosMode : uint8_t {
  kArray = 0,
  kShardedObj = 1,
};

enum class DaosDkeyMode : uint8_t {
  kIndependent = 0,
  kBucket = 1,
};

enum class DaosIodType : uint8_t {
  kArray = 0,
  kSingle = 1,
};

enum class DaosAkeyEncoding : uint8_t {
  kString = 0,
  kU64Seq = 1,
  kU64SplitMix64 = 2,
};

int ReadContUserAttr(daos_handle_t coh, const char* attr_name,
                     std::string* out_val) {
  const char* names[1] = {attr_name};
  void* bufs[1] = {nullptr};
  size_t sizes[1] = {0};
  int rc = g_daos_ops->cont_get_attr(coh, 1, names, bufs, sizes, nullptr);
  if (rc != 0) return rc;
  std::string val(sizes[0], '\0');
  if (sizes[0] > 0) {
    bufs[0] = val.data();
    rc = g_daos_ops->cont_get_attr(coh, 1, names, bufs, sizes, nullptr);
    if (rc != 0) return rc;
  }
  *out_val = std::move(val);
  return 0;
}

int WriteContUserAttr(daos_handle_t coh, const char* name,
                      std::string_view val) {
  const char* names[1] = {name};
  const void* vals[1] = {val.data()};
  const size_t sizes[1] = {val.size()};
  return g_daos_ops->cont_set_attr(coh, 1, names, vals, sizes, nullptr);
}

int DeleteContUserAttr(daos_handle_t coh, const char* name) {
  const char* names[1] = {name};
  int rc = g_daos_ops->cont_del_attr(coh, 1, names, nullptr);
  return rc == -DER_NONEXIST ? 0 : rc;
}

uint64_t CsumStrToDaosProp(const std::string& csum) {
  if (csum == "crc16") return DAOS_PROP_CO_CSUM_CRC16;
  if (csum == "crc32") return DAOS_PROP_CO_CSUM_CRC32;
  if (csum == "crc64") return DAOS_PROP_CO_CSUM_CRC64;
  if (csum == "adler32") return DAOS_PROP_CO_CSUM_ADLER32;
  return DAOS_PROP_CO_CSUM_OFF;
}

// Process-wide singleton managing reference-counted daos_init/daos_fini and
// shared Pool / Container handles across multi-FS processes (dingo-mds GC,
// dingo-cache, multi-mount SDK clients).
class DaosRuntime {
 public:
  // Reference-counted handle leases enforce libdaos's strict reverse teardown
  // order (oh -> coh -> poh -> daos_fini). Even during concurrent hot
  // reconnects across multiple filesystems sharing a PoolConn, an evicted coh
  // is never closed until every child shard oh opened from it is closed, and an
  // evicted poh is never disconnected until every child coh opened from it is
  // closed (avoiding -DER_BUSY leaks in client daos_hhash).
  struct PoolHdlLease {
    daos_handle_t poh{DAOS_HDL_INVAL};
    bool owns_daos_ref{false};

    PoolHdlLease(daos_handle_t h, bool owns_ref)
        : poh(h), owns_daos_ref(owns_ref) {}
    PoolHdlLease(const PoolHdlLease&) = delete;
    PoolHdlLease& operator=(const PoolHdlLease&) = delete;

    ~PoolHdlLease() {
      if (!daos_handle_is_inval(poh)) {
        int rc = g_daos_ops->pool_disconnect(poh, nullptr);
        if (rc != 0) {
          LOG(WARNING) << "daos_pool_disconnect failed: " << d_errdesc(rc);
        }
        poh = DAOS_HDL_INVAL;
      }
      if (owns_daos_ref) {
        DaosRuntime::Instance().ReleaseDaos();
      }
    }
  };

  struct ContHdlLease {
    std::shared_ptr<PoolHdlLease> pool_lease;
    daos_handle_t coh{DAOS_HDL_INVAL};

    ContHdlLease(std::shared_ptr<PoolHdlLease> parent, daos_handle_t h)
        : pool_lease(std::move(parent)), coh(h) {}
    ContHdlLease(const ContHdlLease&) = delete;
    ContHdlLease& operator=(const ContHdlLease&) = delete;

    ~ContHdlLease() {
      if (!daos_handle_is_inval(coh)) {
        int rc = g_daos_ops->cont_close(coh, nullptr);
        if (rc != 0) {
          LOG(WARNING) << "daos_cont_close failed: " << d_errdesc(rc);
        }
        coh = DAOS_HDL_INVAL;
      }
      pool_lease.reset();
    }
  };

  struct PoolConn {
    std::string sys;
    std::string pool_arg;
    std::string pool_uuid;
    std::shared_mutex mu;
    daos_handle_t poh{DAOS_HDL_INVAL};
    std::shared_ptr<PoolHdlLease> lease;
    std::atomic<uint64_t> gen{1};
    int refs{0};
  };

  struct ContConn {
    std::shared_ptr<PoolConn> pool;
    std::string cont_arg;
    std::string cont_uuid;
    std::shared_mutex mu;
    daos_handle_t coh{DAOS_HDL_INVAL};
    std::shared_ptr<ContHdlLease> lease;
    std::atomic<uint64_t> gen{1};
    int refs{0};
  };

  static DaosRuntime& Instance() {
    static DaosRuntime* inst = new DaosRuntime();
    return *inst;
  }

  int AcquireDaos() {
    std::lock_guard<std::mutex> lock(mu_);
    return AcquireDaosLocked();
  }

  void ReleaseDaos() {
    std::lock_guard<std::mutex> lock(mu_);
    ReleaseDaosLocked();
  }

  int AcquirePool(const std::string& sys, const std::string& pool,
                  std::shared_ptr<PoolConn>* out) {
    std::lock_guard<std::mutex> lock(mu_);
    const std::string key = sys + '\0' + pool;
    auto it = pools_by_key_.find(key);
    if (it != pools_by_key_.end()) {
      ++it->second->refs;
      *out = it->second;
      return 0;
    }

    int rc = AcquireDaosLocked();
    if (rc != 0) return rc;

    daos_handle_t poh = DAOS_HDL_INVAL;
    daos_pool_info_t pinfo{};
    pinfo.pi_bits = 0;
    const char* sys_c = sys.empty() ? nullptr : sys.c_str();
    rc = g_daos_ops->pool_connect(pool.c_str(), sys_c, DAOS_PC_RW, &poh, &pinfo,
                                  nullptr);
    if (rc != 0) {
      ReleaseDaosLocked();
      return rc;
    }

    const std::string uuid_str = FormatUuidLower(pinfo.pi_uuid);
    const std::string uuid_key = sys + '\0' + uuid_str;
    auto uit = pools_by_key_.find(uuid_key);
    if (uit != pools_by_key_.end()) {
      // Already connected under UUID/label alias: reuse single poh!
      g_daos_ops->pool_disconnect(poh, nullptr);
      ReleaseDaosLocked();
      ++uit->second->refs;
      pools_by_key_[key] = uit->second;
      *out = uit->second;
      return 0;
    }

    auto conn = std::make_shared<PoolConn>();
    conn->sys = sys;
    conn->pool_arg = pool;
    conn->pool_uuid = uuid_str;
    conn->poh = poh;
    conn->lease = std::make_shared<PoolHdlLease>(poh, /*owns_ref=*/true);
    conn->refs = 1;
    pools_by_key_[key] = conn;
    pools_by_key_[uuid_key] = conn;
    *out = std::move(conn);
    return 0;
  }

  void ReleasePool(std::shared_ptr<PoolConn> conn) {
    if (!conn) return;
    std::shared_ptr<PoolHdlLease> retired_lease;
    {
      std::lock_guard<std::mutex> lock(mu_);
      if (--conn->refs > 0) return;

      for (auto it = pools_by_key_.begin(); it != pools_by_key_.end();) {
        if (it->second == conn) {
          it = pools_by_key_.erase(it);
        } else {
          ++it;
        }
      }
      conn->poh = DAOS_HDL_INVAL;
      retired_lease = std::move(conn->lease);
    }
    retired_lease.reset();
  }

  int AcquireContainer(const std::shared_ptr<PoolConn>& pool,
                       const std::string& container,
                       std::shared_ptr<ContConn>* out) {
    std::lock_guard<std::mutex> lock(mu_);
    const std::string prefix = pool->sys + '\0' + pool->pool_uuid + '\0';
    const std::string key = prefix + container;
    auto it = conts_by_key_.find(key);
    if (it != conts_by_key_.end()) {
      ++it->second->refs;
      ++pool->refs;
      *out = it->second;
      return 0;
    }

    daos_handle_t coh = DAOS_HDL_INVAL;
    daos_cont_info_t cinfo{};
    int rc = g_daos_ops->cont_open(pool->poh, container.c_str(), DAOS_COO_RW,
                                   &coh, &cinfo, nullptr);
    if (rc != 0) {
      return rc;
    }

    const std::string cuuid = FormatUuidLower(cinfo.ci_uuid);
    const std::string uuid_key = prefix + cuuid;
    auto uit = conts_by_key_.find(uuid_key);
    if (uit != conts_by_key_.end()) {
      g_daos_ops->cont_close(coh, nullptr);
      ++uit->second->refs;
      ++pool->refs;
      conts_by_key_[key] = uit->second;
      *out = uit->second;
      return 0;
    }

    ++pool->refs;
    auto conn = std::make_shared<ContConn>();
    conn->pool = pool;
    conn->cont_arg = container;
    conn->cont_uuid = cuuid;
    conn->coh = coh;
    conn->lease = std::make_shared<ContHdlLease>(pool->lease, coh);
    conn->refs = 1;
    conts_by_key_[key] = conn;
    conts_by_key_[uuid_key] = conn;
    *out = std::move(conn);
    return 0;
  }

  void ReleaseContainer(std::shared_ptr<ContConn> conn) {
    if (!conn) return;
    std::shared_ptr<ContHdlLease> retired_lease;
    std::shared_ptr<PoolConn> pool_to_rel;
    {
      std::lock_guard<std::mutex> lock(mu_);
      pool_to_rel = conn->pool;
      if (--conn->refs == 0) {
        for (auto it = conts_by_key_.begin(); it != conts_by_key_.end();) {
          if (it->second == conn) {
            it = conts_by_key_.erase(it);
          } else {
            ++it;
          }
        }
        conn->coh = DAOS_HDL_INVAL;
        retired_lease = std::move(conn->lease);
      }
    }
    retired_lease.reset();
    if (pool_to_rel) {
      ReleasePool(std::move(pool_to_rel));
    }
  }

  std::shared_ptr<ContHdlLease> SnapshotContainerLease(
      const std::shared_ptr<ContConn>& cont, uint64_t* out_pool_gen,
      uint64_t* out_cont_gen) {
    std::lock_guard<std::mutex> lock(mu_);
    if (!cont) return nullptr;
    if (out_pool_gen != nullptr && cont->pool) {
      *out_pool_gen = cont->pool->gen.load(std::memory_order_acquire);
    }
    if (out_cont_gen != nullptr) {
      *out_cont_gen = cont->gen.load(std::memory_order_acquire);
    }
    return cont->lease;
  }

  int ReconnectHandles(const std::shared_ptr<PoolConn>& pool,
                       const std::shared_ptr<ContConn>& cont,
                       uint64_t expected_pool_gen = 0,
                       uint64_t expected_cont_gen = 0) {
    if (!pool) return -DER_INVAL;
    // Hold retired leases outside mu_ so their destructors (if unreferenced by
    // any mounted DaosAccesser shard table) run without holding mu_. When a
    // DaosAccesser still holds active_cont_lease over its open shard_ohs, the
    // old ContHdlLease & PoolHdlLease stay alive until CloseLocalShardTables()
    // finishes closing every child oh first.
    std::shared_ptr<PoolHdlLease> retired_pool_lease;
    std::shared_ptr<ContHdlLease> retired_cont_lease;
    {
      std::lock_guard<std::mutex> lock(mu_);
      const uint64_t cur_pgen = pool->gen.load(std::memory_order_relaxed);
      if (expected_pool_gen == 0 || cur_pgen == expected_pool_gen ||
          !pool->lease) {
        std::unique_lock<std::shared_mutex> plock(pool->mu);
        int rc = AcquireDaosLocked();
        if (rc != 0) return rc;
        daos_handle_t new_poh = DAOS_HDL_INVAL;
        const char* sys_c = pool->sys.empty() ? nullptr : pool->sys.c_str();
        const std::string target =
            !pool->pool_uuid.empty() ? pool->pool_uuid : pool->pool_arg;
        rc = g_daos_ops->pool_connect(target.c_str(), sys_c, DAOS_PC_RW,
                                      &new_poh, nullptr, nullptr);
        if (rc != 0) {
          ReleaseDaosLocked();
          return rc;
        }
        retired_pool_lease = std::move(pool->lease);
        pool->lease = std::make_shared<PoolHdlLease>(new_poh, /*owns_ref=*/true);
        pool->poh = new_poh;
        pool->gen.fetch_add(1, std::memory_order_release);
      }
      if (cont) {
        const uint64_t cur_cgen = cont->gen.load(std::memory_order_relaxed);
        const bool parent_changed =
            !cont->lease || cont->lease->pool_lease != pool->lease;
        if (expected_cont_gen == 0 || cur_cgen == expected_cont_gen ||
            parent_changed) {
          std::unique_lock<std::shared_mutex> clock(cont->mu);
          daos_handle_t new_coh = DAOS_HDL_INVAL;
          const std::string target =
              !cont->cont_uuid.empty() ? cont->cont_uuid : cont->cont_arg;
          int rc = g_daos_ops->cont_open(pool->poh, target.c_str(), DAOS_COO_RW,
                                         &new_coh, nullptr, nullptr);
          if (rc != 0) return rc;
          retired_cont_lease = std::move(cont->lease);
          cont->lease = std::make_shared<ContHdlLease>(pool->lease, new_coh);
          cont->coh = new_coh;
          cont->gen.fetch_add(1, std::memory_order_release);
        }
      }
    }
    retired_cont_lease.reset();
    retired_pool_lease.reset();
    return 0;
  }

 private:
  int AcquireDaosLocked() {
    if (daos_refs_ == 0) {
      int rc = g_daos_ops->init();
      if (rc != 0) {
        LOG(ERROR) << "daos_init failed: " << d_errdesc(rc);
        return rc;
      }
    }
    ++daos_refs_;
    return 0;
  }

  void ReleaseDaosLocked() {
    if (daos_refs_ <= 0) return;
    if (--daos_refs_ == 0) {
      int rc = g_daos_ops->fini();
      if (rc != 0) {
        LOG(WARNING) << "daos_fini failed: " << d_errdesc(rc);
      }
    }
  }

  std::mutex mu_;
  int daos_refs_{0};
  std::unordered_map<std::string, std::shared_ptr<PoolConn>> pools_by_key_;
  std::unordered_map<std::string, std::shared_ptr<ContConn>> conts_by_key_;
};

}  // namespace

// ============================================================================
// Control-Plane DAOS Lifecycle & Space Query Implementations
// ============================================================================

Status ProvisionDaosContainerForCreateFs(DaosOptions* opts,
                                         bool* created_new_container) {
  if (created_new_container != nullptr) *created_new_container = false;
  if (opts == nullptr) return Status::InvalidParam("DaosOptions is null");
  if (opts->fs_id == 0) {
    return Status::InvalidParam("DAOS fs_id must be > 0");
  }

  std::string err;
  if (!NormalizeAndValidateDaosLayout(opts, &err)) {
    return Status::InvalidParam(err);
  }
  // 1 FS = 1 dedicated unlabeled container identified strictly by UUID.
  opts->container.clear();
  opts->container_uuid.clear();

  std::shared_ptr<DaosRuntime::PoolConn> pool_conn;
  int rc = DaosRuntime::Instance().AcquirePool(opts->sys, opts->EffectivePool(),
                                               &pool_conn);
  if (rc != 0) {
    return StatusFromDaos(rc, false);
  }
  opts->pool_uuid = pool_conn->pool_uuid;

  auto release_pool = [&]() {
    if (pool_conn) DaosRuntime::Instance().ReleasePool(std::move(pool_conn));
  };

  daos_prop_t* prop = daos_prop_alloc(6);
  if (prop == nullptr) {
    release_pool();
    return Status::OutOfMemory("daos_prop_alloc failed");
  }
  prop->dpp_entries[0].dpe_type = DAOS_PROP_CO_REDUN_FAC;
  prop->dpp_entries[0].dpe_val = opts->rd_fac;
  prop->dpp_entries[1].dpe_type = DAOS_PROP_CO_REDUN_LVL;
  prop->dpp_entries[1].dpe_val = opts->rd_lvl;
  prop->dpp_entries[2].dpe_type = DAOS_PROP_CO_EC_CELL_SZ;
  prop->dpp_entries[2].dpe_val = opts->ec_cell_sz;
  prop->dpp_entries[3].dpe_type = DAOS_PROP_CO_CSUM;
  prop->dpp_entries[3].dpe_val = CsumStrToDaosProp(opts->csum);
  prop->dpp_entries[4].dpe_type = DAOS_PROP_CO_CSUM_CHUNK_SIZE;
  prop->dpp_entries[4].dpe_val = opts->csum_chunk_size;
  prop->dpp_entries[5].dpe_type = DAOS_PROP_CO_CSUM_SERVER_VERIFY;
  prop->dpp_entries[5].dpe_val =
      (opts->csum != "off" && opts->csum_server_verify)
          ? DAOS_PROP_CO_CSUM_SV_ON
          : DAOS_PROP_CO_CSUM_SV_OFF;

  uuid_t cuuid{};
  rc = g_daos_ops->cont_create(pool_conn->poh, &cuuid, prop, nullptr);
  daos_prop_free(prop);
  if (rc != 0) {
    release_pool();
    return StatusFromDaos(rc, false);
  }
  opts->container_uuid = FormatUuidLower(cuuid);

  daos_handle_t coh = DAOS_HDL_INVAL;
  daos_cont_info_t cinfo{};
  rc = g_daos_ops->cont_open(pool_conn->poh, opts->container_uuid.c_str(),
                             DAOS_COO_RW, &coh, &cinfo, nullptr);
  if (rc != 0) {
    g_daos_ops->cont_destroy(pool_conn->poh, opts->container_uuid.c_str(),
                             /*force=*/1, nullptr);
    release_pool();
    return StatusFromDaos(rc, false);
  }

  // Persist container mode tag + per-container FS layout User Attribute.
  rc = WriteContUserAttr(coh, kDaosContModeAttrName, kDaosContModeExclusive);
  if (rc == 0) {
    const std::string layout_val = SerializeDaosLayoutAttr(*opts);
    rc = WriteContUserAttr(coh, kDaosFsLayoutAttrName, layout_val);
  }

  g_daos_ops->cont_close(coh, nullptr);
  if (rc != 0) {
    g_daos_ops->cont_destroy(pool_conn->poh, opts->container_uuid.c_str(),
                             /*force=*/1, nullptr);
    release_pool();
    return StatusFromDaos(rc, false);
  }

  if (created_new_container != nullptr) {
    *created_new_container = true;
  }
  release_pool();
  return Status::OK();
}

Status RollbackDaosContainerForCreateFs(const DaosOptions& opts,
                                        bool created_new_container) {
  if (!created_new_container || opts.EffectiveContainer().empty()) {
    return Status::OK();
  }
  std::shared_ptr<DaosRuntime::PoolConn> pool_conn;
  int rc = DaosRuntime::Instance().AcquirePool(opts.sys, opts.EffectivePool(),
                                               &pool_conn);
  if (rc != 0) return StatusFromDaos(rc, false);

  rc = g_daos_ops->cont_destroy(pool_conn->poh,
                                opts.EffectiveContainer().c_str(), /*force=*/1,
                                nullptr);
  Status st = StatusFromDaos(rc, /*missing_ok=*/true);
  DaosRuntime::Instance().ReleasePool(std::move(pool_conn));
  return st;
}

Status RecycleDaosFsData(const DaosOptions& raw_opts) {
  if (raw_opts.fs_id == 0) {
    return Status::InvalidParam("DAOS fs_id must be > 0");
  }
  DaosOptions opts = raw_opts;
  std::string err;
  if (!NormalizeAndValidateDaosLayout(&opts, &err)) {
    return Status::InvalidParam(err);
  }
  const std::string cont_target = opts.EffectiveContainer();
  if (cont_target.empty()) {
    return Status::InvalidParam("DAOS container UUID is empty");
  }

  std::shared_ptr<DaosRuntime::PoolConn> pool_conn;
  int rc = DaosRuntime::Instance().AcquirePool(opts.sys, opts.EffectivePool(),
                                               &pool_conn);
  if (rc != 0) return StatusFromDaos(rc, false);

  auto finish = [&](Status s) {
    DaosRuntime::Instance().ReleasePool(std::move(pool_conn));
    return s;
  };

  // Safety guard: peek container mode attribute first so an accidental
  // metadata mismatch can never destroy a non-exclusive container.
  daos_handle_t coh = DAOS_HDL_INVAL;
  rc = g_daos_ops->cont_open(pool_conn->poh, cont_target.c_str(), DAOS_COO_RO,
                             &coh, nullptr, nullptr);
  if (rc == -DER_NONEXIST) {
    return finish(Status::OK());
  }
  if (rc == 0) {
    std::string mode;
    if (ReadContUserAttr(coh, kDaosContModeAttrName, &mode) == 0 &&
        mode == kDaosContModeShared) {
      g_daos_ops->cont_close(coh, nullptr);
      return finish(Status::InvalidParam(
          "refusing daos_cont_destroy on container marked shared: " +
          cont_target));
    }
    g_daos_ops->cont_close(coh, nullptr);
  }
  rc = g_daos_ops->cont_destroy(pool_conn->poh, cont_target.c_str(),
                                /*force=*/1, nullptr);
  return finish(StatusFromDaos(rc, /*missing_ok=*/true));
}

Status QueryDaosPoolSpace(const std::string& sys, const std::string& pool,
                          DaosPoolSpaceInfo* info) {
  if (info == nullptr || pool.empty()) {
    return Status::InvalidParam("DAOS pool or info is empty");
  }
  std::shared_ptr<DaosRuntime::PoolConn> pool_conn;
  int rc = DaosRuntime::Instance().AcquirePool(sys, pool, &pool_conn);
  if (rc != 0) return StatusFromDaos(rc, false);

  daos_pool_info_t pinfo{};
  pinfo.pi_bits = DPI_SPACE | DPI_REBUILD_STATUS;
  const uint64_t seen_pgen = pool_conn->gen.load(std::memory_order_acquire);
  rc = g_daos_ops->pool_query(pool_conn->poh, nullptr, &pinfo, nullptr,
                              nullptr);
  if (IsStaleHandleError(rc)) {
    if (DaosRuntime::Instance().ReconnectHandles(pool_conn, nullptr, seen_pgen,
                                                 0) == 0) {
      pinfo = daos_pool_info_t{};
      pinfo.pi_bits = DPI_SPACE | DPI_REBUILD_STATUS;
      rc = g_daos_ops->pool_query(pool_conn->poh, nullptr, &pinfo, nullptr,
                                  nullptr);
    }
  }
  DaosRuntime::Instance().ReleasePool(std::move(pool_conn));
  if (rc != 0) return StatusFromDaos(rc, false);

  info->scm_total_bytes = pinfo.pi_space.ps_space.s_total[DAOS_MEDIA_SCM];
  info->scm_free_bytes = pinfo.pi_space.ps_space.s_free[DAOS_MEDIA_SCM];
  info->nvme_total_bytes = pinfo.pi_space.ps_space.s_total[DAOS_MEDIA_NVME];
  info->nvme_free_bytes = pinfo.pi_space.ps_space.s_free[DAOS_MEDIA_NVME];
  info->total_targets = pinfo.pi_ntargets;
  info->disabled_targets = pinfo.pi_ndisabled;
  info->rebuild_busy = (pinfo.pi_rebuild_st.rs_version > 0 &&
                        pinfo.pi_rebuild_st.rs_state == DRS_IN_PROGRESS);
  info->rebuild_status = pinfo.pi_rebuild_st.rs_errno;
  return Status::OK();
}

// ============================================================================
// Data-Plane DaosAccesser Implementation
// ============================================================================

struct DaosAccesser::Impl {
  struct OpHeader {
    daos_event_t ev{};
  };

  enum class OpKind : uint8_t { kPut, kGet, kDelete, kBatchDeleteShard };
  enum class Phase : uint8_t { kWrite, kTruncate, kRead, kStat, kDestroy };

  struct BatchDeleteState {
    std::shared_ptr<BatchDeleteObjectAsyncContext> ctx;
    std::atomic<size_t> remaining{1};
    std::atomic<int> first_err{0};

    void Done(int rc) {
      if (rc < 0 && rc != -DER_NONEXIST) {
        int expected = 0;
        first_err.compare_exchange_strong(expected, rc);
      }
      if (remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
        const int err = first_err.load(std::memory_order_acquire);
        ctx->status = err == 0 ? Status::OK() : StatusFromDaos(err, true);
        auto cb = ctx->cb;
        cb(ctx);
      }
    }
  };

  struct Op : OpHeader {
    std::atomic<Op*> next{nullptr};  // Intrusive MPSC link
    bool ev_live{false};
    bool owns_oh{false};
    OpKind kind{OpKind::kPut};
    Phase phase{Phase::kWrite};
    int queue_index{0};
    uint64_t known_block_size{0};
    uint64_t seen_gen{0};
    uint32_t retry_attempt{0};
    uint32_t max_retries{0};
    uint64_t retry_at_ns{0};
    uint64_t first_retry_ns{0};

    uint64_t t_ctx_start_ns{0};
    uint64_t t_daos_enter_ns{0};
    uint64_t t_enqueued_ns{0};
    uint64_t t_reactor_pop_ns{0};
    uint64_t t_launched_ns{0};
    uint64_t t_polled_ns{0};

    char key_inline[kInlineKeyCap]{};
    std::string key_overflow;
    char* key_ptr{key_inline};
    size_t key_len{0};

    daos_handle_t oh{DAOS_HDL_INVAL};
    InlineSgl sgl_buf;

    // Scheme 1 (Array)
    daos_range_t arr_range{};
    daos_array_iod_t arr_iod{};
    daos_size_t obj_size{0};

    // Scheme 2 (Sharded Obj)
    daos_key_t dkey{};
    daos_key_t akey{};
    uint64_t dkey_u64{0};
    uint64_t akey_u64{0};
    daos_recx_t recx{};
    daos_iod_t obj_iod{};

    struct SliceFanout {
      std::atomic<int> remaining{0};
      std::atomic<int> error{0};
      OpKind kind{OpKind::kPut};
      std::shared_ptr<PutObjectAsyncContext> put;
      std::shared_ptr<GetObjectAsyncContext> get;

      void Note(int rc) {
        if (rc < 0) {
          int expected = 0;
          error.compare_exchange_strong(expected, rc,
                                        std::memory_order_relaxed);
        }
      }
    };

    std::shared_ptr<PutObjectAsyncContext> put;
    std::shared_ptr<GetObjectAsyncContext> get;
    std::shared_ptr<DeleteObjectAsyncContext> del;
    std::shared_ptr<BatchDeleteState> batch;
    std::shared_ptr<SliceFanout> fanout;
    daos_off_t slice_off{0};
    daos_size_t slice_len{0};
    char* user_dst{nullptr};
    std::string bounce_buf;

    void SetKey(std::string_view k) {
      key_len = k.size();
      if (key_len <= kInlineKeyCap) {
        std::memcpy(key_inline, k.data(), key_len);
        key_ptr = key_inline;
      } else {
        key_overflow.assign(k.data(), key_len);
        key_ptr = key_overflow.data();
      }
    }

    std::string_view KeyView() const { return {key_ptr, key_len}; }

    void ResetForReuse() {
      next.store(nullptr, std::memory_order_relaxed);
      ev_live = false;
      owns_oh = false;
      oh = DAOS_HDL_INVAL;
      known_block_size = 0;
      seen_gen = 0;
      retry_attempt = 0;
      max_retries = 0;
      retry_at_ns = 0;
      first_retry_ns = 0;
      key_len = 0;
      key_ptr = key_inline;
      dkey_u64 = 0;
      akey_u64 = 0;
      if (!key_overflow.empty()) key_overflow.clear();
      if (!sgl_buf.extra_iovs.empty()) sgl_buf.extra_iovs.clear();
      put.reset();
      get.reset();
      del.reset();
      batch.reset();
      fanout.reset();
      slice_off = 0;
      slice_len = 0;
      user_dst = nullptr;
      if (!bounce_buf.empty()) {
        bounce_buf.clear();
        bounce_buf.shrink_to_fit();
      }
      t_polled_ns = 0;
      t_launched_ns = 0;
    }

    void BindArrayIo(daos_off_t offset, daos_size_t len) {
      arr_range.rg_idx = offset;
      arr_range.rg_len = len;
      arr_iod.arr_nr = 1;
      arr_iod.arr_rgs = &arr_range;
      arr_iod.arr_nr_read = 0;
      arr_iod.arr_nr_short_read = 0;
    }

    void BindObjArrayIo(daos_off_t offset, daos_size_t len,
                        daos_size_t iod_size) {
      recx.rx_idx = static_cast<uint64_t>(offset);
      recx.rx_nr = len;
      obj_iod.iod_name = akey;
      obj_iod.iod_type = DAOS_IOD_ARRAY;
      obj_iod.iod_size = iod_size;
      obj_iod.iod_flags = 0;
      obj_iod.iod_nr = 1;
      obj_iod.iod_recxs = &recx;
    }

    void BindObjSingleIo(daos_size_t iod_size) {
      recx.rx_idx = 0;
      recx.rx_nr = 0;
      obj_iod.iod_name = akey;
      obj_iod.iod_type = DAOS_IOD_SINGLE;
      obj_iod.iod_size = iod_size;
      obj_iod.iod_flags = 0;
      obj_iod.iod_nr = 1;
      obj_iod.iod_recxs = nullptr;
    }
  };

  struct alignas(64) Queue {
    daos_handle_t eq{DAOS_HDL_INVAL};
    int index{0};
    int pin_cpu{-1};
    std::thread thread;

    Op stub;
    alignas(64) std::atomic<Op*> mpsc_head{&stub};
    alignas(64) Op* mpsc_tail{&stub};

    BoundedFreeRing<Op, kOpPoolCap> free_pool;
    // Reactor-thread-local min-heap for non-blocking backoff retries.
    std::vector<Op*> retry_heap;

    static bool RetryHeapCmp(const Op* a, const Op* b) {
      return a->retry_at_ns > b->retry_at_ns;
    }
    void PushRetry(Op* op) {
      retry_heap.push_back(op);
      std::push_heap(retry_heap.begin(), retry_heap.end(), RetryHeapCmp);
    }
    Op* TopRetry() const { return retry_heap.front(); }
    Op* PopRetry() {
      std::pop_heap(retry_heap.begin(), retry_heap.end(), RetryHeapCmp);
      Op* top = retry_heap.back();
      retry_heap.pop_back();
      return top;
    }

    alignas(64) std::mutex sleep_mu;
    std::condition_variable sleep_cv;
    std::atomic<bool> sleeping{false};
    std::atomic<bool> stop{false};
    std::atomic<int64_t> pending_approx{0};

    int inflight{0};
    uint64_t prof_ops{0};
    uint64_t prof_wrapper_in_ns{0};
    uint64_t prof_daos_enq_ns{0};
    uint64_t prof_q_wait_ns{0};
    uint64_t prof_launch_ns{0};
    uint64_t prof_rtt_ns{0};
    uint64_t prof_batch_wait_ns{0};
    uint64_t prof_fini_ns{0};
    uint64_t prof_cb_ns{0};
    uint64_t prof_polls{0};
    uint64_t prof_poll_hits{0};

    void PushMpsc(Op* op) {
      op->next.store(nullptr, std::memory_order_relaxed);
      Op* prev = mpsc_head.exchange(op, std::memory_order_acq_rel);
      prev->next.store(op, std::memory_order_release);
    }

    Op* PopMpsc() {
      Op* t = mpsc_tail;
      Op* n = t->next.load(std::memory_order_acquire);
      if (t == &stub) {
        if (n == nullptr) return nullptr;
        mpsc_tail = n;
        t = n;
        n = n->next.load(std::memory_order_acquire);
      }
      if (n != nullptr) {
        mpsc_tail = n;
        return t;
      }
      Op* h = mpsc_head.load(std::memory_order_acquire);
      if (t != h) {
        return nullptr;
      }
      PushMpsc(&stub);
      n = t->next.load(std::memory_order_acquire);
      if (n != nullptr) {
        mpsc_tail = n;
        return t;
      }
      return nullptr;
    }

    ~Queue() {
      for (Op* op : retry_heap) {
        delete op;
      }
      retry_heap.clear();
      while (Op* op = free_pool.Pop()) {
        delete op;
      }
    }
  };

  explicit Impl(const DaosOptions& options) : options(options) {}
  ~Impl() { Shutdown(); }

  bool Start();
  void Shutdown();
  bool OpenLocalShardTables(
      std::shared_ptr<DaosRuntime::ContHdlLease>* out_retired = nullptr);
  void CloseLocalShardTables();
  void MaybeReconnectOnStale(int rc, uint64_t seen_gen = 0);
  void ScheduleAsyncReconnect(int rc, uint64_t seen_gen = 0);

  int OidForKey(std::string_view key, daos_obj_id_t* oid) const;
  int OpenArray(const daos_obj_id_t& oid, unsigned int open_mode,
                daos_handle_t* oh) const;
  void CloseArray(daos_handle_t* oh) const;

  void BindShardedKeys(std::string_view piece_key, uint64_t fallback_size,
                       daos_handle_t* out_oh, daos_key_t* out_dkey,
                       daos_key_t* out_akey, uint64_t* out_dkey_u64,
                       uint64_t* out_akey_u64) const {
    if (use_fs_layout) {
      const DaosKeyRoute route =
          RouteDaosBlockKey(piece_key, fallback_size, options);
      const bool use_ec = has_ec_table && route.use_ec;
      *out_oh = use_ec ? ec_shard_ohs[route.shard_index]
                       : shard_ohs[route.shard_index];
      *out_dkey_u64 = route.dkey_u64;
      d_iov_set(out_dkey, out_dkey_u64, sizeof(uint64_t));
      if (otype == DAOS_OT_MULTI_UINT64) {
        *out_akey_u64 = route.akey_u64;
        d_iov_set(out_akey, out_akey_u64, sizeof(uint64_t));
      } else {
        d_iov_set(out_akey, const_cast<char*>(piece_key.data()),
                  piece_key.size());
      }
      return;
    }

    if (dkey_mode == DaosDkeyMode::kIndependent) {
      uint64_t h1 = 0, h2 = 0;
      MurmurHash3_128(piece_key.data(), piece_key.size(), 0x53485244ULL, &h1,
                      &h2);
      *out_oh = shard_ohs[static_cast<size_t>(h1 % shard_ohs.size())];
      d_iov_set(out_dkey, const_cast<char*>(piece_key.data()),
                piece_key.size());
      d_iov_set(out_akey, const_cast<char*>(kDataAkey), 1);
      return;
    }
    if (akey_encoding == DaosAkeyEncoding::kString) {
      uint64_t h1 = 0, h2 = 0;
      MurmurHash3_128(piece_key.data(), piece_key.size(), 0x53485244ULL, &h1,
                      &h2);
      *out_oh = shard_ohs[static_cast<size_t>(h1 % shard_ohs.size())];
      const size_t b = static_cast<size_t>(h2 % bucket_dkey_ids.size());
      d_iov_set(out_dkey, const_cast<uint64_t*>(&bucket_dkey_ids[b]),
                sizeof(uint64_t));
      d_iov_set(out_akey, const_cast<char*>(piece_key.data()),
                piece_key.size());
      return;
    }
    const uint64_t packed = PackBenchKeyU64(piece_key);
    uint64_t h1 = 0, h2 = 0;
    MurmurHash3_128(&packed, sizeof(uint64_t), 0x53485244ULL, &h1, &h2);
    *out_oh = shard_ohs[static_cast<size_t>(h1 % shard_ohs.size())];
    const size_t b = static_cast<size_t>(h2 % bucket_dkey_ids.size());
    d_iov_set(out_dkey, const_cast<uint64_t*>(&bucket_dkey_ids[b]),
              sizeof(uint64_t));
    *out_akey_u64 = (akey_encoding == DaosAkeyEncoding::kU64SplitMix64)
                        ? SplitMix64(packed)
                        : packed;
    d_iov_set(out_akey, out_akey_u64, sizeof(uint64_t));
  }

  Status Put(const std::string& key, const PutPayload& payload);
  Status Get(const std::string& key, std::string* data);
  Status Range(const std::string& key, off_t offset, size_t length,
               char* buffer);
  Status Delete(const std::string& key);
  bool BlockExist(const std::string& key);

  Queue* PickQueue();
  Op* AcquireOp(Queue* queue);
  void ReleaseOp(Queue* queue, Op* op);
  void Enqueue(Queue* queue, Op* op);
  int DrainPending(Queue* queue, int max_count);
  int DrainReadyRetries(Queue* queue, int max_count);
  void CancelAllRetries(Queue* queue);
  bool TryScheduleRetryOnReactor(Queue* queue, Op* op, int rc,
                                 bool count_inflight);
  void StartOpOnReactor(Queue* queue, Op* op);
  int Launch(Op* op);
  int Rearm(Queue* queue, Op* op);
  void OnEvent(Queue* queue, Op* op);
  void Finish(Queue* queue, Op* op, int rc, bool count_inflight);
  void CompleteCallback(Op* op, int rc);
  void ReactorLoop(Queue* queue);

  DaosOptions options;
  bool use_fs_layout{true};
  DaosMode mode{DaosMode::kArray};
  DaosDkeyMode dkey_mode{DaosDkeyMode::kIndependent};
  DaosIodType iod_type{DaosIodType::kArray};
  enum daos_otype_t otype { DAOS_OT_MULTI_HASHED };
  DaosAkeyEncoding akey_encoding{DaosAkeyEncoding::kString};
  size_t dkey_slice{kDkeySlice};

  std::shared_ptr<DaosRuntime::PoolConn> pool_conn;
  std::shared_ptr<DaosRuntime::ContConn> cont_conn;
  std::shared_ptr<DaosRuntime::ContHdlLease> active_cont_lease;
  uint64_t active_pool_gen{0};
  uint64_t active_cont_gen{0};
  std::mutex reconnect_mu;
  std::mutex reconnect_bg_mu;
  std::thread reconnect_bg_thread;
  std::atomic<bool> reconnect_in_progress{false};
  mutable std::shared_mutex shard_mu;
  std::atomic<uint64_t> reconnect_gen{1};

  daos_oclass_id_t oclass{OC_UNKNOWN};
  daos_oclass_id_t rp_oclass_id{OC_UNKNOWN};
  daos_oclass_id_t ec_oclass_id{OC_UNKNOWN};
  bool has_ec_table{false};
  uint32_t full_stripe_bytes{0};
  size_t shard_mask{0};
  size_t bucket_mask{0};

  daos_size_t chunk_size{0};
  bool truncate{false};
  bool poll_busy{true};
  bool profile{false};
  std::atomic<bool> closed{false};
  std::atomic<int64_t> active_submits{0};

  std::vector<daos_handle_t> shard_ohs;     // RP table (or single bench table)
  std::vector<daos_handle_t> ec_shard_ohs;  // EC table (>= full_stripe_bytes)
  std::vector<uint64_t> bucket_dkey_ids;
  std::vector<std::unique_ptr<Queue>> queues;
  std::atomic<uint32_t> thread_seed{0};
};

bool DaosAccesser::Impl::OpenLocalShardTables(
    std::shared_ptr<DaosRuntime::ContHdlLease>* out_retired) {
  // 1) Strictly close every child oh opened from the previous coh BEFORE
  //    releasing active_cont_lease (so daos_cont_close and daos_pool_disconnect
  //    never fail with -DER_BUSY in libdaos).
  CloseLocalShardTables();

  uint64_t new_pgen = 0;
  uint64_t new_cgen = 0;
  std::shared_ptr<DaosRuntime::ContHdlLease> new_lease =
      DaosRuntime::Instance().SnapshotContainerLease(cont_conn, &new_pgen,
                                                     &new_cgen);
  std::shared_ptr<DaosRuntime::ContHdlLease> retired_lease =
      std::move(active_cont_lease);
  active_cont_lease = std::move(new_lease);
  active_pool_gen = new_pgen;
  active_cont_gen = new_cgen;
  if (out_retired != nullptr) {
    *out_retired = std::move(retired_lease);
  } else {
    retired_lease.reset();
  }

  const daos_handle_t coh =
      active_cont_lease ? active_cont_lease->coh : cont_conn->coh;
  if (use_fs_layout) {
    const uint32_t nshards = options.obj_shards;
    const uint32_t oid_hi_seed = DeriveDaosContainerOidHiSeed(options);
    shard_ohs.assign(nshards, DAOS_HDL_INVAL);
    for (uint32_t s = 0; s < nshards; ++s) {
      daos_obj_id_t oid{};
      oid.hi = oid_hi_seed;
      oid.lo = static_cast<uint64_t>(s) + 1;
      int rc = g_daos_ops->obj_generate_oid(coh, &oid, otype, rp_oclass_id, 0,
                                            0);
      if (rc != 0) {
        LOG(ERROR) << "daos_obj_generate_oid RP shard=" << s
                   << " failed: " << d_errdesc(rc);
        CloseLocalShardTables();
        return false;
      }
      rc = g_daos_ops->obj_open(coh, oid, DAOS_OO_RW, &shard_ohs[s], nullptr);
      if (rc != 0) {
        LOG(ERROR) << "daos_obj_open RP shard=" << s
                   << " failed: " << d_errdesc(rc);
        CloseLocalShardTables();
        return false;
      }
    }
    if (has_ec_table) {
      ec_shard_ohs.assign(nshards, DAOS_HDL_INVAL);
      for (uint32_t s = 0; s < nshards; ++s) {
        daos_obj_id_t oid{};
        oid.hi = oid_hi_seed;
        oid.lo = (1ULL << 32) | (static_cast<uint64_t>(s) + 1);
        int rc = g_daos_ops->obj_generate_oid(coh, &oid, otype, ec_oclass_id, 0,
                                              0);
        if (rc != 0) {
          LOG(ERROR) << "daos_obj_generate_oid EC shard=" << s
                     << " failed: " << d_errdesc(rc);
          CloseLocalShardTables();
          return false;
        }
        rc = g_daos_ops->obj_open(coh, oid, DAOS_OO_RW, &ec_shard_ohs[s],
                                  nullptr);
        if (rc != 0) {
          LOG(ERROR) << "daos_obj_open EC shard=" << s
                     << " failed: " << d_errdesc(rc);
          CloseLocalShardTables();
          return false;
        }
      }
    }
    return true;
  }

  if (mode == DaosMode::kShardedObj) {
    const uint32_t nshards = FLAGS_daos_obj_shards;
    shard_ohs.assign(nshards, DAOS_HDL_INVAL);
    for (uint32_t s = 0; s < nshards; ++s) {
      daos_obj_id_t oid{};
      oid.lo = static_cast<uint64_t>(s) + 1;
      oid.hi = 0;
      int rc = g_daos_ops->obj_generate_oid(coh, &oid, otype, oclass, 0, 0);
      if (rc != 0) {
        LOG(ERROR) << "daos_obj_generate_oid shard=" << s
                   << " failed: " << d_errdesc(rc);
        CloseLocalShardTables();
        return false;
      }
      rc = g_daos_ops->obj_open(coh, oid, DAOS_OO_RW, &shard_ohs[s], nullptr);
      if (rc != 0) {
        LOG(ERROR) << "daos_obj_open shard=" << s
                   << " failed: " << d_errdesc(rc);
        CloseLocalShardTables();
        return false;
      }
    }
  }
  return true;
}

void DaosAccesser::Impl::CloseLocalShardTables() {
  for (auto& oh : ec_shard_ohs) {
    if (!daos_handle_is_inval(oh)) {
      g_daos_ops->obj_close(oh, nullptr);
      oh = DAOS_HDL_INVAL;
    }
  }
  ec_shard_ohs.clear();
  for (auto& oh : shard_ohs) {
    if (!daos_handle_is_inval(oh)) {
      g_daos_ops->obj_close(oh, nullptr);
      oh = DAOS_HDL_INVAL;
    }
  }
  shard_ohs.clear();
}

void DaosAccesser::Impl::MaybeReconnectOnStale(int rc, uint64_t seen_gen) {
  if (!IsStaleHandleError(rc) || !pool_conn || !cont_conn) return;
  std::lock_guard<std::mutex> lock(reconnect_mu);
  if (seen_gen != 0 &&
      seen_gen != reconnect_gen.load(std::memory_order_acquire)) {
    return;
  }
  uint64_t expected_pgen = 0;
  uint64_t expected_cgen = 0;
  {
    std::shared_lock<std::shared_mutex> rlock(shard_mu);
    expected_pgen = active_pool_gen;
    expected_cgen = active_cont_gen;
  }
  LOG(WARNING) << "DAOS handle stale (" << d_errdesc(rc)
               << "), attempting pool/container reconnect...";
  int rrc = DaosRuntime::Instance().ReconnectHandles(
      pool_conn, cont_conn, expected_pgen, expected_cgen);
  if (rrc != 0) {
    LOG(ERROR) << "DAOS reconnect failed: " << d_errdesc(rrc);
    return;
  }
  std::shared_ptr<DaosRuntime::ContHdlLease> retired_lease;
  {
    std::unique_lock<std::shared_mutex> wlock(shard_mu);
    if (!OpenLocalShardTables(&retired_lease)) {
      LOG(ERROR) << "DAOS shard handle reopen after reconnect failed";
    } else {
      reconnect_gen.fetch_add(1, std::memory_order_release);
      LOG(INFO) << "DAOS handle reconnect succeeded for container="
                << options.EffectiveContainer();
    }
  }
  // Drop retired_lease outside shard_mu so daos_cont_close(old_coh) and
  // daos_pool_disconnect(old_poh) run strictly after all child ohs are closed
  // without holding shard_mu across network RPCs.
  retired_lease.reset();
}

void DaosAccesser::Impl::ScheduleAsyncReconnect(int rc, uint64_t seen_gen) {
  if (!IsStaleHandleError(rc) || !pool_conn || !cont_conn ||
      closed.load(std::memory_order_acquire)) {
    return;
  }
  if (seen_gen != 0 &&
      seen_gen != reconnect_gen.load(std::memory_order_acquire)) {
    return;
  }
  std::unique_lock<std::mutex> lock(reconnect_bg_mu, std::try_to_lock);
  if (!lock.owns_lock() ||
      reconnect_in_progress.load(std::memory_order_acquire) ||
      closed.load(std::memory_order_acquire)) {
    return;
  }
  if (reconnect_bg_thread.joinable()) {
    reconnect_bg_thread.join();
  }
  reconnect_in_progress.store(true, std::memory_order_release);
  reconnect_bg_thread = std::thread([this, rc, seen_gen]() {
    MaybeReconnectOnStale(rc, seen_gen);
    std::lock_guard<std::mutex> done_lock(reconnect_bg_mu);
    reconnect_in_progress.store(false, std::memory_order_release);
  });
}

bool DaosAccesser::Impl::Start() {
  if (options.EffectivePool().empty() || options.EffectiveContainer().empty()) {
    LOG(ERROR) << "DAOS pool and container must be set";
    return false;
  }

  use_fs_layout = options.use_fs_layout;
  if (use_fs_layout) {
    if (options.fs_id == 0) {
      LOG(ERROR) << "DAOS fs_layout mode requires fs_id > 0 "
                    "(set use_fs_layout=false only for raw benchmark tools)";
      return false;
    }
    std::string err;
    if (!NormalizeAndValidateDaosLayout(&options, &err)) {
      LOG(ERROR) << "Invalid DAOS filesystem layout options: " << err;
      return false;
    }
    mode = DaosMode::kShardedObj;
    dkey_mode = DaosDkeyMode::kBucket;
    iod_type = DaosIodType::kArray;
    dkey_slice = 0;  // 1 block = 1 unsplit DAOS_IOD_ARRAY value
    otype = (options.otype == "DAOS_OT_MULTI_HASHED") ? DAOS_OT_MULTI_HASHED
                                                      : DAOS_OT_MULTI_UINT64;
    akey_encoding = (otype == DAOS_OT_MULTI_UINT64) ? DaosAkeyEncoding::kU64Seq
                                                    : DaosAkeyEncoding::kString;
    shard_mask = static_cast<size_t>(options.obj_shards - 1);
    bucket_mask = static_cast<size_t>(options.dkey_buckets - 1);
    full_stripe_bytes = options.full_stripe_bytes;
    poll_busy = options.low_power_poll ? false : FLAGS_daos_poll_busy;
    profile = FLAGS_daos_profile;
  } else {
    bool mode_alias_set_sub = false;
    if (FLAGS_daos_mode == "array") {
      mode = DaosMode::kArray;
    } else if (FLAGS_daos_mode == "sharded_obj") {
      mode = DaosMode::kShardedObj;
    } else if (FLAGS_daos_mode == "indep_array") {
      mode = DaosMode::kShardedObj;
      dkey_mode = DaosDkeyMode::kIndependent;
      iod_type = DaosIodType::kArray;
      mode_alias_set_sub = true;
    } else if (FLAGS_daos_mode == "indep_single") {
      mode = DaosMode::kShardedObj;
      dkey_mode = DaosDkeyMode::kIndependent;
      iod_type = DaosIodType::kSingle;
      mode_alias_set_sub = true;
    } else if (FLAGS_daos_mode == "bucket_array") {
      mode = DaosMode::kShardedObj;
      dkey_mode = DaosDkeyMode::kBucket;
      iod_type = DaosIodType::kArray;
      mode_alias_set_sub = true;
    } else if (FLAGS_daos_mode == "bucket_single") {
      mode = DaosMode::kShardedObj;
      dkey_mode = DaosDkeyMode::kBucket;
      iod_type = DaosIodType::kSingle;
      mode_alias_set_sub = true;
    } else {
      LOG(ERROR) << "Unknown --daos_mode=" << FLAGS_daos_mode;
      return false;
    }
    if (mode == DaosMode::kShardedObj && !mode_alias_set_sub) {
      if (FLAGS_daos_dkey_mode == "independent" ||
          FLAGS_daos_dkey_mode == "indep") {
        dkey_mode = DaosDkeyMode::kIndependent;
      } else if (FLAGS_daos_dkey_mode == "bucket" ||
                 FLAGS_daos_dkey_mode == "bucketed") {
        dkey_mode = DaosDkeyMode::kBucket;
      } else {
        LOG(ERROR) << "Unknown --daos_dkey_mode=" << FLAGS_daos_dkey_mode;
        return false;
      }
      if (FLAGS_daos_iod_type == "array") {
        iod_type = DaosIodType::kArray;
      } else if (FLAGS_daos_iod_type == "single") {
        iod_type = DaosIodType::kSingle;
      } else {
        LOG(ERROR) << "Unknown --daos_iod_type=" << FLAGS_daos_iod_type;
        return false;
      }
    }
    if (FLAGS_daos_array_chunk_size == 0 || FLAGS_daos_event_queues <= 0) {
      LOG(ERROR) << "daos_array_chunk_size and daos_event_queues must be > 0";
      return false;
    }
    if (mode == DaosMode::kShardedObj) {
      if (FLAGS_daos_obj_shards == 0) {
        LOG(ERROR) << "daos_obj_shards must be > 0 in sharded_obj mode";
        return false;
      }
      if (dkey_mode == DaosDkeyMode::kBucket && FLAGS_daos_dkey_buckets == 0) {
        LOG(ERROR) << "daos_dkey_buckets must be > 0 in bucket dkey mode";
        return false;
      }
      if (FLAGS_daos_otype == "multi_hashed" || FLAGS_daos_otype.empty()) {
        otype = DAOS_OT_MULTI_HASHED;
      } else if (FLAGS_daos_otype == "multi_uint64") {
        otype = DAOS_OT_MULTI_UINT64;
      } else if (FLAGS_daos_otype == "dkey_uint64") {
        otype = DAOS_OT_DKEY_UINT64;
      } else if (FLAGS_daos_otype == "akey_uint64") {
        otype = DAOS_OT_AKEY_UINT64;
      } else {
        LOG(ERROR) << "Unknown --daos_otype=" << FLAGS_daos_otype;
        return false;
      }
      if (FLAGS_daos_akey_encoding == "string" ||
          FLAGS_daos_akey_encoding.empty()) {
        akey_encoding = DaosAkeyEncoding::kString;
      } else if (FLAGS_daos_akey_encoding == "u64_seq") {
        akey_encoding = DaosAkeyEncoding::kU64Seq;
      } else if (FLAGS_daos_akey_encoding == "u64_splitmix64") {
        akey_encoding = DaosAkeyEncoding::kU64SplitMix64;
      } else {
        LOG(ERROR) << "Unknown --daos_akey_encoding="
                   << FLAGS_daos_akey_encoding;
        return false;
      }
      if (daos_is_dkey_uint64_type(otype) &&
          dkey_mode != DaosDkeyMode::kBucket) {
        LOG(ERROR) << "--daos_otype=" << FLAGS_daos_otype
                   << " requires bucket dkey mode";
        return false;
      }
      if (daos_is_akey_uint64_type(otype) &&
          (dkey_mode != DaosDkeyMode::kBucket ||
           akey_encoding == DaosAkeyEncoding::kString)) {
        LOG(ERROR) << "--daos_otype=" << FLAGS_daos_otype
                   << " requires bucket dkey mode and u64 akey encoding";
        return false;
      }
    }
    dkey_slice = static_cast<size_t>(FLAGS_daos_dkey_slice_bytes);
    chunk_size = FLAGS_daos_array_chunk_size;
    truncate = FLAGS_daos_put_truncate;
    poll_busy = FLAGS_daos_poll_busy;
    profile = FLAGS_daos_profile;
  }

  int rc = DaosRuntime::Instance().AcquirePool(
      options.sys, options.EffectivePool(), &pool_conn);
  if (rc != 0) {
    LOG(ERROR) << "daos_pool_connect pool=" << options.EffectivePool()
               << " failed: " << d_errdesc(rc);
    return false;
  }

  rc = DaosRuntime::Instance().AcquireContainer(
      pool_conn, options.EffectiveContainer(), &cont_conn);
  if (rc != 0) {
    LOG(ERROR) << "daos_cont_open container=" << options.EffectiveContainer()
               << " failed: " << d_errdesc(rc);
    Shutdown();
    return false;
  }

  if (use_fs_layout) {
    if (options.verify_container_layout) {
      daos_prop_t* sprop = daos_prop_alloc(1);
      sprop->dpp_entries[0].dpe_type = DAOS_PROP_CO_STATUS;
      if (g_daos_ops->cont_query(cont_conn->coh, nullptr, sprop, nullptr) ==
          0) {
        struct daos_co_status co_st{};
        daos_prop_val_2_co_status(sprop->dpp_entries[0].dpe_val, &co_st);
        if (co_st.dcs_status == DAOS_PROP_CO_UNCLEAN) {
          LOG(ERROR) << "Refusing mount: DAOS container "
                     << options.EffectiveContainer() << " is UNCLEAN";
          daos_prop_free(sprop);
          Shutdown();
          return false;
        }
      }
      daos_prop_free(sprop);

      std::string layout_key = DaosFsLayoutAttrName(options.fs_id);
      std::string attr_json;
      rc = ReadContUserAttr(cont_conn->coh, layout_key.c_str(), &attr_json);
      if (rc == -DER_NONEXIST) {
        const std::string legacy_key =
            LegacyDaosFsLayoutAttrName(options.fs_id);
        rc = ReadContUserAttr(cont_conn->coh, legacy_key.c_str(), &attr_json);
        if (rc == 0) layout_key = legacy_key;
      }
      if (rc != 0) {
        LOG(ERROR) << "Refusing mount: missing container layout attribute '"
                   << layout_key << "' on container "
                   << options.EffectiveContainer() << ": " << d_errdesc(rc);
        Shutdown();
        return false;
      }
      std::string verr;
      if (!VerifyDaosLayoutAttrJson(attr_json, options, &verr)) {
        LOG(ERROR) << "Refusing mount: " << verr;
        Shutdown();
        return false;
      }
    }

    int rp_cid = daos_oclass_name2id(options.rp_oclass.c_str());
    if (rp_cid == OC_UNKNOWN) {
      LOG(ERROR) << "Unknown DAOS rp_oclass: " << options.rp_oclass;
      Shutdown();
      return false;
    }
    rp_oclass_id = static_cast<daos_oclass_id_t>(rp_cid);

    if (!options.ec_oclass.empty() && options.full_stripe_bytes > 0) {
      int ec_cid = daos_oclass_name2id(options.ec_oclass.c_str());
      if (ec_cid == OC_UNKNOWN) {
        LOG(ERROR) << "Unknown DAOS ec_oclass: " << options.ec_oclass;
        Shutdown();
        return false;
      }
      ec_oclass_id = static_cast<daos_oclass_id_t>(ec_cid);
      has_ec_table = true;
    }

    bucket_dkey_ids.resize(options.dkey_buckets);
    for (uint32_t b = 0; b < options.dkey_buckets; ++b) {
      bucket_dkey_ids[b] = static_cast<uint64_t>(b) + 1;
    }
  } else {
    if (!options.oclass.empty()) {
      int cid = daos_oclass_name2id(options.oclass.c_str());
      if (cid == OC_UNKNOWN) {
        LOG(ERROR) << "Unknown DAOS object class: " << options.oclass;
        Shutdown();
        return false;
      }
      oclass = static_cast<daos_oclass_id_t>(cid);
    }
    if (mode == DaosMode::kShardedObj && dkey_mode == DaosDkeyMode::kBucket) {
      bucket_dkey_ids.resize(FLAGS_daos_dkey_buckets);
      for (uint32_t b = 0; b < FLAGS_daos_dkey_buckets; ++b) {
        bucket_dkey_ids[b] = static_cast<uint64_t>(b) + 1;
      }
    }
  }

  if (!OpenLocalShardTables()) {
    Shutdown();
    return false;
  }

  const int base_eqs = std::max(1, FLAGS_daos_event_queues);
  const int nqueues = (use_fs_layout && options.low_power_poll)
                          ? std::min(base_eqs, 2)
                          : base_eqs;
  std::vector<int> allowed_cpus;
  if (FLAGS_daos_pin_pollers && !(use_fs_layout && options.low_power_poll)) {
    allowed_cpus = GetAllowedCpus();
  }

  queues.reserve(nqueues);
  for (int i = 0; i < nqueues; ++i) {
    auto queue = std::make_unique<Queue>();
    queue->index = i;
    for (int k = 0; k < 128; ++k) {
      queue->free_pool.Push(new Op());
    }
    if (!allowed_cpus.empty()) {
      const size_t idx = (allowed_cpus.size() - 1 -
                          (static_cast<size_t>(i) % allowed_cpus.size()));
      queue->pin_cpu = allowed_cpus[idx];
    }
    rc = g_daos_ops->eq_create(&queue->eq);
    if (rc != 0) {
      LOG(ERROR) << "daos_eq_create failed: " << d_errdesc(rc);
      Shutdown();
      return false;
    }
    Queue* raw = queue.get();
    queue->thread = std::thread([this, raw]() { ReactorLoop(raw); });
    queues.push_back(std::move(queue));
  }

  if (use_fs_layout) {
    LOG(INFO) << "DaosAccesser fs_layout initialized: fs_id=" << options.fs_id
              << " pool=" << options.EffectivePool()
              << " container=" << options.EffectiveContainer()
              << " exclusive=" << options.exclusive_container
              << " otype=" << options.otype << " shards=" << options.obj_shards
              << " dkey_buckets=" << options.dkey_buckets
              << " rp_oclass=" << options.rp_oclass
              << " ec_oclass=" << (has_ec_table ? options.ec_oclass : "NONE")
              << " full_stripe_bytes=" << full_stripe_bytes
              << " eqs=" << nqueues << " poll_busy=" << poll_busy;
  } else {
    LOG(INFO) << "DaosAccesser bench mode=" << FLAGS_daos_mode
              << " pool=" << options.EffectivePool()
              << " container=" << options.EffectiveContainer()
              << " event_queues=" << nqueues
              << " obj_shards=" << shard_ohs.size()
              << " poll_busy=" << poll_busy;
  }
  return true;
}

void DaosAccesser::Impl::Shutdown() {
  closed.store(true, std::memory_order_seq_cst);
  while (active_submits.load(std::memory_order_acquire) > 0) {
    CpuRelax();
  }
  for (auto& queue : queues) {
    {
      std::lock_guard<std::mutex> lock(queue->sleep_mu);
      queue->stop.store(true, std::memory_order_seq_cst);
    }
    queue->sleep_cv.notify_one();
  }
  for (auto& queue : queues) {
    if (queue->thread.joinable()) {
      queue->thread.join();
    }
  }
  {
    std::thread bg;
    {
      std::lock_guard<std::mutex> lock(reconnect_bg_mu);
      bg = std::move(reconnect_bg_thread);
    }
    if (bg.joinable()) {
      bg.join();
    }
  }
  if (profile && !queues.empty()) {
    uint64_t ops = 0, w_in = 0, enq = 0, qw = 0, lch = 0, rtt = 0, bw = 0,
             fini = 0, cb = 0, polls = 0, hits = 0;
    for (const auto& q : queues) {
      ops += q->prof_ops;
      w_in += q->prof_wrapper_in_ns;
      enq += q->prof_daos_enq_ns;
      qw += q->prof_q_wait_ns;
      lch += q->prof_launch_ns;
      rtt += q->prof_rtt_ns;
      bw += q->prof_batch_wait_ns;
      fini += q->prof_fini_ns;
      cb += q->prof_cb_ns;
      polls += q->prof_polls;
      hits += q->prof_poll_hits;
    }
    if (ops > 0) {
      double d = static_cast<double>(ops) * 1000.0;
      double tot = (w_in + enq + qw + lch + rtt + bw + fini + cb) / d;
      std::cout << std::fixed << std::setprecision(2)
                << "\n=== DAOS Layer Latency Breakdown (ops=" << ops
                << ") ===\n"
                << "  L1 BlockAccesserImpl submit : " << (w_in / d) << " us ("
                << (100.0 * w_in / (tot * d)) << "%)\n"
                << "  L2 DaosAccesser pool+enqueue: " << (enq / d) << " us ("
                << (100.0 * enq / (tot * d)) << "%)\n"
                << "  L3 Reactor queue wait       : " << (qw / d) << " us ("
                << (100.0 * qw / (tot * d)) << "%)\n"
                << "  L4 Reactor Launch (libdaos) : " << (lch / d) << " us ("
                << (100.0 * lch / (tot * d)) << "%)\n"
                << "  L5 DAOS Network+Server RTT  : " << (rtt / d) << " us ("
                << (100.0 * rtt / (tot * d)) << "%)\n"
                << "  L6a Poll batch serial wait  : " << (bw / d) << " us ("
                << (100.0 * bw / (tot * d)) << "%)\n"
                << "  L6b daos_event_fini         : " << (fini / d) << " us ("
                << (100.0 * fini / (tot * d)) << "%)\n"
                << "  L6c Upper CB (Impl+Bench)   : " << (cb / d) << " us ("
                << (100.0 * cb / (tot * d)) << "%)\n"
                << "  Total sum                   : " << tot << " us\n"
                << "  Polls total=" << polls << " non-empty=" << hits
                << " avg_batch="
                << (hits > 0 ? static_cast<double>(ops) / hits : 0.0) << "\n";
    }
  }
  for (auto& queue : queues) {
    if (!daos_handle_is_inval(queue->eq)) {
      int rc = g_daos_ops->eq_destroy(queue->eq, 0);
      if (rc == -DER_BUSY) {
        rc = g_daos_ops->eq_destroy(queue->eq, DAOS_EQ_DESTROY_FORCE);
      }
      if (rc != 0) {
        LOG(WARNING) << "daos_eq_destroy failed: " << d_errdesc(rc);
      }
      queue->eq = DAOS_HDL_INVAL;
    }
  }
  queues.clear();

  CloseLocalShardTables();
  active_cont_lease.reset();
  bucket_dkey_ids.clear();

  if (cont_conn) {
    DaosRuntime::Instance().ReleaseContainer(std::move(cont_conn));
  }
  if (pool_conn) {
    DaosRuntime::Instance().ReleasePool(std::move(pool_conn));
  }
}

int DaosAccesser::Impl::OidForKey(std::string_view key,
                                  daos_obj_id_t* oid) const {
  uint64_t lo = 0;
  uint32_t hi32 = 0;
  DeterministicOid96(key, &lo, &hi32);
  oid->lo = lo;
  oid->hi = hi32;
  return daos_array_generate_oid(cont_conn->coh, oid, /*add_attr=*/false,
                                 oclass, 0, 0);
}

int DaosAccesser::Impl::OpenArray(const daos_obj_id_t& oid,
                                  unsigned int open_mode,
                                  daos_handle_t* oh) const {
  return daos_array_open_with_attr(cont_conn->coh, oid, DAOS_TX_NONE, open_mode,
                                   kCellSize, chunk_size, oh, nullptr);
}

void DaosAccesser::Impl::CloseArray(daos_handle_t* oh) const {
  if (oh == nullptr || daos_handle_is_inval(*oh)) {
    return;
  }
  int rc = daos_array_close(*oh, nullptr);
  if (rc != 0) {
    LOG(WARNING) << "daos_array_close failed: " << d_errdesc(rc);
  }
  *oh = DAOS_HDL_INVAL;
}

Status DaosAccesser::Impl::Put(const std::string& key,
                               const PutPayload& payload) {
  InlineSgl sgl_buf;
  sgl_buf.SetPayload(payload);

  if (mode == DaosMode::kShardedObj) {
    const size_t size = payload.Size();
    const size_t slice_limit = EffectiveSliceBytes(dkey_slice);
    int rc = 0;
    for (size_t pos = 0; pos < size;) {
      const size_t piece = (dkey_slice == 0) ? 0 : (pos / dkey_slice);
      const size_t n = std::min(slice_limit, size - pos);
      const std::string piece_key = PieceKey(key, piece);
      daos_handle_t oh = DAOS_HDL_INVAL;
      daos_key_t dkey{}, akey{};
      uint64_t dkey_u64 = 0;
      uint64_t akey_u64 = 0;
      uint64_t seen_gen = 0;
      {
        std::shared_lock<std::shared_mutex> slock(shard_mu);
        seen_gen = reconnect_gen.load(std::memory_order_relaxed);
        BindShardedKeys(piece_key, size, &oh, &dkey, &akey, &dkey_u64,
                        &akey_u64);
        daos_recx_t recx{0, n};
        daos_iod_t iod{};
        iod.iod_name = akey;
        iod.iod_nr = 1;
        if (iod_type == DaosIodType::kArray) {
          iod.iod_type = DAOS_IOD_ARRAY;
          iod.iod_size = 1;
          iod.iod_recxs = &recx;
        } else {
          iod.iod_type = DAOS_IOD_SINGLE;
          iod.iod_size = n;
          iod.iod_recxs = nullptr;
        }
        InlineSgl piece_sgl;
        piece_sgl.SetPayloadRange(payload, pos, n);
        rc = g_daos_ops->obj_update(oh, DAOS_TX_NONE, 0, &dkey, 1, &iod,
                                    &piece_sgl.sgl, nullptr);
      }
      if (rc != 0) {
        MaybeReconnectOnStale(rc, seen_gen);
        LOG(ERROR) << "DAOS sharded_obj put failed, key=" << piece_key << " "
                   << d_errdesc(rc);
        break;
      }
      pos += n;
    }
    return StatusFromDaos(rc, false);
  }

  daos_obj_id_t oid{};
  int rc = OidForKey(key, &oid);
  if (rc != 0) return StatusFromDaos(rc, false);
  daos_handle_t oh = DAOS_HDL_INVAL;
  rc = OpenArray(oid, DAOS_OO_RW, &oh);
  if (rc != 0) return StatusFromDaos(rc, false);
  daos_range_t range{0, payload.Size()};
  daos_array_iod_t iod{};
  iod.arr_nr = 1;
  iod.arr_rgs = &range;
  rc = daos_array_write(oh, DAOS_TX_NONE, &iod, &sgl_buf.sgl, nullptr);
  if (rc == 0 && truncate) {
    rc = daos_array_set_size(oh, DAOS_TX_NONE, payload.Size(), nullptr);
  }
  CloseArray(&oh);
  if (rc != 0) {
    MaybeReconnectOnStale(rc);
    LOG(ERROR) << "DAOS array put failed, key=" << key << " " << d_errdesc(rc);
  }
  return StatusFromDaos(rc, false);
}

Status DaosAccesser::Impl::Get(const std::string& key, std::string* data) {
  if (mode == DaosMode::kShardedObj) {
    const size_t slice_limit = EffectiveSliceBytes(dkey_slice);
    const size_t max_pieces = (dkey_slice == 0) ? 1 : 64;
    std::string buffer;
    for (size_t piece = 0; piece < max_pieces; ++piece) {
      const std::string piece_key = PieceKey(key, piece);
      daos_handle_t oh = DAOS_HDL_INVAL;
      daos_key_t dkey{}, akey{};
      uint64_t dkey_u64 = 0;
      uint64_t akey_u64 = 0;
      uint64_t seen_gen = 0;
      uint64_t size = 0;
      int rc = 0;
      {
        std::shared_lock<std::shared_mutex> slock(shard_mu);
        seen_gen = reconnect_gen.load(std::memory_order_relaxed);
        BindShardedKeys(piece_key, 0, &oh, &dkey, &akey, &dkey_u64, &akey_u64);
        if (iod_type == DaosIodType::kArray) {
          daos_recx_t max_recx{};
          rc = g_daos_ops->obj_query_key(oh, DAOS_TX_NONE,
                                         DAOS_GET_MAX | DAOS_GET_RECX, &dkey,
                                         &akey, &max_recx, nullptr);
          if (rc == 0) {
            size = max_recx.rx_idx + max_recx.rx_nr;
          }
        } else {
          daos_iod_t qiod{};
          qiod.iod_name = akey;
          qiod.iod_type = DAOS_IOD_SINGLE;
          qiod.iod_size = DAOS_REC_ANY;
          qiod.iod_nr = 1;
          qiod.iod_recxs = nullptr;
          rc = g_daos_ops->obj_fetch(oh, DAOS_TX_NONE, 0, &dkey, 1, &qiod,
                                     nullptr, nullptr, nullptr);
          if (rc == 0) {
            size = qiod.iod_size;
          }
        }
      }
      if (rc == -DER_NONEXIST) {
        if (piece == 0) return Status::NotFound("DAOS object not found");
        break;
      }
      if (rc != 0) {
        MaybeReconnectOnStale(rc, seen_gen);
        return StatusFromDaos(rc, false);
      }
      if (size == 0) {
        if (piece == 0) return Status::NotFound("DAOS object is empty");
        break;
      }
      if (size > std::numeric_limits<size_t>::max() - buffer.size()) {
        return Status::IoError("DAOS object is too large");
      }
      const size_t begin = buffer.size();
      buffer.resize(begin + static_cast<size_t>(size));
      InlineSgl sgl_buf;
      sgl_buf.SetSingleBuffer(buffer.data() + begin, static_cast<size_t>(size));
      daos_recx_t recx{0, size};
      daos_iod_t iod{};
      {
        std::shared_lock<std::shared_mutex> slock(shard_mu);
        seen_gen = reconnect_gen.load(std::memory_order_relaxed);
        BindShardedKeys(piece_key, 0, &oh, &dkey, &akey, &dkey_u64, &akey_u64);
        iod.iod_name = akey;
        iod.iod_nr = 1;
        if (iod_type == DaosIodType::kArray) {
          iod.iod_type = DAOS_IOD_ARRAY;
          iod.iod_size = 1;
          iod.iod_recxs = &recx;
        } else {
          iod.iod_type = DAOS_IOD_SINGLE;
          iod.iod_size = size;
          iod.iod_recxs = nullptr;
        }
        rc = g_daos_ops->obj_fetch(oh, DAOS_TX_NONE, 0, &dkey, 1, &iod,
                                   &sgl_buf.sgl, nullptr, nullptr);
      }
      if (rc != 0) {
        MaybeReconnectOnStale(rc, seen_gen);
        return StatusFromDaos(rc, false);
      }
      if (iod.iod_size == 0) return Status::NotFound("DAOS object not found");
      if (size < slice_limit) break;
    }
    if (buffer.empty()) return Status::NotFound("DAOS object is empty");
    *data = std::move(buffer);
    return Status::OK();
  }

  daos_obj_id_t oid{};
  int rc = OidForKey(key, &oid);
  if (rc != 0) return StatusFromDaos(rc, false);
  daos_handle_t oh = DAOS_HDL_INVAL;
  rc = OpenArray(oid, DAOS_OO_RO, &oh);
  if (rc != 0) return StatusFromDaos(rc, false);
  daos_size_t size = 0;
  rc = daos_array_get_size(oh, DAOS_TX_NONE, &size, nullptr);
  if (rc != 0) {
    CloseArray(&oh);
    MaybeReconnectOnStale(rc);
    return StatusFromDaos(rc, false);
  }
  if (size == 0) {
    CloseArray(&oh);
    return Status::NotFound("DAOS array is empty");
  }
  if (size > static_cast<daos_size_t>(std::numeric_limits<size_t>::max())) {
    CloseArray(&oh);
    return Status::IoError("DAOS array is too large");
  }
  std::string buffer(static_cast<size_t>(size), '\0');
  InlineSgl sgl_buf;
  sgl_buf.SetSingleBuffer(buffer.data(), buffer.size());
  daos_range_t range{0, size};
  daos_array_iod_t iod{};
  iod.arr_nr = 1;
  iod.arr_rgs = &range;
  rc = daos_array_read(oh, DAOS_TX_NONE, &iod, &sgl_buf.sgl, nullptr);
  CloseArray(&oh);
  if (rc != 0) {
    MaybeReconnectOnStale(rc);
    return StatusFromDaos(rc, false);
  }
  if (iod.arr_nr_read > 0) {
    buffer.resize(static_cast<size_t>(iod.arr_nr_read));
  } else if (sgl_buf.sgl.sg_nr_out == 0) {
    buffer.clear();
  } else if (iod.arr_nr_short_read > 0 && iod.arr_nr_short_read <= size) {
    buffer.resize(static_cast<size_t>(size - iod.arr_nr_short_read));
  }
  *data = std::move(buffer);
  return Status::OK();
}

Status DaosAccesser::Impl::Range(const std::string& key, off_t offset,
                                 size_t length, char* buffer) {
  if (offset < 0 || buffer == nullptr) {
    return Status::InvalidParam("DAOS range offset or buffer");
  }
  InlineSgl sgl_buf;
  sgl_buf.SetSingleBuffer(buffer, length);

  if (mode == DaosMode::kShardedObj) {
    const size_t slice_limit = EffectiveSliceBytes(dkey_slice);
    size_t pos = static_cast<size_t>(offset);
    const size_t end = pos + length;
    char* dst = buffer;
    while (pos < end) {
      const size_t piece = (dkey_slice == 0) ? 0 : (pos / dkey_slice);
      const size_t base = (dkey_slice == 0) ? 0 : (piece * dkey_slice);
      const size_t local_off = pos - base;
      const size_t max_end =
          (dkey_slice == 0) ? end : std::min(base + slice_limit, end);
      const size_t n = max_end - pos;
      const std::string piece_key = PieceKey(key, piece);
      daos_handle_t oh = DAOS_HDL_INVAL;
      daos_key_t dkey{}, akey{};
      uint64_t dkey_u64 = 0;
      uint64_t akey_u64 = 0;
      std::shared_lock<std::shared_mutex> slock(shard_mu);
      const uint64_t seen_gen = reconnect_gen.load(std::memory_order_relaxed);
      BindShardedKeys(piece_key, 0, &oh, &dkey, &akey, &dkey_u64, &akey_u64);
      if (iod_type == DaosIodType::kArray) {
        daos_recx_t recx{local_off, n};
        daos_iod_t iod{};
        iod.iod_name = akey;
        iod.iod_type = DAOS_IOD_ARRAY;
        iod.iod_size = 1;
        iod.iod_nr = 1;
        iod.iod_recxs = &recx;
        InlineSgl piece_sgl;
        piece_sgl.SetSingleBuffer(dst, n);
        int rc = g_daos_ops->obj_fetch(oh, DAOS_TX_NONE, 0, &dkey, 1, &iod,
                                       &piece_sgl.sgl, nullptr, nullptr);
        slock.unlock();
        if (rc != 0) {
          MaybeReconnectOnStale(rc, seen_gen);
          LOG(ERROR) << "DAOS sharded_obj range failed, key=" << piece_key
                     << " " << d_errdesc(rc);
          return StatusFromDaos(rc, false);
        }
        if (iod.iod_size == 0 && n > 0) {
          return Status::NotFound("DAOS object not found");
        }
      } else {
        bool fetched_direct = false;
        if (local_off == 0) {
          daos_iod_t iod{};
          iod.iod_name = akey;
          iod.iod_type = DAOS_IOD_SINGLE;
          iod.iod_size = n;
          iod.iod_nr = 1;
          iod.iod_recxs = nullptr;
          InlineSgl piece_sgl;
          piece_sgl.SetSingleBuffer(dst, n);
          int rc = daos_obj_fetch(oh, DAOS_TX_NONE, 0, &dkey, 1, &iod,
                                  &piece_sgl.sgl, nullptr, nullptr);
          if (rc == 0) {
            if (iod.iod_size == 0 && n > 0) {
              return Status::NotFound("DAOS object not found");
            }
            if (iod.iod_size < n) {
              return Status::IoError("DAOS single-value short read");
            }
            fetched_direct = true;
          } else if (rc != -DER_REC2BIG) {
            MaybeReconnectOnStale(rc);
            LOG(ERROR) << "DAOS sharded_obj single range failed, key="
                       << piece_key << " " << d_errdesc(rc);
            return StatusFromDaos(rc, false);
          }
        }
        if (!fetched_direct) {
          daos_iod_t qiod{};
          qiod.iod_name = akey;
          qiod.iod_type = DAOS_IOD_SINGLE;
          qiod.iod_size = DAOS_REC_ANY;
          qiod.iod_nr = 1;
          qiod.iod_recxs = nullptr;
          int rc = daos_obj_fetch(oh, DAOS_TX_NONE, 0, &dkey, 1, &qiod, nullptr,
                                  nullptr, nullptr);
          if (rc == -DER_NONEXIST || (rc == 0 && qiod.iod_size == 0)) {
            return Status::NotFound("DAOS object not found");
          }
          if (rc != 0) {
            MaybeReconnectOnStale(rc);
            return StatusFromDaos(rc, false);
          }
          if (local_off + n > qiod.iod_size) {
            return Status::IoError("DAOS single-value range out of bounds");
          }
          std::string tmp(static_cast<size_t>(qiod.iod_size), '\0');
          InlineSgl tmp_sgl;
          tmp_sgl.SetSingleBuffer(tmp.data(), tmp.size());
          daos_iod_t riod{};
          riod.iod_name = akey;
          riod.iod_type = DAOS_IOD_SINGLE;
          riod.iod_size = qiod.iod_size;
          riod.iod_nr = 1;
          riod.iod_recxs = nullptr;
          rc = daos_obj_fetch(oh, DAOS_TX_NONE, 0, &dkey, 1, &riod,
                              &tmp_sgl.sgl, nullptr, nullptr);
          if (rc != 0) {
            MaybeReconnectOnStale(rc);
            return StatusFromDaos(rc, false);
          }
          if (riod.iod_size < local_off + n) {
            return Status::IoError("DAOS single-value short read");
          }
          std::memcpy(dst, tmp.data() + local_off, n);
        }
      }
      dst += n;
      pos += n;
    }
    return Status::OK();
  }

  daos_obj_id_t oid{};
  int rc = OidForKey(key, &oid);
  if (rc != 0) return StatusFromDaos(rc, false);
  daos_handle_t oh = DAOS_HDL_INVAL;
  rc = OpenArray(oid, DAOS_OO_RO, &oh);
  if (rc != 0) return StatusFromDaos(rc, false);
  daos_range_t range{static_cast<daos_off_t>(offset), length};
  daos_array_iod_t iod{};
  iod.arr_nr = 1;
  iod.arr_rgs = &range;
  rc = daos_array_read(oh, DAOS_TX_NONE, &iod, &sgl_buf.sgl, nullptr);
  if (rc == 0 && sgl_buf.sgl.sg_nr_out == 0 && iod.arr_nr_read == 0 &&
      length > 0) {
    daos_size_t size = 0;
    rc = daos_array_get_size(oh, DAOS_TX_NONE, &size, nullptr);
    CloseArray(&oh);
    if (rc != 0) return StatusFromDaos(rc, false);
    if (size == 0) return Status::NotFound("DAOS array is empty");
    return Status::OK();
  }
  CloseArray(&oh);
  if (rc != 0) {
    MaybeReconnectOnStale(rc);
    LOG(ERROR) << "DAOS array range failed, key=" << key << " "
               << d_errdesc(rc);
  }
  return StatusFromDaos(rc, false);
}

Status DaosAccesser::Impl::Delete(const std::string& key) {
  if (mode == DaosMode::kShardedObj) {
    const size_t max_pieces = (dkey_slice == 0) ? 1 : 64;
    int rc = 0;
    for (size_t piece = 0; piece < max_pieces; ++piece) {
      const std::string piece_key = PieceKey(key, piece);
      daos_handle_t oh = DAOS_HDL_INVAL;
      daos_key_t dkey{}, akey{};
      uint64_t dkey_u64 = 0;
      uint64_t akey_u64 = 0;
      uint64_t seen_gen = 0;
      {
        std::shared_lock<std::shared_mutex> slock(shard_mu);
        seen_gen = reconnect_gen.load(std::memory_order_relaxed);
        BindShardedKeys(piece_key, 0, &oh, &dkey, &akey, &dkey_u64, &akey_u64);
        if (dkey_mode == DaosDkeyMode::kIndependent ||
            (use_fs_layout && (dkey_u64 >> 63) != 0)) {
          rc = g_daos_ops->obj_punch_dkeys(oh, DAOS_TX_NONE, 0, 1, &dkey,
                                           nullptr);
        } else {
          rc = g_daos_ops->obj_punch_akeys(oh, DAOS_TX_NONE, 0, &dkey, 1, &akey,
                                           nullptr);
        }
      }
      if (rc == -DER_NONEXIST) {
        if (piece > 0) rc = 0;
        break;
      }
      if (rc != 0) {
        MaybeReconnectOnStale(rc, seen_gen);
        LOG(ERROR) << "DAOS sharded_obj delete failed, key=" << piece_key << " "
                   << d_errdesc(rc);
        break;
      }
    }
    return StatusFromDaos(rc, true);
  }

  daos_obj_id_t oid{};
  int rc = OidForKey(key, &oid);
  if (rc != 0) return StatusFromDaos(rc, false);
  daos_handle_t oh = DAOS_HDL_INVAL;
  rc = OpenArray(oid, DAOS_OO_RW, &oh);
  if (rc != 0) return StatusFromDaos(rc, false);
  rc = daos_array_destroy(oh, DAOS_TX_NONE, nullptr);
  CloseArray(&oh);
  if (rc != 0 && rc != -DER_NONEXIST) {
    MaybeReconnectOnStale(rc);
    LOG(ERROR) << "DAOS array delete failed, key=" << key << " "
               << d_errdesc(rc);
  }
  return StatusFromDaos(rc, true);
}

bool DaosAccesser::Impl::BlockExist(const std::string& key) {
  if (mode == DaosMode::kShardedObj) {
    std::shared_lock<std::shared_mutex> slock(shard_mu);
    daos_handle_t oh = DAOS_HDL_INVAL;
    daos_key_t dkey{}, akey{};
    uint64_t dkey_u64 = 0;
    uint64_t akey_u64 = 0;
    BindShardedKeys(key, 0, &oh, &dkey, &akey, &dkey_u64, &akey_u64);
    if (iod_type == DaosIodType::kArray) {
      daos_recx_t recx{};
      int rc = g_daos_ops->obj_query_key(oh, DAOS_TX_NONE,
                                         DAOS_GET_MAX | DAOS_GET_RECX, &dkey,
                                         &akey, &recx, nullptr);
      return rc == 0 && recx.rx_nr > 0;
    }
    daos_iod_t qiod{};
    qiod.iod_name = akey;
    qiod.iod_type = DAOS_IOD_SINGLE;
    qiod.iod_size = DAOS_REC_ANY;
    qiod.iod_nr = 1;
    qiod.iod_recxs = nullptr;
    int rc = g_daos_ops->obj_fetch(oh, DAOS_TX_NONE, 0, &dkey, 1, &qiod,
                                   nullptr, nullptr, nullptr);
    return rc == 0 && qiod.iod_size > 0;
  }

  daos_obj_id_t oid{};
  if (OidForKey(key, &oid) != 0) return false;
  daos_handle_t oh = DAOS_HDL_INVAL;
  if (OpenArray(oid, DAOS_OO_RO, &oh) != 0) return false;
  daos_size_t size = 0;
  int rc = daos_array_get_size(oh, DAOS_TX_NONE, &size, nullptr);
  CloseArray(&oh);
  return rc == 0 && size > 0;
}

DaosAccesser::Impl::Queue* DaosAccesser::Impl::PickQueue() {
  thread_local const uint32_t tl_seed =
      thread_seed.fetch_add(1, std::memory_order_relaxed);
  thread_local uint32_t tl_cnt = 0;
  const uint32_t nq = static_cast<uint32_t>(queues.size());
  const uint32_t index = (thread_seed.load(std::memory_order_relaxed) >= nq)
                             ? (tl_seed % nq)
                             : ((tl_seed + (tl_cnt++ >> 5)) % nq);
  return queues[index].get();
}

DaosAccesser::Impl::Op* DaosAccesser::Impl::AcquireOp(Queue* queue) {
  Op* op = queue->free_pool.Pop();
  if (op == nullptr) {
    op = new Op();
  }
  op->queue_index = queue->index;
  return op;
}

void DaosAccesser::Impl::ReleaseOp(Queue* queue, Op* op) {
  op->ResetForReuse();
  if (!queue->free_pool.Push(op)) {
    delete op;
  }
}

void DaosAccesser::Impl::CompleteCallback(Op* op, int rc) {
  if (op->fanout) {
    auto fan = std::move(op->fanout);
    fan->Note(rc);
    if (fan->remaining.fetch_sub(1, std::memory_order_acq_rel) != 1) {
      return;
    }
    const int err = fan->error.load(std::memory_order_acquire);
    if (fan->kind == OpKind::kPut) {
      auto ctx = std::move(fan->put);
      ctx->status = err == 0 ? Status::OK() : StatusFromDaos(err, false);
      ctx->cb(ctx);
    } else if (fan->kind == OpKind::kGet) {
      auto ctx = std::move(fan->get);
      if (err < 0) {
        ctx->status = StatusFromDaos(err, false);
      } else {
        ctx->status = Status::OK();
        ctx->actual_len = ctx->len;
      }
      ctx->cb(ctx);
    }
    return;
  }
  switch (op->kind) {
    case OpKind::kPut: {
      auto ctx = std::move(op->put);
      ctx->status = StatusFromDaos(rc, false);
      ctx->cb(ctx);
      break;
    }
    case OpKind::kGet: {
      auto ctx = std::move(op->get);
      if (rc < 0) {
        ctx->status = StatusFromDaos(rc, false);
      } else {
        ctx->status = Status::OK();
        ctx->actual_len = static_cast<size_t>(rc);
      }
      ctx->cb(ctx);
      break;
    }
    case OpKind::kDelete: {
      auto ctx = std::move(op->del);
      ctx->status = StatusFromDaos(rc, true);
      ctx->cb(ctx);
      break;
    }
    case OpKind::kBatchDeleteShard: {
      auto batch = std::move(op->batch);
      batch->Done(rc);
      break;
    }
  }
}

bool DaosAccesser::Impl::TryScheduleRetryOnReactor(Queue* queue, Op* op, int rc,
                                                   bool count_inflight) {
  if (rc >= 0 || op->max_retries == 0 || op->fanout ||
      closed.load(std::memory_order_relaxed) ||
      queue->stop.load(std::memory_order_relaxed)) {
    return false;
  }
  if (op->kind != OpKind::kPut && op->kind != OpKind::kGet &&
      op->kind != OpKind::kDelete) {
    return false;
  }
  const Status st = StatusFromDaos(rc, op->kind == OpKind::kDelete);
  if (!IsRetriableStorageStatus(st)) {
    return false;
  }

  const uint64_t now_ns = SteadyNowNs();
  if (op->first_retry_ns == 0) {
    op->first_retry_ns = now_ns;
  }
  // When a local handle is evicted (-DER_NO_HDL / -DER_EXCLUDED, e.g. on
  // daos_agent restart or rank exclusion), libdaos fails immediately in 0ms
  // while background ReconnectHandles + reopening 2*N shard ohs takes ~0.9-1.4s
  // (longer than 10 linear Get backoffs = 0.55s). Keep the op alive on the
  // non-blocking retry heap within daos_stale_reconnect_wait_ms without burning
  // retry_attempt against the dead handle generation.
  const uint64_t stale_budget_ns =
      static_cast<uint64_t>(FLAGS_daos_stale_reconnect_wait_ms) * 1000000ULL;
  const bool stale_wait_active =
      IsStaleHandleError(rc) && stale_budget_ns > 0 &&
      (now_ns - op->first_retry_ns) < stale_budget_ns;
  const bool awaiting_new_gen =
      stale_wait_active &&
      (reconnect_in_progress.load(std::memory_order_acquire) ||
       op->seen_gen != reconnect_gen.load(std::memory_order_acquire));

  if (!stale_wait_active && op->retry_attempt >= op->max_retries) {
    return false;
  }

  if (op->owns_oh) {
    CloseArray(&op->oh);
    op->owns_oh = false;
  }
  if (op->ev_live) {
    g_daos_ops->event_fini(&op->ev);
    op->ev_live = false;
  }
  if (count_inflight) {
    --queue->inflight;
  }

  if (!awaiting_new_gen || op->retry_attempt == 0) {
    ++op->retry_attempt;
  }
  switch (op->kind) {
    case OpKind::kPut:
      op->phase = Phase::kWrite;
      op->sgl_buf.sgl.sg_nr_out = 0;
      if (mode == DaosMode::kArray) {
        op->BindArrayIo(0, op->put->payload.Size());
      }
      op->put->retry = op->retry_attempt;
      op->put->backend_retried = true;
      break;
    case OpKind::kGet:
      op->phase = Phase::kRead;
      if (!op->bounce_buf.empty()) {
        op->bounce_buf.clear();
      }
      op->sgl_buf.SetSingleBuffer(op->user_dst, op->slice_len);
      if (mode == DaosMode::kArray) {
        op->BindArrayIo(static_cast<daos_off_t>(op->get->offset), op->get->len);
      }
      op->get->retry = op->retry_attempt;
      op->get->backend_retried = true;
      break;
    case OpKind::kDelete:
      op->phase = Phase::kDestroy;
      op->del->retry = op->retry_attempt;
      op->del->backend_retried = true;
      break;
    case OpKind::kBatchDeleteShard:
      return false;
  }

  constexpr uint64_t kReconnectPollNs = 50ULL * 1000000ULL;   // 50ms
  constexpr uint64_t kNewGenReadyNs = 2ULL * 1000000ULL;      // 2ms
  uint64_t backoff_ns = 0;
  if (awaiting_new_gen) {
    backoff_ns = (op->seen_gen != reconnect_gen.load(std::memory_order_acquire))
                     ? kNewGenReadyNs
                     : kReconnectPollNs;
  } else {
    backoff_ns = ComputeDirectRetryBackoffNs(op->retry_attempt,
                                             op->kind == OpKind::kPut);
  }
  op->retry_at_ns = now_ns + backoff_ns;
  queue->PushRetry(op);
  return true;
}

void DaosAccesser::Impl::Finish(Queue* queue, Op* op, int rc,
                                bool count_inflight) {
  if (rc < 0) {
    if (IsStaleHandleError(rc)) {
      ScheduleAsyncReconnect(rc, op->seen_gen);
    }
    if (TryScheduleRetryOnReactor(queue, op, rc, count_inflight)) {
      return;
    }
  }
  const uint64_t t_before_fini = profile ? SteadyNowNs() : 0;
  if (op->owns_oh) {
    CloseArray(&op->oh);
    op->owns_oh = false;
  }
  if (op->ev_live) {
    g_daos_ops->event_fini(&op->ev);
    op->ev_live = false;
  }
  const uint64_t t_after_fini = profile ? SteadyNowNs() : 0;
  if (count_inflight) {
    --queue->inflight;
  }
  CompleteCallback(op, rc);
  if (profile && op->t_polled_ns > 0 && op->t_launched_ns > 0) {
    const uint64_t t_after_cb = SteadyNowNs();
    ++queue->prof_ops;
    if (op->t_ctx_start_ns > 0 && op->t_daos_enter_ns >= op->t_ctx_start_ns) {
      queue->prof_wrapper_in_ns += (op->t_daos_enter_ns - op->t_ctx_start_ns);
    }
    if (op->t_enqueued_ns >= op->t_daos_enter_ns) {
      queue->prof_daos_enq_ns += (op->t_enqueued_ns - op->t_daos_enter_ns);
    }
    if (op->t_reactor_pop_ns >= op->t_enqueued_ns) {
      queue->prof_q_wait_ns += (op->t_reactor_pop_ns - op->t_enqueued_ns);
    }
    if (op->t_launched_ns >= op->t_reactor_pop_ns) {
      queue->prof_launch_ns += (op->t_launched_ns - op->t_reactor_pop_ns);
    }
    if (op->t_polled_ns >= op->t_launched_ns) {
      queue->prof_rtt_ns += (op->t_polled_ns - op->t_launched_ns);
    }
    if (t_before_fini >= op->t_polled_ns) {
      queue->prof_batch_wait_ns += (t_before_fini - op->t_polled_ns);
    }
    if (t_after_fini >= t_before_fini) {
      queue->prof_fini_ns += (t_after_fini - t_before_fini);
    }
    if (t_after_cb >= t_after_fini) {
      queue->prof_cb_ns += (t_after_cb - t_after_fini);
    }
  }
  ReleaseOp(queue, op);
}

int DaosAccesser::Impl::Rearm(Queue* queue, Op* op) {
  if (op->ev_live) {
    int rc = g_daos_ops->event_fini(&op->ev);
    op->ev_live = false;
    if (rc != 0) return rc;
  }
  std::memset(&op->ev, 0, sizeof(op->ev));
  int rc = g_daos_ops->event_init(&op->ev, queue->eq, nullptr);
  if (rc == 0) op->ev_live = true;
  return rc;
}

int DaosAccesser::Impl::Launch(Op* op) {
  if (mode == DaosMode::kShardedObj) {
    switch (op->phase) {
      case Phase::kWrite:
        return g_daos_ops->obj_update(op->oh, DAOS_TX_NONE, 0, &op->dkey, 1,
                                      &op->obj_iod, &op->sgl_buf.sgl, &op->ev);
      case Phase::kStat:
        return g_daos_ops->obj_fetch(op->oh, DAOS_TX_NONE, 0, &op->dkey, 1,
                                     &op->obj_iod, nullptr, nullptr, &op->ev);
      case Phase::kRead:
        return g_daos_ops->obj_fetch(op->oh, DAOS_TX_NONE, 0, &op->dkey, 1,
                                     &op->obj_iod, &op->sgl_buf.sgl, nullptr,
                                     &op->ev);
      case Phase::kDestroy:
        if (dkey_mode == DaosDkeyMode::kIndependent ||
            (use_fs_layout && (op->dkey_u64 >> 63) != 0)) {
          return g_daos_ops->obj_punch_dkeys(op->oh, DAOS_TX_NONE, 0, 1,
                                             &op->dkey, &op->ev);
        }
        return g_daos_ops->obj_punch_akeys(op->oh, DAOS_TX_NONE, 0, &op->dkey,
                                           1, &op->akey, &op->ev);
      case Phase::kTruncate:
        return -DER_INVAL;
    }
    return -DER_INVAL;
  }

  switch (op->phase) {
    case Phase::kWrite:
      return daos_array_write(op->oh, DAOS_TX_NONE, &op->arr_iod,
                              &op->sgl_buf.sgl, &op->ev);
    case Phase::kTruncate:
      return daos_array_set_size(op->oh, DAOS_TX_NONE, op->arr_range.rg_len,
                                 &op->ev);
    case Phase::kRead:
      return daos_array_read(op->oh, DAOS_TX_NONE, &op->arr_iod,
                             &op->sgl_buf.sgl, &op->ev);
    case Phase::kStat:
      return daos_array_get_size(op->oh, DAOS_TX_NONE, &op->obj_size, &op->ev);
    case Phase::kDestroy:
      return daos_array_destroy(op->oh, DAOS_TX_NONE, &op->ev);
  }
  return -DER_INVAL;
}

void DaosAccesser::Impl::StartOpOnReactor(Queue* queue, Op* op) {
  if (profile) {
    op->t_reactor_pop_ns = SteadyNowNs();
  }
  int rc = 0;
  std::shared_lock<std::shared_mutex> slock;
  if (mode == DaosMode::kShardedObj) {
    slock = std::shared_lock<std::shared_mutex>(shard_mu);
    op->seen_gen = reconnect_gen.load(std::memory_order_relaxed);
    BindShardedKeys(op->KeyView(), op->known_block_size, &op->oh, &op->dkey,
                    &op->akey, &op->dkey_u64, &op->akey_u64);
    if (op->kind == OpKind::kPut) {
      const daos_size_t len =
          op->fanout ? op->slice_len : op->put->payload.Size();
      const daos_off_t off = op->fanout ? op->slice_off : 0;
      if (iod_type == DaosIodType::kArray) {
        op->BindObjArrayIo(off, len, /*iod_size=*/1);
      } else {
        op->BindObjSingleIo(/*iod_size=*/len);
      }
    } else if (op->kind == OpKind::kGet) {
      const daos_size_t len = op->slice_len;
      const daos_off_t off = op->slice_off;
      if (iod_type == DaosIodType::kArray) {
        op->BindObjArrayIo(off, len, /*iod_size=*/1);
        op->phase = Phase::kRead;
      } else if (off == 0) {
        op->BindObjSingleIo(/*iod_size=*/len);
        op->phase = Phase::kRead;
      } else {
        op->BindObjSingleIo(/*iod_size=*/DAOS_REC_ANY);
        op->phase = Phase::kStat;
      }
    }
  } else {
    daos_obj_id_t oid{};
    rc = OidForKey(op->KeyView(), &oid);
    if (rc == 0) {
      const unsigned int open_mode =
          (op->kind == OpKind::kGet) ? DAOS_OO_RO : DAOS_OO_RW;
      rc = OpenArray(oid, open_mode, &op->oh);
      if (rc == 0) op->owns_oh = true;
    }
    if (rc != 0) {
      Finish(queue, op, rc, /*count_inflight=*/false);
      return;
    }
  }

  std::memset(&op->ev, 0, sizeof(op->ev));
  rc = g_daos_ops->event_init(&op->ev, queue->eq, nullptr);
  if (rc != 0) {
    Finish(queue, op, rc, /*count_inflight=*/false);
    return;
  }
  op->ev_live = true;
  ++queue->inflight;

  rc = Launch(op);
  if (profile) {
    op->t_launched_ns = SteadyNowNs();
  }
  if (rc != 0) {
    Finish(queue, op, rc, /*count_inflight=*/true);
  }
}

void DaosAccesser::Impl::OnEvent(Queue* queue, Op* op) {
  const int rc = op->ev.ev_error;

  if (mode == DaosMode::kShardedObj) {
    switch (op->phase) {
      case Phase::kWrite:
        Finish(queue, op, rc, true);
        return;
      case Phase::kDestroy:
        Finish(queue, op, rc == -DER_NONEXIST ? 0 : rc, true);
        return;
      case Phase::kStat: {
        if (rc != 0) {
          Finish(queue, op, rc, true);
          return;
        }
        const daos_size_t actual_sz = op->obj_iod.iod_size;
        if (actual_sz == 0) {
          Finish(queue, op, -DER_NONEXIST, true);
          return;
        }
        if (static_cast<uint64_t>(op->slice_off) + op->slice_len > actual_sz) {
          Finish(queue, op, -DER_IO, true);
          return;
        }
        op->bounce_buf.resize(static_cast<size_t>(actual_sz));
        op->sgl_buf.SetSingleBuffer(op->bounce_buf.data(),
                                    op->bounce_buf.size());
        op->BindObjSingleIo(actual_sz);
        op->phase = Phase::kRead;
        int next = Rearm(queue, op);
        if (next == 0) next = Launch(op);
        if (next != 0) Finish(queue, op, next, true);
        return;
      }
      case Phase::kRead:
        if (rc == -DER_REC2BIG && iod_type == DaosIodType::kSingle &&
            op->bounce_buf.empty()) {
          op->BindObjSingleIo(DAOS_REC_ANY);
          op->phase = Phase::kStat;
          int next = Rearm(queue, op);
          if (next == 0) next = Launch(op);
          if (next != 0) Finish(queue, op, next, true);
          return;
        }
        if (rc != 0) {
          Finish(queue, op, rc, true);
          return;
        }
        if (op->obj_iod.iod_size == 0 && op->slice_len > 0) {
          Finish(queue, op, -DER_NONEXIST, true);
          return;
        }
        if (iod_type == DaosIodType::kSingle) {
          if (!op->bounce_buf.empty()) {
            if (op->obj_iod.iod_size <
                static_cast<uint64_t>(op->slice_off) + op->slice_len) {
              Finish(queue, op, -DER_IO, true);
              return;
            }
            std::memcpy(
                op->user_dst,
                op->bounce_buf.data() + static_cast<size_t>(op->slice_off),
                static_cast<size_t>(op->slice_len));
          } else if (op->obj_iod.iod_size < op->slice_len) {
            Finish(queue, op, -DER_IO, true);
            return;
          }
        }
        if (op->slice_len >
            static_cast<uint64_t>(std::numeric_limits<int>::max())) {
          Finish(queue, op, -DER_OVERFLOW, true);
          return;
        }
        Finish(queue, op, static_cast<int>(op->slice_len), true);
        return;
      default:
        Finish(queue, op, -DER_INVAL, true);
        return;
    }
  }

  switch (op->phase) {
    case Phase::kWrite:
      if (rc != 0 || !truncate) {
        Finish(queue, op, rc, true);
        return;
      }
      op->phase = Phase::kTruncate;
      break;
    case Phase::kTruncate:
      Finish(queue, op, rc, true);
      return;
    case Phase::kDestroy:
      Finish(queue, op, rc == -DER_NONEXIST ? 0 : rc, true);
      return;
    case Phase::kRead:
      if (rc != 0) {
        Finish(queue, op, rc, true);
        return;
      }
      if (op->arr_range.rg_len == 0) {
        Finish(queue, op, 0, true);
        return;
      }
      if (op->arr_iod.arr_nr_read > 0 || op->sgl_buf.sgl.sg_nr_out > 0) {
        daos_size_t actual = op->arr_iod.arr_nr_read;
        if (actual == 0) {
          actual = (op->arr_iod.arr_nr_short_read <= op->arr_range.rg_len)
                       ? (op->arr_range.rg_len - op->arr_iod.arr_nr_short_read)
                       : op->arr_range.rg_len;
        }
        if (actual >
            static_cast<daos_size_t>(std::numeric_limits<int>::max())) {
          Finish(queue, op, -DER_OVERFLOW, true);
          return;
        }
        Finish(queue, op, static_cast<int>(actual), true);
        return;
      }
      op->phase = Phase::kStat;
      break;
    case Phase::kStat:
      if (rc != 0) {
        Finish(queue, op, rc, true);
        return;
      }
      Finish(queue, op, op->obj_size == 0 ? -DER_NONEXIST : 0, true);
      return;
  }

  int next = Rearm(queue, op);
  if (next == 0) next = Launch(op);
  if (next != 0) Finish(queue, op, next, true);
}

int DaosAccesser::Impl::DrainPending(Queue* queue, int max_count) {
  int drained = 0;
  while (drained < max_count) {
    Op* op = queue->PopMpsc();
    if (op == nullptr) break;
    queue->pending_approx.fetch_sub(1, std::memory_order_relaxed);
    StartOpOnReactor(queue, op);
    ++drained;
  }
  return drained;
}

int DaosAccesser::Impl::DrainReadyRetries(Queue* queue, int max_count) {
  if (queue->retry_heap.empty() || max_count <= 0) {
    return 0;
  }
  const uint64_t now = SteadyNowNs();
  int drained = 0;
  while (drained < max_count && !queue->retry_heap.empty()) {
    if (queue->TopRetry()->retry_at_ns > now) {
      break;
    }
    Op* op = queue->PopRetry();
    StartOpOnReactor(queue, op);
    ++drained;
  }
  return drained;
}

void DaosAccesser::Impl::CancelAllRetries(Queue* queue) {
  while (!queue->retry_heap.empty()) {
    Op* op = queue->PopRetry();
    op->max_retries = 0;
    Finish(queue, op, -DER_CANCELED, /*count_inflight=*/false);
  }
}

void DaosAccesser::Impl::ReactorLoop(Queue* queue) {
  if (queue->pin_cpu >= 0) {
    PinCurrentThreadToCpu(queue->pin_cpu);
  }

  constexpr unsigned kBatch = 32;
  daos_event_t* events[kBatch];

  while (true) {
    const int max_inflight = std::max(1, FLAGS_daos_max_inflight_per_eq);
    int budget = max_inflight - queue->inflight;
    int drained = 0;
    if (budget > 0) {
      const int rd = DrainReadyRetries(queue, std::min(budget, 16));
      drained += rd;
      budget -= rd;
      if (budget > 0) {
        drained += DrainPending(queue, std::min(budget, 16));
      }
    }

    if (queue->inflight > 0) {
      if (profile) ++queue->prof_polls;
      const int64_t timeout = poll_busy ? DAOS_EQ_NOWAIT : 1000;
      int n = g_daos_ops->eq_poll(queue->eq, /*wait_running=*/1, timeout,
                                  kBatch, events);
      if (n > 0) {
        const uint64_t t_polled = profile ? SteadyNowNs() : 0;
        if (profile) ++queue->prof_poll_hits;
        for (int i = 0; i < n; ++i) {
          Op* op = static_cast<Op*>(reinterpret_cast<OpHeader*>(events[i]));
          if (profile) op->t_polled_ns = t_polled;
          OnEvent(queue, op);
          if ((i & 3) == 3) {
            int inner_budget = max_inflight - queue->inflight;
            if (inner_budget > 0) {
              const int rd =
                  DrainReadyRetries(queue, std::min(inner_budget, 4));
              inner_budget -= rd;
              if (inner_budget > 0 &&
                  queue->pending_approx.load(std::memory_order_relaxed) > 0) {
                DrainPending(queue, std::min(inner_budget, 8));
              }
            }
          }
        }
        continue;
      }
      if (n < 0 && n != -DER_SHUTDOWN && n != -DER_NONEXIST) {
        LOG(ERROR) << "daos_eq_poll failed: " << d_errdesc(n);
      }
      if (drained == 0 && poll_busy &&
          queue->pending_approx.load(std::memory_order_relaxed) == 0) {
        CpuRelax();
      }
      continue;
    }

    if (queue->pending_approx.load(std::memory_order_acquire) > 0) {
      continue;
    }
    if (queue->stop.load(std::memory_order_acquire)) {
      CancelAllRetries(queue);
      if (DrainPending(queue, 64) > 0) continue;
      break;
    }
    if (!queue->retry_heap.empty() &&
        queue->TopRetry()->retry_at_ns <= SteadyNowNs()) {
      continue;
    }

    std::unique_lock<std::mutex> lock(queue->sleep_mu);
    queue->sleeping.store(true, std::memory_order_seq_cst);
    if (queue->pending_approx.load(std::memory_order_seq_cst) > 0 ||
        queue->stop.load(std::memory_order_seq_cst)) {
      queue->sleeping.store(false, std::memory_order_relaxed);
      continue;
    }
    if (!queue->retry_heap.empty()) {
      const uint64_t now = SteadyNowNs();
      const uint64_t due = queue->TopRetry()->retry_at_ns;
      if (due <= now) {
        queue->sleeping.store(false, std::memory_order_relaxed);
        continue;
      }
      queue->sleep_cv.wait_for(
          lock, std::chrono::nanoseconds(due - now), [queue]() {
            return queue->pending_approx.load(std::memory_order_acquire) > 0 ||
                   queue->stop.load(std::memory_order_acquire);
          });
    } else {
      queue->sleep_cv.wait(lock, [queue]() {
        return queue->pending_approx.load(std::memory_order_acquire) > 0 ||
               queue->stop.load(std::memory_order_acquire);
      });
    }
    queue->sleeping.store(false, std::memory_order_relaxed);
  }
}

void DaosAccesser::Impl::Enqueue(Queue* queue, Op* op) {
  active_submits.fetch_add(1, std::memory_order_seq_cst);
  if (closed.load(std::memory_order_seq_cst)) {
    active_submits.fetch_sub(1, std::memory_order_release);
    CompleteCallback(op, -DER_CANCELED);
    ReleaseOp(queue, op);
    return;
  }

  if (profile) {
    op->t_enqueued_ns = SteadyNowNs();
  }
  queue->PushMpsc(op);
  queue->pending_approx.fetch_add(1, std::memory_order_seq_cst);
  if (queue->sleeping.load(std::memory_order_seq_cst)) {
    std::lock_guard<std::mutex> lock(queue->sleep_mu);
    queue->sleep_cv.notify_one();
  }
  active_submits.fetch_sub(1, std::memory_order_release);
}

DaosAccesser::DaosAccesser(const DaosOptions& options) : options_(options) {}

DaosAccesser::~DaosAccesser() { Stop(); }

bool DaosAccesser::Init() {
  impl_ = std::make_unique<Impl>(options_);
  if (!impl_->Start()) {
    impl_.reset();
    return false;
  }
  return true;
}

bool DaosAccesser::Stop() {
  impl_.reset();
  return true;
}

bool DaosAccesser::ContainerExist() {
  return impl_ != nullptr && impl_->cont_conn != nullptr &&
         !daos_handle_is_inval(impl_->cont_conn->coh);
}

Status DaosAccesser::Put(const std::string& key, const PutPayload& payload) {
  if (impl_ == nullptr) {
    return Status::Internal("DAOS accesser is not initialized");
  }
  return impl_->Put(key, payload);
}

Status DaosAccesser::Get(const std::string& key, std::string* data) {
  if (impl_ == nullptr) {
    return Status::Internal("DAOS accesser is not initialized");
  }
  return impl_->Get(key, data);
}

Status DaosAccesser::Range(const std::string& key, off_t offset, size_t length,
                           char* buffer) {
  if (impl_ == nullptr) {
    return Status::Internal("DAOS accesser is not initialized");
  }
  return impl_->Range(key, offset, length, buffer);
}

bool DaosAccesser::BlockExist(const std::string& key) {
  return impl_ != nullptr && impl_->BlockExist(key);
}

Status DaosAccesser::Delete(const std::string& key) {
  if (impl_ == nullptr) {
    return Status::Internal("DAOS accesser is not initialized");
  }
  return impl_->Delete(key);
}

Status DaosAccesser::BatchDelete(const std::list<std::string>& keys) {
  if (keys.empty()) return Status::OK();
  Status status = Status::OK();
  std::mutex mu;
  std::condition_variable cv;
  bool done = false;
  auto context = std::make_shared<BatchDeleteObjectAsyncContext>(keys);
  context->cb = [&](const std::shared_ptr<BatchDeleteObjectAsyncContext>& ctx) {
    std::lock_guard<std::mutex> lock(mu);
    status = ctx->status;
    done = true;
    cv.notify_one();
  };
  AsyncBatchDelete(keys, context);
  std::unique_lock<std::mutex> lock(mu);
  cv.wait(lock, [&]() { return done; });
  return status;
}

void DaosAccesser::AsyncPut(const std::string& key,
                            std::shared_ptr<PutObjectAsyncContext> context) {
  if (impl_ == nullptr || impl_->queues.empty()) {
    context->status = Status::Internal("DAOS accesser is not initialized");
    context->cb(context);
    return;
  }
  const size_t put_size = context->payload.Size();
  const size_t slice_cfg = impl_->dkey_slice;
  if (impl_->mode == DaosMode::kShardedObj &&
      SpansDkeySlices(0, put_size, slice_cfg)) {
    auto fan = std::make_shared<Impl::Op::SliceFanout>();
    fan->kind = Impl::OpKind::kPut;
    fan->put = std::move(context);
    const int pieces = static_cast<int>((put_size + slice_cfg - 1) / slice_cfg);
    fan->remaining.store(pieces, std::memory_order_relaxed);
    for (int piece = 0; piece < pieces; ++piece) {
      const size_t off = static_cast<size_t>(piece) * slice_cfg;
      const size_t len = std::min(slice_cfg, put_size - off);
      auto* queue = impl_->PickQueue();
      auto* op = impl_->AcquireOp(queue);
      op->kind = Impl::OpKind::kPut;
      op->phase = Impl::Phase::kWrite;
      op->known_block_size = put_size;
      op->SetKey(PieceKey(key, static_cast<size_t>(piece)));
      op->fanout = fan;
      op->slice_off = 0;
      op->slice_len = len;
      op->sgl_buf.SetPayloadRange(fan->put->payload, off, len);
      impl_->Enqueue(queue, op);
    }
    return;
  }
  const uint64_t t_enter = impl_->profile ? SteadyNowNs() : 0;
  auto* queue = impl_->PickQueue();
  auto* op = impl_->AcquireOp(queue);
  if (impl_->profile) {
    op->t_ctx_start_ns = static_cast<uint64_t>(context->start_time) * 1000ULL;
    op->t_daos_enter_ns = t_enter;
  }
  op->kind = Impl::OpKind::kPut;
  op->phase = Impl::Phase::kWrite;
  op->known_block_size = put_size;
  op->SetKey(key);
  if (context->max_retries > 0) {
    op->max_retries = context->max_retries;
    context->backend_retried = true;
  }
  op->put = std::move(context);
  op->sgl_buf.SetPayload(op->put->payload);
  if (impl_->mode == DaosMode::kArray) {
    op->BindArrayIo(0, op->put->payload.Size());
  }
  impl_->Enqueue(queue, op);
}

void DaosAccesser::AsyncGet(const std::string& key,
                            std::shared_ptr<GetObjectAsyncContext> context) {
  if (impl_ == nullptr || impl_->queues.empty()) {
    context->status = Status::Internal("DAOS accesser is not initialized");
    context->cb(context);
    return;
  }
  if (context->offset < 0 || context->buf == nullptr) {
    context->status = Status::InvalidParam("DAOS range offset or buffer");
    context->cb(context);
    return;
  }
  const size_t slice_cfg = impl_->dkey_slice;
  if (impl_->mode == DaosMode::kShardedObj &&
      SpansDkeySlices(static_cast<size_t>(context->offset), context->len,
                      slice_cfg)) {
    auto fan = std::make_shared<Impl::Op::SliceFanout>();
    fan->kind = Impl::OpKind::kGet;
    fan->get = std::move(context);
    const size_t begin = static_cast<size_t>(fan->get->offset);
    const size_t end = begin + fan->get->len;
    const int pieces =
        static_cast<int>((end - 1) / slice_cfg - begin / slice_cfg + 1);
    fan->remaining.store(pieces, std::memory_order_relaxed);
    size_t pos = begin;
    while (pos < end) {
      const size_t piece = pos / slice_cfg;
      const size_t base = piece * slice_cfg;
      const size_t n = std::min(base + slice_cfg, end) - pos;
      auto* queue = impl_->PickQueue();
      auto* op = impl_->AcquireOp(queue);
      op->kind = Impl::OpKind::kGet;
      op->phase = Impl::Phase::kRead;
      op->SetKey(PieceKey(key, piece));
      op->fanout = fan;
      op->slice_off = static_cast<daos_off_t>(pos - base);
      op->slice_len = n;
      op->user_dst = fan->get->buf + (pos - begin);
      op->sgl_buf.SetSingleBuffer(op->user_dst, n);
      impl_->Enqueue(queue, op);
      pos += n;
    }
    return;
  }
  const uint64_t t_enter = impl_->profile ? SteadyNowNs() : 0;
  auto* queue = impl_->PickQueue();
  auto* op = impl_->AcquireOp(queue);
  if (impl_->profile) {
    op->t_ctx_start_ns = static_cast<uint64_t>(context->start_time) * 1000ULL;
    op->t_daos_enter_ns = t_enter;
  }
  op->kind = Impl::OpKind::kGet;
  op->phase = Impl::Phase::kRead;
  if (impl_->mode == DaosMode::kShardedObj && slice_cfg > 0 &&
      static_cast<size_t>(context->offset) >= slice_cfg) {
    const size_t piece = static_cast<size_t>(context->offset) / slice_cfg;
    const size_t local_off =
        static_cast<size_t>(context->offset) - piece * slice_cfg;
    op->SetKey(PieceKey(key, piece));
    op->slice_off = static_cast<daos_off_t>(local_off);
  } else {
    op->SetKey(key);
    op->slice_off = static_cast<daos_off_t>(context->offset);
  }
  op->slice_len = context->len;
  op->user_dst = context->buf;
  if (context->max_retries > 0) {
    op->max_retries = context->max_retries;
    context->backend_retried = true;
  }
  op->get = std::move(context);
  op->sgl_buf.SetSingleBuffer(op->user_dst, op->slice_len);
  if (impl_->mode == DaosMode::kArray) {
    op->BindArrayIo(static_cast<daos_off_t>(op->get->offset), op->get->len);
  }
  impl_->Enqueue(queue, op);
}

void DaosAccesser::AsyncDelete(
    const std::string& key, std::shared_ptr<DeleteObjectAsyncContext> context) {
  if (impl_ == nullptr || impl_->queues.empty()) {
    context->status = Status::Internal("DAOS accesser is not initialized");
    context->cb(context);
    return;
  }
  auto* queue = impl_->PickQueue();
  auto* op = impl_->AcquireOp(queue);
  op->kind = Impl::OpKind::kDelete;
  op->phase = Impl::Phase::kDestroy;
  op->SetKey(key);
  if (context->max_retries > 0) {
    op->max_retries = context->max_retries;
    context->backend_retried = true;
  }
  op->del = std::move(context);
  impl_->Enqueue(queue, op);
}

void DaosAccesser::AsyncBatchDelete(
    const std::list<std::string>& keys,
    std::shared_ptr<BatchDeleteObjectAsyncContext> context) {
  if (keys.empty()) {
    context->status = Status::OK();
    context->cb(context);
    return;
  }
  if (impl_ == nullptr || impl_->queues.empty()) {
    context->status = Status::Internal("DAOS accesser is not initialized");
    context->cb(context);
    return;
  }

  auto batch = std::make_shared<Impl::BatchDeleteState>();
  batch->ctx = std::move(context);

  for (const auto& key : keys) {
    batch->remaining.fetch_add(1, std::memory_order_relaxed);
    auto* queue = impl_->PickQueue();
    auto* op = impl_->AcquireOp(queue);
    op->kind = Impl::OpKind::kBatchDeleteShard;
    op->phase = Impl::Phase::kDestroy;
    op->SetKey(key);
    op->batch = batch;
    impl_->Enqueue(queue, op);
  }
  batch->Done(0);
}

}  // namespace blockaccess
}  // namespace dingofs
