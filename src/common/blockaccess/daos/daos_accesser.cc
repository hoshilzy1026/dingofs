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

#include <daos.h>
#include <daos_obj_class.h>
#include <glog/logging.h>

#ifdef __linux__
#include <pthread.h>
#include <sched.h>
#endif

#include <algorithm>
#include <atomic>
#include <charconv>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <iomanip>
#include <iostream>
#include <limits>
#include <mutex>
#include <string_view>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

namespace dingofs {
namespace blockaccess {
namespace {

constexpr daos_size_t kCellSize = 1;
constexpr size_t kInlineIovs = 4;
constexpr size_t kInlineKeyCap = 128;
constexpr size_t kOpPoolCap = 2048;  // power of 2
constexpr size_t kDkeySlice = 1048576;

std::string PieceKey(std::string_view key, size_t piece) {
  if (piece == 0) return std::string(key);
  std::string out;
  out.reserve(key.size() + 4);
  out.append(key);
  out.push_back('#');
  out.append(std::to_string(piece));
  return out;
}

bool SpansDkeySlices(size_t offset, size_t len) {
  if (len <= 1) return false;
  const size_t first = offset / kDkeySlice;
  const size_t last = (offset + len - 1) / kDkeySlice;
  return first != last;
}
constexpr char kDataAkey[] = "d";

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

Status StatusFromDaos(int rc, bool missing_ok) {
  if (rc == 0) {
    return Status::OK();
  }
  const char* desc = d_errdesc(rc);
  if (rc == -DER_NONEXIST) {
    return missing_ok ? Status::OK() : Status::NotFound(desc);
  }
  if (rc == -DER_NOMEM) {
    return Status::OutOfMemory(desc);
  }
  if (rc == -DER_NOTSUPPORTED || rc == -DER_NOSYS) {
    return Status::NotSupport(desc);
  }
  if (rc == -DER_CANCELED || rc == -DER_SHUTDOWN) {
    return Status::Abort(desc);
  }
  if (rc == -DER_INVAL) {
    return Status::InvalidParam(desc);
  }
  return Status::IoError(desc);
}

inline uint64_t Rotl64(uint64_t x, int8_t r) {
  return (x << r) | (x >> (64 - r));
}

inline uint64_t Fmix64(uint64_t k) {
  k ^= k >> 33;
  k *= 0xff51afd7ed558ccdULL;
  k ^= k >> 33;
  k *= 0xc4ceb9fe1a85ec53ULL;
  k ^= k >> 33;
  return k;
}

void MurmurHash3_128(const void* data, size_t len, uint64_t seed,
                     uint64_t* out_lo, uint64_t* out_hi) {
  const auto* bytes = static_cast<const uint8_t*>(data);
  const size_t nblocks = len / 16;

  uint64_t h1 = seed;
  uint64_t h2 = seed ^ 0x9e3779b97f4a7c15ULL;

  constexpr uint64_t c1 = 0x87c37b91114253d5ULL;
  constexpr uint64_t c2 = 0x4cf5ad432745937fULL;

  for (size_t i = 0; i < nblocks; ++i) {
    uint64_t k1, k2;
    std::memcpy(&k1, bytes + i * 16, sizeof(k1));
    std::memcpy(&k2, bytes + i * 16 + 8, sizeof(k2));

    k1 *= c1;
    k1 = Rotl64(k1, 31);
    k1 *= c2;
    h1 ^= k1;
    h1 = Rotl64(h1, 27);
    h1 += h2;
    h1 = h1 * 5 + 0x52dce729ULL;

    k2 *= c2;
    k2 = Rotl64(k2, 33);
    k2 *= c1;
    h2 ^= k2;
    h2 = Rotl64(h2, 31);
    h2 += h1;
    h2 = h2 * 5 + 0x38495ab5ULL;
  }

  const uint8_t* tail = bytes + nblocks * 16;
  uint64_t k1 = 0;
  uint64_t k2 = 0;
  switch (len & 15) {
    case 15:
      k2 ^= static_cast<uint64_t>(tail[14]) << 48;
      [[fallthrough]];
    case 14:
      k2 ^= static_cast<uint64_t>(tail[13]) << 40;
      [[fallthrough]];
    case 13:
      k2 ^= static_cast<uint64_t>(tail[12]) << 32;
      [[fallthrough]];
    case 12:
      k2 ^= static_cast<uint64_t>(tail[11]) << 24;
      [[fallthrough]];
    case 11:
      k2 ^= static_cast<uint64_t>(tail[10]) << 16;
      [[fallthrough]];
    case 10:
      k2 ^= static_cast<uint64_t>(tail[9]) << 8;
      [[fallthrough]];
    case 9:
      k2 ^= static_cast<uint64_t>(tail[8]);
      k2 *= c2;
      k2 = Rotl64(k2, 33);
      k2 *= c1;
      h2 ^= k2;
      [[fallthrough]];
    case 8:
      k1 ^= static_cast<uint64_t>(tail[7]) << 56;
      [[fallthrough]];
    case 7:
      k1 ^= static_cast<uint64_t>(tail[6]) << 48;
      [[fallthrough]];
    case 6:
      k1 ^= static_cast<uint64_t>(tail[5]) << 40;
      [[fallthrough]];
    case 5:
      k1 ^= static_cast<uint64_t>(tail[4]) << 32;
      [[fallthrough]];
    case 4:
      k1 ^= static_cast<uint64_t>(tail[3]) << 24;
      [[fallthrough]];
    case 3:
      k1 ^= static_cast<uint64_t>(tail[2]) << 16;
      [[fallthrough]];
    case 2:
      k1 ^= static_cast<uint64_t>(tail[1]) << 8;
      [[fallthrough]];
    case 1:
      k1 ^= static_cast<uint64_t>(tail[0]);
      k1 *= c1;
      k1 = Rotl64(k1, 31);
      k1 *= c2;
      h1 ^= k1;
  }

  h1 ^= static_cast<uint64_t>(len);
  h2 ^= static_cast<uint64_t>(len);
  h1 += h2;
  h2 += h1;
  h1 = Fmix64(h1);
  h2 = Fmix64(h2);
  h1 += h2;
  h2 += h1;

  *out_lo = h1;
  *out_hi = h2;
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

}  // namespace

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

    uint64_t t_ctx_start_ns{0};
    uint64_t t_daos_enter_ns{0};
    uint64_t t_enqueued_ns{0};
    uint64_t t_reactor_pop_ns{0};
    uint64_t t_launched_ns{0};
    uint64_t t_polled_ns{0};

    // Inline key storage avoids std::string heap alloc for all keys <= 128B.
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
    daos_recx_t recx{};
    daos_iod_t obj_iod{};
    std::vector<std::string> batch_keys;
    std::vector<daos_key_t> batch_dkeys;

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
      key_len = 0;
      key_ptr = key_inline;
      if (!key_overflow.empty()) key_overflow.clear();
      if (!sgl_buf.extra_iovs.empty()) sgl_buf.extra_iovs.clear();
      if (!batch_keys.empty()) batch_keys.clear();
      if (!batch_dkeys.empty()) batch_dkeys.clear();
      put.reset();
      get.reset();
      del.reset();
      batch.reset();
      fanout.reset();
      slice_off = 0;
      slice_len = 0;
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

    void BindObjIo(daos_off_t offset, daos_size_t len, daos_size_t iod_size) {
      d_iov_set(&dkey, key_ptr, key_len);
      d_iov_set(&akey, const_cast<char*>(kDataAkey), 1);
      recx.rx_idx = static_cast<uint64_t>(offset);
      recx.rx_nr = len;
      obj_iod.iod_name = akey;
      obj_iod.iod_type = DAOS_IOD_ARRAY;
      obj_iod.iod_size = iod_size;
      obj_iod.iod_flags = 0;
      obj_iod.iod_nr = 1;
      obj_iod.iod_recxs = &recx;
    }
  };

  struct alignas(64) Queue {
    daos_handle_t eq{DAOS_HDL_INVAL};
    int index{0};
    int pin_cpu{-1};
    std::thread thread;

    // Lock-free Vyukov intrusive MPSC submission queue.
    Op stub;
    alignas(64) std::atomic<Op*> mpsc_head{&stub};
    alignas(64) Op* mpsc_tail{&stub};

    // Bounded lock-free Op recycle pool.
    BoundedFreeRing<Op, kOpPoolCap> free_pool;

    // Sleep coordination (only touched when queue is completely idle).
    alignas(64) std::mutex sleep_mu;
    std::condition_variable sleep_cv;
    std::atomic<bool> sleeping{false};
    std::atomic<bool> stop{false};
    std::atomic<int64_t> pending_approx{0};

    // Reactor-thread-only counters.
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
        return nullptr;  // producer mid-link; retry next iteration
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
      while (Op* op = free_pool.Pop()) {
        delete op;
      }
    }
  };

  explicit Impl(const DaosOptions& options) : options(options) {}
  ~Impl() { Shutdown(); }

  bool Start();
  void Shutdown();

  int OidForKey(std::string_view key, daos_obj_id_t* oid) const;
  int OpenArray(const daos_obj_id_t& oid, unsigned int open_mode,
                daos_handle_t* oh) const;
  void CloseArray(daos_handle_t* oh) const;

  size_t ShardIndexForKey(std::string_view key) const {
    return static_cast<size_t>(FastShardHash(key) % shard_ohs.size());
  }
  daos_handle_t ShardOhForKey(std::string_view key) const {
    return shard_ohs[ShardIndexForKey(key)];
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
  void StartOpOnReactor(Queue* queue, Op* op);
  int Launch(Op* op);
  int Rearm(Queue* queue, Op* op);
  void OnEvent(Queue* queue, Op* op);
  void Finish(Queue* queue, Op* op, int rc, bool count_inflight);
  void CompleteCallback(Op* op, int rc);
  void ReactorLoop(Queue* queue);

  const DaosOptions options;
  DaosMode mode{DaosMode::kArray};
  daos_handle_t poh{DAOS_HDL_INVAL};
  daos_handle_t coh{DAOS_HDL_INVAL};
  daos_oclass_id_t oclass{OC_UNKNOWN};
  daos_size_t chunk_size{0};
  bool truncate{false};
  bool poll_busy{true};
  bool profile{false};
  bool daos_held{false};
  std::atomic<bool> closed{false};
  std::atomic<int64_t> active_submits{0};

  std::vector<daos_handle_t> shard_ohs;
  std::vector<std::unique_ptr<Queue>> queues;
  std::atomic<uint32_t> thread_seed{0};
};

bool DaosAccesser::Impl::Start() {
  if (options.pool.empty() || options.container.empty()) {
    LOG(ERROR) << "DAOS pool and container must be set";
    return false;
  }
  if (FLAGS_daos_mode == "array") {
    mode = DaosMode::kArray;
  } else if (FLAGS_daos_mode == "sharded_obj") {
    mode = DaosMode::kShardedObj;
  } else {
    LOG(ERROR) << "Unknown --daos_mode=" << FLAGS_daos_mode
               << " (expected 'array' or 'sharded_obj')";
    return false;
  }
  if (FLAGS_daos_array_chunk_size == 0 || FLAGS_daos_event_queues <= 0) {
    LOG(ERROR) << "daos_array_chunk_size and daos_event_queues must be > 0";
    return false;
  }
  if (mode == DaosMode::kShardedObj && FLAGS_daos_obj_shards == 0) {
    LOG(ERROR) << "daos_obj_shards must be > 0 in sharded_obj mode";
    return false;
  }

  chunk_size = FLAGS_daos_array_chunk_size;
  truncate = FLAGS_daos_put_truncate;
  poll_busy = FLAGS_daos_poll_busy;
  profile = FLAGS_daos_profile;

  int rc = daos_init();
  if (rc != 0) {
    LOG(ERROR) << "daos_init failed: " << d_errdesc(rc);
    return false;
  }
  daos_held = true;

  const char* sys = options.sys.empty() ? nullptr : options.sys.c_str();
  rc = daos_pool_connect(options.pool.c_str(), sys, DAOS_PC_RW, &poh, nullptr,
                         nullptr);
  if (rc != 0) {
    LOG(ERROR) << "daos_pool_connect pool=" << options.pool
               << " failed: " << d_errdesc(rc);
    Shutdown();
    return false;
  }

  rc = daos_cont_open(poh, options.container.c_str(), DAOS_COO_RW, &coh,
                      nullptr, nullptr);
  if (rc != 0) {
    LOG(ERROR) << "daos_cont_open container=" << options.container
               << " failed: " << d_errdesc(rc);
    Shutdown();
    return false;
  }

  if (!options.oclass.empty()) {
    int cid = daos_oclass_name2id(options.oclass.c_str());
    if (cid == OC_UNKNOWN) {
      LOG(ERROR) << "Unknown DAOS object class: " << options.oclass;
      Shutdown();
      return false;
    }
    oclass = static_cast<daos_oclass_id_t>(cid);
  }

  if (mode == DaosMode::kShardedObj) {
    const uint32_t nshards = FLAGS_daos_obj_shards;
    shard_ohs.assign(nshards, DAOS_HDL_INVAL);
    for (uint32_t s = 0; s < nshards; ++s) {
      daos_obj_id_t oid{};
      oid.lo = static_cast<uint64_t>(s) + 1;
      oid.hi = 0;
      rc = daos_obj_generate_oid(coh, &oid, DAOS_OT_MULTI_HASHED, oclass, 0, 0);
      if (rc != 0) {
        LOG(ERROR) << "daos_obj_generate_oid shard=" << s
                   << " failed: " << d_errdesc(rc);
        Shutdown();
        return false;
      }
      rc = daos_obj_open(coh, oid, DAOS_OO_RW, &shard_ohs[s], nullptr);
      if (rc != 0) {
        LOG(ERROR) << "daos_obj_open shard=" << s
                   << " failed: " << d_errdesc(rc);
        Shutdown();
        return false;
      }
    }
  }

  const int nqueues = FLAGS_daos_event_queues;
  std::vector<int> allowed_cpus;
  if (FLAGS_daos_pin_pollers) {
    allowed_cpus = GetAllowedCpus();
  }

  queues.reserve(nqueues);
  for (int i = 0; i < nqueues; ++i) {
    auto queue = std::make_unique<Queue>();
    queue->index = i;
    // Pre-warm Op pool (128 ops per queue; grows up to kOpPoolCap
    // automatically)
    for (int k = 0; k < 128; ++k) {
      queue->free_pool.Push(new Op());
    }
    if (!allowed_cpus.empty()) {
      // Pin pollers from upper half of physical cores if possible, avoiding
      // overlap with submitters pinned from lower end.
      const size_t idx = (allowed_cpus.size() - 1 -
                          (static_cast<size_t>(i) % allowed_cpus.size()));
      queue->pin_cpu = allowed_cpus[idx];
    }
    rc = daos_eq_create(&queue->eq);
    if (rc != 0) {
      LOG(ERROR) << "daos_eq_create failed: " << d_errdesc(rc);
      Shutdown();
      return false;
    }
    Queue* raw = queue.get();
    queue->thread = std::thread([this, raw]() { ReactorLoop(raw); });
    queues.push_back(std::move(queue));
  }

  LOG(INFO) << "DaosAccesser mode=" << FLAGS_daos_mode
            << " pool=" << options.pool << " container=" << options.container
            << " oclass="
            << (options.oclass.empty() ? "container-default" : options.oclass)
            << " event_queues=" << nqueues << " chunk_size=" << chunk_size
            << " truncate=" << truncate << " obj_shards=" << shard_ohs.size()
            << " poll_busy=" << poll_busy;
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
      int rc = daos_eq_destroy(queue->eq, 0);
      if (rc == -DER_BUSY) {
        rc = daos_eq_destroy(queue->eq, DAOS_EQ_DESTROY_FORCE);
      }
      if (rc != 0) {
        LOG(WARNING) << "daos_eq_destroy failed: " << d_errdesc(rc);
      }
      queue->eq = DAOS_HDL_INVAL;
    }
  }
  queues.clear();

  for (auto& oh : shard_ohs) {
    if (!daos_handle_is_inval(oh)) {
      int rc = daos_obj_close(oh, nullptr);
      if (rc != 0) {
        LOG(WARNING) << "daos_obj_close failed: " << d_errdesc(rc);
      }
      oh = DAOS_HDL_INVAL;
    }
  }
  shard_ohs.clear();

  if (!daos_handle_is_inval(coh)) {
    int rc = daos_cont_close(coh, nullptr);
    if (rc != 0) {
      LOG(WARNING) << "daos_cont_close failed: " << d_errdesc(rc);
    }
    coh = DAOS_HDL_INVAL;
  }
  if (!daos_handle_is_inval(poh)) {
    int rc = daos_pool_disconnect(poh, nullptr);
    if (rc != 0) {
      LOG(WARNING) << "daos_pool_disconnect failed: " << d_errdesc(rc);
    }
    poh = DAOS_HDL_INVAL;
  }
  if (daos_held) {
    int rc = daos_fini();
    if (rc != 0) {
      LOG(WARNING) << "daos_fini failed: " << d_errdesc(rc);
    }
    daos_held = false;
  }
}

int DaosAccesser::Impl::OidForKey(std::string_view key,
                                  daos_obj_id_t* oid) const {
  uint64_t lo = 0;
  uint32_t hi32 = 0;
  DeterministicOid96(key, &lo, &hi32);
  oid->lo = lo;
  oid->hi = hi32;
  return daos_array_generate_oid(coh, oid, /*add_attr=*/false, oclass, 0, 0);
}

int DaosAccesser::Impl::OpenArray(const daos_obj_id_t& oid,
                                  unsigned int open_mode,
                                  daos_handle_t* oh) const {
  return daos_array_open_with_attr(coh, oid, DAOS_TX_NONE, open_mode, kCellSize,
                                   chunk_size, oh, nullptr);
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
    int rc = 0;
    for (size_t pos = 0; pos < size;) {
      const size_t piece = pos / kDkeySlice;
      const size_t n = std::min(kDkeySlice, size - pos);
      const std::string dkey_str = PieceKey(key, piece);
      daos_handle_t oh = ShardOhForKey(dkey_str);
      daos_key_t dkey{}, akey{};
      d_iov_set(&dkey, const_cast<char*>(dkey_str.data()), dkey_str.size());
      d_iov_set(&akey, const_cast<char*>(kDataAkey), 1);
      daos_recx_t recx{0, n};
      daos_iod_t iod{};
      iod.iod_name = akey;
      iod.iod_type = DAOS_IOD_ARRAY;
      iod.iod_size = 1;
      iod.iod_nr = 1;
      iod.iod_recxs = &recx;
      InlineSgl piece_sgl;
      piece_sgl.SetPayloadRange(payload, pos, n);
      rc = daos_obj_update(oh, DAOS_TX_NONE, 0, &dkey, 1, &iod, &piece_sgl.sgl,
                           nullptr);
      if (rc != 0) {
        LOG(ERROR) << "DAOS sharded_obj put failed, key=" << dkey_str << " "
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
    LOG(ERROR) << "DAOS array put failed, key=" << key << " " << d_errdesc(rc);
  }
  return StatusFromDaos(rc, false);
}

Status DaosAccesser::Impl::Get(const std::string& key, std::string* data) {
  if (mode == DaosMode::kShardedObj) {
    std::string buffer;
    for (size_t piece = 0; piece < 64; ++piece) {
      const std::string dkey_str = PieceKey(key, piece);
      daos_handle_t oh = ShardOhForKey(dkey_str);
      daos_key_t dkey{}, akey{};
      d_iov_set(&dkey, const_cast<char*>(dkey_str.data()), dkey_str.size());
      d_iov_set(&akey, const_cast<char*>(kDataAkey), 1);
      daos_recx_t max_recx{};
      int rc =
          daos_obj_query_key(oh, DAOS_TX_NONE, DAOS_GET_MAX | DAOS_GET_RECX,
                             &dkey, &akey, &max_recx, nullptr);
      if (rc == -DER_NONEXIST) {
        if (piece == 0) return Status::NotFound("DAOS object not found");
        break;
      }
      if (rc != 0) return StatusFromDaos(rc, false);
      const uint64_t size = max_recx.rx_idx + max_recx.rx_nr;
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
      iod.iod_name = akey;
      iod.iod_type = DAOS_IOD_ARRAY;
      iod.iod_size = DAOS_REC_ANY;
      iod.iod_nr = 1;
      iod.iod_recxs = &recx;
      rc = daos_obj_fetch(oh, DAOS_TX_NONE, 0, &dkey, 1, &iod, &sgl_buf.sgl,
                          nullptr, nullptr);
      if (rc != 0) return StatusFromDaos(rc, false);
      if (iod.iod_size == 0) return Status::NotFound("DAOS object not found");
      if (size < kDkeySlice) break;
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
  if (rc != 0) return StatusFromDaos(rc, false);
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
    size_t pos = static_cast<size_t>(offset);
    const size_t end = pos + length;
    char* dst = buffer;
    while (pos < end) {
      const size_t piece = pos / kDkeySlice;
      const size_t base = piece * kDkeySlice;
      const size_t n = std::min(base + kDkeySlice, end) - pos;
      const std::string dkey_str = PieceKey(key, piece);
      daos_handle_t oh = ShardOhForKey(dkey_str);
      daos_key_t dkey{}, akey{};
      d_iov_set(&dkey, const_cast<char*>(dkey_str.data()), dkey_str.size());
      d_iov_set(&akey, const_cast<char*>(kDataAkey), 1);
      daos_recx_t recx{pos - base, n};
      daos_iod_t iod{};
      iod.iod_name = akey;
      iod.iod_type = DAOS_IOD_ARRAY;
      iod.iod_size = DAOS_REC_ANY;
      iod.iod_nr = 1;
      iod.iod_recxs = &recx;
      InlineSgl piece_sgl;
      piece_sgl.SetSingleBuffer(dst, n);
      int rc = daos_obj_fetch(oh, DAOS_TX_NONE, 0, &dkey, 1, &iod,
                              &piece_sgl.sgl, nullptr, nullptr);
      if (rc != 0) {
        LOG(ERROR) << "DAOS sharded_obj range failed, key=" << dkey_str << " "
                   << d_errdesc(rc);
        return StatusFromDaos(rc, false);
      }
      if (iod.iod_size == 0 && n > 0) {
        return Status::NotFound("DAOS object not found");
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
    LOG(ERROR) << "DAOS array range failed, key=" << key << " "
               << d_errdesc(rc);
  }
  return StatusFromDaos(rc, false);
}

Status DaosAccesser::Impl::Delete(const std::string& key) {
  if (mode == DaosMode::kShardedObj) {
    int rc = 0;
    for (size_t piece = 0; piece < 64; ++piece) {
      const std::string dkey_str = PieceKey(key, piece);
      daos_handle_t oh = ShardOhForKey(dkey_str);
      daos_key_t dkey{};
      d_iov_set(&dkey, const_cast<char*>(dkey_str.data()), dkey_str.size());
      rc = daos_obj_punch_dkeys(oh, DAOS_TX_NONE, 0, 1, &dkey, nullptr);
      if (rc == -DER_NONEXIST) {
        if (piece > 0) rc = 0;
        break;
      }
      if (rc != 0) {
        LOG(ERROR) << "DAOS sharded_obj delete failed, key=" << dkey_str << " "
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
    LOG(ERROR) << "DAOS array delete failed, key=" << key << " "
               << d_errdesc(rc);
  }
  return StatusFromDaos(rc, true);
}

bool DaosAccesser::Impl::BlockExist(const std::string& key) {
  if (mode == DaosMode::kShardedObj) {
    daos_handle_t oh = ShardOhForKey(key);
    daos_key_t dkey{}, akey{};
    d_iov_set(&dkey, const_cast<char*>(key.data()), key.size());
    d_iov_set(&akey, const_cast<char*>(kDataAkey), 1);
    daos_recx_t recx{};
    int rc = daos_obj_query_key(oh, DAOS_TX_NONE, DAOS_GET_MAX | DAOS_GET_RECX,
                                &dkey, &akey, &recx, nullptr);
    return rc == 0 && recx.rx_nr > 0;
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

void DaosAccesser::Impl::Finish(Queue* queue, Op* op, int rc,
                                bool count_inflight) {
  const uint64_t t_before_fini = profile ? SteadyNowNs() : 0;
  if (op->owns_oh) {
    CloseArray(&op->oh);
    op->owns_oh = false;
  }
  if (op->ev_live) {
    daos_event_fini(&op->ev);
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
    int rc = daos_event_fini(&op->ev);
    op->ev_live = false;
    if (rc != 0) return rc;
  }
  std::memset(&op->ev, 0, sizeof(op->ev));
  int rc = daos_event_init(&op->ev, queue->eq, nullptr);
  if (rc == 0) op->ev_live = true;
  return rc;
}

int DaosAccesser::Impl::Launch(Op* op) {
  if (mode == DaosMode::kShardedObj) {
    switch (op->phase) {
      case Phase::kWrite:
        return daos_obj_update(op->oh, DAOS_TX_NONE, 0, &op->dkey, 1,
                               &op->obj_iod, &op->sgl_buf.sgl, &op->ev);
      case Phase::kRead:
        return daos_obj_fetch(op->oh, DAOS_TX_NONE, 0, &op->dkey, 1,
                              &op->obj_iod, &op->sgl_buf.sgl, nullptr, &op->ev);
      case Phase::kDestroy:
        if (op->kind == OpKind::kBatchDeleteShard) {
          return daos_obj_punch_dkeys(
              op->oh, DAOS_TX_NONE, 0,
              static_cast<unsigned int>(op->batch_dkeys.size()),
              op->batch_dkeys.data(), &op->ev);
        }
        return daos_obj_punch_dkeys(op->oh, DAOS_TX_NONE, 0, 1, &op->dkey,
                                    &op->ev);
      case Phase::kTruncate:
      case Phase::kStat:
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
  if (mode == DaosMode::kShardedObj) {
    if (op->kind != OpKind::kBatchDeleteShard) {
      op->oh = ShardOhForKey(op->KeyView());
      if (op->kind == OpKind::kPut) {
        const daos_size_t len =
            op->fanout ? op->slice_len : op->put->payload.Size();
        const daos_off_t off = op->fanout ? op->slice_off : 0;
        op->BindObjIo(off, len, /*iod_size=*/1);
      } else if (op->kind == OpKind::kGet) {
        const daos_size_t len = op->fanout ? op->slice_len : op->get->len;
        const daos_off_t off = op->fanout
                                   ? op->slice_off
                                   : static_cast<daos_off_t>(op->get->offset);
        op->BindObjIo(off, len, /*iod_size=*/DAOS_REC_ANY);
      } else if (op->kind == OpKind::kDelete) {
        d_iov_set(&op->dkey, op->key_ptr, op->key_len);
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
  rc = daos_event_init(&op->ev, queue->eq, nullptr);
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
      case Phase::kRead:
        if (rc != 0) {
          Finish(queue, op, rc, true);
          return;
        }
        if (op->obj_iod.iod_size == 0 && op->recx.rx_nr > 0) {
          Finish(queue, op, -DER_NONEXIST, true);
          return;
        }
        if (op->recx.rx_nr >
            static_cast<uint64_t>(std::numeric_limits<int>::max())) {
          Finish(queue, op, -DER_OVERFLOW, true);
          return;
        }
        Finish(queue, op, static_cast<int>(op->recx.rx_nr), true);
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

void DaosAccesser::Impl::ReactorLoop(Queue* queue) {
  if (queue->pin_cpu >= 0) {
    PinCurrentThreadToCpu(queue->pin_cpu);
  }

  constexpr unsigned kBatch = 32;
  daos_event_t* events[kBatch];
  // 接 daos_eq_poll 每次捞回来完成事件的指针，

  while (true) {
    // 1. Drain newly submitted ops lock-free (bounded burst so poll stays
    // responsive).
    int drained = DrainPending(queue, 16);  // 取出op

    // 2. Poll completions if any ops are inflight.
    if (queue->inflight > 0) {
      if (profile) ++queue->prof_polls;
      const int64_t timeout = poll_busy ? DAOS_EQ_NOWAIT : 1000;
      int n = daos_eq_poll(queue->eq, /*wait_running=*/1, timeout, kBatch,
                           events);  // 捞回来 completed 的event
      if (n > 0) {                   // 如果捞到了
        const uint64_t t_polled = profile ? SteadyNowNs() : 0;
        if (profile) ++queue->prof_poll_hits;
        for (int i = 0; i < n; ++i) {  // 处理每个完成的
          Op* op = static_cast<Op*>(reinterpret_cast<OpHeader*>(events[i]));
          if (profile) op->t_polled_ns = t_polled;
          OnEvent(queue, op);
          // Interleaved drain every 4 completions prevents large completion
          // batches from starving newly submitted ops in the MPSC queue!
          if ((i & 3) == 3 &&
              queue->pending_approx.load(std::memory_order_relaxed) > 0) {
            DrainPending(queue,
                         8);  // 每处理4个event，如果有op就取8个op执行，防止op被
                              // starvation
          }
        }
        continue;  // 有收获 就继续。
      }
      if (n < 0 && n != -DER_SHUTDOWN && n != -DER_NONEXIST) {
        LOG(ERROR) << "daos_eq_poll failed: " << d_errdesc(n);
      }
      if (drained == 0 && poll_busy &&
          queue->pending_approx.load(std::memory_order_relaxed) == 0) {
        CpuRelax();
      }  // 如果没有event，poll_busy为true，则空转
      continue;
    }

    // 3. No inflight ops: double-check pending or sleep on condvar (zero CPU
    // idle).
    if (queue->pending_approx.load(std::memory_order_acquire) > 0) {
      continue;
    }  // 准备加锁睡觉之前，先无锁瞄一眼队列里是不是刚又来了新任务；如果来了，就不睡了直接回去干活
    if (queue->stop.load(std::memory_order_acquire)) {
      // Final drain pass before exiting.
      if (DrainPending(queue, 64) > 0) continue;
      break;
    }  // 如果 Shutdown() 下达了停止指令：再最后捞一次 DrainPending(64)，
    // 只要还捞出残留任务就发出去并 continue（把它们跑完）；彻底干干净净才 break
    // 跳出死循环、结束这条 Reactor 线程。
    std::unique_lock<std::mutex> lock(queue->sleep_mu);
    queue->sleeping.store(true, std::memory_order_seq_cst);
    if (queue->pending_approx.load(std::memory_order_seq_cst) > 0 ||
        queue->stop.load(std::memory_order_seq_cst)) {
      queue->sleeping.store(false, std::memory_order_relaxed);
      continue;
    }
    // 准备休眠：加 sleep_mu 锁 →
    //  先挂出“我要睡了”牌子（sleeping = true）→
    //  再二次复查有没有新任务或停止信号；万一刚挂牌子就来活了，
    //  立刻摘牌子（sleeping = false）回去干活，防止和业务线程错身导致丢唤醒。
    queue->sleep_cv.wait(lock, [queue]() {
      return queue->pending_approx.load(std::memory_order_acquire) > 0 ||
             queue->stop.load(std::memory_order_acquire);
    });
    // 真正释放锁并进入阻塞休眠（0% CPU）；
    //  只有当业务线程 Enqueue() 或 Shutdown() 调 notify_one() 叫醒它，
    //  且确实有新活或 stop 时才返回
    queue->sleeping.store(false, std::memory_order_relaxed);
    // 醒来了，摘掉“正在睡觉”的牌子，回到 L1614 开启新一轮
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
  queue->pending_approx.fetch_add(1, std::memory_order_seq_cst);
  queue->PushMpsc(op);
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
  return impl_ != nullptr && !daos_handle_is_inval(impl_->coh);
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
  if (impl_->mode == DaosMode::kShardedObj && SpansDkeySlices(0, put_size)) {
    auto fan = std::make_shared<Impl::Op::SliceFanout>();
    fan->kind = Impl::OpKind::kPut;
    fan->put = std::move(context);
    const int pieces =
        static_cast<int>((put_size + kDkeySlice - 1) / kDkeySlice);
    fan->remaining.store(pieces, std::memory_order_relaxed);
    for (int piece = 0; piece < pieces; ++piece) {
      const size_t off = static_cast<size_t>(piece) * kDkeySlice;
      const size_t len = std::min(kDkeySlice, put_size - off);
      auto* queue = impl_->PickQueue();
      auto* op = impl_->AcquireOp(queue);
      op->kind = Impl::OpKind::kPut;
      op->phase = Impl::Phase::kWrite;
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
  op->SetKey(key);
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
  if (impl_->mode == DaosMode::kShardedObj &&
      SpansDkeySlices(static_cast<size_t>(context->offset), context->len)) {
    auto fan = std::make_shared<Impl::Op::SliceFanout>();
    fan->kind = Impl::OpKind::kGet;
    fan->get = std::move(context);
    const size_t begin = static_cast<size_t>(fan->get->offset);
    const size_t end = begin + fan->get->len;
    const int pieces =
        static_cast<int>((end - 1) / kDkeySlice - begin / kDkeySlice + 1);
    fan->remaining.store(pieces, std::memory_order_relaxed);
    size_t pos = begin;
    while (pos < end) {
      const size_t piece = pos / kDkeySlice;
      const size_t base = piece * kDkeySlice;
      const size_t n = std::min(base + kDkeySlice, end) - pos;
      auto* queue = impl_->PickQueue();
      auto* op = impl_->AcquireOp(queue);
      op->kind = Impl::OpKind::kGet;
      op->phase = Impl::Phase::kRead;
      op->SetKey(PieceKey(key, piece));
      op->fanout = fan;
      op->slice_off = pos - base;
      op->slice_len = n;
      op->sgl_buf.SetSingleBuffer(fan->get->buf + (pos - begin), n);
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
  op->SetKey(key);
  op->get = std::move(context);
  op->sgl_buf.SetSingleBuffer(op->get->buf, op->get->len);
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
  op->del = std::move(context);
  impl_->Enqueue(queue, op);
}

void DaosAccesser::AsyncBatchDelete(
    const std::list<std::string>& keys,
    std::shared_ptr<BatchDeleteObjectAsyncContext> context) {
  if (impl_ == nullptr || impl_->queues.empty()) {
    context->status = Status::Internal("DAOS accesser is not initialized");
    context->cb(context);
    return;
  }
  if (keys.empty()) {
    context->status = Status::OK();
    context->cb(context);
    return;
  }

  auto batch = std::make_shared<Impl::BatchDeleteState>();
  batch->ctx = std::move(context);

  if (impl_->mode == DaosMode::kShardedObj) {
    std::unordered_map<size_t, std::vector<std::string>> by_shard;
    for (const auto& key : keys) {
      by_shard[impl_->ShardIndexForKey(key)].push_back(key);
    }
    for (auto& [shard_idx, shard_keys] : by_shard) {
      batch->remaining.fetch_add(1, std::memory_order_relaxed);
      auto* queue = impl_->PickQueue();
      auto* op = impl_->AcquireOp(queue);
      op->kind = Impl::OpKind::kBatchDeleteShard;
      op->phase = Impl::Phase::kDestroy;
      op->oh = impl_->shard_ohs[shard_idx];
      op->batch = batch;
      op->batch_keys = std::move(shard_keys);
      op->batch_dkeys.resize(op->batch_keys.size());
      for (size_t i = 0; i < op->batch_keys.size(); ++i) {
        d_iov_set(&op->batch_dkeys[i],
                  const_cast<char*>(op->batch_keys[i].data()),
                  op->batch_keys[i].size());
      }
      impl_->Enqueue(queue, op);
    }
    batch->Done(0);
    return;
  }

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
