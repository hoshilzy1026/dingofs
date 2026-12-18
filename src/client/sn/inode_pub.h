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

#ifndef DINGOFS_CLIENT_SN_INODE_PUB_H_
#define DINGOFS_CLIENT_SN_INODE_PUB_H_

#include <algorithm>
#include <atomic>
#include <cassert>
#include <cstdint>
#include <limits>
#include <array>
#include <memory>
#include <mutex>
#include <shared_mutex>
#include <unordered_map>

#include "blockcache/utils/cpu.h"
#include "client/sn/types.h"

namespace dingofs {
namespace client {
namespace sn {

// P0-2 / E1 / D6: Cache-line aligned per-inode shared publication block.
// Readers acquire consistent wait-free snapshots via seqlock. Only ino_core
// mutates epoch / fence state; chunk_cores perform CAS-guarded length extensions
// via TryExtendLength() before replying to user writes.
struct alignas(64) InodePub {
  struct Snapshot {
    uint64_t epoch{0};       // even = normal, odd = active fence/barrier
    uint64_t length{0};
    uint64_t fence_from{std::numeric_limits<uint64_t>::max()};
    uint64_t fence_to{0};
    bool exclusive_barrier{false};
    uint64_t mtime_ns{0};

    bool IsFenced() const noexcept { return (epoch & 1ULL) != 0; }
  };

  explicit InodePub(uint64_t initial_len = 0, uint64_t mtime_ns = 0)
      : length_(initial_len), mtime_ns_(mtime_ns) {}

  Snapshot ReadSnapshot() const noexcept {
    for (;;) {
      const uint64_t s1 = seq_.load(std::memory_order_acquire);
      if ((s1 & 1ULL) != 0) {
        blockcache::CpuRelax();
        continue;
      }
      Snapshot snap;
      snap.epoch = epoch_.load(std::memory_order_relaxed);
      snap.length = length_.load(std::memory_order_relaxed);
      snap.fence_from = fence_from_.load(std::memory_order_relaxed);
      snap.fence_to = fence_to_.load(std::memory_order_relaxed);
      snap.exclusive_barrier =
          exclusive_barrier_.load(std::memory_order_relaxed);
      snap.mtime_ns = mtime_ns_.load(std::memory_order_relaxed);
      std::atomic_thread_fence(std::memory_order_acquire);
      const uint64_t s2 = seq_.load(std::memory_order_relaxed);
      if (s1 == s2) {
        return snap;
      }
    }
  }

  uint64_t LengthRelaxed() const noexcept {
    return length_.load(std::memory_order_acquire);
  }

  // Called by chunk_core before user CQE/reply on extending writes.
  // Fails returning false if epoch changed or an exclusive barrier is active.
  bool TryExtendLength(uint64_t expected_epoch, uint64_t new_end,
                       uint64_t mtime_ns) noexcept {
    const uint64_t s = AcquireWriteSeq();
    const uint64_t cur_epoch = epoch_.load(std::memory_order_relaxed);
    const bool excl = exclusive_barrier_.load(std::memory_order_relaxed);
    if (cur_epoch != expected_epoch || excl) {
      ReleaseWriteSeq(s);
      return false;
    }
    const uint64_t cur_len = length_.load(std::memory_order_relaxed);
    if (new_end > cur_len) {
      length_.store(new_end, std::memory_order_relaxed);
    }
    const uint64_t cur_mt = mtime_ns_.load(std::memory_order_relaxed);
    if (mtime_ns > cur_mt) {
      mtime_ns_.store(mtime_ns, std::memory_order_relaxed);
    }
    ReleaseWriteSeq(s);
    return true;
  }

  void UpdateMtimeMax(uint64_t mtime_ns) noexcept {
    const uint64_t s = AcquireWriteSeq();
    if (mtime_ns > mtime_ns_.load(std::memory_order_relaxed)) {
      mtime_ns_.store(mtime_ns, std::memory_order_relaxed);
    }
    ReleaseWriteSeq(s);
  }

  // Called strictly by ino_core.
  uint64_t BeginFence(uint64_t new_len, uint64_t fence_from,
                      uint64_t fence_to) noexcept {
    const uint64_t s = AcquireWriteSeq();
    const uint64_t e = epoch_.load(std::memory_order_relaxed);
    assert((e & 1ULL) == 0);
    const uint64_t next_e = e + 1;
    epoch_.store(next_e, std::memory_order_relaxed);
    length_.store(new_len, std::memory_order_relaxed);
    fence_from_.store(fence_from, std::memory_order_relaxed);
    fence_to_.store(fence_to, std::memory_order_relaxed);
    exclusive_barrier_.store(false, std::memory_order_relaxed);
    ReleaseWriteSeq(s);
    return next_e;
  }

  // Called strictly by ino_core. Preserves any concurrent new-epoch extensions
  // beyond min_len (T21 / T27).
  uint64_t EndFenceSuccess(uint64_t min_len, uint64_t mtime_ns = 0) noexcept {
    const uint64_t s = AcquireWriteSeq();
    const uint64_t e = epoch_.load(std::memory_order_relaxed);
    assert((e & 1ULL) == 1);
    const uint64_t next_e = e + 1;
    epoch_.store(next_e, std::memory_order_relaxed);
    const uint64_t cur_len = length_.load(std::memory_order_relaxed);
    if (min_len > cur_len) {
      length_.store(min_len, std::memory_order_relaxed);
    }
    fence_from_.store(std::numeric_limits<uint64_t>::max(),
                      std::memory_order_relaxed);
    fence_to_.store(0, std::memory_order_relaxed);
    if (mtime_ns > mtime_ns_.load(std::memory_order_relaxed)) {
      mtime_ns_.store(mtime_ns, std::memory_order_relaxed);
    }
    ReleaseWriteSeq(s);
    return next_e;
  }

  // Called strictly by ino_core when SetAttr / Fallocate fails (T14 / B1-2).
  uint64_t EndFenceRollback(uint64_t old_len) noexcept {
    const uint64_t s = AcquireWriteSeq();
    const uint64_t e = epoch_.load(std::memory_order_relaxed);
    assert((e & 1ULL) == 1);
    const uint64_t next_e = e + 1;
    epoch_.store(next_e, std::memory_order_relaxed);
    const uint64_t cur_len = length_.load(std::memory_order_relaxed);
    if (old_len > cur_len) {
      length_.store(old_len, std::memory_order_relaxed);
    }
    fence_from_.store(std::numeric_limits<uint64_t>::max(),
                      std::memory_order_relaxed);
    fence_to_.store(0, std::memory_order_relaxed);
    ReleaseWriteSeq(s);
    return next_e;
  }

  // E3: Inode-wide exclusive barrier for COLLAPSE_RANGE.
  uint64_t BeginExclusiveBarrier() noexcept {
    const uint64_t s = AcquireWriteSeq();
    const uint64_t e = epoch_.load(std::memory_order_relaxed);
    assert((e & 1ULL) == 0);
    const uint64_t next_e = e + 1;
    epoch_.store(next_e, std::memory_order_relaxed);
    exclusive_barrier_.store(true, std::memory_order_relaxed);
    ReleaseWriteSeq(s);
    return next_e;
  }

  uint64_t EndExclusiveBarrier(uint64_t new_len,
                               uint64_t mtime_ns = 0) noexcept {
    const uint64_t s = AcquireWriteSeq();
    const uint64_t e = epoch_.load(std::memory_order_relaxed);
    assert((e & 1ULL) == 1);
    const uint64_t next_e = e + 1;
    epoch_.store(next_e, std::memory_order_relaxed);
    exclusive_barrier_.store(false, std::memory_order_relaxed);
    length_.store(new_len, std::memory_order_relaxed);
    fence_from_.store(std::numeric_limits<uint64_t>::max(),
                      std::memory_order_relaxed);
    fence_to_.store(0, std::memory_order_relaxed);
    if (mtime_ns > mtime_ns_.load(std::memory_order_relaxed)) {
      mtime_ns_.store(mtime_ns, std::memory_order_relaxed);
    }
    ReleaseWriteSeq(s);
    return next_e;
  }

  // D6: Remote open overwrites length (never max) when local state is clean,
  // keeping epoch even and bumping it by 2 to invalidate stale writers.
  void OverwriteFromRemote(uint64_t remote_len, uint64_t mtime_ns) noexcept {
    const uint64_t s = AcquireWriteSeq();
    const uint64_t e = epoch_.load(std::memory_order_relaxed);
    assert((e & 1ULL) == 0);
    epoch_.store(e + 2, std::memory_order_relaxed);
    length_.store(remote_len, std::memory_order_relaxed);
    mtime_ns_.store(mtime_ns, std::memory_order_relaxed);
    ReleaseWriteSeq(s);
  }

  // P0-9: Sticky writeback error tracking (kernel errseq_t semantics).
  void RecordWbErr(int neg_errno) noexcept {
    if (neg_errno == 0) return;
    uint64_t cur = wb_err_word_.load(std::memory_order_relaxed);
    for (;;) {
      const uint32_t next_seq = static_cast<uint32_t>(cur >> 32) + 1U;
      const uint64_t next =
          (static_cast<uint64_t>(next_seq) << 32) |
          static_cast<uint64_t>(static_cast<uint32_t>(neg_errno));
      if (wb_err_word_.compare_exchange_weak(cur, next,
                                             std::memory_order_release,
                                             std::memory_order_relaxed)) {
        return;
      }
    }
  }

  int CheckWbErr(uint64_t* seen_seq) const noexcept {
    const uint64_t word = wb_err_word_.load(std::memory_order_acquire);
    const uint64_t seq = word >> 32;
    const int err =
        static_cast<int32_t>(static_cast<uint32_t>(word & 0xFFFFFFFFULL));
    if (seen_seq == nullptr) {
      return seq == 0 ? 0 : err;
    }
    if (seq == *seen_seq) {
      return 0;
    }
    *seen_seq = seq;
    return err;
  }

  uint64_t CurrentWbErrSeq() const noexcept {
    return wb_err_word_.load(std::memory_order_acquire) >> 32;
  }

 private:
  uint64_t AcquireWriteSeq() const noexcept {
    for (;;) {
      uint64_t s = seq_.load(std::memory_order_relaxed);
      if ((s & 1ULL) != 0) {
        blockcache::CpuRelax();
        continue;
      }
      if (seq_.compare_exchange_weak(s, s + 1, std::memory_order_acquire,
                                     std::memory_order_relaxed)) {
        return s;
      }
      blockcache::CpuRelax();
    }
  }

  void ReleaseWriteSeq(uint64_t old_even_s) const noexcept {
    seq_.store(old_even_s + 2, std::memory_order_release);
  }

  mutable std::atomic<uint64_t> seq_{0};
  std::atomic<uint64_t> epoch_{0};
  std::atomic<uint64_t> length_{0};
  std::atomic<uint64_t> fence_from_{std::numeric_limits<uint64_t>::max()};
  std::atomic<uint64_t> fence_to_{0};
  std::atomic<bool> exclusive_barrier_{false};
  std::atomic<uint64_t> mtime_ns_{0};
  std::atomic<uint64_t> wb_err_word_{0};
};

// Guarantees UAF-free lifetime of InodePub instances shared across shards.
class InodePubTable {
 public:
  static constexpr size_t kBuckets = 64;

  std::shared_ptr<InodePub> GetOrCreate(Ino ino, uint64_t initial_len = 0,
                                        uint64_t mtime_ns = 0) {
    Bucket& b = buckets_[ino & (kBuckets - 1)];
    {
      std::shared_lock<std::shared_mutex> slock(b.mu);
      auto it = b.map.find(ino);
      if (it != b.map.end()) {
        return it->second;
      }
    }
    std::unique_lock<std::shared_mutex> ulock(b.mu);
    auto it = b.map.find(ino);
    if (it != b.map.end()) {
      return it->second;
    }
    auto pub = std::make_shared<InodePub>(initial_len, mtime_ns);
    b.map.emplace(ino, pub);
    return pub;
  }

  std::shared_ptr<InodePub> Find(Ino ino) const {
    const Bucket& b = buckets_[ino & (kBuckets - 1)];
    std::shared_lock<std::shared_mutex> lock(b.mu);
    auto it = b.map.find(ino);
    return it != b.map.end() ? it->second : nullptr;
  }

  void Erase(Ino ino) {
    Bucket& b = buckets_[ino & (kBuckets - 1)];
    std::unique_lock<std::shared_mutex> lock(b.mu);
    b.map.erase(ino);
  }

 private:
  struct alignas(64) Bucket {
    mutable std::shared_mutex mu;
    std::unordered_map<Ino, std::shared_ptr<InodePub>> map;
  };
  std::array<Bucket, kBuckets> buckets_;
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_INODE_PUB_H_
