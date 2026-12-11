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

#include "client/sn/memory_async_meta.h"

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <unordered_set>

namespace dingofs {
namespace client {
namespace sn {

bool MemoryAsyncMeta::HeldRpc::HasArrived() const {
  std::lock_guard<std::mutex> lock(mu_);
  return arrived_;
}

bool MemoryAsyncMeta::HeldRpc::WaitArrived(uint64_t timeout_ms) const {
  std::unique_lock<std::mutex> lock(mu_);
  return cv_.wait_for(lock, std::chrono::milliseconds(timeout_ms),
                      [this] { return arrived_; });
}

void MemoryAsyncMeta::HeldRpc::Release() {
  std::function<void()> fn;
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (done_ || !arrived_) return;
    done_ = true;
    fn = std::move(exec_fn_);
  }
  if (fn) {
    fn();
  }
}

void MemoryAsyncMeta::HeldRpc::FailWithoutApply(int rc) {
  std::function<void(int)> fn;
  {
    std::lock_guard<std::mutex> lock(mu_);
    if (done_ || !arrived_) return;
    done_ = true;
    fn = std::move(cancel_fn_);
  }
  if (fn) {
    fn(rc);
  }
}

MemoryAsyncMeta::MemoryAsyncMeta() : MemoryAsyncMeta(Config{}) {}

MemoryAsyncMeta::MemoryAsyncMeta(Config cfg) : cfg_(cfg), quota_bytes_(cfg.quota_bytes) {}

void MemoryAsyncMeta::PurgeExpiredCompactedLocked(ChunkState* chunk) {
  auto& vec = chunk->compacted_slices;
  vec.erase(std::remove_if(vec.begin(), vec.end(),
                           [this](const CompactedEntry& e) {
                             return now_ms_.load(std::memory_order_relaxed) >= e.expiry_ms;
                           }),
            vec.end());
}

bool MemoryAsyncMeta::HasSliceIdLocked(const ChunkState& chunk,
                                       SliceId id) const {
  if (id == 0) {
    return false;
  }
  if (chunk.slice_id_set.find(id) != chunk.slice_id_set.end()) {
    return true;
  }
  for (const auto& c : chunk.compacted_slices) {
    if (c.id == id && now_ms_.load(std::memory_order_relaxed) < c.expiry_ms) return true;
  }
  return false;
}

void MemoryAsyncMeta::AppendZeroSlicesLocked(InodeState* inode, uint64_t start,
                                             uint64_t end) {
  if (start >= end) {
    return;
  }
  const uint64_t csz = cfg_.chunk_size;
  const ChunkIdx first_c = start / csz;
  const ChunkIdx last_c = (end - 1) / csz;
  for (ChunkIdx c = first_c; c <= last_c; ++c) {
    const uint64_t c_base = c * csz;
    const uint64_t seg_start = std::max(start, c_base);
    const uint64_t seg_end = std::min(end, c_base + csz);
    const uint32_t pos = static_cast<uint32_t>(seg_start - c_base);
    const uint32_t len = static_cast<uint32_t>(seg_end - seg_start);
    ChunkState& chunk = inode->chunks[c];
    chunk.slices.push_back(Slice{
        .id = 0,
        .pos = pos,
        .size = len,
        .off = 0,
        .len = len,
        .is_zero = true,
    });
    ++chunk.version;
  }
}

void MemoryAsyncMeta::CollapseRangeLocked(InodeState* inode, uint64_t off,
                                          uint64_t len) {
  if (len == 0 || off >= inode->attr.length) {
    return;
  }
  const uint64_t del = std::min(len, inode->attr.length - off);
  const uint64_t keep_after = off + del;
  const uint64_t csz = cfg_.chunk_size;

  std::map<ChunkIdx, ChunkState> old_chunks = std::move(inode->chunks);
  inode->chunks.clear();

  auto emit_slice = [&](uint64_t g_start, uint32_t sub_len, uint32_t sub_off,
                        const Slice& orig) {
    uint64_t cur_g = g_start;
    uint32_t cur_off = sub_off;
    uint32_t rem = sub_len;
    while (rem > 0) {
      const ChunkIdx dst_c = cur_g / csz;
      const uint32_t pos = static_cast<uint32_t>(cur_g - dst_c * csz);
      const uint32_t room = static_cast<uint32_t>(csz - pos);
      const uint32_t take = std::min(rem, room);
      ChunkState& dst = inode->chunks[dst_c];
      dst.slices.push_back(Slice{
          .id = orig.id,
          .pos = pos,
          .size = orig.is_zero ? take : orig.size,
          .off = orig.is_zero ? 0 : cur_off,
          .len = take,
          .is_zero = orig.is_zero,
      });
      if (!orig.is_zero && orig.id != 0) {
        dst.slice_id_set.insert(orig.id);
      }
      ++dst.version;
      cur_g += take;
      cur_off += take;
      rem -= take;
    }
  };

  for (const auto& [c_idx, chunk] : old_chunks) {
    const uint64_t c_base = c_idx * csz;
    for (const Slice& s : chunk.slices) {
      if (s.len == 0) continue;
      const uint64_t g_start = c_base + s.pos;
      const uint64_t g_end = g_start + s.len;
      if (g_start < off) {
        const uint32_t take =
            static_cast<uint32_t>(std::min(g_end, off) - g_start);
        emit_slice(g_start, take, s.off, s);
      }
      if (g_end > keep_after) {
        const uint64_t cut = std::max(g_start, keep_after);
        const uint32_t skip = static_cast<uint32_t>(cut - g_start);
        const uint32_t take = static_cast<uint32_t>(g_end - cut);
        emit_slice(cut - del, take, s.off + skip, s);
      }
    }
  }

  inode->attr.length -= del;
  ++inode->attr.version;
}

int MemoryAsyncMeta::TryReserveQuota(uint64_t add_bytes) {
  if (add_bytes == 0) {
    return 0;
  }
  const uint64_t q = quota_bytes_.load(std::memory_order_acquire);
  uint64_t cur = used_bytes_.load(std::memory_order_relaxed);
  while (true) {
    if (cur > q || q - cur < add_bytes) {
      return -EDQUOT;
    }
    if (used_bytes_.compare_exchange_weak(cur, cur + add_bytes,
                                          std::memory_order_acq_rel,
                                          std::memory_order_relaxed)) {
      return 0;
    }
  }
}

void MemoryAsyncMeta::DispatchOrHold(OpType op,
                                     std::function<void(int forced_rc)> run_fn,
                                     std::function<void(int rc)> err_cb) {
  if (!has_faults_.load(std::memory_order_acquire)) {
    run_fn(0);
    return;
  }
  std::shared_ptr<HeldRpc> held;
  int immediate_fail = 0;
  int uncertain_rc = 0;
  {
    std::lock_guard<std::mutex> lock(mu_);
    auto& rule = faults_[op];
    if (rule.simulated_delay_ms > cfg_.queue_timeout_ms) {
      // Simulate MDS queue timeout drop (mds_service.cc#L93-L115): no mutation.
      immediate_fail = -ETIMEDOUT;
    } else if (!rule.fail_queue.empty()) {
      immediate_fail = rule.fail_queue.front();
      rule.fail_queue.pop_front();
    } else if (!rule.hold_queue.empty()) {
      held = rule.hold_queue.front();
      rule.hold_queue.pop_front();
      if (!rule.uncertain_queue.empty()) {
        uncertain_rc = rule.uncertain_queue.front();
        rule.uncertain_queue.pop_front();
      }
    } else if (!rule.uncertain_queue.empty()) {
      uncertain_rc = rule.uncertain_queue.front();
      rule.uncertain_queue.pop_front();
    }
  }

  if (immediate_fail != 0) {
    err_cb(immediate_fail);
    return;
  }

  if (held) {
    {
      std::lock_guard<std::mutex> hlock(held->mu_);
      held->arrived_ = true;
      held->exec_fn_ = [run_fn = std::move(run_fn), uncertain_rc]() {
        run_fn(uncertain_rc);
      };
      held->cancel_fn_ = std::move(err_cb);
    }
    held->cv_.notify_all();
    return;
  }

  run_fn(uncertain_rc);
}

void MemoryAsyncMeta::CreateFile(Ino ino, uint64_t initial_len, MetaAttrCb cb) {
  DispatchOrHold(
      OpType::kCreateFile,
      [this, ino, initial_len, cb](int forced_rc) {
        int rc = 0;
        Attr out{};
        {
          auto& b = BucketFor(ino);
          std::lock_guard<std::mutex> lock(b.mu);
          if (b.inodes.find(ino) != b.inodes.end()) {
            rc = -EEXIST;
          } else {
            InodeState st;
            st.attr.ino = ino;
            st.attr.length = initial_len;
            st.attr.version = 1;
            const uint64_t ts = now_ms_.load(std::memory_order_relaxed) * 1000000ULL;
            st.attr.ctime_ns = ts;
            st.attr.mtime_ns = ts;
            out = st.attr;
            b.inodes.emplace(ino, std::move(st));
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc, out);
      },
      [cb](int rc) { cb(rc, Attr{}); });
}

void MemoryAsyncMeta::GetAttr(Ino ino, MetaAttrCb cb) {
  DispatchOrHold(
      OpType::kGetAttr,
      [this, ino, cb](int forced_rc) {
        int rc = 0;
        Attr out{};
        {
          auto& b = BucketFor(ino);
          std::lock_guard<std::mutex> lock(b.mu);
          auto it = b.inodes.find(ino);
          if (it == b.inodes.end()) {
            rc = -ENOENT;
          } else {
            out = it->second.attr;
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc, out);
      },
      [cb](int rc) { cb(rc, Attr{}); });
}

void MemoryAsyncMeta::AllocSliceId(uint32_t count, MetaAllocSliceCb cb) {
  DispatchOrHold(
      OpType::kAllocSliceId,
      [this, count, cb](int forced_rc) {
        const SliceId base =
            next_slice_id_.fetch_add(count, std::memory_order_relaxed);
        cb(forced_rc, base, count);
      },
      [cb](int rc) { cb(rc, 0, 0); });
}

void MemoryAsyncMeta::ReadSlice(Ino ino, ChunkIdx chunk_idx,
                                uint64_t expected_version,
                                bool bypass_version_cache, MetaReadSliceCb cb) {
  DispatchOrHold(
      OpType::kReadSlice,
      [this, ino, chunk_idx, expected_version, bypass_version_cache,
       cb](int forced_rc) {
        int rc = 0;
        uint64_t ver = 0;
        std::vector<Slice> slices;
        std::vector<SliceId> compacted;
        {
          auto& b = BucketFor(ino);
          std::lock_guard<std::mutex> lock(b.mu);
          auto it = b.inodes.find(ino);
          if (it == b.inodes.end()) {
            rc = -ENOENT;
          } else {
            auto cit = it->second.chunks.find(chunk_idx);
            if (cit == it->second.chunks.end()) {
              ver = 0;
            } else {
              PurgeExpiredCompactedLocked(&cit->second);
              ver = cit->second.version;
              if (bypass_version_cache || expected_version != ver) {
                slices = cit->second.slices;
                compacted.reserve(cit->second.compacted_slices.size());
                for (const auto& c : cit->second.compacted_slices) {
                  compacted.push_back(c.id);
                }
              }
            }
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc, ver, slices, compacted);
      },
      [cb](int rc) { cb(rc, 0, {}, {}); });
}

void MemoryAsyncMeta::WriteSlice(Ino ino, ChunkIdx chunk_idx,
                                 const std::vector<Slice>& delta_slices,
                                 MetaWriteSliceCb cb) {
  auto apply_ws = [this, ino, chunk_idx](const std::vector<Slice>& ds,
                                         uint64_t* ver,
                                         uint64_t* new_len) -> int {
    auto& b = BucketFor(ino);
    std::lock_guard<std::mutex> lock(b.mu);
    auto it = b.inodes.find(ino);
    if (it == b.inodes.end()) {
      return -ENOENT;
    }
    InodeState& inode = it->second;
    ChunkState& chunk = inode.chunks[chunk_idx];
    if (!chunk.compacted_slices.empty()) {
      PurgeExpiredCompactedLocked(&chunk);
    }

    if (ds.size() == 1) {
      const Slice& s = ds[0];
      const bool is_real = (!s.is_zero && s.id != 0);
      const bool dup = is_real && HasSliceIdLocked(chunk, s.id);
      if (!dup) {
        if (is_real && TryReserveQuota(s.len) != 0) {
          return -EDQUOT;
        }
        chunk.slices.push_back(s);
        if (is_real) {
          chunk.slice_id_set.insert(s.id);
        }
        ++chunk.version;
        const uint64_t end = chunk_idx * cfg_.chunk_size + s.pos + s.len;
        if (end > inode.attr.length) {
          inode.attr.length = end;
        }
        ++inode.attr.version;
        inode.attr.mtime_ns =
            now_ms_.load(std::memory_order_relaxed) * 1000000ULL;
      }
      *ver = chunk.version;
      *new_len = inode.attr.length;
      return 0;
    }

    uint64_t add_bytes = 0;
    std::vector<Slice> to_append;
    to_append.reserve(ds.size());
    std::unordered_set<SliceId> batch_ids;
    for (const Slice& s : ds) {
      if (!s.is_zero && s.id != 0) {
        if (HasSliceIdLocked(chunk, s.id) || !batch_ids.insert(s.id).second) {
          continue;
        }
        add_bytes += s.len;
      }
      to_append.push_back(s);
    }

    if (TryReserveQuota(add_bytes) != 0) {
      return -EDQUOT;
    }
    const uint64_t c_base = chunk_idx * cfg_.chunk_size;
    uint64_t max_end = inode.attr.length;
    for (const Slice& s : to_append) {
      chunk.slices.push_back(s);
      if (!s.is_zero && s.id != 0) {
        chunk.slice_id_set.insert(s.id);
      }
      const uint64_t end = c_base + s.pos + s.len;
      max_end = std::max(max_end, end);
    }
    if (!to_append.empty()) {
      ++chunk.version;
    }
    inode.attr.length = max_end;
    ++inode.attr.version;
    inode.attr.mtime_ns =
        now_ms_.load(std::memory_order_relaxed) * 1000000ULL;
    *ver = chunk.version;
    *new_len = inode.attr.length;
    return 0;
  };

  if (!has_faults_.load(std::memory_order_acquire)) {
    uint64_t ver = 0;
    uint64_t new_len = 0;
    const int rc = apply_ws(delta_slices, &ver, &new_len);
    cb(rc, ver, new_len);
    return;
  }

  DispatchOrHold(
      OpType::kWriteSlice,
      [apply_ws, delta_slices, cb](int forced_rc) {
        uint64_t ver = 0;
        uint64_t new_len = 0;
        const int rc = apply_ws(delta_slices, &ver, &new_len);
        cb(forced_rc != 0 ? forced_rc : rc, ver, new_len);
      },
      [cb](int rc) { cb(rc, 0, 0); });
}

void MemoryAsyncMeta::FlushFile(Ino ino, uint64_t length, MetaAttrCb cb) {
  DispatchOrHold(
      OpType::kFlushFile,
      [this, ino, length, cb](int forced_rc) {
        int rc = 0;
        Attr out{};
        {
          auto& b = BucketFor(ino);
          std::lock_guard<std::mutex> lock(b.mu);
          auto it = b.inodes.find(ino);
          if (it == b.inodes.end()) {
            rc = -ENOENT;
          } else {
            if (length > it->second.attr.length) {
              it->second.attr.length = length;
              ++it->second.attr.version;
              it->second.attr.mtime_ns = now_ms_.load(std::memory_order_relaxed) * 1000000ULL;
            }
            out = it->second.attr;
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc, out);
      },
      [cb](int rc) { cb(rc, Attr{}); });
}

void MemoryAsyncMeta::RollbackFile(Ino ino, uint64_t length, MetaAttrCb cb) {
  DispatchOrHold(
      OpType::kRollbackFile,
      [this, ino, length, cb](int forced_rc) {
        int rc = 0;
        Attr out{};
        {
          auto& b = BucketFor(ino);
          std::lock_guard<std::mutex> lock(b.mu);
          auto it = b.inodes.find(ino);
          if (it == b.inodes.end()) {
            rc = -ENOENT;
          } else {
            it->second.attr.length = length;
            ++it->second.attr.version;
            it->second.attr.mtime_ns = now_ms_.load(std::memory_order_relaxed) * 1000000ULL;
            out = it->second.attr;
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc, out);
      },
      [cb](int rc) { cb(rc, Attr{}); });
}

void MemoryAsyncMeta::SetAttrSize(Ino ino, uint64_t new_size, MetaAttrCb cb) {
  DispatchOrHold(
      OpType::kSetAttrSize,
      [this, ino, new_size, cb](int forced_rc) {
        int rc = 0;
        Attr out{};
        {
          auto& b = BucketFor(ino);
          std::lock_guard<std::mutex> lock(b.mu);
          auto it = b.inodes.find(ino);
          if (it == b.inodes.end()) {
            rc = -ENOENT;
          } else {
            const uint64_t old_size = it->second.attr.length;
            if (new_size < old_size) {
              AppendZeroSlicesLocked(&it->second, new_size, old_size);
            }
            it->second.attr.length = new_size;
            ++it->second.attr.version;
            it->second.attr.mtime_ns = now_ms_.load(std::memory_order_relaxed) * 1000000ULL;
            out = it->second.attr;
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc, out);
      },
      [cb](int rc) { cb(rc, Attr{}); });
}

void MemoryAsyncMeta::Fallocate(Ino ino, FallocateMode mode, uint64_t off,
                                uint64_t len, MetaAttrCb cb) {
  DispatchOrHold(
      OpType::kFallocate,
      [this, ino, mode, off, len, cb](int forced_rc) {
        int rc = 0;
        Attr out{};
        {
          auto& b = BucketFor(ino);
          std::lock_guard<std::mutex> lock(b.mu);
          auto it = b.inodes.find(ino);
          if (it == b.inodes.end()) {
            rc = -ENOENT;
          } else {
            InodeState& inode = it->second;
            switch (mode) {
              case FallocateMode::kPunchHole:
              case FallocateMode::kZeroRangeKeepSize: {
                const uint64_t end = std::min(off + len, inode.attr.length);
                if (off < end) {
                  AppendZeroSlicesLocked(&inode, off, end);
                } else if (mode == FallocateMode::kZeroRangeKeepSize &&
                           off + len <= inode.attr.length) {
                  AppendZeroSlicesLocked(&inode, off, off + len);
                }
                ++inode.attr.version;
                inode.attr.mtime_ns = now_ms_.load(std::memory_order_relaxed) * 1000000ULL;
                break;
              }
              case FallocateMode::kZeroRange: {
                AppendZeroSlicesLocked(&inode, off, off + len);
                if (off + len > inode.attr.length) {
                  inode.attr.length = off + len;
                }
                ++inode.attr.version;
                inode.attr.mtime_ns = now_ms_.load(std::memory_order_relaxed) * 1000000ULL;
                break;
              }
              case FallocateMode::kCollapseRange: {
                CollapseRangeLocked(&inode, off, len);
                inode.attr.mtime_ns = now_ms_.load(std::memory_order_relaxed) * 1000000ULL;
                break;
              }
            }
            out = inode.attr;
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc, out);
      },
      [cb](int rc) { cb(rc, Attr{}); });
}

void MemoryAsyncMeta::AdvanceClockMs(uint64_t delta_ms) {
  now_ms_.fetch_add(delta_ms, std::memory_order_acq_rel);
}

uint64_t MemoryAsyncMeta::NowMs() const {
  return now_ms_.load(std::memory_order_acquire);
}

void MemoryAsyncMeta::SetQuotaBytes(uint64_t quota_bytes) {
  quota_bytes_.store(quota_bytes, std::memory_order_release);
}

uint64_t MemoryAsyncMeta::UsedBytes() const {
  return used_bytes_.load(std::memory_order_acquire);
}

int MemoryAsyncMeta::CompactChunk(Ino ino, ChunkIdx chunk_idx,
                                  std::vector<Slice> merged_slices) {
  auto& b = BucketFor(ino);
  std::lock_guard<std::mutex> lock(b.mu);
  auto it = b.inodes.find(ino);
  if (it == b.inodes.end()) return -ENOENT;
  ChunkState& chunk = it->second.chunks[chunk_idx];
  PurgeExpiredCompactedLocked(&chunk);

  std::unordered_set<SliceId> kept;
  for (const auto& s : merged_slices) {
    if (s.id != 0) kept.insert(s.id);
  }
  const uint64_t expiry = now_ms_.load(std::memory_order_relaxed) + cfg_.compacted_ttl_ms;
  for (const auto& old_s : chunk.slices) {
    if (old_s.id != 0 && kept.find(old_s.id) == kept.end()) {
      chunk.compacted_slices.push_back(CompactedEntry{old_s.id, expiry});
    }
  }
  chunk.slices = std::move(merged_slices);
  chunk.slice_id_set.clear();
  for (const auto& s : chunk.slices) {
    if (!s.is_zero && s.id != 0) {
      chunk.slice_id_set.insert(s.id);
    }
  }
  ++chunk.version;
  return 0;
}

std::shared_ptr<MemoryAsyncMeta::HeldRpc> MemoryAsyncMeta::HoldNextOp(
    OpType op) {
  auto h = std::make_shared<HeldRpc>();
  std::lock_guard<std::mutex> lock(mu_);
  has_faults_.store(true, std::memory_order_release);
  faults_[op].hold_queue.push_back(h);
  return h;
}

void MemoryAsyncMeta::FailNextOp(OpType op, int rc) {
  std::lock_guard<std::mutex> lock(mu_);
  has_faults_.store(true, std::memory_order_release);
  faults_[op].fail_queue.push_back(rc);
}

void MemoryAsyncMeta::SetUncertainNextOp(OpType op, int rc) {
  std::lock_guard<std::mutex> lock(mu_);
  has_faults_.store(true, std::memory_order_release);
  faults_[op].uncertain_queue.push_back(rc);
}

void MemoryAsyncMeta::SetSimulatedDelayMs(OpType op, uint64_t delay_ms) {
  std::lock_guard<std::mutex> lock(mu_);
  has_faults_.store(true, std::memory_order_release);
  faults_[op].simulated_delay_ms = delay_ms;
}

}  // namespace sn
}  // namespace client
}  // namespace dingofs
