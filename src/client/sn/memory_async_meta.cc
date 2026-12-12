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

namespace {
inline uint64_t WallNowNs() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
}
}  // namespace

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

MemoryAsyncMeta::MemoryAsyncMeta(Config cfg)
    : cfg_(cfg), quota_bytes_(cfg.quota_bytes) {
  InodeState root;
  root.attr.ino = kRootIno;
  root.attr.type = FileType::kDir;
  root.attr.mode = 0755;
  root.attr.nlink = 2;
  root.attr.version = 1;
  const uint64_t ts = WallNowNs();
  root.attr.atime_ns = ts;
  root.attr.mtime_ns = ts;
  root.attr.ctime_ns = ts;
  root.parent_ino = kRootIno;
  root.auto_created_root = true;
  BucketFor(kRootIno).inodes.emplace(kRootIno, std::move(root));
}

MemoryAsyncMeta::InodeState* MemoryAsyncMeta::FindInodeLocked(Ino ino) {
  auto& b = BucketFor(ino);
  auto it = b.inodes.find(ino);
  return it != b.inodes.end() ? &it->second : nullptr;
}

void MemoryAsyncMeta::ReleaseInodeQuotaLocked(const InodeState& st) {
  if (st.file_bytes > 0) {
    used_bytes_.fetch_sub(st.file_bytes, std::memory_order_acq_rel);
  }
}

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
          auto it = b.inodes.find(ino);
          if (it != b.inodes.end() && !it->second.auto_created_root) {
            rc = -EEXIST;
          } else {
            InodeState st;
            st.attr.ino = ino;
            st.attr.type = FileType::kFile;
            st.attr.length = initial_len;
            st.attr.version = 1;
            const uint64_t ts = WallNowNs();
            st.attr.atime_ns = ts;
            st.attr.ctime_ns = ts;
            st.attr.mtime_ns = ts;
            out = st.attr;
            b.inodes[ino] = std::move(st);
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
          inode.file_bytes += s.len;
        }
        ++chunk.version;
        const uint64_t end = chunk_idx * cfg_.chunk_size + s.pos + s.len;
        if (end > inode.attr.length) {
          inode.attr.length = end;
        }
        ++inode.attr.version;
        const uint64_t ts = WallNowNs();
        inode.attr.mtime_ns = ts;
        inode.attr.ctime_ns = std::max(inode.attr.ctime_ns, ts);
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
    inode.file_bytes += add_bytes;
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
    const uint64_t ts = WallNowNs();
    inode.attr.mtime_ns = ts;
    inode.attr.ctime_ns = std::max(inode.attr.ctime_ns, ts);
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
              const uint64_t ts = WallNowNs();
              it->second.attr.mtime_ns = ts;
              it->second.attr.ctime_ns = std::max(it->second.attr.ctime_ns, ts);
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
            const uint64_t ts = WallNowNs();
            it->second.attr.mtime_ns = ts;
            it->second.attr.ctime_ns = std::max(it->second.attr.ctime_ns, ts);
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
            const uint64_t ts = WallNowNs();
            it->second.attr.mtime_ns = ts;
            it->second.attr.ctime_ns = std::max(it->second.attr.ctime_ns, ts);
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
                const uint64_t ts = WallNowNs();
                inode.attr.mtime_ns = ts;
                inode.attr.ctime_ns = std::max(inode.attr.ctime_ns, ts);
                break;
              }
              case FallocateMode::kZeroRange: {
                AppendZeroSlicesLocked(&inode, off, off + len);
                if (off + len > inode.attr.length) {
                  inode.attr.length = off + len;
                }
                ++inode.attr.version;
                const uint64_t ts = WallNowNs();
                inode.attr.mtime_ns = ts;
                inode.attr.ctime_ns = std::max(inode.attr.ctime_ns, ts);
                break;
              }
              case FallocateMode::kCollapseRange: {
                CollapseRangeLocked(&inode, off, len);
                const uint64_t ts = WallNowNs();
                inode.attr.mtime_ns = ts;
                inode.attr.ctime_ns = std::max(inode.attr.ctime_ns, ts);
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


bool MemoryAsyncMeta::HasInodeForTest(Ino ino) const {
  const auto& b = BucketFor(ino);
  std::lock_guard<std::mutex> lock(b.mu);
  return b.inodes.find(ino) != b.inodes.end();
}

namespace {

int ValidateChildName(const std::string& name) {
  if (name.size() > 255) return -ENAMETOOLONG;
  if (name.empty() || name == "." || name == ".." ||
      name.find('/') != std::string::npos) {
    return -EINVAL;
  }
  return 0;
}

template <size_t kBuckets, typename Bucket>
class MultiBucketLock {
 public:
  MultiBucketLock(std::array<Bucket, kBuckets>& buckets,
                  std::initializer_list<Ino> inos) {
    size_t n = 0;
    std::array<size_t, 8> idxs{};
    for (Ino ino : inos) {
      if (ino == 0) continue;
      idxs[n++] = static_cast<size_t>(ino & (kBuckets - 1));
    }
    std::sort(idxs.begin(), idxs.begin() + n);
    for (size_t i = 0; i < n; ++i) {
      if (i == 0 || idxs[i] != idxs[i - 1]) {
        buckets[idxs[i]].mu.lock();
        locked_[locked_n_++] = &buckets[idxs[i]].mu;
      }
    }
  }

  ~MultiBucketLock() {
    for (size_t i = locked_n_; i > 0; --i) {
      locked_[i - 1]->unlock();
    }
  }

  MultiBucketLock(const MultiBucketLock&) = delete;
  MultiBucketLock& operator=(const MultiBucketLock&) = delete;

 private:
  std::array<std::mutex*, 8> locked_{};
  size_t locked_n_{0};
};

}  // namespace

void MemoryAsyncMeta::Lookup(Ino parent, const std::string& name,
                             MetaAttrCb cb) {
  DispatchOrHold(
      OpType::kLookup,
      [this, parent, name, cb](int forced_rc) {
        if (name.size() > 255) {
          cb(forced_rc != 0 ? forced_rc : -ENAMETOOLONG, Attr{});
          return;
        }
        if (name.empty() || name.find('/') != std::string::npos) {
          cb(forced_rc != 0 ? forced_rc : -EINVAL, Attr{});
          return;
        }
        Ino target = 0;
        {
          auto& pb = BucketFor(parent);
          std::lock_guard<std::mutex> lock(pb.mu);
          auto pit = pb.inodes.find(parent);
          if (pit == pb.inodes.end()) {
            cb(forced_rc != 0 ? forced_rc : -ENOENT, Attr{});
            return;
          }
          if (pit->second.attr.type != FileType::kDir) {
            cb(forced_rc != 0 ? forced_rc : -ENOTDIR, Attr{});
            return;
          }
          pit->second.auto_created_root = false;
          if (name == ".") {
            target = parent;
          } else if (name == "..") {
            target = pit->second.parent_ino;
          } else {
            auto cit = pit->second.children.find(name);
            if (cit == pit->second.children.end()) {
              cb(forced_rc != 0 ? forced_rc : -ENOENT, Attr{});
              return;
            }
            target = cit->second.ino;
          }
        }
        Attr out{};
        int rc = 0;
        {
          auto& tb = BucketFor(target);
          std::lock_guard<std::mutex> lock(tb.mu);
          auto tit = tb.inodes.find(target);
          if (tit == tb.inodes.end()) {
            rc = -ENOENT;
          } else {
            out = tit->second.attr;
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc, out);
      },
      [cb](int rc) { cb(rc, Attr{}); });
}

void MemoryAsyncMeta::Mkdir(Ino parent, const std::string& name, uint32_t mode,
                            uint32_t uid, uint32_t gid, MetaAttrCb cb) {
  DispatchOrHold(
      OpType::kMkdir,
      [this, parent, name, mode, uid, gid, cb](int forced_rc) {
        if (const int vrc = ValidateChildName(name); vrc != 0) {
          cb(forced_rc != 0 ? forced_rc : vrc, Attr{});
          return;
        }
        const Ino child_ino = next_ino_.fetch_add(1, std::memory_order_relaxed);
        int rc = 0;
        Attr out{};
        {
          MultiBucketLock<kInodeBuckets, InodeBucket> guard(
              buckets_, {parent, child_ino});
          InodeState* p = FindInodeLocked(parent);
          if (p == nullptr) {
            rc = -ENOENT;
          } else if (p->attr.type != FileType::kDir) {
            rc = -ENOTDIR;
          } else if (p->children.find(name) != p->children.end()) {
            rc = -EEXIST;
          } else {
            p->auto_created_root = false;
            const uint64_t ts =
                WallNowNs();
            InodeState st;
            st.attr.ino = child_ino;
            st.attr.type = FileType::kDir;
            st.attr.mode = mode & 07777U;
            st.attr.uid = uid;
            st.attr.gid = gid;
            st.attr.nlink = 2;
            st.attr.version = 1;
            st.attr.atime_ns = ts;
            st.attr.mtime_ns = ts;
            st.attr.ctime_ns = ts;
            st.parent_ino = parent;
            out = st.attr;
            BucketFor(child_ino).inodes.emplace(child_ino, std::move(st));
            p->children.emplace(name,
                                DirEntry{name, child_ino, FileType::kDir});
            ++p->attr.nlink;
            ++p->attr.version;
            p->attr.mtime_ns = ts;
            p->attr.ctime_ns = ts;
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc, out);
      },
      [cb](int rc) { cb(rc, Attr{}); });
}

void MemoryAsyncMeta::CreateNode(Ino parent, const std::string& name,
                                 uint32_t mode, uint32_t uid, uint32_t gid,
                                 bool excl, MetaAttrCb cb) {
  DispatchOrHold(
      OpType::kCreateNode,
      [this, parent, name, mode, uid, gid, excl, cb](int forced_rc) {
        if (const int vrc = ValidateChildName(name); vrc != 0) {
          cb(forced_rc != 0 ? forced_rc : vrc, Attr{});
          return;
        }
        const Ino new_ino = next_ino_.fetch_add(1, std::memory_order_relaxed);
        int rc = 0;
        Attr out{};
        for (;;) {
          Ino existing = 0;
          {
            auto& pb = BucketFor(parent);
            std::lock_guard<std::mutex> lock(pb.mu);
            InodeState* p = FindInodeLocked(parent);
            if (p == nullptr) {
              rc = -ENOENT;
              break;
            }
            if (p->attr.type != FileType::kDir) {
              rc = -ENOTDIR;
              break;
            }
            p->auto_created_root = false;
            auto cit = p->children.find(name);
            if (cit != p->children.end()) {
              if (excl) {
                rc = -EEXIST;
                break;
              }
              existing = cit->second.ino;
            }
          }
          if (existing != 0) {
            auto& eb = BucketFor(existing);
            std::lock_guard<std::mutex> lock(eb.mu);
            InodeState* e = FindInodeLocked(existing);
            if (e == nullptr) {
              continue;  // Raced with unlink; retry.
            }
            if (e->attr.type == FileType::kDir) {
              rc = -EISDIR;
            } else {
              out = e->attr;
              rc = 0;
            }
            break;
          }

          MultiBucketLock<kInodeBuckets, InodeBucket> guard(
              buckets_, {parent, new_ino});
          InodeState* p = FindInodeLocked(parent);
          if (p == nullptr) {
            rc = -ENOENT;
            break;
          }
          if (p->attr.type != FileType::kDir) {
            rc = -ENOTDIR;
            break;
          }
          if (p->children.find(name) != p->children.end()) {
            if (excl) {
              rc = -EEXIST;
              break;
            }
            continue;  // Raced on creation; re-read existing inode.
          }
          const uint64_t ts =
              WallNowNs();
          InodeState st;
          st.attr.ino = new_ino;
          st.attr.type = FileType::kFile;
          st.attr.mode = mode & 07777U;
          st.attr.uid = uid;
          st.attr.gid = gid;
          st.attr.nlink = 1;
          st.attr.version = 1;
          st.attr.atime_ns = ts;
          st.attr.mtime_ns = ts;
          st.attr.ctime_ns = ts;
          st.parent_ino = parent;
          out = st.attr;
          BucketFor(new_ino).inodes.emplace(new_ino, std::move(st));
          p->children.emplace(name, DirEntry{name, new_ino, FileType::kFile});
          ++p->attr.version;
          p->attr.mtime_ns = ts;
          p->attr.ctime_ns = ts;
          rc = 0;
          break;
        }
        cb(forced_rc != 0 ? forced_rc : rc, out);
      },
      [cb](int rc) { cb(rc, Attr{}); });
}

void MemoryAsyncMeta::Unlink(Ino parent, const std::string& name, MetaVoidCb cb) {
  DispatchOrHold(
      OpType::kUnlink,
      [this, parent, name, cb](int forced_rc) {
        if (const int vrc = ValidateChildName(name); vrc != 0) {
          cb(forced_rc != 0 ? forced_rc : vrc);
          return;
        }
        int rc = 0;
        for (;;) {
          Ino child_ino = 0;
          {
            auto& pb = BucketFor(parent);
            std::lock_guard<std::mutex> lock(pb.mu);
            InodeState* p = FindInodeLocked(parent);
            if (p == nullptr) {
              rc = -ENOENT;
              break;
            }
            if (p->attr.type != FileType::kDir) {
              rc = -ENOTDIR;
              break;
            }
            auto cit = p->children.find(name);
            if (cit == p->children.end()) {
              rc = -ENOENT;
              break;
            }
            child_ino = cit->second.ino;
          }

          MultiBucketLock<kInodeBuckets, InodeBucket> guard(
              buckets_, {parent, child_ino});
          InodeState* p = FindInodeLocked(parent);
          if (p == nullptr) {
            rc = -ENOENT;
            break;
          }
          auto cit = p->children.find(name);
          if (cit == p->children.end()) {
            rc = -ENOENT;
            break;
          }
          if (cit->second.ino != child_ino) {
            continue;
          }
          InodeState* c = FindInodeLocked(child_ino);
          if (c == nullptr) {
            p->children.erase(cit);
            rc = 0;
            break;
          }
          if (c->attr.type == FileType::kDir) {
            rc = -EISDIR;
            break;
          }
          const uint64_t ts =
              WallNowNs();
          p->children.erase(cit);
          ++p->attr.version;
          p->attr.mtime_ns = ts;
          p->attr.ctime_ns = ts;

          if (c->attr.nlink > 0) --c->attr.nlink;
          ++c->attr.version;
          c->attr.ctime_ns = ts;
          if (c->attr.nlink == 0 && c->open_sessions.empty()) {
            ReleaseInodeQuotaLocked(*c);
            BucketFor(child_ino).inodes.erase(child_ino);
          }
          rc = 0;
          break;
        }
        cb(forced_rc != 0 ? forced_rc : rc);
      },
      cb);
}

void MemoryAsyncMeta::Rmdir(Ino parent, const std::string& name, MetaVoidCb cb) {
  DispatchOrHold(
      OpType::kRmdir,
      [this, parent, name, cb](int forced_rc) {
        if (const int vrc = ValidateChildName(name); vrc != 0) {
          cb(forced_rc != 0 ? forced_rc : vrc);
          return;
        }
        int rc = 0;
        for (;;) {
          Ino child_ino = 0;
          {
            auto& pb = BucketFor(parent);
            std::lock_guard<std::mutex> lock(pb.mu);
            InodeState* p = FindInodeLocked(parent);
            if (p == nullptr) {
              rc = -ENOENT;
              break;
            }
            if (p->attr.type != FileType::kDir) {
              rc = -ENOTDIR;
              break;
            }
            auto cit = p->children.find(name);
            if (cit == p->children.end()) {
              rc = -ENOENT;
              break;
            }
            child_ino = cit->second.ino;
          }

          MultiBucketLock<kInodeBuckets, InodeBucket> guard(
              buckets_, {parent, child_ino});
          InodeState* p = FindInodeLocked(parent);
          if (p == nullptr) {
            rc = -ENOENT;
            break;
          }
          auto cit = p->children.find(name);
          if (cit == p->children.end()) {
            rc = -ENOENT;
            break;
          }
          if (cit->second.ino != child_ino) {
            continue;
          }
          InodeState* c = FindInodeLocked(child_ino);
          if (c == nullptr) {
            p->children.erase(cit);
            rc = 0;
            break;
          }
          if (c->attr.type != FileType::kDir) {
            rc = -ENOTDIR;
            break;
          }
          if (!c->children.empty()) {
            rc = -ENOTEMPTY;
            break;
          }
          const uint64_t ts =
              WallNowNs();
          p->children.erase(cit);
          if (p->attr.nlink > 2) --p->attr.nlink;
          ++p->attr.version;
          p->attr.mtime_ns = ts;
          p->attr.ctime_ns = ts;

          c->attr.nlink = 0;
          ++c->attr.version;
          c->attr.ctime_ns = ts;
          if (c->open_sessions.empty()) {
            BucketFor(child_ino).inodes.erase(child_ino);
          }
          rc = 0;
          break;
        }
        cb(forced_rc != 0 ? forced_rc : rc);
      },
      cb);
}

void MemoryAsyncMeta::Rename(Ino old_parent, const std::string& old_name,
                             Ino new_parent, const std::string& new_name,
                             MetaVoidCb cb) {
  DispatchOrHold(
      OpType::kRename,
      [this, old_parent, old_name, new_parent, new_name, cb](int forced_rc) {
        if (const int v1 = ValidateChildName(old_name); v1 != 0) {
          cb(forced_rc != 0 ? forced_rc : v1);
          return;
        }
        if (const int v2 = ValidateChildName(new_name); v2 != 0) {
          cb(forced_rc != 0 ? forced_rc : v2);
          return;
        }
        int rc = 0;
        for (;;) {
          Ino old_ino = 0;
          Ino dst_ino = 0;
          {
            MultiBucketLock<kInodeBuckets, InodeBucket> pguard(
                buckets_, {old_parent, new_parent});
            InodeState* op = FindInodeLocked(old_parent);
            InodeState* np = FindInodeLocked(new_parent);
            if (op == nullptr || np == nullptr) {
              rc = -ENOENT;
              break;
            }
            if (op->attr.type != FileType::kDir ||
                np->attr.type != FileType::kDir) {
              rc = -ENOTDIR;
              break;
            }
            auto oit = op->children.find(old_name);
            if (oit == op->children.end()) {
              rc = -ENOENT;
              break;
            }
            old_ino = oit->second.ino;
            if (old_parent == new_parent && old_name == new_name) {
              rc = 0;
              old_ino = 0;
              break;
            }
            auto nit = np->children.find(new_name);
            if (nit != np->children.end()) {
              dst_ino = nit->second.ino;
            }
          }
          if (old_ino == 0) {
            break;
          }
          if (old_ino == new_parent) {
            rc = -EINVAL;
            break;
          }

          // Guard against moving a directory into its own descendant.
          if (old_parent != new_parent) {
            bool loop_err = false;
            Ino cur = new_parent;
            for (int depth = 0; cur != kRootIno && cur != 0 && depth < 4096;
                 ++depth) {
              if (cur == old_ino) {
                loop_err = true;
                break;
              }
              auto& cbkt = BucketFor(cur);
              std::lock_guard<std::mutex> lock(cbkt.mu);
              InodeState* st = FindInodeLocked(cur);
              if (st == nullptr) break;
              cur = st->parent_ino;
            }
            if (loop_err) {
              rc = -EINVAL;
              break;
            }
          }

          MultiBucketLock<kInodeBuckets, InodeBucket> guard(
              buckets_, {old_parent, new_parent, old_ino, dst_ino});
          InodeState* op = FindInodeLocked(old_parent);
          InodeState* np = FindInodeLocked(new_parent);
          if (op == nullptr || np == nullptr) {
            rc = -ENOENT;
            break;
          }
          auto oit = op->children.find(old_name);
          if (oit == op->children.end()) {
            rc = -ENOENT;
            break;
          }
          auto nit = np->children.find(new_name);
          const Ino cur_dst = nit != np->children.end() ? nit->second.ino : 0;
          if (oit->second.ino != old_ino || cur_dst != dst_ino) {
            continue;
          }
          InodeState* old_st = FindInodeLocked(old_ino);
          if (old_st == nullptr) {
            rc = -ENOENT;
            break;
          }
          if (dst_ino == old_ino) {
            rc = 0;
            break;
          }
          InodeState* dst_st = dst_ino != 0 ? FindInodeLocked(dst_ino) : nullptr;
          if (dst_st != nullptr) {
            if (old_st->attr.type == FileType::kDir &&
                dst_st->attr.type != FileType::kDir) {
              rc = -ENOTDIR;
              break;
            }
            if (old_st->attr.type != FileType::kDir &&
                dst_st->attr.type == FileType::kDir) {
              rc = -EISDIR;
              break;
            }
            if (dst_st->attr.type == FileType::kDir &&
                !dst_st->children.empty()) {
              rc = -ENOTEMPTY;
              break;
            }
          }

          const uint64_t ts =
              WallNowNs();
          const DirEntry moved{new_name, old_ino, old_st->attr.type};
          op->children.erase(oit);
          if (dst_st != nullptr) {
            np->children.erase(nit);
            if (dst_st->attr.type == FileType::kDir) {
              dst_st->attr.nlink = 0;
              if (np->attr.nlink > 2) --np->attr.nlink;
            } else if (dst_st->attr.nlink > 0) {
              --dst_st->attr.nlink;
            }
            ++dst_st->attr.version;
            dst_st->attr.ctime_ns = ts;
            if (dst_st->attr.nlink == 0 && dst_st->open_sessions.empty()) {
              ReleaseInodeQuotaLocked(*dst_st);
              BucketFor(dst_ino).inodes.erase(dst_ino);
            }
          }
          np->children.emplace(new_name, moved);
          if (old_st->attr.type == FileType::kDir && old_parent != new_parent) {
            if (op->attr.nlink > 2) --op->attr.nlink;
            ++np->attr.nlink;
          }
          old_st->parent_ino = new_parent;
          ++old_st->attr.version;
          old_st->attr.ctime_ns = ts;
          ++op->attr.version;
          op->attr.mtime_ns = ts;
          op->attr.ctime_ns = ts;
          if (np != op) {
            ++np->attr.version;
            np->attr.mtime_ns = ts;
            np->attr.ctime_ns = ts;
          }
          rc = 0;
          break;
        }
        cb(forced_rc != 0 ? forced_rc : rc);
      },
      cb);
}

void MemoryAsyncMeta::Link(Ino ino, Ino new_parent, const std::string& new_name,
                           MetaAttrCb cb) {
  DispatchOrHold(
      OpType::kLink,
      [this, ino, new_parent, new_name, cb](int forced_rc) {
        if (const int vrc = ValidateChildName(new_name); vrc != 0) {
          cb(forced_rc != 0 ? forced_rc : vrc, Attr{});
          return;
        }
        int rc = 0;
        Attr out{};
        {
          MultiBucketLock<kInodeBuckets, InodeBucket> guard(
              buckets_, {ino, new_parent});
          InodeState* st = FindInodeLocked(ino);
          InodeState* np = FindInodeLocked(new_parent);
          if (st == nullptr || np == nullptr) {
            rc = -ENOENT;
          } else if (st->attr.type == FileType::kDir) {
            rc = -EPERM;
          } else if (np->attr.type != FileType::kDir) {
            rc = -ENOTDIR;
          } else if (np->children.find(new_name) != np->children.end()) {
            rc = -EEXIST;
          } else {
            const uint64_t ts =
                WallNowNs();
            np->auto_created_root = false;
            np->children.emplace(new_name,
                                 DirEntry{new_name, ino, st->attr.type});
            ++st->attr.nlink;
            ++st->attr.version;
            st->attr.ctime_ns = ts;
            ++np->attr.version;
            np->attr.mtime_ns = ts;
            np->attr.ctime_ns = ts;
            out = st->attr;
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc, out);
      },
      [cb](int rc) { cb(rc, Attr{}); });
}

void MemoryAsyncMeta::Symlink(Ino parent, const std::string& name,
                              const std::string& target, uint32_t uid,
                              uint32_t gid, MetaAttrCb cb) {
  DispatchOrHold(
      OpType::kSymlink,
      [this, parent, name, target, uid, gid, cb](int forced_rc) {
        if (const int vrc = ValidateChildName(name); vrc != 0) {
          cb(forced_rc != 0 ? forced_rc : vrc, Attr{});
          return;
        }
        const Ino child_ino = next_ino_.fetch_add(1, std::memory_order_relaxed);
        int rc = 0;
        Attr out{};
        {
          MultiBucketLock<kInodeBuckets, InodeBucket> guard(
              buckets_, {parent, child_ino});
          InodeState* p = FindInodeLocked(parent);
          if (p == nullptr) {
            rc = -ENOENT;
          } else if (p->attr.type != FileType::kDir) {
            rc = -ENOTDIR;
          } else if (p->children.find(name) != p->children.end()) {
            rc = -EEXIST;
          } else {
            p->auto_created_root = false;
            const uint64_t ts =
                WallNowNs();
            InodeState st;
            st.attr.ino = child_ino;
            st.attr.type = FileType::kSymlink;
            st.attr.length = target.size();
            st.attr.mode = 0777U;
            st.attr.uid = uid;
            st.attr.gid = gid;
            st.attr.nlink = 1;
            st.attr.version = 1;
            st.attr.atime_ns = ts;
            st.attr.mtime_ns = ts;
            st.attr.ctime_ns = ts;
            st.parent_ino = parent;
            st.symlink_target = target;
            out = st.attr;
            BucketFor(child_ino).inodes.emplace(child_ino, std::move(st));
            p->children.emplace(name,
                                DirEntry{name, child_ino, FileType::kSymlink});
            ++p->attr.version;
            p->attr.mtime_ns = ts;
            p->attr.ctime_ns = ts;
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc, out);
      },
      [cb](int rc) { cb(rc, Attr{}); });
}

void MemoryAsyncMeta::Readlink(Ino ino, MetaReadlinkCb cb) {
  DispatchOrHold(
      OpType::kReadlink,
      [this, ino, cb](int forced_rc) {
        int rc = 0;
        std::string target;
        {
          auto& b = BucketFor(ino);
          std::lock_guard<std::mutex> lock(b.mu);
          InodeState* st = FindInodeLocked(ino);
          if (st == nullptr) {
            rc = -ENOENT;
          } else if (st->attr.type != FileType::kSymlink) {
            rc = -EINVAL;
          } else {
            target = st->symlink_target;
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc, target);
      },
      [cb](int rc) { cb(rc, ""); });
}

void MemoryAsyncMeta::Readdir(Ino dir, MetaReaddirCb cb) {
  DispatchOrHold(
      OpType::kReaddir,
      [this, dir, cb](int forced_rc) {
        int rc = 0;
        std::vector<DirEntry> entries;
        {
          auto& b = BucketFor(dir);
          std::lock_guard<std::mutex> lock(b.mu);
          InodeState* st = FindInodeLocked(dir);
          if (st == nullptr) {
            rc = -ENOENT;
          } else if (st->attr.type != FileType::kDir) {
            rc = -ENOTDIR;
          } else {
            st->auto_created_root = false;
            entries.reserve(st->children.size());
            for (const auto& [k, v] : st->children) {
              entries.push_back(v);
            }
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc, entries);
      },
      [cb](int rc) { cb(rc, {}); });
}

void MemoryAsyncMeta::SetAttr(Ino ino, const SetAttrReq& req, MetaAttrCb cb) {
  DispatchOrHold(
      OpType::kSetAttr,
      [this, ino, req, cb](int forced_rc) {
        int rc = 0;
        Attr out{};
        {
          auto& b = BucketFor(ino);
          std::lock_guard<std::mutex> lock(b.mu);
          InodeState* st = FindInodeLocked(ino);
          if (st == nullptr) {
            rc = -ENOENT;
          } else {
            const uint64_t ts =
                WallNowNs();
            if (req.has_mode) st->attr.mode = req.mode & 07777U;
            if (req.has_uid) st->attr.uid = req.uid;
            if (req.has_gid) st->attr.gid = req.gid;
            if (req.has_size) {
              const uint64_t old_size = st->attr.length;
              if (req.size < old_size) {
                AppendZeroSlicesLocked(st, req.size, old_size);
              }
              st->attr.length = req.size;
            }
            if (req.has_atime) st->attr.atime_ns = req.atime_ns;
            if (req.has_mtime) {
              st->attr.mtime_ns = req.mtime_ns;
            } else if (req.has_size) {
              st->attr.mtime_ns = ts;
            }
            st->attr.ctime_ns = ts;
            ++st->attr.version;
            out = st->attr;
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc, out);
      },
      [cb](int rc) { cb(rc, Attr{}); });
}

void MemoryAsyncMeta::SetXattr(Ino ino, const std::string& name,
                               const std::string& val, XattrFlags flags,
                               MetaVoidCb cb) {
  DispatchOrHold(
      OpType::kSetXattr,
      [this, ino, name, val, flags, cb](int forced_rc) {
        int rc = 0;
        {
          auto& b = BucketFor(ino);
          std::lock_guard<std::mutex> lock(b.mu);
          InodeState* st = FindInodeLocked(ino);
          if (st == nullptr) {
            rc = -ENOENT;
          } else {
            auto it = st->xattrs.find(name);
            if (flags == XattrFlags::kCreate && it != st->xattrs.end()) {
              rc = -EEXIST;
            } else if (flags == XattrFlags::kReplace && it == st->xattrs.end()) {
              rc = -ENODATA;
            } else {
              st->xattrs[name] = val;
              st->attr.ctime_ns =
                  WallNowNs();
            }
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc);
      },
      cb);
}

void MemoryAsyncMeta::GetXattr(Ino ino, const std::string& name,
                               MetaXattrGetCb cb) {
  DispatchOrHold(
      OpType::kGetXattr,
      [this, ino, name, cb](int forced_rc) {
        int rc = 0;
        std::string val;
        {
          auto& b = BucketFor(ino);
          std::lock_guard<std::mutex> lock(b.mu);
          InodeState* st = FindInodeLocked(ino);
          if (st == nullptr) {
            rc = -ENOENT;
          } else {
            auto it = st->xattrs.find(name);
            if (it == st->xattrs.end()) {
              rc = -ENODATA;
            } else {
              val = it->second;
            }
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc, val);
      },
      [cb](int rc) { cb(rc, ""); });
}

void MemoryAsyncMeta::RemoveXattr(Ino ino, const std::string& name,
                                  MetaVoidCb cb) {
  DispatchOrHold(
      OpType::kRemoveXattr,
      [this, ino, name, cb](int forced_rc) {
        int rc = 0;
        {
          auto& b = BucketFor(ino);
          std::lock_guard<std::mutex> lock(b.mu);
          InodeState* st = FindInodeLocked(ino);
          if (st == nullptr) {
            rc = -ENOENT;
          } else if (st->xattrs.erase(name) == 0) {
            rc = -ENODATA;
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc);
      },
      cb);
}

void MemoryAsyncMeta::ListXattr(Ino ino, MetaXattrListCb cb) {
  DispatchOrHold(
      OpType::kListXattr,
      [this, ino, cb](int forced_rc) {
        int rc = 0;
        std::vector<std::string> names;
        {
          auto& b = BucketFor(ino);
          std::lock_guard<std::mutex> lock(b.mu);
          InodeState* st = FindInodeLocked(ino);
          if (st == nullptr) {
            rc = -ENOENT;
          } else {
            names.reserve(st->xattrs.size());
            for (const auto& [k, _] : st->xattrs) {
              names.push_back(k);
            }
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc, names);
      },
      [cb](int rc) { cb(rc, {}); });
}

void MemoryAsyncMeta::OpenSession(Ino ino, uint64_t session_id, MetaVoidCb cb) {
  DispatchOrHold(
      OpType::kOpenSession,
      [this, ino, session_id, cb](int forced_rc) {
        int rc = 0;
        {
          auto& b = BucketFor(ino);
          std::lock_guard<std::mutex> lock(b.mu);
          InodeState* st = FindInodeLocked(ino);
          if (st == nullptr) {
            rc = -ENOENT;
          } else {
            st->open_sessions.insert(session_id);
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc);
      },
      cb);
}

void MemoryAsyncMeta::ReattachOpenSession(Ino ino, uint64_t session_id,
                                          MetaVoidCb cb) {
  DispatchOrHold(
      OpType::kOpenSession,
      [this, ino, session_id, cb](int forced_rc) {
        int rc = 0;
        {
          auto& b = BucketFor(ino);
          std::lock_guard<std::mutex> lock(b.mu);
          InodeState* st = FindInodeLocked(ino);
          if (st == nullptr) {
            rc = -ENOENT;
          } else {
            st->open_sessions.insert(session_id);
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc);
      },
      cb);
}

void MemoryAsyncMeta::CloseSession(Ino ino, uint64_t session_id,
                                   MetaVoidCb cb) {
  DispatchOrHold(
      OpType::kCloseSession,
      [this, ino, session_id, cb](int forced_rc) {
        int rc = 0;
        {
          auto& b = BucketFor(ino);
          std::lock_guard<std::mutex> lock(b.mu);
          InodeState* st = FindInodeLocked(ino);
          if (st != nullptr) {
            st->open_sessions.erase(session_id);
            if (st->attr.nlink == 0 && st->open_sessions.empty()) {
              ReleaseInodeQuotaLocked(*st);
              b.inodes.erase(ino);
            }
          }
        }
        cb(forced_rc != 0 ? forced_rc : rc);
      },
      cb);
}

}  // namespace sn
}  // namespace client
}  // namespace dingofs
