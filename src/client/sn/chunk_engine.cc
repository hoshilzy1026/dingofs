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

#include "client/sn/chunk_engine.h"

#include <glog/logging.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstring>
#include <deque>
#include <latch>
#include <limits>
#include <map>
#include <memory>
#include <set>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include "blockcache/core/reactor/coroutine.h"
#include "blockcache/core/reactor/reactor.h"
#include "blockcache/core/reactor/timer.h"
#include "blockcache/core/runtime/smp.h"

namespace dingofs {
namespace client {
namespace sn {

namespace {

uint64_t Mix64(uint64_t x) {
  x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9ULL;
  x = (x ^ (x >> 27)) * 0x94d049bb133111ebULL;
  return x ^ (x >> 31);
}

uint64_t HashInoChunk(Ino ino, ChunkIdx idx) {
  return Mix64(ino ^ Mix64(idx + 0x9e3779b97f4a7c15ULL));
}

struct InboxTask : public IoCtx {
  std::function<void()> fn;
  explicit InboxTask(std::function<void()> f) : fn(std::move(f)) {
    run = [](blockcache::InboxWork* w) {
      auto* self = static_cast<InboxTask*>(w);
      auto cb = std::move(self->fn);
      delete self;
      cb();
    };
  }
};

uint64_t WallNowNs() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
}

uint64_t SteadyNs() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

uint64_t SteadyMs() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

struct PendingSlice {
  enum class State : uint8_t {
    kBuffering = 0,
    kUploading = 1,
    kUploaded = 2,
    kSubmitting = 3,
    kFailed = 4,
  };

  SeqNo write_seq{0};
  uint64_t write_epoch{0};
  SliceId slice_id{0};
  uint32_t pos{0};
  uint32_t size{0};
  uint32_t len{0};
  bool is_direct{false};
  bool is_zero_copy{false};
  bool sealed{false};
  bool frozen{false};
  bool deferred{false};
  State state{State::kBuffering};
  std::vector<uint8_t> data;
  const uint8_t* external_data{nullptr};
  uint32_t pending_blocks{0};
  int upload_rc{0};
  bool single_block_uploaded{false};
  bool has_direct_cb{false};
  uint64_t direct_g_end{0};
  std::function<void(int)> direct_cb;
  ChunkEngine::RawStatusCb raw_direct_cb{nullptr};
  void* raw_direct_ctx{nullptr};
  IoTrace* trace{nullptr};
  uint64_t uploaded_at_ns{0};
  std::vector<uint32_t> uploaded_block_idxs;
  std::vector<std::function<void(int)>> sync_waiters;
};

struct InflightWriteBatch {
  uint64_t first_send_ms{0};
  std::vector<SliceId> slice_ids;
  std::vector<Slice> slices;
  uint32_t blind_retries{0};
  bool resent_after_arb{false};
};

struct ChunkKey {
  Ino ino{0};
  ChunkIdx idx{0};

  bool operator==(const ChunkKey& o) const {
    return ino == o.ino && idx == o.idx;
  }
};

struct ChunkKeyHash {
  size_t operator()(const ChunkKey& k) const {
    return static_cast<size_t>(HashInoChunk(k.ino, k.idx));
  }
};

}  // namespace

struct ChunkEngine::Impl {
  struct ChunkState {
    Ino ino{0};
    ChunkIdx idx{0};
    std::shared_ptr<InodePub> pub;
    uint64_t mds_version{0};
    bool view_loaded{false};
    bool loading_view{false};
    std::vector<std::function<void(int)>> view_waiters;

    struct FlatSpan {
      uint32_t end{0};
      SliceId slice_id{0};
      uint32_t data_off{0};
      uint32_t slice_size{0};
    };

    std::vector<Slice> committed_slices;
    std::map<uint32_t, FlatSpan> flat_view;
    SeqNo next_write_seq{1};
    std::deque<PendingSlice> commit_q;

    bool writeslice_inflight{false};
    bool batch_pending{false};
    uint64_t batch_deadline_ns{0};
    InflightWriteBatch inflight_batch;

    bool fenced{false};
    uint64_t fence_epoch{0};
    uint64_t fence_from{0};
    uint64_t fence_to{0};
    bool fence_is_truncate{false};

    std::deque<std::function<void()>> exclusive_wait_q;
    std::deque<std::function<void()>> backpressure_wait_q;
    std::vector<std::pair<SeqNo, std::function<void(int)>>> flush_waiters;
    std::vector<std::function<void(int)>> fence_waiters;
  };

  struct InodeState {
    Ino ino{0};
    std::shared_ptr<InodePub> pub;
    std::map<ChunkIdx, SeqNo> dirty_chunks;
    uint64_t last_write_length{0};
    uint64_t mds_confirmed_length{0};
    bool flush_file_inflight{false};
    bool rollback_inflight{false};
    std::vector<std::function<void()>> flush_drain_waiters;
    bool meta_op_active{false};
    std::deque<std::function<void()>> meta_op_queue;
  };

  struct UploadCtx {
    Impl* impl{nullptr};
    unsigned shard_id{0};
    Ino ino{0};
    ChunkIdx idx{0};
    SeqNo seq{0};
    uint32_t block_idx{0};
    bool pooled{false};
    UploadCtx* next_free{nullptr};
  };

  struct FastReadCtx {
    Impl* impl{nullptr};
    unsigned shard_id{0};
    Ino ino{0};
    ChunkIdx idx{0};
    uint32_t chunk_off{0};
    uint32_t valid_len{0};
    uint8_t* dst{nullptr};
    int attempt{0};
    ReadCb cb;
    ChunkEngine::RawReadCb raw_cb{nullptr};
    void* raw_ctx{nullptr};
    IoTrace* trace{nullptr};
    bool pooled{false};
    FastReadCtx* next_free{nullptr};
  };

  struct ShardState {
    unsigned shard_id{0};
    SliceId next_slice_id{0};
    SliceId slice_id_end{0};
    bool alloc_inflight{false};
    std::vector<std::function<void()>> slice_id_waiters;

    std::unordered_map<Ino, InodeState> inodes;
    std::unordered_map<ChunkKey, ChunkState, ChunkKeyHash> chunks;
    std::unordered_map<Ino, std::vector<ChunkIdx>> ino_chunks;
    std::deque<blockaccess::DaosKeyRoute> pending_punches;
    blockcache::Timer punch_retry_timer;
    bool punch_timer_armed{false};
    struct AppendSlot {
      bool active{false};
      std::deque<std::function<void()>> queue;
    };
    std::unordered_map<Ino, AppendSlot> appends;
    uint64_t read_ops{0};
    uint64_t write_ops{0};
    uint64_t writeslice_rpcs{0};
    uint64_t writeslice_slices{0};
    blockcache::Timer batch_flush_timer;
    bool batch_timer_armed{false};
    uint64_t batch_timer_deadline_ns{0};
    std::vector<ChunkKey> pending_batch_chunks;
    std::unordered_set<Ino> exclusive_inos;
    std::unordered_map<Ino, std::deque<std::function<void()>>> exclusive_waits;

    std::vector<UploadCtx> upload_pool;
    UploadCtx* upload_free{nullptr};
    std::vector<FastReadCtx> fast_read_pool;
    FastReadCtx* fast_read_free{nullptr};

    void InitPools(size_t n = 256) {
      upload_pool.resize(n);
      upload_free = nullptr;
      for (size_t i = n; i > 0; --i) {
        upload_pool[i - 1].pooled = true;
        upload_pool[i - 1].next_free = upload_free;
        upload_free = &upload_pool[i - 1];
      }
      fast_read_pool.resize(n);
      fast_read_free = nullptr;
      for (size_t i = n; i > 0; --i) {
        fast_read_pool[i - 1].pooled = true;
        fast_read_pool[i - 1].next_free = fast_read_free;
        fast_read_free = &fast_read_pool[i - 1];
      }
    }

    UploadCtx* AcquireUploadCtx() {
      if (upload_free != nullptr) {
        UploadCtx* c = upload_free;
        upload_free = c->next_free;
        c->next_free = nullptr;
        return c;
      }
      return new UploadCtx{};
    }

    void ReleaseUploadCtx(UploadCtx* c) {
      if (c->pooled) {
        c->next_free = upload_free;
        upload_free = c;
      } else {
        delete c;
      }
    }

    FastReadCtx* AcquireFastReadCtx() {
      if (fast_read_free != nullptr) {
        FastReadCtx* c = fast_read_free;
        fast_read_free = c->next_free;
        c->next_free = nullptr;
        return c;
      }
      return new FastReadCtx{};
    }

    void ReleaseFastReadCtx(FastReadCtx* c) {
      c->cb = nullptr;
      c->raw_cb = nullptr;
      c->raw_ctx = nullptr;
      c->trace = nullptr;
      if (c->pooled) {
        c->next_free = fast_read_free;
        fast_read_free = c;
      } else {
        delete c;
      }
    }
  };

  static constexpr size_t kRawWorkPoolCap = 4096;
  static constexpr uint32_t kNullPoolIdx = 0xFFFFFFFFU;

  struct RawIoWork : public IoCtx {
    enum class Kind : uint8_t { kRead = 0, kWrite = 1 };
    ChunkEngine::Impl* impl{nullptr};
    Kind kind{Kind::kRead};
    bool from_pool{false};
    ChunkEngine::WriteFlags wflags{};
    ChunkEngine::RawReadCb read_cb{nullptr};
    ChunkEngine::RawStatusCb write_cb{nullptr};
    IoTrace* trace{nullptr};
    std::atomic<uint32_t> next_idx{kNullPoolIdx};
  };

  Impl(Config c, SnRuntime* rt, IAsyncMeta* m)
      : cfg(std::move(c)),
        runtime(rt),
        meta(m),
        raw_work_slots(std::make_unique<RawIoWork[]>(kRawWorkPoolCap)) {
    for (size_t i = 0; i < kRawWorkPoolCap; ++i) {
      raw_work_slots[i].from_pool = true;
      raw_work_slots[i].next_idx.store(
          (i + 1 < kRawWorkPoolCap) ? static_cast<uint32_t>(i + 1)
                                    : kNullPoolIdx,
          std::memory_order_relaxed);
    }
    raw_work_free_head.store(0ULL, std::memory_order_release);
  }

  RawIoWork* AcquireRawWork() {
    uint64_t head = raw_work_free_head.load(std::memory_order_acquire);
    for (;;) {
      const uint32_t idx = static_cast<uint32_t>(head & 0xFFFFFFFFULL);
      if (idx == kNullPoolIdx) {
        auto* w = new RawIoWork();
        w->from_pool = false;
        return w;
      }
      const uint32_t next =
          raw_work_slots[idx].next_idx.load(std::memory_order_relaxed);
      const uint64_t tag = (head >> 32) + 1ULL;
      const uint64_t desired = (tag << 32) | static_cast<uint64_t>(next);
      if (raw_work_free_head.compare_exchange_weak(
              head, desired, std::memory_order_acq_rel,
              std::memory_order_acquire)) {
        return &raw_work_slots[idx];
      }
    }
  }

  void ReleaseRawWork(RawIoWork* w) noexcept {
    if (!w->from_pool) {
      delete w;
      return;
    }
    const uint32_t idx = static_cast<uint32_t>(w - raw_work_slots.get());
    uint64_t head = raw_work_free_head.load(std::memory_order_acquire);
    for (;;) {
      w->next_idx.store(static_cast<uint32_t>(head & 0xFFFFFFFFULL),
                        std::memory_order_relaxed);
      const uint64_t tag = (head >> 32) + 1ULL;
      const uint64_t desired = (tag << 32) | static_cast<uint64_t>(idx);
      if (raw_work_free_head.compare_exchange_weak(
              head, desired, std::memory_order_acq_rel,
              std::memory_order_acquire)) {
        return;
      }
    }
  }

  static void RunRawIoWork(blockcache::InboxWork* base) {
    auto* w = static_cast<RawIoWork*>(static_cast<IoCtx*>(base));
    Impl* impl = w->impl;
    const auto kind = w->kind;
    const unsigned shard_id = w->owner_shard;
    const Ino ino = w->ino;
    const ChunkIdx chunk_idx = w->chunk_idx;
    const uint32_t chunk_off = static_cast<uint32_t>(w->offset);
    const uint32_t len = w->len;
    void* buf = w->buf;
    const ChunkEngine::WriteFlags wflags = w->wflags;
    const ChunkEngine::RawReadCb read_cb = w->read_cb;
    const ChunkEngine::RawStatusCb write_cb = w->write_cb;
    void* user_ctx = w->user_ctx;
    IoTrace* trace = w->trace;
    impl->ReleaseRawWork(w);
    if (kind == RawIoWork::Kind::kRead) {
      impl->ExecuteReadOnShardRaw(shard_id, ino, chunk_idx, chunk_off, len,
                                  static_cast<uint8_t*>(buf), read_cb,
                                  user_ctx, trace);
    } else {
      impl->ExecuteWriteOnShard(shard_id, ino, chunk_idx, chunk_off,
                                static_cast<const uint8_t*>(buf), len, wflags,
                                StatusCb{}, write_cb, user_ctx, trace);
    }
  }

  uint64_t NowMs() const {
    return SteadyMs() + sim_clock_offset_ms.load(std::memory_order_acquire);
  }

  unsigned InoCore(Ino ino) const noexcept {
    return static_cast<unsigned>(Mix64(ino) % shards.size());
  }

  unsigned ChunkCore(Ino ino, ChunkIdx idx) const noexcept {
    if (idx == 0) {
      return InoCore(ino);
    }
    return static_cast<unsigned>(HashInoChunk(ino, idx) % shards.size());
  }

  template <typename Fn>
  void PostToShard(unsigned shard_id, Fn&& fn) {
    if (stopping.load(std::memory_order_acquire)) {
      return;
    }
    if (blockcache::IsOnShard(shard_id)) {
      fn();
      return;
    }
    auto* task = new InboxTask(std::forward<Fn>(fn));
    if (!runtime->PostWork(shard_id, task)) {
      delete task;
    }
  }

  // Never inlines even when caller already runs on shard_id, preserving
  // MPSC FIFO ordering behind any queued MarkDirty messages.
  template <typename Fn>
  void EnqueueToShard(unsigned shard_id, Fn&& fn) {
    if (stopping.load(std::memory_order_acquire)) {
      return;
    }
    auto* task = new InboxTask(std::forward<Fn>(fn));
    if (!runtime->PostWork(shard_id, task)) {
      delete task;
    }
  }

  template <typename Fn>
  void BounceToShard(unsigned shard_id, Fn&& fn) {
    if (stopping.load(std::memory_order_acquire)) {
      return;
    }
    if (blockcache::IsOnShard(shard_id)) {
      fn();
      return;
    }
    auto* task = new InboxTask(std::forward<Fn>(fn));
    if (!runtime->PostWork(shard_id, task)) {
      delete task;
    }
  }

  InodeState& GetOrCreateInodeState(ShardState& ss, Ino ino,
                                    uint64_t initial_len = 0,
                                    uint64_t mtime_ns = 0) {
    auto it = ss.inodes.find(ino);
    if (it != ss.inodes.end()) {
      return it->second;
    }
    InodeState st;
    st.ino = ino;
    st.pub = pubs.GetOrCreate(ino, initial_len, mtime_ns);
    st.last_write_length = initial_len;
    st.mds_confirmed_length = initial_len;
    return ss.inodes.emplace(ino, std::move(st)).first->second;
  }

  ChunkState& GetOrCreateChunkState(ShardState& ss, Ino ino, ChunkIdx idx) {
    ChunkKey key{ino, idx};
    auto it = ss.chunks.find(key);
    if (it != ss.chunks.end()) {
      return it->second;
    }
    ChunkState cs;
    cs.ino = ino;
    cs.idx = idx;
    cs.pub = pubs.GetOrCreate(ino, 0, 0);
    ss.ino_chunks[key.ino].push_back(key.idx);
    return ss.chunks.emplace(key, std::move(cs)).first->second;
  }

  void DrainPendingPunches(unsigned shard_id) {
    if (stopping.load(std::memory_order_acquire) ||
        runtime->Transport() == nullptr || shard_id >= shards.size() ||
        !shards[shard_id]) {
      return;
    }
    ShardState& ss = *shards[shard_id];
    ss.punch_timer_armed = false;
    while (!ss.pending_punches.empty()) {
      const auto& route = ss.pending_punches.front();
      const int rc =
          runtime->Transport()->SubmitPunch(shard_id, route, nullptr, nullptr);
      if (rc == -EAGAIN) {
        if (!ss.punch_timer_armed) {
          ss.punch_timer_armed = true;
          ss.punch_retry_timer.ArmAfterNs(5'000'000ULL);
        }
        return;
      }
      ss.pending_punches.pop_front();
    }
  }

  void SubmitPunchBlocks(unsigned shard_id, SliceId sid, uint32_t size,
                         const std::vector<uint32_t>* idxs_or_all) {
    if (sid == 0 || size == 0 || runtime->Transport() == nullptr) {
      return;
    }
    ShardState* ss =
        (shard_id < shards.size() && shards[shard_id]) ? shards[shard_id].get()
                                                       : nullptr;
    if (ss != nullptr && !ss->pending_punches.empty()) {
      DrainPendingPunches(shard_id);
    }
    const uint32_t nblocks =
        (size + cfg.block_size - 1U) / cfg.block_size;
    static constexpr size_t kMaxPendingPunches = 65536;
    auto punch_idx = [&](uint32_t b) {
      const uint32_t blen =
          std::min(cfg.block_size, size - b * cfg.block_size);
      const auto route =
          blockaccess::RouteDaosBlock(sid, b, blen, cfg.daos_opts);
      const int rc =
          runtime->Transport()->SubmitPunch(shard_id, route, nullptr, nullptr);
      if (rc == -EAGAIN && ss != nullptr &&
          ss->pending_punches.size() < kMaxPendingPunches) {
        ss->pending_punches.push_back(route);
        if (!ss->punch_timer_armed) {
          ss->punch_timer_armed = true;
          ss->punch_retry_timer.ArmAfterNs(5'000'000ULL);
        }
      }
    };
    if (idxs_or_all != nullptr) {
      for (uint32_t b : *idxs_or_all) {
        punch_idx(b);
      }
    } else {
      for (uint32_t b = 0; b < nblocks; ++b) {
        punch_idx(b);
      }
    }
  }

  void EnsureSliceIdAndUpload(ShardState& ss, ChunkState& cs, SeqNo target_seq);
  void StartUploadSlice(ShardState& ss, ChunkState& cs, PendingSlice& ps);
  void OnBatchFlushTimer(unsigned sid);
  void PumpCommitQueue(ShardState& ss, ChunkState& cs,
                       bool force_flush = false);
  void CompletePendingSliceBatch(ShardState& ss, ChunkState& cs, int rc,
                                 uint64_t new_ver, uint64_t new_len);
  void CheckFenceWaiters(ShardState& ss, ChunkState& cs);
  void CheckFlushWaiters(ShardState& ss, ChunkState& cs, int err_rc = 0);
  void EnsureViewLoaded(ShardState& ss, ChunkState& cs,
                        std::function<void(int)> cb);
  template <typename Fn>
  void PostMarkDirty(Ino ino, ChunkIdx idx, SeqNo seq, uint64_t write_end,
                     Fn&& on_enqueued);
  enum class FlatLookup : uint8_t {
    kHole = 0,
    kSingleSpan = 1,
    kMultiSpan = 2
  };
  static void ApplyCommittedSliceToFlatView(
      std::map<uint32_t, ChunkState::FlatSpan>& fv, const Slice& s);
  static void RebuildFlatView(ChunkState& cs);
  static FlatLookup LookupSingleFlatSpan(
      const std::map<uint32_t, ChunkState::FlatSpan>& fv, uint32_t q_start,
      uint32_t q_end, uint32_t* span_start,
      const ChunkState::FlatSpan** span_out);
  bool TryFastSingleSpanRead(ShardState& ss, ChunkState& chunk, Ino ino,
                             ChunkIdx idx, uint32_t chunk_off,
                             uint32_t valid_len, uint8_t* dst, int attempt,
                             ReadCb* cb, RawReadCb raw_cb, void* raw_ctx,
                             IoTrace* trace, bool count_read_op);
  void ReadFromLoadedView(ShardState& ss, ChunkState& cs, Ino ino, ChunkIdx idx,
                          uint32_t chunk_off, uint32_t valid_len, uint8_t* dst,
                          int attempt, ReadCb cb, IoTrace* trace = nullptr);
  static void FastReadDone(void* raw, int rc, uint32_t bytes);
  void PostClearDirty(Ino ino, ChunkIdx idx, SeqNo flushed_seq,
                      uint64_t confirmed_len);
  void WakeFlushDrainWaiters(ShardState& ss, InodeState& ist);

  void ExecuteAppendWriteOnShard(unsigned ino_shard, Ino ino,
                                 const void* data, uint32_t len,
                                 WriteFlags flags,
                                 ChunkEngine::AppendWriteCb cb,
                                 IoTrace* trace = nullptr);
  void ExecuteWriteOnShard(unsigned shard_id, Ino ino, ChunkIdx idx,
                           uint32_t chunk_off, const uint8_t* data,
                           uint32_t len, WriteFlags flags, StatusCb cb,
                           RawStatusCb raw_cb = nullptr,
                           void* raw_ctx = nullptr,
                           IoTrace* trace = nullptr);
  void ExecuteReadOnShard(unsigned shard_id, Ino ino, ChunkIdx idx,
                          uint32_t chunk_off, uint32_t read_len, uint8_t* dst,
                          int attempt, ReadCb cb,
                          IoTrace* trace = nullptr);
  void ExecuteReadOnShardRaw(unsigned shard_id, Ino ino, ChunkIdx idx,
                             uint32_t chunk_off, uint32_t read_len,
                             uint8_t* dst, RawReadCb raw_cb, void* raw_ctx,
                             IoTrace* trace = nullptr);
  void ExecuteFsyncOnShard(unsigned ino_shard, Ino ino, uint64_t* seen_err_seq,
                           StatusCb cb);
  void ExecuteTruncateOnShard(unsigned ino_shard, Ino ino, uint64_t new_len,
                              StatusCb cb);
  void ExecuteFallocateOnShard(unsigned ino_shard, Ino ino, FallocateMode mode,
                               uint64_t off, uint64_t len, StatusCb cb);
  void ExecuteCollapseOnShard(unsigned ino_shard, Ino ino, uint64_t off,
                              uint64_t len, StatusCb cb);

  Config cfg;
  SnRuntime* runtime;
  IAsyncMeta* meta;
  InodePubTable pubs;
  std::vector<std::unique_ptr<ShardState>> shards;
  std::unique_ptr<RawIoWork[]> raw_work_slots;
  std::atomic<uint64_t> raw_work_free_head{0};
  std::atomic<bool> stopping{false};
  std::atomic<bool> self_fenced{false};
  std::atomic<uint64_t> sim_clock_offset_ms{0};
};

void ChunkEngine::Impl::WakeFlushDrainWaiters(ShardState& ss, InodeState& ist) {
  (void)ss;
  if (ist.flush_file_inflight || ist.rollback_inflight) {
    return;
  }
  auto waiters = std::move(ist.flush_drain_waiters);
  ist.flush_drain_waiters.clear();
  for (auto& w : waiters) {
    w();
  }
}

template <typename Fn>
void ChunkEngine::Impl::PostMarkDirty(Ino ino, ChunkIdx idx, SeqNo seq,
                                      uint64_t write_end, Fn&& on_enqueued) {
  const unsigned ino_shard = InoCore(ino);
  if (blockcache::IsOnShard(ino_shard)) {
    ShardState& ss = *shards[ino_shard];
    InodeState& ist = GetOrCreateInodeState(ss, ino);
    SeqNo& cur = ist.dirty_chunks[idx];
    if (seq > cur) cur = seq;
    if (write_end > ist.last_write_length) ist.last_write_length = write_end;
    on_enqueued();
    return;
  }
  auto* task = new InboxTask([this, ino_shard, ino, idx, seq, write_end]() {
    ShardState& ss = *shards[ino_shard];
    InodeState& ist = GetOrCreateInodeState(ss, ino);
    SeqNo& cur = ist.dirty_chunks[idx];
    if (seq > cur) cur = seq;
    if (write_end > ist.last_write_length) ist.last_write_length = write_end;
  });
  if (!runtime->PostWork(ino_shard, task)) {
    delete task;
  }
  on_enqueued();
}

void ChunkEngine::Impl::PostClearDirty(Ino ino, ChunkIdx idx, SeqNo flushed_seq,
                                       uint64_t confirmed_len) {
  const unsigned ino_shard = InoCore(ino);
  PostToShard(ino_shard, [this, ino_shard, ino, idx, flushed_seq,
                          confirmed_len]() {
    ShardState& ss = *shards[ino_shard];
    auto it = ss.inodes.find(ino);
    if (it == ss.inodes.end()) {
      return;
    }
    InodeState& ist = it->second;
    auto dit = ist.dirty_chunks.find(idx);
    if (dit != ist.dirty_chunks.end() && dit->second <= flushed_seq) {
      ist.dirty_chunks.erase(dit);
    }
    if (confirmed_len > ist.mds_confirmed_length) {
      ist.mds_confirmed_length = confirmed_len;
    }
  });
}

void ChunkEngine::Impl::EnsureSliceIdAndUpload(ShardState& ss, ChunkState& cs,
                                              SeqNo target_seq) {
  for (auto& ps : cs.commit_q) {
    if (ps.write_seq != target_seq) {
      continue;
    }
    if (ps.state != PendingSlice::State::kBuffering) {
      return;
    }
    if (ss.next_slice_id < ss.slice_id_end) {
      StartUploadSlice(ss, cs, ps);
      return;
    }
    const unsigned sid = ss.shard_id;
    const Ino ino = cs.ino;
    const ChunkIdx cidx = cs.idx;
    ss.slice_id_waiters.push_back([this, sid, ino, cidx, target_seq]() {
      ShardState& shard = *shards[sid];
      auto it = shard.chunks.find(ChunkKey{ino, cidx});
      if (it == shard.chunks.end()) return;
      EnsureSliceIdAndUpload(shard, it->second, target_seq);
    });
    if (!ss.alloc_inflight) {
      ss.alloc_inflight = true;
      meta->AllocSliceId(4096, [this, sid](int rc, SliceId base, uint32_t cnt) {
        BounceToShard(sid, [this, sid, rc, base, cnt]() {
          ShardState& shard = *shards[sid];
          shard.alloc_inflight = false;
          if (rc == 0 && cnt > 0) {
            shard.next_slice_id = base;
            shard.slice_id_end = base + cnt;
          }
          auto waiters = std::move(shard.slice_id_waiters);
          shard.slice_id_waiters.clear();
          for (auto& w : waiters) {
            w();
          }
        });
      });
    }
    return;
  }
}

void ChunkEngine::Impl::StartUploadSlice(ShardState& ss, ChunkState& cs,
                                         PendingSlice& ps) {
  ps.sealed = true;
  ps.slice_id = ss.next_slice_id++;
  ps.state = PendingSlice::State::kUploading;
  ps.upload_rc = 0;

  if (ps.len == 0) {
    ps.state = PendingSlice::State::kUploaded;
    ps.uploaded_at_ns = SteadyNs();
    PumpCommitQueue(ss, cs);
    return;
  }

  const uint32_t nblocks =
      (ps.len + cfg.block_size - 1U) / cfg.block_size;
  ps.pending_blocks = nblocks;
  ps.single_block_uploaded = false;
  if (nblocks > 1) {
    ps.uploaded_block_idxs.reserve(nblocks);
  }
  const uint8_t* src_base =
      ps.external_data != nullptr ? ps.external_data : ps.data.data();

  for (uint32_t b = 0; b < nblocks; ++b) {
    const uint32_t off = b * cfg.block_size;
    const uint32_t blen = std::min(cfg.block_size, ps.len - off);
    const auto route =
        blockaccess::RouteDaosBlock(ps.slice_id, b, blen, cfg.daos_opts);
    UploadCtx* uctx = ss.AcquireUploadCtx();
    uctx->impl = this;
    uctx->shard_id = ss.shard_id;
    uctx->ino = cs.ino;
    uctx->idx = cs.idx;
    uctx->seq = ps.write_seq;
    uctx->block_idx = b;
    if (ps.trace != nullptr && ps.trace->t_daos_submit_ns == 0) {
      ps.trace->t_daos_submit_ns = SteadyNs();
    }
    int s_rc = runtime->Transport()->SubmitPut(
        ss.shard_id, route, src_base + off, blen,
        [](void* raw, int rc, uint32_t) {
          auto* uc = static_cast<UploadCtx*>(raw);
          Impl* self = uc->impl;
          const unsigned sid = uc->shard_id;
          const Ino ino = uc->ino;
          const ChunkIdx idx = uc->idx;
          const SeqNo seq = uc->seq;
          const uint32_t block_idx = uc->block_idx;
          ShardState& shard = *self->shards[sid];
          shard.ReleaseUploadCtx(uc);

          auto cit = shard.chunks.find(ChunkKey{ino, idx});
          if (cit == shard.chunks.end()) {
            return;
          }
          ChunkState& chunk = cit->second;
          for (auto it = chunk.commit_q.begin(); it != chunk.commit_q.end();
               ++it) {
            if (it->write_seq != seq) continue;
            if (rc != 0 && it->upload_rc == 0) {
              it->upload_rc = rc;
            } else if (rc == 0) {
              if (it->size <= self->cfg.block_size) {
                it->single_block_uploaded = true;
              } else {
                it->uploaded_block_idxs.push_back(block_idx);
              }
            }
            if (--it->pending_blocks == 0) {
              it->external_data = nullptr;
              if (it->upload_rc != 0) {
                const int err = it->upload_rc;
                it->state = PendingSlice::State::kFailed;
                chunk.pub->RecordWbErr(err);
                if (it->single_block_uploaded) {
                  std::vector<uint32_t> one{0};
                  self->SubmitPunchBlocks(sid, it->slice_id, it->size, &one);
                } else {
                  self->SubmitPunchBlocks(sid, it->slice_id, it->size,
                                          &it->uploaded_block_idxs);
                }
                auto sw = std::move(it->sync_waiters);
                it->sync_waiters.clear();
                for (auto& cb : sw) cb(err);
                if (it->has_direct_cb) {
                  auto dcb = std::move(it->direct_cb);
                  auto rdcb = it->raw_direct_cb;
                  void* rctx = it->raw_direct_ctx;
                  it->has_direct_cb = false;
                  it->raw_direct_cb = nullptr;
                  it->raw_direct_ctx = nullptr;
                  if (rdcb != nullptr) {
                    rdcb(rctx, err);
                  } else if (dcb) {
                    dcb(err);
                  }
                }
                chunk.commit_q.erase(it);
                while (!chunk.backpressure_wait_q.empty() &&
                       chunk.commit_q.size() <
                           self->cfg.max_inflight_writes_per_chunk) {
                  auto bfn = std::move(chunk.backpressure_wait_q.front());
                  chunk.backpressure_wait_q.pop_front();
                  bfn();
                }
                self->CheckFlushWaiters(shard, chunk, err);
                self->CheckFenceWaiters(shard, chunk);
                self->PumpCommitQueue(shard, chunk);
                return;
              }

              if (it->is_zero_copy) {
                std::vector<uint8_t>().swap(it->data);
              }
              it->state = PendingSlice::State::kUploaded;
              it->uploaded_at_ns = SteadyNs();
              auto sw = std::move(it->sync_waiters);
              it->sync_waiters.clear();
              for (auto& cb : sw) cb(0);
              if (it->has_direct_cb) {
                if (it->trace != nullptr) {
                  it->trace->t3_daos_done_ns = SteadyNs();
                }
                auto dcb = std::move(it->direct_cb);
                auto rdcb = it->raw_direct_cb;
                void* rctx = it->raw_direct_ctx;
                const uint64_t g_end = it->direct_g_end;
                it->has_direct_cb = false;
                it->raw_direct_cb = nullptr;
                it->raw_direct_ctx = nullptr;
                it->trace = nullptr;
                if (rdcb != nullptr) {
                  self->PostMarkDirty(ino, idx, seq, g_end,
                                      [rdcb, rctx]() { rdcb(rctx, 0); });
                } else if (dcb) {
                  self->PostMarkDirty(ino, idx, seq, g_end,
                                      [dcb = std::move(dcb)]() mutable {
                                        dcb(0);
                                      });
                }
              }
              self->PumpCommitQueue(shard, chunk);
              self->CheckFenceWaiters(shard, chunk);
              self->CheckFlushWaiters(shard, chunk);
            }
            return;
          }
        },
        uctx);
    if (s_rc != 0) {
      ss.ReleaseUploadCtx(uctx);
      if (ps.upload_rc == 0) {
        ps.upload_rc = s_rc;
      }
      ps.pending_blocks -= (nblocks - b);
      if (ps.pending_blocks == 0) {
        ps.external_data = nullptr;
        ps.state = PendingSlice::State::kFailed;
        cs.pub->RecordWbErr(ps.upload_rc);
        if (ps.single_block_uploaded) {
          std::vector<uint32_t> one{0};
          SubmitPunchBlocks(ss.shard_id, ps.slice_id, ps.size, &one);
        } else {
          SubmitPunchBlocks(ss.shard_id, ps.slice_id, ps.size,
                            &ps.uploaded_block_idxs);
        }
        auto sw = std::move(ps.sync_waiters);
        ps.sync_waiters.clear();
        for (auto& cb : sw) cb(ps.upload_rc);
        if (ps.has_direct_cb) {
          auto dcb = std::move(ps.direct_cb);
          auto rdcb = ps.raw_direct_cb;
          void* rctx = ps.raw_direct_ctx;
          ps.has_direct_cb = false;
          ps.raw_direct_cb = nullptr;
          ps.raw_direct_ctx = nullptr;
          if (rdcb != nullptr) {
            rdcb(rctx, ps.upload_rc);
          } else if (dcb) {
            dcb(ps.upload_rc);
          }
        }
        const SeqNo failed_seq = ps.write_seq;
        for (auto it = cs.commit_q.begin(); it != cs.commit_q.end(); ++it) {
          if (it->write_seq == failed_seq) {
            cs.commit_q.erase(it);
            break;
          }
        }
        CheckFlushWaiters(ss, cs, ps.upload_rc);
        CheckFenceWaiters(ss, cs);
      }
      return;
    }
  }
}

void ChunkEngine::Impl::OnBatchFlushTimer(unsigned sid) {
  if (stopping.load(std::memory_order_acquire) || sid >= shards.size() ||
      !shards[sid]) {
    return;
  }
  ShardState& ss = *shards[sid];
  ss.batch_timer_armed = false;
  ss.batch_timer_deadline_ns = 0;
  const uint64_t now_ns = SteadyNs();
  std::vector<ChunkKey> keys;
  keys.swap(ss.pending_batch_chunks);
  uint64_t next_earliest_ns = UINT64_MAX;
  for (const ChunkKey& ck : keys) {
    auto cit = ss.chunks.find(ck);
    if (cit == ss.chunks.end()) {
      continue;
    }
    ChunkState& cs = cit->second;
    if (!cs.batch_pending) {
      continue;
    }
    if (cs.writeslice_inflight) {
      cs.batch_pending = false;
      cs.batch_deadline_ns = 0;
      continue;
    }
    if (cs.batch_deadline_ns <= now_ns) {
      cs.batch_pending = false;
      cs.batch_deadline_ns = 0;
      PumpCommitQueue(ss, cs, /*force_flush=*/true);
    } else {
      ss.pending_batch_chunks.push_back(ck);
      if (cs.batch_deadline_ns < next_earliest_ns) {
        next_earliest_ns = cs.batch_deadline_ns;
      }
    }
  }
  if (next_earliest_ns != UINT64_MAX && !ss.batch_timer_armed) {
    ss.batch_timer_armed = true;
    ss.batch_timer_deadline_ns = next_earliest_ns;
    const uint64_t wait_ns =
        (next_earliest_ns > now_ns) ? (next_earliest_ns - now_ns) : 1000ULL;
    ss.batch_flush_timer.ArmAfterNs(std::max<uint64_t>(1000ULL, wait_ns));
  }
}

void ChunkEngine::Impl::PumpCommitQueue(ShardState& ss, ChunkState& cs,
                                          bool force_flush) {
  if (cs.writeslice_inflight) {
    return;
  }

  const bool have_flush_or_fence =
      !cs.flush_waiters.empty() || !cs.fence_waiters.empty();
  bool have_later_active = false;
  for (const auto& ps : cs.commit_q) {
    if (!ps.frozen && !ps.deferred &&
        (ps.state == PendingSlice::State::kUploading ||
         ps.state == PendingSlice::State::kUploaded)) {
      have_later_active = true;
    }
  }

  for (auto& ps : cs.commit_q) {
    if (ps.state != PendingSlice::State::kBuffering) continue;
    if (ps.deferred) continue;
    if (ps.frozen) {
      bool overlapped_later = false;
      for (const auto& later : cs.commit_q) {
        if (later.write_seq > ps.write_seq && !later.frozen &&
            !later.deferred && later.pos < ps.pos + ps.len &&
            ps.pos < later.pos + later.len) {
          overlapped_later = true;
          break;
        }
      }
      if (!overlapped_later) continue;
    }
    if (have_flush_or_fence || have_later_active) {
      EnsureSliceIdAndUpload(ss, cs, ps.write_seq);
    }
  }

  if (cs.commit_q.empty()) {
    cs.batch_pending = false;
    cs.batch_deadline_ns = 0;
    CheckFenceWaiters(ss, cs);
    CheckFlushWaiters(ss, cs);
    return;
  }

  const uint32_t max_batch =
      std::max<uint32_t>(1U, cfg.writeslice_batch_max_slices);
  uint32_t ready_count = 0;
  uint64_t oldest_ready_ns = UINT64_MAX;
  for (const auto& ps : cs.commit_q) {
    if (ps.deferred) {
      break;
    }
    if (ps.frozen) {
      if (ready_count == 0) {
        continue;
      }
      break;
    }
    if (ps.state != PendingSlice::State::kUploaded) {
      break;
    }
    ++ready_count;
    if (ps.uploaded_at_ns != 0 && ps.uploaded_at_ns < oldest_ready_ns) {
      oldest_ready_ns = ps.uploaded_at_ns;
    }
    if (ready_count >= max_batch) {
      break;
    }
  }

  if (ready_count == 0) {
    cs.batch_pending = false;
    cs.batch_deadline_ns = 0;
    CheckFenceWaiters(ss, cs);
    CheckFlushWaiters(ss, cs);
    return;
  }

  bool should_flush_now =
      force_flush || cfg.writeslice_batch_delay_us == 0 ||
      have_flush_or_fence || cs.fenced || ready_count >= max_batch ||
      !cs.backpressure_wait_q.empty() ||
      cs.commit_q.size() >=
          std::max<size_t>(1, cfg.max_inflight_writes_per_chunk / 2);

  if (!should_flush_now) {
    const uint64_t now_ns = SteadyNs();
    const uint64_t delay_ns =
        uint64_t{cfg.writeslice_batch_delay_us} * 1000ULL;
    const uint64_t base_ns =
        (oldest_ready_ns != 0 && oldest_ready_ns != UINT64_MAX)
            ? oldest_ready_ns
            : now_ns;
    const uint64_t deadline_ns = base_ns + delay_ns;
    if (now_ns >= deadline_ns) {
      should_flush_now = true;
    } else {
      cs.batch_deadline_ns = deadline_ns;
      if (!cs.batch_pending) {
        cs.batch_pending = true;
        ss.pending_batch_chunks.push_back(ChunkKey{cs.ino, cs.idx});
      }
      if (!ss.batch_timer_armed || deadline_ns < ss.batch_timer_deadline_ns) {
        ss.batch_flush_timer.Cancel();
        ss.batch_timer_armed = true;
        ss.batch_timer_deadline_ns = deadline_ns;
        ss.batch_flush_timer.ArmAfterNs(
            std::max<uint64_t>(1000ULL, deadline_ns - now_ns));
      }
      return;
    }
  }

  cs.batch_pending = false;
  cs.batch_deadline_ns = 0;

  std::vector<Slice> batch_slices;
  std::vector<SliceId> batch_ids;
  batch_slices.reserve(ready_count);
  batch_ids.reserve(ready_count);
  for (auto& ps : cs.commit_q) {
    if (ps.deferred) {
      break;
    }
    if (ps.frozen) {
      if (batch_slices.empty()) {
        continue;
      }
      break;
    }
    if (ps.state != PendingSlice::State::kUploaded) {
      break;
    }
    ps.state = PendingSlice::State::kSubmitting;
    batch_ids.push_back(ps.slice_id);
    batch_slices.push_back(Slice{
        .id = ps.slice_id,
        .pos = ps.pos,
        .size = ps.size,
        .off = 0,
        .len = ps.len,
        .is_zero = false,
    });
    if (batch_slices.size() >= max_batch) {
      break;
    }
  }

  if (batch_slices.empty()) {
    CheckFenceWaiters(ss, cs);
    CheckFlushWaiters(ss, cs);
    return;
  }

  ++ss.writeslice_rpcs;
  ss.writeslice_slices += batch_slices.size();

  cs.writeslice_inflight = true;
  cs.inflight_batch = InflightWriteBatch{
      .first_send_ms = NowMs(),
      .slice_ids = std::move(batch_ids),
      .slices = std::move(batch_slices),
      .blind_retries = 0,
      .resent_after_arb = false,
  };

  const unsigned sid = ss.shard_id;
  const Ino ino = cs.ino;
  const ChunkIdx idx = cs.idx;
  meta->WriteSlice(
      ino, idx, cs.inflight_batch.slices,
      [this, sid, ino, idx](int rc, uint64_t new_ver, uint64_t new_len) {
        BounceToShard(sid, [this, sid, ino, idx, rc, new_ver, new_len]() {
          ShardState& s2 = *shards[sid];
          auto cit = s2.chunks.find(ChunkKey{ino, idx});
          if (cit == s2.chunks.end()) return;
          CompletePendingSliceBatch(s2, cit->second, rc, new_ver, new_len);
        });
      });
}

void ChunkEngine::Impl::CompletePendingSliceBatch(ShardState& ss, ChunkState& cs,
                                                  int rc, uint64_t new_ver,
                                                  uint64_t new_len) {
  auto finish_commit = [&](uint64_t ver, uint64_t mds_len) {
    std::unordered_set<SliceId> committed_set(
        cs.inflight_batch.slice_ids.begin(), cs.inflight_batch.slice_ids.end());
    SeqNo max_seq = 0;
    for (const Slice& s : cs.inflight_batch.slices) {
      cs.committed_slices.push_back(s);
      ApplyCommittedSliceToFlatView(cs.flat_view, s);
    }
    if (ver > cs.mds_version) {
      cs.mds_version = ver;
    }
    for (auto it = cs.commit_q.begin(); it != cs.commit_q.end();) {
      if (it->state == PendingSlice::State::kSubmitting &&
          committed_set.count(it->slice_id) != 0) {
        max_seq = std::max(max_seq, it->write_seq);
        it = cs.commit_q.erase(it);
      } else {
        ++it;
      }
    }
    cs.writeslice_inflight = false;
    if (max_seq > 0) {
      PostClearDirty(cs.ino, cs.idx, max_seq, mds_len);
    }
    while (!cs.backpressure_wait_q.empty() &&
           cs.commit_q.size() < cfg.max_inflight_writes_per_chunk) {
      auto bfn = std::move(cs.backpressure_wait_q.front());
      cs.backpressure_wait_q.pop_front();
      bfn();
    }
    CheckFlushWaiters(ss, cs, 0);
    CheckFenceWaiters(ss, cs);
    PumpCommitQueue(ss, cs);
  };

  auto fail_batch = [&](int err_rc, bool punch_orphan) {
    std::unordered_set<SliceId> failed_set(
        cs.inflight_batch.slice_ids.begin(), cs.inflight_batch.slice_ids.end());
    std::vector<std::pair<SliceId, uint32_t>> to_punch;
    for (auto it = cs.commit_q.begin(); it != cs.commit_q.end();) {
      if (it->state == PendingSlice::State::kSubmitting &&
          failed_set.count(it->slice_id) != 0) {
        if (punch_orphan) {
          to_punch.emplace_back(it->slice_id, it->size);
        }
        it = cs.commit_q.erase(it);
      } else {
        ++it;
      }
    }
    cs.writeslice_inflight = false;
    cs.pub->RecordWbErr(err_rc);
    if (punch_orphan) {
      for (const auto& [sid, sz] : to_punch) {
        SubmitPunchBlocks(ss.shard_id, sid, sz, nullptr);
      }
    }
    while (!cs.backpressure_wait_q.empty() &&
           cs.commit_q.size() < cfg.max_inflight_writes_per_chunk) {
      auto bfn = std::move(cs.backpressure_wait_q.front());
      cs.backpressure_wait_q.pop_front();
      bfn();
    }
    CheckFlushWaiters(ss, cs, err_rc);
    CheckFenceWaiters(ss, cs);
    PumpCommitQueue(ss, cs);
  };

  if (rc == 0) {
    finish_commit(new_ver, new_len);
    return;
  }

  if (rc == -ETIMEDOUT) {
    const uint64_t elapsed = NowMs() - cs.inflight_batch.first_send_ms;
    if (elapsed >= cfg.writeslice_arbitration_deadline_ms) {
      LOG(ERROR) << "WriteSlice exceeded 120s arbitration deadline ino=" << cs.ino
                 << " chunk=" << cs.idx << "; recording sticky EIO";
      fail_batch(-EIO, /*punch_orphan=*/false);
      return;
    }

    if (elapsed < cfg.writeslice_retry_deadline_ms &&
        cs.inflight_batch.blind_retries < 4) {
      ++cs.inflight_batch.blind_retries;
      const unsigned sid = ss.shard_id;
      const Ino ino = cs.ino;
      const ChunkIdx idx = cs.idx;
      meta->WriteSlice(
          ino, idx, cs.inflight_batch.slices,
          [this, sid, ino, idx](int r2, uint64_t v2, uint64_t l2) {
            BounceToShard(sid, [this, sid, ino, idx, r2, v2, l2]() {
              ShardState& s2 = *shards[sid];
              auto cit = s2.chunks.find(ChunkKey{ino, idx});
              if (cit == s2.chunks.end()) return;
              CompletePendingSliceBatch(s2, cit->second, r2, v2, l2);
            });
          });
      return;
    }

    const unsigned sid = ss.shard_id;
    const Ino ino = cs.ino;
    const ChunkIdx idx = cs.idx;
    meta->ReadSlice(
        ino, idx, 0, /*bypass_version_cache=*/true,
        [this, sid, ino, idx](int rrc, uint64_t rver,
                              const std::vector<Slice>& slices,
                              const std::vector<SliceId>& compacted) {
          BounceToShard(sid, [this, sid, ino, idx, rrc, rver, slices,
                              compacted]() {
            ShardState& s2 = *shards[sid];
            auto cit = s2.chunks.find(ChunkKey{ino, idx});
            if (cit == s2.chunks.end()) return;
            ChunkState& chunk = cit->second;
            auto fail_no_punch = [&](int err) {
              std::unordered_set<SliceId> ids(
                  chunk.inflight_batch.slice_ids.begin(),
                  chunk.inflight_batch.slice_ids.end());
              for (auto it = chunk.commit_q.begin();
                   it != chunk.commit_q.end();) {
                if (it->state == PendingSlice::State::kSubmitting &&
                    ids.count(it->slice_id) != 0) {
                  it = chunk.commit_q.erase(it);
                } else {
                  ++it;
                }
              }
              chunk.writeslice_inflight = false;
              chunk.pub->RecordWbErr(err);
              while (!chunk.backpressure_wait_q.empty() &&
                     chunk.commit_q.size() <
                         cfg.max_inflight_writes_per_chunk) {
                auto bfn = std::move(chunk.backpressure_wait_q.front());
                chunk.backpressure_wait_q.pop_front();
                bfn();
              }
              CheckFlushWaiters(s2, chunk, err);
              CheckFenceWaiters(s2, chunk);
              PumpCommitQueue(s2, chunk);
            };

            if (rrc != 0 ||
                NowMs() - chunk.inflight_batch.first_send_ms >=
                    cfg.writeslice_arbitration_deadline_ms) {
              fail_no_punch(-EIO);
              return;
            }

            std::unordered_set<SliceId> present;
            for (const auto& s : slices) {
              if (s.id != 0) present.insert(s.id);
            }
            for (SliceId cid : compacted) {
              if (cid != 0) present.insert(cid);
            }

            size_t found = 0;
            for (SliceId id : chunk.inflight_batch.slice_ids) {
              if (present.count(id) != 0) ++found;
            }
            if (found == chunk.inflight_batch.slice_ids.size()) {
              chunk.committed_slices = slices;
              RebuildFlatView(chunk);
              chunk.view_loaded = true;
              chunk.mds_version = rver;
              std::unordered_set<SliceId> ids(
                  chunk.inflight_batch.slice_ids.begin(),
                  chunk.inflight_batch.slice_ids.end());
              SeqNo max_seq = 0;
              for (auto it = chunk.commit_q.begin();
                   it != chunk.commit_q.end();) {
                if (it->state == PendingSlice::State::kSubmitting &&
                    ids.count(it->slice_id) != 0) {
                  max_seq = std::max(max_seq, it->write_seq);
                  it = chunk.commit_q.erase(it);
                } else {
                  ++it;
                }
              }
              chunk.writeslice_inflight = false;
              if (max_seq > 0) {
                PostClearDirty(chunk.ino, chunk.idx, max_seq,
                               chunk.pub->LengthRelaxed());
              }
              while (!chunk.backpressure_wait_q.empty() &&
                     chunk.commit_q.size() <
                         cfg.max_inflight_writes_per_chunk) {
                auto bfn = std::move(chunk.backpressure_wait_q.front());
                chunk.backpressure_wait_q.pop_front();
                bfn();
              }
              CheckFlushWaiters(s2, chunk, 0);
              CheckFenceWaiters(s2, chunk);
              PumpCommitQueue(s2, chunk);
              return;
            }

            if (found == 0 && !chunk.inflight_batch.resent_after_arb) {
              chunk.inflight_batch.resent_after_arb = true;
              meta->WriteSlice(
                  ino, idx, chunk.inflight_batch.slices,
                  [this, sid, ino, idx](int r3, uint64_t v3, uint64_t l3) {
                    BounceToShard(sid, [this, sid, ino, idx, r3, v3, l3]() {
                      ShardState& s3 = *shards[sid];
                      auto c3 = s3.chunks.find(ChunkKey{ino, idx});
                      if (c3 == s3.chunks.end()) return;
                      CompletePendingSliceBatch(s3, c3->second, r3, v3, l3);
                    });
                  });
              return;
            }
            fail_no_punch(-EIO);
          });
        });
    return;
  }

  fail_batch(rc, /*punch_orphan=*/true);
}

void ChunkEngine::Impl::CheckFlushWaiters(ShardState& ss, ChunkState& cs,
                                          int err_rc) {
  (void)ss;
  if (cs.flush_waiters.empty()) {
    return;
  }
  SeqNo min_pending_active = std::numeric_limits<SeqNo>::max();
  for (const auto& ps : cs.commit_q) {
    if (!ps.deferred && !ps.frozen && ps.write_seq < min_pending_active) {
      min_pending_active = ps.write_seq;
    }
  }

  std::vector<std::pair<SeqNo, std::function<void(int)>>> keep;
  std::vector<std::function<void(int)>> ready;
  for (auto& w : cs.flush_waiters) {
    if (err_rc != 0 || w.first < min_pending_active) {
      ready.push_back(std::move(w.second));
    } else {
      keep.push_back(std::move(w));
    }
  }
  cs.flush_waiters = std::move(keep);
  for (auto& cb : ready) {
    cb(err_rc);
  }
}

void ChunkEngine::Impl::CheckFenceWaiters(ShardState& ss, ChunkState& cs) {
  (void)ss;
  if (cs.fence_waiters.empty()) {
    return;
  }
  if (cs.writeslice_inflight) {
    return;
  }
  for (const auto& ps : cs.commit_q) {
    if (ps.write_epoch < cs.fence_epoch) {
      if (ps.state == PendingSlice::State::kUploading) {
        return;
      }
      if (!ps.frozen) {
        return;
      }
    }
  }
  auto waiters = std::move(cs.fence_waiters);
  cs.fence_waiters.clear();
  for (auto& w : waiters) {
    w(0);
  }
}

void ChunkEngine::Impl::EnsureViewLoaded(ShardState& ss, ChunkState& cs,
                                         std::function<void(int)> cb) {
  if (cs.view_loaded) {
    cb(0);
    return;
  }
  cs.view_waiters.push_back(std::move(cb));
  if (cs.loading_view) {
    return;
  }
  cs.loading_view = true;
  const unsigned sid = ss.shard_id;
  const Ino ino = cs.ino;
  const ChunkIdx idx = cs.idx;
  meta->ReadSlice(
      ino, idx, 0, /*bypass_version_cache=*/true,
      [this, sid, ino, idx](int rc, uint64_t ver,
                            const std::vector<Slice>& slices,
                            const std::vector<SliceId>&) {
        BounceToShard(sid, [this, sid, ino, idx, rc, ver, slices]() {
          ShardState& s2 = *shards[sid];
          auto cit = s2.chunks.find(ChunkKey{ino, idx});
          if (cit == s2.chunks.end()) return;
          ChunkState& chunk = cit->second;
          chunk.loading_view = false;
          if (rc == 0) {
            chunk.committed_slices = slices;
            RebuildFlatView(chunk);
            chunk.mds_version = ver;
            chunk.view_loaded = true;
          }
          auto waiters = std::move(chunk.view_waiters);
          chunk.view_waiters.clear();
          for (auto& w : waiters) {
            w(rc);
          }
        });
      });
}

void ChunkEngine::Impl::ExecuteAppendWriteOnShard(
    unsigned ino_shard, Ino ino, const void* data, uint32_t len,
    WriteFlags flags, ChunkEngine::AppendWriteCb cb, IoTrace* trace) {
  ShardState& ss = *shards[ino_shard];
  auto& slot = ss.appends[ino];
  if (slot.active) {
    slot.queue.push_back(
        [this, ino_shard, ino, data, len, flags, trace,
         cb = std::move(cb)]() mutable {
          ExecuteAppendWriteOnShard(ino_shard, ino, data, len, flags,
                                    std::move(cb), trace);
        });
    return;
  }
  slot.active = true;

  struct AppendRun {
    Impl* impl;
    unsigned ino_shard;
    Ino ino;
    const void* data;
    uint32_t len;
    WriteFlags flags;
    ChunkEngine::AppendWriteCb cb;
    IoTrace* trace;

    void Finish(int rc, uint64_t write_off) {
      auto pump = [this, rc, write_off]() {
        ShardState& iss = *impl->shards[ino_shard];
        auto ait = iss.appends.find(ino);
        std::function<void()> next_fn;
        if (ait != iss.appends.end()) {
          ait->second.active = false;
          if (!ait->second.queue.empty()) {
            next_fn = std::move(ait->second.queue.front());
            ait->second.queue.pop_front();
          } else {
            iss.appends.erase(ait);
          }
        }
        auto done_cb = std::move(cb);
        delete this;
        done_cb(rc, write_off);
        if (next_fn) {
          next_fn();
        }
      };
      if (blockcache::IsOnShard(ino_shard)) {
        pump();
      } else {
        impl->BounceToShard(ino_shard, std::move(pump));
      }
    }

    void IssueAt(uint64_t write_off) {
      if (len == 0) {
        Finish(0, write_off);
        return;
      }
      const uint64_t csz = impl->cfg.chunk_size;
      const ChunkIdx first_c = write_off / csz;
      const ChunkIdx last_c = (write_off + len - 1) / csz;
      if (first_c == last_c) {
        const uint32_t c_off =
            static_cast<uint32_t>(write_off - first_c * csz);
        const unsigned cshard = impl->ChunkCore(ino, first_c);
        impl->PostToShard(cshard, [this, cshard, first_c, c_off, write_off]() {
          impl->ExecuteWriteOnShard(
              cshard, ino, first_c, c_off, static_cast<const uint8_t*>(data),
              len, flags,
              [this, write_off](int rc) { Finish(rc, write_off); },
              nullptr, nullptr, trace);
        });
        return;
      }
      struct SplitCtx {
        AppendRun* run;
        uint64_t write_off;
        std::atomic<size_t> remaining;
        std::atomic<int> err{0};
      };
      const size_t nchunks = static_cast<size_t>(last_c - first_c + 1);
      auto* sctx = new SplitCtx{this, write_off, nchunks, 0};
      const auto* base_ptr = static_cast<const uint8_t*>(data);
      for (ChunkIdx c = first_c; c <= last_c; ++c) {
        const uint64_t c_base = c * csz;
        const uint64_t seg_s = std::max(write_off, c_base);
        const uint64_t seg_e = std::min(write_off + len, c_base + csz);
        const uint32_t c_off = static_cast<uint32_t>(seg_s - c_base);
        const uint32_t c_len = static_cast<uint32_t>(seg_e - seg_s);
        const uint8_t* ptr = base_ptr + (seg_s - write_off);
        const unsigned cshard = impl->ChunkCore(ino, c);
        impl->PostToShard(cshard, [this, cshard, c, c_off, ptr, c_len, sctx]() {
          impl->ExecuteWriteOnShard(
              cshard, ino, c, c_off, ptr, c_len, flags, [sctx](int rc) {
                if (rc != 0) {
                  int z = 0;
                  sctx->err.compare_exchange_strong(z, rc);
                }
                if (sctx->remaining.fetch_sub(1, std::memory_order_acq_rel) ==
                    1) {
                  const int frc = sctx->err.load(std::memory_order_acquire);
                  const uint64_t woff = sctx->write_off;
                  AppendRun* run = sctx->run;
                  delete sctx;
                  run->Finish(frc, woff);
                }
              });
        });
      }
    }
  };

  auto* run = new AppendRun{this, ino_shard, ino, data, len, flags,
                            std::move(cb), trace};
  auto pub = pubs.Find(ino);
  if (pub) {
    run->IssueAt(pub->ReadSnapshot().length);
    return;
  }
  meta->GetAttr(ino, [this, ino_shard, ino, run](int grc,
                                                 const Attr& attr) {
    BounceToShard(ino_shard, [this, ino_shard, ino, grc, attr, run]() {
      if (grc != 0) {
        run->Finish(grc, 0);
        return;
      }
      auto& iss = *shards[ino_shard];
      auto& ist = GetOrCreateInodeState(iss, ino, attr.length, attr.mtime_ns);
      run->IssueAt(ist.pub->ReadSnapshot().length);
    });
  });
}

void ChunkEngine::Impl::ExecuteWriteOnShard(unsigned shard_id, Ino ino,
                                            ChunkIdx idx, uint32_t chunk_off,
                                            const uint8_t* data, uint32_t len,
                                            WriteFlags flags, StatusCb cb,
                                            RawStatusCb raw_cb, void* raw_ctx,
                                            IoTrace* trace) {
  if (trace != nullptr && trace->t2_shard_ns == 0) {
    trace->t2_shard_ns = SteadyNs();
  }
  auto materialize_cb = [&]() -> StatusCb {
    if (cb) return std::move(cb);
    return [raw_cb, raw_ctx](int rc) {
      if (raw_cb != nullptr) raw_cb(raw_ctx, rc);
    };
  };

  ShardState& ss = *shards[shard_id];
  if (ss.exclusive_inos.count(ino) != 0) {
    ss.exclusive_waits[ino].push_back(
        [this, shard_id, ino, idx, chunk_off, data, len, flags, trace,
         cb = materialize_cb()]() mutable {
          ExecuteWriteOnShard(shard_id, ino, idx, chunk_off, data, len, flags,
                              std::move(cb), nullptr, nullptr, trace);
        });
    return;
  }

  ChunkState& cs = GetOrCreateChunkState(ss, ino, idx);

  const auto snap = cs.pub->ReadSnapshot();
  if (snap.exclusive_barrier) {
    cs.exclusive_wait_q.push_back([this, shard_id, ino, idx, chunk_off, data,
                                   len, flags, trace,
                                   cb = materialize_cb()]() mutable {
      ExecuteWriteOnShard(shard_id, ino, idx, chunk_off, data, len, flags,
                          std::move(cb), nullptr, nullptr, trace);
    });
    return;
  }

  if (cs.commit_q.size() >= cfg.max_inflight_writes_per_chunk) {
    cs.backpressure_wait_q.push_back(
        [this, shard_id, ino, idx, chunk_off, data, len, flags, trace,
         cb = materialize_cb()]() mutable {
          ExecuteWriteOnShard(shard_id, ino, idx, chunk_off, data, len, flags,
                              std::move(cb), nullptr, nullptr, trace);
        });
    return;
  }

  ++ss.write_ops;
  const uint64_t g_start = idx * cfg.chunk_size + chunk_off;
  const uint64_t g_end = g_start + len;
  auto is_deferred = [&](const InodePub::Snapshot& s) -> bool {
    return s.IsFenced() && g_end > s.fence_from && g_start < s.fence_to;
  };

  const uint64_t write_mtime_ns = WallNowNs();
  InodePub::Snapshot cur_snap = snap;
  if (g_end > cur_snap.length) {
    while (!cs.pub->TryExtendLength(cur_snap.epoch, g_end, write_mtime_ns)) {
      cur_snap = cs.pub->ReadSnapshot();
      if (cur_snap.exclusive_barrier) {
        cs.exclusive_wait_q.push_back(
            [this, shard_id, ino, idx, chunk_off, data, len, flags, trace,
             cb = materialize_cb()]() mutable {
              ExecuteWriteOnShard(shard_id, ino, idx, chunk_off, data, len,
                                  flags, std::move(cb), nullptr, nullptr, trace);
            });
        return;
      }
      if (g_end <= cur_snap.length) {
        cs.pub->UpdateMtimeMax(write_mtime_ns);
        break;
      }
    }
  } else {
    cs.pub->UpdateMtimeMax(write_mtime_ns);
  }

  const bool deferred = is_deferred(cur_snap);
  const bool is_fast = flags.o_direct || flags.o_sync || flags.is_zero_copy ||
                       len >= cfg.direct_write_threshold;
  const SeqNo seq = cs.next_write_seq++;

  bool merged = false;
  if (!is_fast && !cs.commit_q.empty()) {
    PendingSlice& tail = cs.commit_q.back();
    if (!tail.is_direct && !tail.sealed && !tail.frozen &&
        tail.state == PendingSlice::State::kBuffering &&
        tail.write_epoch == cur_snap.epoch && tail.deferred == deferred) {
      if (chunk_off == tail.pos + tail.len &&
          tail.len + len <= cfg.max_buffered_slice_bytes) {
        tail.data.insert(tail.data.end(), data, data + len);
        tail.len += len;
        tail.size = tail.len;
        tail.write_seq = seq;
        merged = true;
      } else if (chunk_off >= tail.pos &&
                 chunk_off + len <= tail.pos + tail.len) {
        std::memcpy(tail.data.data() + (chunk_off - tail.pos), data, len);
        tail.write_seq = seq;
        merged = true;
      }
    }
  }

  if (!merged) {
    PendingSlice ps;
    ps.write_seq = seq;
    ps.write_epoch = cur_snap.epoch;
    ps.pos = chunk_off;
    ps.size = len;
    ps.len = len;
    ps.is_direct = is_fast;
    ps.is_zero_copy = flags.is_zero_copy;
    ps.deferred = deferred;
    ps.state = PendingSlice::State::kBuffering;
    if (len > 0 && data != nullptr) {
      if (is_fast) {
        ps.external_data = data;
      } else {
        ps.data.assign(data, data + len);
      }
    }
    cs.commit_q.push_back(std::move(ps));
  }

  if (!is_fast) {
    const uint32_t tail_len = cs.commit_q.back().len;
    const SeqNo tail_seq = cs.commit_q.back().write_seq;
    if (tail_len >= cfg.max_buffered_slice_bytes) {
      EnsureSliceIdAndUpload(ss, cs, tail_seq);
    }
    if (trace != nullptr) {
      trace->t3_daos_done_ns = SteadyNs();
    }
    if (raw_cb != nullptr) {
      PostMarkDirty(ino, idx, seq, g_end,
                    [raw_cb, raw_ctx]() { raw_cb(raw_ctx, 0); });
    } else {
      PostMarkDirty(ino, idx, seq, g_end, [cb = std::move(cb)]() { cb(0); });
    }
    return;
  }

  if (flags.o_sync) {
    cs.flush_waiters.emplace_back(
        seq, [this, ino, g_end, trace, cb = materialize_cb()](int rc) mutable {
          if (trace != nullptr) trace->t3_daos_done_ns = SteadyNs();
          if (rc != 0) {
            cb(rc);
            return;
          }
          const unsigned ino_shard = InoCore(ino);
          PostToShard(ino_shard, [this, ino_shard, ino, g_end,
                                  cb = std::move(cb)]() mutable {
            ShardState& iss = *shards[ino_shard];
            InodeState& ist = GetOrCreateInodeState(iss, ino);
            ist.flush_file_inflight = true;
            meta->FlushFile(
                ino, std::max(ist.pub->LengthRelaxed(), g_end),
                [this, ino_shard, ino, cb = std::move(cb)](int frc,
                                                            const Attr& a) {
                  BounceToShard(ino_shard, [this, ino_shard, ino, frc, a,
                                            cb = std::move(cb)]() mutable {
                    ShardState& iss2 = *shards[ino_shard];
                    auto iit = iss2.inodes.find(ino);
                    if (iit != iss2.inodes.end()) {
                      iit->second.flush_file_inflight = false;
                      if (frc == 0 &&
                          a.length > iit->second.mds_confirmed_length) {
                        iit->second.mds_confirmed_length = a.length;
                      }
                      WakeFlushDrainWaiters(iss2, iit->second);
                    }
                    cb(frc);
                  });
                });
          });
        });
    PostMarkDirty(ino, idx, seq, g_end, []() {});
  } else {
    PendingSlice& back = cs.commit_q.back();
    back.has_direct_cb = true;
    back.direct_g_end = g_end;
    back.raw_direct_cb = raw_cb;
    back.raw_direct_ctx = raw_ctx;
    back.trace = trace;
    if (raw_cb == nullptr) {
      back.direct_cb = std::move(cb);
    }
  }

  EnsureSliceIdAndUpload(ss, cs, seq);
  if (flags.o_sync) {
    PumpCommitQueue(ss, cs);
  }
}

void ChunkEngine::Impl::FastReadDone(void* raw, int rc, uint32_t) {
  auto* fctx = static_cast<FastReadCtx*>(raw);
  Impl* self = fctx->impl;
  const unsigned sid = fctx->shard_id;
  const Ino ino = fctx->ino;
  const ChunkIdx idx = fctx->idx;
  const uint32_t chunk_off = fctx->chunk_off;
  const uint32_t valid_len = fctx->valid_len;
  uint8_t* dst = fctx->dst;
  const int attempt = fctx->attempt;
  ReadCb cb = std::move(fctx->cb);
  ChunkEngine::RawReadCb rcb = fctx->raw_cb;
  void* rctx = fctx->raw_ctx;
  IoTrace* trace = fctx->trace;
  self->shards[sid]->ReleaseFastReadCtx(fctx);

  if (trace != nullptr) {
    trace->t3_daos_done_ns = SteadyNs();
  }
  if (rc == kErrBlockMissing) {
    ShardState& sh = *self->shards[sid];
    auto c2 = sh.chunks.find(ChunkKey{ino, idx});
    if (attempt == 0 && c2 != sh.chunks.end()) {
      c2->second.view_loaded = false;
      if (!cb && rcb != nullptr) {
        cb = [rcb, rctx](int e, uint32_t b) { rcb(rctx, e, b); };
      }
      self->ExecuteReadOnShard(sid, ino, idx, chunk_off, valid_len, dst, 1,
                               std::move(cb), trace);
      return;
    }
    if (rcb != nullptr) {
      rcb(rctx, -EIO, 0);
    } else if (cb) {
      cb(-EIO, 0);
    }
    return;
  }
  if (rc != 0) {
    if (rcb != nullptr) {
      rcb(rctx, rc, 0);
    } else if (cb) {
      cb(rc, 0);
    }
    return;
  }
  if (rcb != nullptr) {
    rcb(rctx, 0, valid_len);
  } else if (cb) {
    cb(0, valid_len);
  }
}

void ChunkEngine::Impl::ApplyCommittedSliceToFlatView(
    std::map<uint32_t, ChunkState::FlatSpan>& fv, const Slice& s) {
  if (s.len == 0) return;
  const uint32_t new_start = s.pos;
  const uint32_t new_end = s.pos + s.len;
  if (fv.empty() || fv.rbegin()->second.end <= new_start) {
    if (!s.is_zero && s.id != 0) {
      fv.emplace_hint(
          fv.end(), new_start,
          ChunkState::FlatSpan{new_end, s.id, s.off, s.size});
    }
    return;
  }

  auto it = fv.upper_bound(new_start);
  if (it != fv.begin()) {
    auto prev = std::prev(it);
    if (prev->second.end > new_start) {
      it = prev;
    }
  }
  while (it != fv.end() && it->first < new_end) {
    const uint32_t cur_start = it->first;
    const ChunkState::FlatSpan cur = it->second;
    if (cur.end <= new_start) {
      ++it;
      continue;
    }
    const bool has_left = (cur_start < new_start);
    const bool has_right = (cur.end > new_end);
    if (has_left && has_right) {
      it->second.end = new_start;
      const uint32_t right_shift = new_end - cur_start;
      fv.emplace_hint(
          std::next(it), new_end,
          ChunkState::FlatSpan{cur.end, cur.slice_id,
                               cur.data_off + right_shift, cur.slice_size});
      break;
    }
    if (has_left) {
      it->second.end = new_start;
      ++it;
    } else if (has_right) {
      const uint32_t right_shift = new_end - cur_start;
      auto next_it = fv.erase(it);
      fv.emplace_hint(
          next_it, new_end,
          ChunkState::FlatSpan{cur.end, cur.slice_id,
                               cur.data_off + right_shift, cur.slice_size});
      break;
    } else {
      it = fv.erase(it);
    }
  }

  if (!s.is_zero && s.id != 0) {
    fv.emplace(new_start,
               ChunkState::FlatSpan{new_end, s.id, s.off, s.size});
  }
}

void ChunkEngine::Impl::RebuildFlatView(ChunkState& cs) {
  cs.flat_view.clear();
  for (const Slice& s : cs.committed_slices) {
    ApplyCommittedSliceToFlatView(cs.flat_view, s);
  }
}

ChunkEngine::Impl::FlatLookup ChunkEngine::Impl::LookupSingleFlatSpan(
    const std::map<uint32_t, ChunkState::FlatSpan>& fv, uint32_t q_start,
    uint32_t q_end, uint32_t* span_start,
    const ChunkState::FlatSpan** span_out) {
  auto it = fv.upper_bound(q_start);
  if (it != fv.begin()) {
    auto prev = std::prev(it);
    if (prev->second.end > q_start) {
      if (prev->second.end >= q_end) {
        *span_start = prev->first;
        *span_out = &prev->second;
        return FlatLookup::kSingleSpan;
      }
      return FlatLookup::kMultiSpan;
    }
  }
  if (it == fv.end() || it->first >= q_end) {
    return FlatLookup::kHole;
  }
  return FlatLookup::kMultiSpan;
}

bool ChunkEngine::Impl::TryFastSingleSpanRead(
    ShardState& ss, ChunkState& chunk, Ino ino, ChunkIdx idx,
    uint32_t chunk_off, uint32_t valid_len, uint8_t* dst, int attempt,
    ReadCb* cb, RawReadCb raw_cb, void* raw_ctx, IoTrace* trace,
    bool count_read_op) {
  uint32_t sp_start = 0;
  const ChunkState::FlatSpan* sp = nullptr;
  const FlatLookup lk = LookupSingleFlatSpan(
      chunk.flat_view, chunk_off, chunk_off + valid_len, &sp_start, &sp);
  if (lk == FlatLookup::kHole) {
    if (count_read_op) ++ss.read_ops;
    std::memset(dst, 0, valid_len);
    if (trace != nullptr) trace->t3_daos_done_ns = SteadyNs();
    if (raw_cb != nullptr) {
      raw_cb(raw_ctx, 0, valid_len);
    } else if (cb != nullptr && *cb) {
      ReadCb c = std::move(*cb);
      c(0, valid_len);
    }
    return true;
  }
  if (lk != FlatLookup::kSingleSpan) {
    return false;
  }
  const uint32_t slice_off = sp->data_off + (chunk_off - sp_start);
  const uint32_t b_idx = slice_off / cfg.block_size;
  const uint32_t in_blk = slice_off % cfg.block_size;
  const uint32_t b_full =
      std::min(cfg.block_size, sp->slice_size - b_idx * cfg.block_size);
  const bool single_blk_ok =
      (in_blk == 0 && valid_len == b_full) ||
      (cfg.enable_daos_range_get && in_blk <= b_full &&
       valid_len <= b_full - in_blk);
  if (!single_blk_ok) {
    return false;
  }

  if (count_read_op) ++ss.read_ops;
  FastReadCtx* fctx = ss.AcquireFastReadCtx();
  fctx->impl = this;
  fctx->shard_id = ss.shard_id;
  fctx->ino = ino;
  fctx->idx = idx;
  fctx->chunk_off = chunk_off;
  fctx->valid_len = valid_len;
  fctx->dst = dst;
  fctx->attempt = attempt;
  fctx->cb = (cb != nullptr) ? std::move(*cb) : ReadCb{};
  fctx->raw_cb = raw_cb;
  fctx->raw_ctx = raw_ctx;
  fctx->trace = trace;
  const auto route = blockaccess::RouteDaosBlock(
      sp->slice_id, b_idx, b_full, cfg.daos_opts);
  if (trace != nullptr) {
    trace->t_daos_submit_ns = SteadyNs();
  }
  const int grc = runtime->Transport()->SubmitGetRange(
      ss.shard_id, route, in_blk, dst, valid_len, FastReadDone, fctx);
  if (grc != 0) {
    ReadCb err_cb = std::move(fctx->cb);
    ss.ReleaseFastReadCtx(fctx);
    if (raw_cb != nullptr) {
      raw_cb(raw_ctx, grc, 0);
    } else if (err_cb) {
      err_cb(grc, 0);
    }
  }
  return true;
}

void ChunkEngine::Impl::ExecuteReadOnShardRaw(unsigned shard_id, Ino ino,
                                              ChunkIdx idx, uint32_t chunk_off,
                                              uint32_t read_len, uint8_t* dst,
                                              RawReadCb raw_cb, void* raw_ctx,
                                              IoTrace* trace) {
  if (trace != nullptr && trace->t2_shard_ns == 0) {
    trace->t2_shard_ns = SteadyNs();
  }
  auto fallback = [&]() {
    ExecuteReadOnShard(shard_id, ino, idx, chunk_off, read_len, dst, 0,
                       [raw_cb, raw_ctx](int rc, uint32_t bytes) {
                         raw_cb(raw_ctx, rc, bytes);
                       },
                       trace);
  };
  ShardState& ss = *shards[shard_id];
  if (ss.exclusive_inos.count(ino) != 0) {
    fallback();
    return;
  }
  auto cit = ss.chunks.find(ChunkKey{ino, idx});
  if (cit == ss.chunks.end()) {
    fallback();
    return;
  }
  ChunkState& cs = cit->second;
  const auto snap = cs.pub->ReadSnapshot();
  if (snap.exclusive_barrier) {
    fallback();
    return;
  }
  const uint64_t g_start = idx * cfg.chunk_size + chunk_off;
  if (g_start >= snap.length || read_len == 0) {
    ++ss.read_ops;
    if (trace != nullptr) trace->t3_daos_done_ns = SteadyNs();
    raw_cb(raw_ctx, 0, 0);
    return;
  }
  const uint32_t valid_len = static_cast<uint32_t>(
      std::min<uint64_t>(read_len, snap.length - g_start));
  if (!cs.view_loaded || !cs.commit_q.empty()) {
    fallback();
    return;
  }
  if (TryFastSingleSpanRead(ss, cs, ino, idx, chunk_off, valid_len, dst, 0,
                            nullptr, raw_cb, raw_ctx, trace,
                            /*count_read_op=*/true)) {
    return;
  }
  fallback();
}

void ChunkEngine::Impl::ExecuteReadOnShard(unsigned shard_id, Ino ino,
                                           ChunkIdx idx, uint32_t chunk_off,
                                           uint32_t read_len, uint8_t* dst,
                                           int attempt, ReadCb cb,
                                           IoTrace* trace) {
  if (trace != nullptr && trace->t2_shard_ns == 0) {
    trace->t2_shard_ns = SteadyNs();
  }
  ShardState& ss = *shards[shard_id];
  if (ss.exclusive_inos.count(ino) != 0) {
    ss.exclusive_waits[ino].push_back(
        [this, shard_id, ino, idx, chunk_off, read_len, dst, attempt, trace,
         cb = std::move(cb)]() mutable {
          ExecuteReadOnShard(shard_id, ino, idx, chunk_off, read_len, dst,
                             attempt, std::move(cb), trace);
        });
    return;
  }

  auto cit = ss.chunks.find(ChunkKey{ino, idx});
  if (cit == ss.chunks.end()) {
    auto pub = pubs.Find(ino);
    if (!pub) {
      meta->GetAttr(
          ino, [this, shard_id, ino, idx, chunk_off, read_len, dst, attempt,
                trace, cb = std::move(cb)](int grc, const Attr& attr) mutable {
            BounceToShard(shard_id, [this, shard_id, ino, idx, chunk_off,
                                     read_len, dst, attempt, grc, attr, trace,
                                     cb = std::move(cb)]() mutable {
              if (grc != 0) {
                cb(grc, 0);
                return;
              }
              pubs.GetOrCreate(ino, attr.length, attr.mtime_ns);
              ExecuteReadOnShard(shard_id, ino, idx, chunk_off, read_len, dst,
                                 attempt, std::move(cb), trace);
            });
          });
      return;
    }
    ChunkState cs_new;
    cs_new.ino = ino;
    cs_new.idx = idx;
    cs_new.pub = std::move(pub);
    ss.ino_chunks[ino].push_back(idx);
    cit = ss.chunks.emplace(ChunkKey{ino, idx}, std::move(cs_new)).first;
  }

  ChunkState& cs = cit->second;
  const auto snap = cs.pub->ReadSnapshot();
  if (snap.exclusive_barrier) {
    cs.exclusive_wait_q.push_back(
        [this, shard_id, ino, idx, chunk_off, read_len, dst, attempt, trace,
         cb = std::move(cb)]() mutable {
          ExecuteReadOnShard(shard_id, ino, idx, chunk_off, read_len, dst,
                             attempt, std::move(cb), trace);
        });
    return;
  }

  const uint64_t g_start = idx * cfg.chunk_size + chunk_off;
  if (g_start >= snap.length || read_len == 0) {
    if (trace != nullptr) trace->t3_daos_done_ns = SteadyNs();
    cb(0, 0);
    return;
  }
  const uint32_t valid_len = static_cast<uint32_t>(
      std::min<uint64_t>(read_len, snap.length - g_start));

  if (attempt == 0) {
    ++ss.read_ops;
  }
  if (cs.view_loaded) {
    ReadFromLoadedView(ss, cs, ino, idx, chunk_off, valid_len, dst, attempt,
                       std::move(cb), trace);
    return;
  }

  EnsureViewLoaded(ss, cs, [this, shard_id, ino, idx, chunk_off, valid_len, dst,
                            attempt, trace, cb = std::move(cb)](int vrc) mutable {
    if (vrc != 0 && vrc != -ENOENT) {
      cb(vrc, 0);
      return;
    }
    ShardState& shard = *shards[shard_id];
    auto cit2 = shard.chunks.find(ChunkKey{ino, idx});
    if (cit2 == shard.chunks.end()) {
      std::memset(dst, 0, valid_len);
      if (trace != nullptr) trace->t3_daos_done_ns = SteadyNs();
      cb(0, valid_len);
      return;
    }
    ReadFromLoadedView(shard, cit2->second, ino, idx, chunk_off, valid_len, dst,
                       attempt, std::move(cb), trace);
  });
}

void ChunkEngine::Impl::ReadFromLoadedView(ShardState& ss, ChunkState& chunk,
                                           Ino ino, ChunkIdx idx,
                                           uint32_t chunk_off,
                                           uint32_t valid_len, uint8_t* dst,
                                           int attempt, ReadCb cb,
                                           IoTrace* trace) {
  const unsigned shard_id = ss.shard_id;
  if (chunk.commit_q.empty()) {
    if (TryFastSingleSpanRead(ss, chunk, ino, idx, chunk_off, valid_len, dst,
                              attempt, &cb, nullptr, nullptr, trace,
                              /*count_read_op=*/false)) {
      return;
    }
  }

    struct CleanLayer {
      enum class Kind : uint8_t { kHoleZero = 0, kLocalBuf = 1, kDaosSlice = 2 };
      Kind kind{Kind::kHoleZero};
      const uint8_t* local_data{nullptr};
      uint32_t chunk_pos{0};
      uint32_t data_off{0};
      SliceId slice_id{0};
      uint32_t slice_size{0};
    };
    struct SegmentOwner {
      uint32_t start;
      uint32_t end;
      size_t layer_idx;
    };

    std::vector<CleanLayer> clean_layers;
    clean_layers.push_back(CleanLayer{});
    std::vector<SegmentOwner> segs;
    segs.push_back(SegmentOwner{0, valid_len, 0});

    auto apply_layer = [&](uint32_t sl_pos, uint32_t sl_len, CleanLayer cl) {
      const uint32_t ov_start = std::max(sl_pos, chunk_off);
      const uint32_t ov_end = std::min(sl_pos + sl_len, chunk_off + valid_len);
      if (ov_start >= ov_end) return;
      const uint32_t q_start = ov_start - chunk_off;
      const uint32_t q_end = ov_end - chunk_off;
      const size_t lidx = clean_layers.size();
      cl.chunk_pos = sl_pos;
      clean_layers.push_back(cl);

      std::vector<SegmentOwner> next;
      next.reserve(segs.size() + 2);
      bool inserted = false;
      for (const auto& s : segs) {
        if (s.end <= q_start) {
          next.push_back(s);
          continue;
        }
        if (s.start >= q_end) {
          if (!inserted) {
            next.push_back(SegmentOwner{q_start, q_end, lidx});
            inserted = true;
          }
          next.push_back(s);
          continue;
        }
        if (s.start < q_start) {
          next.push_back(SegmentOwner{s.start, q_start, s.layer_idx});
        }
        if (!inserted) {
          next.push_back(SegmentOwner{q_start, q_end, lidx});
          inserted = true;
        }
        if (s.end > q_end) {
          next.push_back(SegmentOwner{q_end, s.end, s.layer_idx});
        }
      }
      if (!inserted) {
        next.push_back(SegmentOwner{q_start, q_end, lidx});
      }
      segs.swap(next);
    };

    const uint32_t q_end_chunk = chunk_off + valid_len;
    auto fit = chunk.flat_view.upper_bound(chunk_off);
    if (fit != chunk.flat_view.begin()) {
      auto prev = std::prev(fit);
      if (prev->second.end > chunk_off) {
        fit = prev;
      }
    }
    for (; fit != chunk.flat_view.end() && fit->first < q_end_chunk; ++fit) {
      const uint32_t sp_start = fit->first;
      const ChunkState::FlatSpan& sp = fit->second;
      CleanLayer cl;
      cl.kind = CleanLayer::Kind::kDaosSlice;
      cl.data_off = sp.data_off;
      cl.slice_id = sp.slice_id;
      cl.slice_size = sp.slice_size;
      apply_layer(sp_start, sp.end - sp_start, cl);
    }

    for (const PendingSlice& ps : chunk.commit_q) {
      if (ps.state == PendingSlice::State::kFailed || ps.frozen) {
        continue;
      }
      if (!ps.data.empty()) {
        CleanLayer cl;
        cl.kind = CleanLayer::Kind::kLocalBuf;
        cl.local_data = ps.data.data();
        cl.data_off = 0;
        apply_layer(ps.pos, ps.len, cl);
      } else if (ps.external_data != nullptr && !ps.is_zero_copy) {
        CleanLayer cl;
        cl.kind = CleanLayer::Kind::kLocalBuf;
        cl.local_data = ps.external_data;
        cl.data_off = 0;
        apply_layer(ps.pos, ps.len, cl);
      } else {
        CleanLayer cl;
        cl.kind = CleanLayer::Kind::kDaosSlice;
        cl.data_off = 0;
        cl.slice_id = ps.slice_id;
        cl.slice_size = ps.size;
        apply_layer(ps.pos, ps.len, cl);
      }
    }

    struct DaosPiece {
      SliceId slice_id;
      uint32_t block_idx;
      uint32_t block_size;
      uint32_t in_block_off;
      uint32_t dst_off;
      uint32_t copy_len;
    };
    std::vector<DaosPiece> pieces;

    for (const SegmentOwner& seg : segs) {
      const CleanLayer& cl = clean_layers[seg.layer_idx];
      const uint32_t slen = seg.end - seg.start;
      if (cl.kind == CleanLayer::Kind::kHoleZero) {
        std::memset(dst + seg.start, 0, slen);
      } else if (cl.kind == CleanLayer::Kind::kLocalBuf) {
        const uint32_t src_off =
            cl.data_off + (chunk_off + seg.start - cl.chunk_pos);
        std::memcpy(dst + seg.start, cl.local_data + src_off, slen);
      } else {
        uint32_t rem = slen;
        uint32_t cur_dst = seg.start;
        uint32_t slice_off =
            cl.data_off + (chunk_off + seg.start - cl.chunk_pos);
        while (rem > 0) {
          const uint32_t b_idx = slice_off / cfg.block_size;
          const uint32_t in_blk = slice_off % cfg.block_size;
          const uint32_t b_full = std::min(
              cfg.block_size, cl.slice_size - b_idx * cfg.block_size);
          const uint32_t take = std::min(rem, b_full - in_blk);
          pieces.push_back(DaosPiece{
              .slice_id = cl.slice_id,
              .block_idx = b_idx,
              .block_size = b_full,
              .in_block_off = in_blk,
              .dst_off = cur_dst,
              .copy_len = take,
          });
          rem -= take;
          cur_dst += take;
          slice_off += take;
        }
      }
    }

    if (pieces.empty()) {
      if (trace != nullptr) trace->t3_daos_done_ns = SteadyNs();
      cb(0, valid_len);
      return;
    }

    struct ReadGather {
      Impl* impl;
      unsigned shard_id;
      Ino ino;
      ChunkIdx idx;
      uint32_t chunk_off;
      uint32_t valid_len;
      uint8_t* dst;
      int attempt;
      IoTrace* trace;
      ReadCb cb;
      uint32_t remaining{0};
      int err{0};
    };
    struct PieceReq {
      ReadGather* gather;
      uint32_t in_block_off;
      uint32_t dst_off;
      uint32_t copy_len;
      bool direct_dst{false};
      std::vector<uint8_t> bounce;
    };

    auto* gather = new ReadGather{
        this, shard_id, ino, idx, chunk_off, valid_len,
        dst,  attempt,  trace, std::move(cb), static_cast<uint32_t>(pieces.size()), 0};

    for (const DaosPiece& p : pieces) {
      auto* preq = new PieceReq;
      preq->gather = gather;
      preq->in_block_off = p.in_block_off;
      preq->dst_off = p.dst_off;
      preq->copy_len = p.copy_len;
      void* target_buf = nullptr;
      uint32_t fetch_off = 0;
      uint32_t fetch_len = p.block_size;
      if (cfg.enable_daos_range_get ||
          (p.in_block_off == 0 && p.copy_len == p.block_size)) {
        preq->direct_dst = true;
        target_buf = dst + p.dst_off;
        fetch_off = p.in_block_off;
        fetch_len = p.copy_len;
      } else {
        preq->bounce.resize(p.block_size);
        target_buf = preq->bounce.data();
      }
      const auto route = blockaccess::RouteDaosBlock(p.slice_id, p.block_idx,
                                                     p.block_size, cfg.daos_opts);
      if (trace != nullptr && trace->t_daos_submit_ns == 0) {
        trace->t_daos_submit_ns = SteadyNs();
      }
      const int grc = runtime->Transport()->SubmitGetRange(
          shard_id, route, fetch_off, target_buf, fetch_len,
          [](void* raw, int rc, uint32_t) {
            std::unique_ptr<PieceReq> pr(static_cast<PieceReq*>(raw));
            ReadGather* g = pr->gather;
            if (rc != 0) {
              if (g->err == 0 || rc == kErrBlockMissing) {
                g->err = rc;
              }
            } else if (!pr->direct_dst) {
              std::memcpy(g->dst + pr->dst_off,
                          pr->bounce.data() + pr->in_block_off, pr->copy_len);
            }
            if (--g->remaining == 0) {
              std::unique_ptr<ReadGather> g_own(g);
              if (g_own->trace != nullptr) {
                g_own->trace->t3_daos_done_ns = SteadyNs();
              }
              if (g_own->err == kErrBlockMissing) {
                ShardState& sh = *g_own->impl->shards[g_own->shard_id];
                auto c2 = sh.chunks.find(ChunkKey{g_own->ino, g_own->idx});
                if (g_own->attempt == 0 && c2 != sh.chunks.end()) {
                  c2->second.view_loaded = false;
                  g_own->impl->ExecuteReadOnShard(
                      g_own->shard_id, g_own->ino, g_own->idx, g_own->chunk_off,
                      g_own->valid_len, g_own->dst, 1, std::move(g_own->cb),
                      g_own->trace);
                  return;
                }
                g_own->cb(-EIO, 0);
                return;
              }
              if (g_own->err != 0) {
                g_own->cb(g_own->err, 0);
                return;
              }
              g_own->cb(0, g_own->valid_len);
            }
          },
          preq);
      if (grc != 0) {
        delete preq;
        if (gather->err == 0) gather->err = grc;
        if (--gather->remaining == 0) {
          std::unique_ptr<ReadGather> g_own(gather);
          g_own->cb(g_own->err, 0);
          return;
        }
      }
    }
}

void ChunkEngine::Impl::ExecuteFsyncOnShard(unsigned ino_shard, Ino ino,
                                            uint64_t* seen_err_seq,
                                            StatusCb cb) {
  ShardState& ss = *shards[ino_shard];
  InodeState& ist = GetOrCreateInodeState(ss, ino);

  struct FsyncCtx {
    Impl* impl;
    unsigned ino_shard;
    Ino ino;
    uint64_t* seen_err_seq;
    StatusCb cb;
    std::atomic<size_t> remaining{0};
    std::atomic<int> err{0};
  };

  auto after_chunks = [this, ino_shard, ino](FsyncCtx* fctx) {
    ShardState& iss = *shards[ino_shard];
    auto it = iss.inodes.find(ino);
    if (it == iss.inodes.end()) {
      const int rc = fctx->err.load(std::memory_order_acquire);
      auto cb_fn = std::move(fctx->cb);
      delete fctx;
      cb_fn(rc);
      return;
    }
    InodeState& ist2 = it->second;
    const int chunk_err = fctx->err.load(std::memory_order_acquire);
    if (chunk_err != 0) {
      const uint64_t target_len = ist2.mds_confirmed_length;
      ist2.rollback_inflight = true;
      meta->RollbackFile(
          ino, target_len,
          [this, ino_shard, ino, fctx, chunk_err](int, const Attr&) {
            BounceToShard(ino_shard, [this, ino_shard, ino, fctx,
                                      chunk_err]() {
              ShardState& iss2 = *shards[ino_shard];
              auto i2 = iss2.inodes.find(ino);
              int final_rc = chunk_err;
              if (i2 != iss2.inodes.end()) {
                i2->second.rollback_inflight = false;
                if (fctx->seen_err_seq != nullptr) {
                  int wbe = i2->second.pub->CheckWbErr(fctx->seen_err_seq);
                  if (wbe != 0) final_rc = wbe;
                }
                WakeFlushDrainWaiters(iss2, i2->second);
              }
              auto cb_fn = std::move(fctx->cb);
              delete fctx;
              cb_fn(final_rc);
            });
          });
      return;
    }

    ist2.flush_file_inflight = true;
    const uint64_t flush_len =
        std::max(ist2.last_write_length, ist2.pub->LengthRelaxed());
    auto do_flush_file = std::make_shared<std::function<void(uint32_t)>>();
    *do_flush_file = [this, ino_shard, ino, flush_len, fctx,
                      do_flush_file](uint32_t attempt) {
      meta->FlushFile(
          ino, flush_len,
          [this, ino_shard, ino, fctx, attempt, do_flush_file](int frc,
                                                               const Attr& a) {
            BounceToShard(ino_shard, [this, ino_shard, ino, frc, a, fctx,
                                      attempt, do_flush_file]() {
              if (frc == -ETIMEDOUT && attempt < cfg.max_uncertain_meta_retries) {
                (*do_flush_file)(attempt + 1);
                return;
              }
              ShardState& iss2 = *shards[ino_shard];
              auto i2 = iss2.inodes.find(ino);
              int out_rc = frc;
              if (i2 != iss2.inodes.end()) {
                i2->second.flush_file_inflight = false;
                if (frc == 0 && a.length > i2->second.mds_confirmed_length) {
                  i2->second.mds_confirmed_length = a.length;
                }
                if (fctx->seen_err_seq != nullptr) {
                  int wbe = i2->second.pub->CheckWbErr(fctx->seen_err_seq);
                  if (wbe != 0 && out_rc == 0) out_rc = wbe;
                } else {
                  int wbe = i2->second.pub->CheckWbErr(nullptr);
                  if (wbe != 0 && out_rc == 0) out_rc = wbe;
                }
                WakeFlushDrainWaiters(iss2, i2->second);
              }
              auto cb_fn = std::move(fctx->cb);
              delete fctx;
              cb_fn(out_rc);
            });
          });
    };
    (*do_flush_file)(0);
  };

  if (ist.dirty_chunks.empty()) {
    auto* fctx = new FsyncCtx{this, ino_shard, ino, seen_err_seq,
                              std::move(cb)};
    after_chunks(fctx);
    return;
  }

  std::vector<std::pair<ChunkIdx, SeqNo>> targets(ist.dirty_chunks.begin(),
                                                  ist.dirty_chunks.end());
  auto* fctx = new FsyncCtx{this, ino_shard, ino, seen_err_seq, std::move(cb)};
  fctx->remaining.store(targets.size(), std::memory_order_release);

  for (const auto& [cidx, dseq] : targets) {
    const unsigned cshard = ChunkCore(ino, cidx);
    PostToShard(cshard, [this, cshard, ino_shard, ino, cidx, dseq, fctx,
                         after_chunks]() {
      ShardState& cs_shard = *shards[cshard];
      auto cit = cs_shard.chunks.find(ChunkKey{ino, cidx});
      auto on_chunk_done = [this, ino_shard, fctx, after_chunks](int rc) {
        if (rc != 0) {
          int expected = 0;
          fctx->err.compare_exchange_strong(expected, rc,
                                            std::memory_order_acq_rel);
        }
        if (fctx->remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
          PostToShard(ino_shard, [fctx, after_chunks]() { after_chunks(fctx); });
        }
      };

      if (cit == cs_shard.chunks.end() || cit->second.commit_q.empty()) {
        if (cit != cs_shard.chunks.end()) {
          const int wbe = cit->second.pub->CheckWbErr(nullptr);
          on_chunk_done(wbe);
        } else {
          on_chunk_done(0);
        }
        return;
      }
      ChunkState& chunk = cit->second;
      bool has_uncommitted = false;
      for (const auto& ps : chunk.commit_q) {
        if (!ps.deferred && !ps.frozen && ps.write_seq <= dseq) {
          has_uncommitted = true;
          break;
        }
      }
      if (!has_uncommitted && !chunk.writeslice_inflight) {
        on_chunk_done(0);
        return;
      }
      chunk.flush_waiters.emplace_back(dseq, std::move(on_chunk_done));
      PumpCommitQueue(cs_shard, chunk);
    });
  }
}

void ChunkEngine::Impl::ExecuteTruncateOnShard(unsigned ino_shard, Ino ino,
                                               uint64_t new_len, StatusCb cb) {
  ShardState& ss = *shards[ino_shard];
  InodeState& ist = GetOrCreateInodeState(ss, ino);
  if (ist.meta_op_active) {
    ist.meta_op_queue.push_back(
        [this, ino_shard, ino, new_len, cb = std::move(cb)]() mutable {
          ExecuteTruncateOnShard(ino_shard, ino, new_len, std::move(cb));
        });
    return;
  }
  ist.meta_op_active = true;

  auto finish_op = [this, ino_shard, ino, cb = std::move(cb)](int rc) mutable {
    ShardState& iss = *shards[ino_shard];
    auto it = iss.inodes.find(ino);
    if (it != iss.inodes.end()) {
      it->second.meta_op_active = false;
      if (!it->second.meta_op_queue.empty()) {
        auto next_fn = std::move(it->second.meta_op_queue.front());
        it->second.meta_op_queue.pop_front();
        next_fn();
      }
    }
    cb(rc);
  };

  const uint64_t old_len = ist.pub->LengthRelaxed();
  const uint64_t fence_epoch = ist.pub->BeginFence(
      new_len, /*fence_from=*/new_len,
      /*fence_to=*/std::numeric_limits<uint64_t>::max());

  struct FenceCtx {
    Impl* impl;
    unsigned ino_shard;
    Ino ino;
    uint64_t new_len;
    uint64_t old_len;
    uint64_t fence_epoch;
    std::atomic<size_t> remaining{0};
    std::function<void(int)> finish;
  };

  auto* fctx = new FenceCtx{this, ino_shard, ino, new_len,
                            old_len, fence_epoch, 0, std::move(finish_op)};
  fctx->remaining.store(shards.size(), std::memory_order_release);

  auto after_fence_acks = [this, fctx]() {
    ShardState& iss = *shards[fctx->ino_shard];
    auto it = iss.inodes.find(fctx->ino);
    if (it == iss.inodes.end()) {
      auto fn = std::move(fctx->finish);
      delete fctx;
      fn(-ENOENT);
      return;
    }
    InodeState& ist2 = it->second;

    auto issue_setattr = std::make_shared<std::function<void(uint32_t)>>();
    *issue_setattr = [this, fctx, issue_setattr](uint32_t attempt) {
      meta->SetAttrSize(
          fctx->ino, fctx->new_len,
          [this, fctx, attempt, issue_setattr](int rc, const Attr& attr) {
            BounceToShard(fctx->ino_shard, [this, fctx, attempt, rc, attr,
                                            issue_setattr]() {
              if (rc == -ETIMEDOUT && attempt < cfg.max_uncertain_meta_retries) {
                (*issue_setattr)(attempt + 1);
                return;
              }
              ShardState& iss2 = *shards[fctx->ino_shard];
              auto iit = iss2.inodes.find(fctx->ino);
              uint64_t next_epoch = 0;
              if (iit != iss2.inodes.end()) {
                if (rc == 0) {
                  iit->second.last_write_length = fctx->new_len;
                  iit->second.mds_confirmed_length = fctx->new_len;
                  next_epoch = iit->second.pub->EndFenceSuccess(
                      fctx->new_len, std::max(attr.mtime_ns, WallNowNs()));
                } else {
                  next_epoch =
                      iit->second.pub->EndFenceRollback(fctx->old_len);
                }
              }

              auto bcast_done =
                  std::make_shared<std::atomic<size_t>>(shards.size());
              for (unsigned s = 0; s < shards.size(); ++s) {
                PostToShard(s, [this, s, fctx, rc, next_epoch, bcast_done]() {
                  ShardState& sh = *shards[s];
                  for (auto& [ckey, chunk] : sh.chunks) {
                    if (ckey.ino != fctx->ino) continue;
                    chunk.fenced = false;
                    if (rc == 0) {
                      chunk.view_loaded = false;
                      std::vector<std::pair<SliceId, uint32_t>> punch_list;
                      for (auto pit = chunk.commit_q.begin();
                           pit != chunk.commit_q.end();) {
                        if (pit->frozen) {
                          punch_list.emplace_back(pit->slice_id, pit->size);
                          pit = chunk.commit_q.erase(pit);
                        } else {
                          if (pit->write_epoch == fctx->fence_epoch) {
                            pit->deferred = false;
                          }
                          ++pit;
                        }
                      }
                      for (const auto& [psid, psz] : punch_list) {
                        SubmitPunchBlocks(s, psid, psz, nullptr);
                      }
                    } else {
                      for (auto& ps : chunk.commit_q) {
                        ps.frozen = false;
                        if (ps.write_epoch == fctx->fence_epoch) {
                          ps.deferred = false;
                        }
                      }
                    }
                    (void)next_epoch;
                    PumpCommitQueue(sh, chunk);
                  }
                  if (bcast_done->fetch_sub(1, std::memory_order_acq_rel) == 1) {
                    PostToShard(fctx->ino_shard, [fctx, rc]() {
                      auto fn = std::move(fctx->finish);
                      delete fctx;
                      fn(rc);
                    });
                  }
                });
              }
            });
          });
    };

    if (ist2.flush_file_inflight || ist2.rollback_inflight) {
      ist2.flush_drain_waiters.push_back(
          [issue_setattr]() { (*issue_setattr)(0); });
    } else {
      (*issue_setattr)(0);
    }
  };

  for (unsigned s = 0; s < shards.size(); ++s) {
    PostToShard(s, [this, s, fctx, after_fence_acks]() {
      ShardState& sh = *shards[s];
      struct ShardWait {
        std::atomic<size_t> cnt{0};
        Impl* impl;
        FenceCtx* fctx;
        std::function<void()> after;
      };
      auto sw = std::make_shared<ShardWait>();
      sw->impl = this;
      sw->fctx = fctx;
      sw->after = after_fence_acks;

      std::vector<ChunkKey> matching;
      for (auto& [ckey, chunk] : sh.chunks) {
        if (ckey.ino != fctx->ino) continue;
        const uint64_t c_end = (ckey.idx + 1) * cfg.chunk_size;
        if (c_end > fctx->new_len) {
          matching.push_back(ckey);
        }
      }
      if (matching.empty()) {
        if (fctx->remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
          PostToShard(fctx->ino_shard, after_fence_acks);
        }
        return;
      }

      sw->cnt.store(matching.size(), std::memory_order_release);
      for (const ChunkKey& ck : matching) {
        auto [cit_new, inserted] = sh.chunks.try_emplace(ck);
        if (inserted) sh.ino_chunks[ck.ino].push_back(ck.idx);
        ChunkState& chunk = cit_new->second;
        const uint64_t c_base = ck.idx * cfg.chunk_size;
        chunk.fenced = true;
        chunk.fence_epoch = fctx->fence_epoch;
        chunk.fence_from =
            fctx->new_len > c_base ? fctx->new_len - c_base : 0;
        chunk.fence_to = cfg.chunk_size;
        chunk.fence_is_truncate = true;

        for (auto& ps : chunk.commit_q) {
          if (ps.write_epoch < fctx->fence_epoch) {
            const uint64_t g_s = c_base + ps.pos;
            if (g_s >= fctx->new_len) {
              ps.frozen = true;
            }
          }
        }
        for (auto& ps : chunk.commit_q) {
          if (ps.write_epoch < fctx->fence_epoch && !ps.frozen &&
              ps.state == PendingSlice::State::kBuffering) {
            EnsureSliceIdAndUpload(sh, chunk, ps.write_seq);
          }
        }
        chunk.fence_waiters.push_back([sw](int) {
          if (sw->cnt.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            if (sw->fctx->remaining.fetch_sub(1, std::memory_order_acq_rel) ==
                1) {
              sw->impl->PostToShard(sw->fctx->ino_shard, sw->after);
            }
          }
        });
        PumpCommitQueue(sh, chunk);
        CheckFenceWaiters(sh, chunk);
      }
    });
  }
}

void ChunkEngine::Impl::ExecuteFallocateOnShard(unsigned ino_shard, Ino ino,
                                                FallocateMode mode,
                                                uint64_t off, uint64_t len,
                                                StatusCb cb) {
  if (mode == FallocateMode::kCollapseRange) {
    ExecuteCollapseOnShard(ino_shard, ino, off, len, std::move(cb));
    return;
  }

  ShardState& ss = *shards[ino_shard];
  InodeState& ist = GetOrCreateInodeState(ss, ino);
  if (ist.meta_op_active) {
    ist.meta_op_queue.push_back(
        [this, ino_shard, ino, mode, off, len, cb = std::move(cb)]() mutable {
          ExecuteFallocateOnShard(ino_shard, ino, mode, off, len,
                                  std::move(cb));
        });
    return;
  }
  ist.meta_op_active = true;

  auto finish_op = [this, ino_shard, ino, cb = std::move(cb)](int rc) mutable {
    ShardState& iss = *shards[ino_shard];
    auto it = iss.inodes.find(ino);
    if (it != iss.inodes.end()) {
      it->second.meta_op_active = false;
      if (!it->second.meta_op_queue.empty()) {
        auto next_fn = std::move(it->second.meta_op_queue.front());
        it->second.meta_op_queue.pop_front();
        next_fn();
      }
    }
    cb(rc);
  };

  const uint64_t old_len = ist.pub->LengthRelaxed();
  const bool extends =
      (mode == FallocateMode::kZeroRange) && (off + len > old_len);
  const uint64_t target_len = extends ? (off + len) : old_len;
  const uint64_t fence_from = off;
  const uint64_t fence_to =
      extends ? std::numeric_limits<uint64_t>::max() : (off + len);
  const uint64_t fence_epoch =
      ist.pub->BeginFence(target_len, fence_from, fence_to);

  struct FallocCtx {
    Impl* impl;
    unsigned ino_shard;
    Ino ino;
    FallocateMode mode;
    uint64_t off;
    uint64_t len;
    uint64_t old_len;
    uint64_t target_len;
    uint64_t fence_from;
    uint64_t fence_to;
    uint64_t fence_epoch;
    std::atomic<size_t> remaining{0};
    std::function<void(int)> finish;
  };

  auto* fctx = new FallocCtx{
      this, ino_shard, ino, mode, off, len, old_len, target_len,
      fence_from, fence_to, fence_epoch, 0, std::move(finish_op)};
  fctx->remaining.store(shards.size(), std::memory_order_release);

  auto after_fence_acks = [this, fctx]() {
    ShardState& iss = *shards[fctx->ino_shard];
    auto it = iss.inodes.find(fctx->ino);
    if (it == iss.inodes.end()) {
      auto fn = std::move(fctx->finish);
      delete fctx;
      fn(-ENOENT);
      return;
    }
    InodeState& ist2 = it->second;

    auto issue_falloc = std::make_shared<std::function<void(uint32_t)>>();
    *issue_falloc = [this, fctx, issue_falloc](uint32_t attempt) {
      meta->Fallocate(
          fctx->ino, fctx->mode, fctx->off, fctx->len,
          [this, fctx, attempt, issue_falloc](int rc, const Attr& attr) {
            BounceToShard(fctx->ino_shard, [this, fctx, attempt, rc, attr,
                                            issue_falloc]() {
              if (rc == -ETIMEDOUT && attempt < cfg.max_uncertain_meta_retries) {
                (*issue_falloc)(attempt + 1);
                return;
              }
              ShardState& iss2 = *shards[fctx->ino_shard];
              auto iit = iss2.inodes.find(fctx->ino);
              if (iit != iss2.inodes.end()) {
                if (rc == 0) {
                  iit->second.last_write_length =
                      std::max(iit->second.last_write_length, attr.length);
                  iit->second.mds_confirmed_length = attr.length;
                  iit->second.pub->EndFenceSuccess(attr.length, std::max(attr.mtime_ns, WallNowNs()));
                } else {
                  iit->second.pub->EndFenceRollback(fctx->old_len);
                }
              }

              auto bcast_done =
                  std::make_shared<std::atomic<size_t>>(shards.size());
              for (unsigned s = 0; s < shards.size(); ++s) {
                PostToShard(s, [this, s, fctx, rc, bcast_done]() {
                  ShardState& sh = *shards[s];
                  for (auto& [ckey, chunk] : sh.chunks) {
                    if (ckey.ino != fctx->ino) continue;
                    chunk.fenced = false;
                    if (rc == 0) {
                      chunk.view_loaded = false;
                      std::vector<std::pair<SliceId, uint32_t>> punch_list;
                      for (auto pit = chunk.commit_q.begin();
                           pit != chunk.commit_q.end();) {
                        if (pit->frozen) {
                          punch_list.emplace_back(pit->slice_id, pit->size);
                          pit = chunk.commit_q.erase(pit);
                        } else {
                          if (pit->write_epoch == fctx->fence_epoch) {
                            pit->deferred = false;
                          }
                          ++pit;
                        }
                      }
                      for (const auto& [psid, psz] : punch_list) {
                        SubmitPunchBlocks(s, psid, psz, nullptr);
                      }
                    } else {
                      for (auto& ps : chunk.commit_q) {
                        ps.frozen = false;
                        if (ps.write_epoch == fctx->fence_epoch) {
                          ps.deferred = false;
                        }
                      }
                    }
                    PumpCommitQueue(sh, chunk);
                  }
                  if (bcast_done->fetch_sub(1, std::memory_order_acq_rel) == 1) {
                    PostToShard(fctx->ino_shard, [fctx, rc]() {
                      auto fn = std::move(fctx->finish);
                      delete fctx;
                      fn(rc);
                    });
                  }
                });
              }
            });
          });
    };

    if (ist2.flush_file_inflight || ist2.rollback_inflight) {
      ist2.flush_drain_waiters.push_back(
          [issue_falloc]() { (*issue_falloc)(0); });
    } else {
      (*issue_falloc)(0);
    }
  };

  for (unsigned s = 0; s < shards.size(); ++s) {
    PostToShard(s, [this, s, fctx, after_fence_acks]() {
      ShardState& sh = *shards[s];
      struct ShardWait {
        std::atomic<size_t> cnt{0};
        Impl* impl;
        FallocCtx* fctx;
        std::function<void()> after;
      };
      auto sw = std::make_shared<ShardWait>();
      sw->impl = this;
      sw->fctx = fctx;
      sw->after = after_fence_acks;

      std::vector<ChunkKey> matching;
      for (auto& [ckey, chunk] : sh.chunks) {
        if (ckey.ino != fctx->ino) continue;
        const uint64_t c_start = ckey.idx * cfg.chunk_size;
        const uint64_t c_end = c_start + cfg.chunk_size;
        if (c_end > fctx->fence_from && c_start < fctx->fence_to) {
          matching.push_back(ckey);
        }
      }
      if (matching.empty()) {
        if (fctx->remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
          PostToShard(fctx->ino_shard, after_fence_acks);
        }
        return;
      }

      sw->cnt.store(matching.size(), std::memory_order_release);
      for (const ChunkKey& ck : matching) {
        auto [cit_new, inserted] = sh.chunks.try_emplace(ck);
        if (inserted) sh.ino_chunks[ck.ino].push_back(ck.idx);
        ChunkState& chunk = cit_new->second;
        const uint64_t c_base = ck.idx * cfg.chunk_size;
        chunk.fenced = true;
        chunk.fence_epoch = fctx->fence_epoch;
        chunk.fence_from =
            fctx->fence_from > c_base ? fctx->fence_from - c_base : 0;
        chunk.fence_to = fctx->fence_to > c_base
                             ? std::min(cfg.chunk_size, fctx->fence_to - c_base)
                             : 0;
        chunk.fence_is_truncate = false;

        for (auto& ps : chunk.commit_q) {
          if (ps.write_epoch < fctx->fence_epoch) {
            const uint64_t g_s = c_base + ps.pos;
            const uint64_t g_e = g_s + ps.len;
            if (g_s >= fctx->fence_from && g_e <= fctx->fence_to) {
              ps.frozen = true;
            } else if (ps.state == PendingSlice::State::kBuffering) {
              EnsureSliceIdAndUpload(sh, chunk, ps.write_seq);
            }
          }
        }
        chunk.fence_waiters.push_back([sw](int) {
          if (sw->cnt.fetch_sub(1, std::memory_order_acq_rel) == 1) {
            if (sw->fctx->remaining.fetch_sub(1, std::memory_order_acq_rel) ==
                1) {
              sw->impl->PostToShard(sw->fctx->ino_shard, sw->after);
            }
          }
        });
        PumpCommitQueue(sh, chunk);
        CheckFenceWaiters(sh, chunk);
      }
    });
  }
}

void ChunkEngine::Impl::ExecuteCollapseOnShard(unsigned ino_shard, Ino ino,
                                               uint64_t off, uint64_t len,
                                               StatusCb cb) {
  ShardState& ss = *shards[ino_shard];
  InodeState& ist = GetOrCreateInodeState(ss, ino);
  if (ist.meta_op_active) {
    ist.meta_op_queue.push_back(
        [this, ino_shard, ino, off, len, cb = std::move(cb)]() mutable {
          ExecuteCollapseOnShard(ino_shard, ino, off, len, std::move(cb));
        });
    return;
  }
  ist.meta_op_active = true;

  auto finish_op = [this, ino_shard, ino, cb = std::move(cb)](int rc) mutable {
    ShardState& iss = *shards[ino_shard];
    auto it = iss.inodes.find(ino);
    if (it != iss.inodes.end()) {
      it->second.meta_op_active = false;
      if (!it->second.meta_op_queue.empty()) {
        auto next_fn = std::move(it->second.meta_op_queue.front());
        it->second.meta_op_queue.pop_front();
        next_fn();
      }
    }
    cb(rc);
  };

  const uint64_t old_len = ist.pub->LengthRelaxed();
  const uint64_t del = (off < old_len) ? std::min(len, old_len - off) : 0;
  const uint64_t expected_len = old_len - del;
  const uint64_t fence_epoch = ist.pub->BeginExclusiveBarrier();
  const ChunkIdx start_chunk = off / cfg.chunk_size;

  struct CollapseCtx {
    Impl* impl;
    unsigned ino_shard;
    Ino ino;
    uint64_t off;
    uint64_t len;
    uint64_t old_len;
    uint64_t expected_len;
    uint64_t fence_epoch;
    ChunkIdx start_chunk;
    std::atomic<size_t> remaining{0};
    std::function<void(int)> finish;
  };
  auto* cctx = new CollapseCtx{
      this,     ino_shard,   ino,         off,         len,
      old_len,  expected_len, fence_epoch, start_chunk, 0,
      std::move(finish_op)};
  cctx->remaining.store(shards.size(), std::memory_order_release);

  auto after_collapse_flush = [this, cctx]() {
    ShardState& iss = *shards[cctx->ino_shard];
    auto it = iss.inodes.find(cctx->ino);
    if (it == iss.inodes.end()) {
      auto fn = std::move(cctx->finish);
      delete cctx;
      fn(-ENOENT);
      return;
    }

    auto issue_collapse = [this, cctx]() {
      auto release_all = [this, cctx](int final_rc, uint64_t final_len,
                                      uint64_t mtime_ns) {
        ShardState& iss2 = *shards[cctx->ino_shard];
        auto iit = iss2.inodes.find(cctx->ino);
        if (iit != iss2.inodes.end()) {
          if (final_rc == 0) {
            iit->second.last_write_length = final_len;
            iit->second.mds_confirmed_length = final_len;
          }
          iit->second.pub->EndExclusiveBarrier(final_len, std::max(mtime_ns, WallNowNs()));
        }
        auto bcast_done =
            std::make_shared<std::atomic<size_t>>(shards.size());
        for (unsigned s = 0; s < shards.size(); ++s) {
          PostToShard(s, [this, s, cctx, final_rc, bcast_done]() {
            ShardState& sh = *shards[s];
            sh.exclusive_inos.erase(cctx->ino);
            if (final_rc == 0) {
              for (auto cit = sh.chunks.begin(); cit != sh.chunks.end();) {
                if (cit->first.ino == cctx->ino &&
                    cit->first.idx >= cctx->start_chunk) {
                  cit = sh.chunks.erase(cit);
                } else {
                  ++cit;
                }
              }
            }
            for (auto& [ckey, chunk] : sh.chunks) {
              if (ckey.ino != cctx->ino) continue;
              auto cw = std::move(chunk.exclusive_wait_q);
              chunk.exclusive_wait_q.clear();
              for (auto& w : cw) w();
            }
            auto wit = sh.exclusive_waits.find(cctx->ino);
            if (wit != sh.exclusive_waits.end()) {
              auto qw = std::move(wit->second);
              sh.exclusive_waits.erase(wit);
              for (auto& w : qw) w();
            }
            if (bcast_done->fetch_sub(1, std::memory_order_acq_rel) == 1) {
              PostToShard(cctx->ino_shard, [cctx, final_rc]() {
                auto fn = std::move(cctx->finish);
                delete cctx;
                fn(final_rc);
              });
            }
          });
        }
      };

      meta->Fallocate(
          cctx->ino, FallocateMode::kCollapseRange, cctx->off, cctx->len,
          [this, cctx, release_all](int rc, const Attr& attr) {
            BounceToShard(cctx->ino_shard, [this, cctx, rc, attr,
                                            release_all]() {
              if (rc == 0) {
                release_all(0, attr.length, attr.mtime_ns);
                return;
              }
              if (rc == -ETIMEDOUT) {
                meta->GetAttr(
                    cctx->ino,
                    [this, cctx, release_all](int grc, const Attr& ga) {
                      BounceToShard(cctx->ino_shard, [cctx, grc, ga,
                                                      release_all]() {
                        if (grc == 0 && ga.length == cctx->expected_len) {
                          release_all(0, ga.length, ga.mtime_ns);
                        } else {
                          release_all(-EIO, cctx->old_len, 0);
                        }
                      });
                    });
                return;
              }
              release_all(rc, cctx->old_len, 0);
            });
          });
    };

    if (it->second.flush_file_inflight || it->second.rollback_inflight) {
      it->second.flush_drain_waiters.push_back(std::move(issue_collapse));
    } else {
      issue_collapse();
    }
  };

  for (unsigned s = 0; s < shards.size(); ++s) {
    PostToShard(s, [this, s, cctx, after_collapse_flush]() {
      ShardState& sh = *shards[s];
      sh.exclusive_inos.insert(cctx->ino);

      std::vector<ChunkKey> matching;
      for (auto& [ckey, chunk] : sh.chunks) {
        if (ckey.ino == cctx->ino && ckey.idx >= cctx->start_chunk) {
          matching.push_back(ckey);
        }
      }
      if (matching.empty()) {
        if (cctx->remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
          PostToShard(cctx->ino_shard, after_collapse_flush);
        }
        return;
      }

      auto shard_cnt = std::make_shared<std::atomic<size_t>>(matching.size());
      for (const ChunkKey& ck : matching) {
        auto [cit_new, inserted] = sh.chunks.try_emplace(ck);
        if (inserted) sh.ino_chunks[ck.ino].push_back(ck.idx);
        ChunkState& chunk = cit_new->second;
        chunk.fenced = true;
        chunk.fence_epoch = cctx->fence_epoch;
        for (auto& ps : chunk.commit_q) {
          if (ps.state == PendingSlice::State::kBuffering) {
            EnsureSliceIdAndUpload(sh, chunk, ps.write_seq);
          }
        }
        chunk.fence_waiters.push_back(
            [this, cctx, shard_cnt, after_collapse_flush](int) {
              if (shard_cnt->fetch_sub(1, std::memory_order_acq_rel) == 1) {
                if (cctx->remaining.fetch_sub(1, std::memory_order_acq_rel) ==
                    1) {
                  PostToShard(cctx->ino_shard, after_collapse_flush);
                }
              }
            });
        PumpCommitQueue(sh, chunk);
        CheckFenceWaiters(sh, chunk);
      }
    });
  }
}

ChunkEngine::ChunkEngine(Config cfg, SnRuntime* runtime, IAsyncMeta* meta)
    : impl_(std::make_unique<Impl>(std::move(cfg), runtime, meta)) {}

ChunkEngine::~ChunkEngine() { Stop(); }

int ChunkEngine::Init() {
  std::string err;
  if (!blockaccess::NormalizeAndValidateDaosLayout(&impl_->cfg.daos_opts,
                                                  &err)) {
    LOG(ERROR) << "Invalid ChunkEngine DaosOptions: " << err;
    return -EINVAL;
  }
  const unsigned n = impl_->runtime->ShardCount();
  impl_->shards.resize(n);
  blockcache::RunOnAllAndWait([this](unsigned s) -> blockcache::Future<> {
    auto ss = std::make_unique<Impl::ShardState>();
    ss->shard_id = s;
    ss->InitPools(256);
    ss->batch_flush_timer.SetCallback(
        [this, s]() { impl_->OnBatchFlushTimer(s); });
    ss->punch_retry_timer.SetCallback(
        [this, s]() { impl_->DrainPendingPunches(s); });
    impl_->shards[s] = std::move(ss);
    return blockcache::MakeReadyFuture<>();
  });

  std::latch alloc_done(static_cast<ptrdiff_t>(n));
  std::atomic<int> alloc_rc{0};
  for (unsigned s = 0; s < n; ++s) {
    impl_->meta->AllocSliceId(
        4096, [this, s, &alloc_done, &alloc_rc](int rc, SliceId base,
                                                uint32_t cnt) {
          if (rc != 0) {
            int zero = 0;
            alloc_rc.compare_exchange_strong(zero, rc);
          } else {
            impl_->shards[s]->next_slice_id = base;
            impl_->shards[s]->slice_id_end = base + cnt;
          }
          alloc_done.count_down();
        });
  }
  alloc_done.wait();
  return alloc_rc.load();
}

void ChunkEngine::Stop() {
  if (!impl_ || impl_->stopping.exchange(true, std::memory_order_acq_rel)) {
    return;
  }
  if (!impl_->shards.empty()) {
    blockcache::RunOnAllAndWait([this](unsigned s) -> blockcache::Future<> {
      if (s < impl_->shards.size() && impl_->shards[s]) {
        impl_->shards[s]->batch_flush_timer.Cancel();
        impl_->shards[s]->batch_timer_armed = false;
        impl_->shards[s]->punch_retry_timer.Cancel();
        impl_->shards[s]->punch_timer_armed = false;
        impl_->shards[s]->pending_punches.clear();
        impl_->shards[s].reset();
      }
      return blockcache::MakeReadyFuture<>();
    });
    impl_->shards.clear();
  }
}

unsigned ChunkEngine::InoCoreOf(Ino ino) const noexcept {
  return impl_->InoCore(ino);
}

unsigned ChunkEngine::ChunkCoreOf(Ino ino, ChunkIdx idx) const noexcept {
  return impl_->ChunkCore(ino, idx);
}

int ChunkEngine::CreateFile(Ino ino, uint64_t initial_len) {
  std::latch done(1);
  int out_rc = 0;
  impl_->meta->CreateFile(ino, initial_len, [&](int rc, const Attr& attr) {
    out_rc = rc;
    if (rc == 0) {
      const unsigned ino_shard = impl_->InoCore(ino);
      impl_->PostToShard(ino_shard, [this, ino_shard, ino, attr, &done]() {
        auto& ss = *impl_->shards[ino_shard];
        auto& ist = impl_->GetOrCreateInodeState(ss, ino, attr.length,
                                                 attr.mtime_ns);
        ist.pub->OverwriteFromRemote(attr.length, attr.mtime_ns);
        ist.last_write_length = attr.length;
        ist.mds_confirmed_length = attr.length;
        done.count_down();
      });
    } else {
      done.count_down();
    }
  });
  done.wait();
  return out_rc;
}

void ChunkEngine::OpenAsync(Ino ino, OpenCb cb) {
  auto shared_cb = std::make_shared<OpenCb>(std::move(cb));
  impl_->meta->GetAttr(ino, [this, ino, shared_cb](int rc, const Attr& attr) {
    if (rc != 0) {
      (*shared_cb)(rc, 0);
      return;
    }
    const unsigned ino_shard = impl_->InoCore(ino);
    impl_->PostToShard(
        ino_shard, [this, ino_shard, ino, attr, shared_cb]() {
          auto& ss = *impl_->shards[ino_shard];
          auto& ist = impl_->GetOrCreateInodeState(ss, ino, attr.length,
                                                   attr.mtime_ns);
          if (ist.dirty_chunks.empty() && !ist.flush_file_inflight &&
              !ist.rollback_inflight && !ist.meta_op_active &&
              !ist.pub->ReadSnapshot().IsFenced()) {
            ist.pub->OverwriteFromRemote(attr.length, attr.mtime_ns);
            ist.last_write_length = attr.length;
            ist.mds_confirmed_length = attr.length;
          }
          (*shared_cb)(0, ist.pub->CurrentWbErrSeq());
        });
  });
}

bool ChunkEngine::TryGetCachedStat(Ino ino, Attr* out_attr) const {
  auto pub = impl_->pubs.Find(ino);
  if (!pub) return false;
  const auto snap = pub->ReadSnapshot();
  if (out_attr != nullptr) {
    out_attr->ino = ino;
    out_attr->length = snap.length;
    out_attr->mtime_ns = snap.mtime_ns;
  }
  return true;
}

void ChunkEngine::StatAsync(Ino ino, StatCb cb) {
  Attr cached{};
  if (TryGetCachedStat(ino, &cached)) {
    cb(0, cached);
    return;
  }
  impl_->meta->GetAttr(ino, std::move(cb));
}

void ChunkEngine::CloseAsync(Ino ino, uint64_t seen_wb_err_seq, OpenCb cb) {
  auto seq_holder = std::make_shared<uint64_t>(seen_wb_err_seq);
  auto shared_cb = std::make_shared<OpenCb>(std::move(cb));
  FsyncAsync(ino, seq_holder.get(),
             [this, ino, seq_holder, shared_cb](int rc) {
               if (rc != 0) {
                 (*shared_cb)(rc, *seq_holder);
                 return;
               }
               auto pub = impl_->pubs.Find(ino);
               int wrc = 0;
               if (pub) {
                 wrc = pub->CheckWbErr(seq_holder.get());
               }
               (*shared_cb)(wrc, *seq_holder);
             });
}

void ChunkEngine::AppendWriteAsync(Ino ino, const void* data, uint32_t len,
                                   WriteFlags flags, AppendWriteCb cb,
                                   IoTrace* trace) {
  if (impl_->self_fenced.load(std::memory_order_acquire)) {
    cb(-EIO, 0);
    return;
  }
  const unsigned ino_shard = impl_->InoCore(ino);
  impl_->PostToShard(
      ino_shard, [this, ino_shard, ino, data, len, flags, trace,
                  cb = std::move(cb)]() mutable {
        impl_->ExecuteAppendWriteOnShard(ino_shard, ino, data, len, flags,
                                         std::move(cb), trace);
      });
}

int ChunkEngine::Open(Ino ino, uint64_t* out_wb_err_seq) {
  std::latch done(1);
  int out_rc = 0;
  uint64_t seq = 0;
  OpenAsync(ino, [&](int rc, uint64_t s) {
    out_rc = rc;
    seq = s;
    done.count_down();
  });
  done.wait();
  if (out_rc == 0 && out_wb_err_seq != nullptr) {
    *out_wb_err_seq = seq;
  }
  return out_rc;
}

int ChunkEngine::Stat(Ino ino, Attr* out_attr) {
  Attr cached{};
  if (TryGetCachedStat(ino, &cached)) {
    if (out_attr != nullptr) *out_attr = cached;
    return 0;
  }
  std::latch done(1);
  int out_rc = 0;
  StatAsync(ino, [&](int rc, const Attr& a) {
    out_rc = rc;
    if (out_attr != nullptr) *out_attr = a;
    done.count_down();
  });
  done.wait();
  return out_rc;
}

void ChunkEngine::WriteAsync(Ino ino, uint64_t off, const void* data,
                             uint32_t len, WriteFlags flags, StatusCb cb,
                             IoTrace* trace) {
  if (impl_->self_fenced.load(std::memory_order_acquire)) {
    cb(-EIO);
    return;
  }
  if (len == 0) {
    cb(0);
    return;
  }
  const uint64_t csz = impl_->cfg.chunk_size;
  const ChunkIdx first_c = off / csz;
  const ChunkIdx last_c = (off + len - 1) / csz;

  if (first_c == last_c) {
    const uint32_t c_off = static_cast<uint32_t>(off - first_c * csz);
    const unsigned shard = impl_->ChunkCore(ino, first_c);
    impl_->PostToShard(shard, [this, shard, ino, first_c, c_off,
                               ptr = static_cast<const uint8_t*>(data), len,
                               flags, trace, cb = std::move(cb)]() mutable {
      impl_->ExecuteWriteOnShard(shard, ino, first_c, c_off, ptr, len, flags,
                                 std::move(cb), nullptr, nullptr, trace);
    });
    return;
  }

  struct SplitCtx {
    std::atomic<size_t> remaining;
    std::atomic<int> err{0};
    StatusCb cb;
  };
  const size_t nchunks = static_cast<size_t>(last_c - first_c + 1);
  auto* sctx = new SplitCtx{nchunks, 0, std::move(cb)};
  const auto* base_ptr = static_cast<const uint8_t*>(data);

  for (ChunkIdx c = first_c; c <= last_c; ++c) {
    const uint64_t c_base = c * csz;
    const uint64_t seg_s = std::max(off, c_base);
    const uint64_t seg_e = std::min(off + len, c_base + csz);
    const uint32_t c_off = static_cast<uint32_t>(seg_s - c_base);
    const uint32_t c_len = static_cast<uint32_t>(seg_e - seg_s);
    const uint8_t* ptr = base_ptr + (seg_s - off);
    const unsigned shard = impl_->ChunkCore(ino, c);

    impl_->PostToShard(
        shard, [this, shard, ino, c, c_off, ptr, c_len, flags, sctx]() {
          impl_->ExecuteWriteOnShard(
              shard, ino, c, c_off, ptr, c_len, flags, [sctx](int rc) {
                if (rc != 0) {
                  int z = 0;
                  sctx->err.compare_exchange_strong(z, rc);
                }
                if (sctx->remaining.fetch_sub(1, std::memory_order_acq_rel) ==
                    1) {
                  const int final_rc = sctx->err.load(std::memory_order_acquire);
                  auto done_cb = std::move(sctx->cb);
                  delete sctx;
                  done_cb(final_rc);
                }
              });
        });
  }
}

void ChunkEngine::ReadAsync(Ino ino, uint64_t off, void* buf, uint32_t len,
                            ReadCb cb, IoTrace* trace) {
  if (len == 0) {
    if (trace != nullptr) trace->t3_daos_done_ns = SteadyNs();
    cb(0, 0);
    return;
  }
  const uint64_t csz = impl_->cfg.chunk_size;
  const ChunkIdx req_first_c = off / csz;
  const ChunkIdx req_last_c = (off + len - 1) / csz;

  if (req_first_c == req_last_c) {
    const uint32_t c_off = static_cast<uint32_t>(off - req_first_c * csz);
    const unsigned shard = impl_->ChunkCore(ino, req_first_c);
    impl_->PostToShard(shard, [this, shard, ino, req_first_c, c_off, len,
                               dst = static_cast<uint8_t*>(buf), trace,
                               cb = std::move(cb)]() mutable {
      impl_->ExecuteReadOnShard(shard, ino, req_first_c, c_off, len, dst, 0,
                                std::move(cb), trace);
    });
    return;
  }

  auto pub = impl_->pubs.Find(ino);
  if (!pub) {
    OpenAsync(ino, [this, ino, off, buf, len, trace,
                    cb = std::move(cb)](int orc, uint64_t) mutable {
      if (orc != 0) {
        cb(orc, 0);
        return;
      }
      ReadAsync(ino, off, buf, len, std::move(cb), trace);
    });
    return;
  }
  const auto snap = pub->ReadSnapshot();
  if (off >= snap.length) {
    cb(0, 0);
    return;
  }
  const uint32_t to_read =
      static_cast<uint32_t>(std::min<uint64_t>(len, snap.length - off));
  const ChunkIdx first_c = off / csz;
  const ChunkIdx last_c = (off + to_read - 1) / csz;

  if (first_c == last_c) {
    const uint32_t c_off = static_cast<uint32_t>(off - first_c * csz);
    const unsigned shard = impl_->ChunkCore(ino, first_c);
    impl_->PostToShard(shard, [this, shard, ino, first_c, c_off, to_read,
                               dst = static_cast<uint8_t*>(buf),
                               cb = std::move(cb)]() mutable {
      impl_->ExecuteReadOnShard(shard, ino, first_c, c_off, to_read, dst, 0,
                                std::move(cb));
    });
    return;
  }

  struct ReadSplitCtx {
    std::atomic<size_t> remaining;
    std::atomic<int> err{0};
    uint32_t total_bytes;
    ReadCb cb;
  };
  const size_t nchunks = static_cast<size_t>(last_c - first_c + 1);
  auto* rctx = new ReadSplitCtx{nchunks, 0, to_read, std::move(cb)};
  auto* dst_base = static_cast<uint8_t*>(buf);

  for (ChunkIdx c = first_c; c <= last_c; ++c) {
    const uint64_t c_base = c * csz;
    const uint64_t seg_s = std::max(off, c_base);
    const uint64_t seg_e = std::min(off + to_read, c_base + csz);
    const uint32_t c_off = static_cast<uint32_t>(seg_s - c_base);
    const uint32_t c_len = static_cast<uint32_t>(seg_e - seg_s);
    uint8_t* ptr = dst_base + (seg_s - off);
    const unsigned shard = impl_->ChunkCore(ino, c);

    impl_->PostToShard(shard, [this, shard, ino, c, c_off, c_len, ptr, rctx]() {
      impl_->ExecuteReadOnShard(
          shard, ino, c, c_off, c_len, ptr, 0, [rctx](int rc, uint32_t) {
            if (rc != 0) {
              int z = 0;
              rctx->err.compare_exchange_strong(z, rc);
            }
            if (rctx->remaining.fetch_sub(1, std::memory_order_acq_rel) == 1) {
              const int final_rc = rctx->err.load(std::memory_order_acquire);
              const uint32_t bytes = final_rc == 0 ? rctx->total_bytes : 0;
              auto done_cb = std::move(rctx->cb);
              delete rctx;
              done_cb(final_rc, bytes);
            }
          });
    });
  }
}

void ChunkEngine::WriteAsyncRaw(Ino ino, uint64_t off, const void* data,
                                uint32_t len, WriteFlags flags, RawStatusCb cb,
                                void* ctx, IoTrace* trace) {
  if (impl_->self_fenced.load(std::memory_order_acquire)) {
    cb(ctx, -EIO);
    return;
  }
  if (len == 0) {
    if (trace != nullptr) trace->t3_daos_done_ns = SteadyNs();
    cb(ctx, 0);
    return;
  }
  const uint64_t csz = impl_->cfg.chunk_size;
  const ChunkIdx first_c = off / csz;
  const ChunkIdx last_c = (off + len - 1) / csz;
  if (first_c == last_c) {
    const uint32_t c_off = static_cast<uint32_t>(off - first_c * csz);
    const unsigned shard = impl_->ChunkCore(ino, first_c);
    if (blockcache::IsOnShard(shard)) {
      impl_->ExecuteWriteOnShard(shard, ino, first_c, c_off,
                                 static_cast<const uint8_t*>(data), len, flags,
                                 StatusCb{}, cb, ctx, trace);
      return;
    }
    if (impl_->stopping.load(std::memory_order_acquire)) {
      cb(ctx, -ESHUTDOWN);
      return;
    }
    auto* w = impl_->AcquireRawWork();
    w->next = nullptr;
    w->run = &Impl::RunRawIoWork;
    w->impl = impl_.get();
    w->kind = Impl::RawIoWork::Kind::kWrite;
    w->owner_shard = static_cast<uint16_t>(shard);
    w->ino = ino;
    w->chunk_idx = first_c;
    w->offset = c_off;
    w->len = len;
    w->buf = const_cast<void*>(data);
    w->wflags = flags;
    w->read_cb = nullptr;
    w->write_cb = cb;
    w->user_ctx = ctx;
    w->trace = trace;
    if (!impl_->runtime->PostWork(shard, w)) {
      impl_->ReleaseRawWork(w);
      cb(ctx, -ESHUTDOWN);
    }
    return;
  }
  WriteAsync(ino, off, data, len, flags,
             [cb, ctx](int rc) { cb(ctx, rc); }, trace);
}

void ChunkEngine::ReadAsyncRaw(Ino ino, uint64_t off, void* buf, uint32_t len,
                               RawReadCb cb, void* ctx, IoTrace* trace) {
  if (len == 0) {
    if (trace != nullptr) trace->t3_daos_done_ns = SteadyNs();
    cb(ctx, 0, 0);
    return;
  }
  const uint64_t csz = impl_->cfg.chunk_size;
  const ChunkIdx req_first_c = off / csz;
  const ChunkIdx req_last_c = (off + len - 1) / csz;
  if (req_first_c == req_last_c) {
    const uint32_t c_off = static_cast<uint32_t>(off - req_first_c * csz);
    const unsigned shard = impl_->ChunkCore(ino, req_first_c);
    if (blockcache::IsOnShard(shard)) {
      impl_->ExecuteReadOnShardRaw(shard, ino, req_first_c, c_off, len,
                                   static_cast<uint8_t*>(buf), cb, ctx, trace);
      return;
    }
    if (impl_->stopping.load(std::memory_order_acquire)) {
      cb(ctx, -ESHUTDOWN, 0);
      return;
    }
    auto* w = impl_->AcquireRawWork();
    w->next = nullptr;
    w->run = &Impl::RunRawIoWork;
    w->impl = impl_.get();
    w->kind = Impl::RawIoWork::Kind::kRead;
    w->owner_shard = static_cast<uint16_t>(shard);
    w->ino = ino;
    w->chunk_idx = req_first_c;
    w->offset = c_off;
    w->len = len;
    w->buf = buf;
    w->read_cb = cb;
    w->write_cb = nullptr;
    w->user_ctx = ctx;
    w->trace = trace;
    if (!impl_->runtime->PostWork(shard, w)) {
      impl_->ReleaseRawWork(w);
      cb(ctx, -ESHUTDOWN, 0);
    }
    return;
  }
  ReadAsync(ino, off, buf, len,
            [cb, ctx](int rc, uint32_t bytes) { cb(ctx, rc, bytes); },
            trace);
}

void ChunkEngine::FsyncAsync(Ino ino, uint64_t* seen_wb_err_seq, StatusCb cb) {
  const unsigned ino_shard = impl_->InoCore(ino);
  impl_->EnqueueToShard(
      ino_shard, [this, ino_shard, ino, seen_wb_err_seq,
                  cb = std::move(cb)]() mutable {
        impl_->ExecuteFsyncOnShard(ino_shard, ino, seen_wb_err_seq,
                                   std::move(cb));
      });
}

void ChunkEngine::TruncateAsync(Ino ino, uint64_t new_len, StatusCb cb) {
  if (impl_->self_fenced.load(std::memory_order_acquire)) {
    cb(-EIO);
    return;
  }
  const unsigned ino_shard = impl_->InoCore(ino);
  impl_->EnqueueToShard(
      ino_shard, [this, ino_shard, ino, new_len, cb = std::move(cb)]() mutable {
        impl_->ExecuteTruncateOnShard(ino_shard, ino, new_len, std::move(cb));
      });
}

void ChunkEngine::FallocateAsync(Ino ino, FallocateMode mode, uint64_t off,
                                 uint64_t len, StatusCb cb) {
  if (impl_->self_fenced.load(std::memory_order_acquire)) {
    cb(-EIO);
    return;
  }
  const unsigned ino_shard = impl_->InoCore(ino);
  impl_->EnqueueToShard(ino_shard, [this, ino_shard, ino, mode, off, len,
                                    cb = std::move(cb)]() mutable {
    impl_->ExecuteFallocateOnShard(ino_shard, ino, mode, off, len,
                                   std::move(cb));
  });
}

int ChunkEngine::Write(Ino ino, uint64_t off, const void* data, uint32_t len,
                       WriteFlags flags) {
  std::latch done(1);
  int out_rc = 0;
  WriteAsync(ino, off, data, len, flags, [&](int rc) {
    out_rc = rc;
    done.count_down();
  });
  done.wait();
  return out_rc;
}

int ChunkEngine::Read(Ino ino, uint64_t off, void* buf, uint32_t len,
                      uint32_t* out_bytes) {
  std::latch done(1);
  int out_rc = 0;
  uint32_t bytes = 0;
  ReadAsync(ino, off, buf, len, [&](int rc, uint32_t b) {
    out_rc = rc;
    bytes = b;
    done.count_down();
  });
  done.wait();
  if (out_bytes != nullptr) *out_bytes = bytes;
  return out_rc;
}

int ChunkEngine::Fsync(Ino ino, uint64_t* seen_wb_err_seq) {
  std::latch done(1);
  int out_rc = 0;
  FsyncAsync(ino, seen_wb_err_seq, [&](int rc) {
    out_rc = rc;
    done.count_down();
  });
  done.wait();
  return out_rc;
}

int ChunkEngine::Truncate(Ino ino, uint64_t new_len) {
  std::latch done(1);
  int out_rc = 0;
  TruncateAsync(ino, new_len, [&](int rc) {
    out_rc = rc;
    done.count_down();
  });
  done.wait();
  return out_rc;
}

int ChunkEngine::Fallocate(Ino ino, FallocateMode mode, uint64_t off,
                           uint64_t len) {
  std::latch done(1);
  int out_rc = 0;
  FallocateAsync(ino, mode, off, len, [&](int rc) {
    out_rc = rc;
    done.count_down();
  });
  done.wait();
  return out_rc;
}

int ChunkEngine::Close(Ino ino, uint64_t* seen_wb_err_seq) {
  const int rc = Fsync(ino, seen_wb_err_seq);
  if (rc != 0) {
    return rc;
  }
  auto pub = impl_->pubs.Find(ino);
  if (pub && seen_wb_err_seq != nullptr) {
    return pub->CheckWbErr(seen_wb_err_seq);
  }
  return 0;
}

void ChunkEngine::SetSelfFenced(bool fenced) {
  impl_->self_fenced.store(fenced, std::memory_order_release);
}

bool ChunkEngine::IsSelfFenced() const {
  return impl_->self_fenced.load(std::memory_order_acquire);
}

void ChunkEngine::MarkAllUncommittedLostEio() {
  if (impl_->stopping.load(std::memory_order_acquire)) {
    return;
  }
  blockcache::RunOnAllAndWait([this](unsigned s) -> blockcache::Future<> {
    auto& sh = *impl_->shards[s];
    sh.next_slice_id = 0;
    sh.slice_id_end = 0;

    for (auto& [ino, ist] : sh.inodes) {
      (void)ino;
      if (!ist.dirty_chunks.empty() && ist.pub) {
        ist.pub->RecordWbErr(-EIO);
        ist.dirty_chunks.clear();
      }
    }

    for (auto& [key, cs] : sh.chunks) {
      (void)key;
      const bool had_pending = !cs.commit_q.empty() || cs.writeslice_inflight;
      if (had_pending && cs.pub) {
        cs.pub->RecordWbErr(-EIO);
      }
      for (auto& ps : cs.commit_q) {
        if (ps.has_direct_cb) {
          ps.has_direct_cb = false;
          if (ps.raw_direct_cb != nullptr) {
            ps.raw_direct_cb(ps.raw_direct_ctx, -EIO);
          } else if (ps.direct_cb) {
            ps.direct_cb(-EIO);
          }
        }
        for (auto& w : ps.sync_waiters) {
          if (w) w(-EIO);
        }
      }
      cs.commit_q.clear();
      cs.writeslice_inflight = false;
      cs.inflight_batch = InflightWriteBatch{};

      auto flush_waiters = std::move(cs.flush_waiters);
      cs.flush_waiters.clear();
      for (auto& fw : flush_waiters) {
        if (fw.second) fw.second(-EIO);
      }

      auto fence_waiters = std::move(cs.fence_waiters);
      cs.fence_waiters.clear();
      for (auto& fn : fence_waiters) {
        if (fn) fn(-EIO);
      }
    }
    return blockcache::MakeReadyFuture<>();
  });
}

void ChunkEngine::InvalidateLocalCachesForTest(Ino ino) {
  blockcache::RunOnAllAndWait([this, ino](unsigned s) -> blockcache::Future<> {
    auto& sh = *impl_->shards[s];
    sh.inodes.erase(ino);
    auto ic_it = sh.ino_chunks.find(ino);
    if (ic_it != sh.ino_chunks.end()) {
      for (ChunkIdx cidx : ic_it->second) {
        sh.chunks.erase(ChunkKey{ino, cidx});
      }
      sh.ino_chunks.erase(ic_it);
    }
    return blockcache::MakeReadyFuture<>();
  });
  impl_->pubs.Erase(ino);
}

std::vector<ChunkEngine::ShardOpStats> ChunkEngine::GetAndResetShardStats(
    bool reset) {
  std::vector<ShardOpStats> out(impl_->shards.size());
  if (impl_->stopping.load(std::memory_order_acquire)) {
    return out;
  }
  blockcache::RunOnAllAndWait([this, reset, &out](unsigned s) -> blockcache::Future<> {
    auto& sh = *impl_->shards[s];
    out[s].shard_id = s;
    out[s].read_ops = sh.read_ops;
    out[s].write_ops = sh.write_ops;
    out[s].writeslice_rpcs = sh.writeslice_rpcs;
    out[s].writeslice_slices = sh.writeslice_slices;
    if (reset) {
      sh.read_ops = 0;
      sh.write_ops = 0;
      sh.writeslice_rpcs = 0;
      sh.writeslice_slices = 0;
    }
    return blockcache::MakeReadyFuture<>();
  });
  return out;
}

void ChunkEngine::SetNowMsForTest(uint64_t now_ms) {
  const uint64_t base = SteadyMs();
  impl_->sim_clock_offset_ms.store(now_ms > base ? (now_ms - base) : 0,
                                   std::memory_order_release);
}

void ChunkEngine::AdvanceNowMsForTest(uint64_t delta_ms) {
  impl_->sim_clock_offset_ms.fetch_add(delta_ms, std::memory_order_acq_rel);
}

uint64_t ChunkEngine::NowMs() const { return impl_->NowMs(); }

}  // namespace sn
}  // namespace client
}  // namespace dingofs
