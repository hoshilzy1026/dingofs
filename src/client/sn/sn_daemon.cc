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

#include "client/sn/sn_daemon.h"

#include <fcntl.h>
#include <glog/logging.h>
#include <pthread.h>
#include <sched.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <cstring>
#include <deque>
#include <list>
#include <mutex>
#include <unordered_map>
#include <vector>

#include "blockcache/utils/cpu.h"
#include "client/sn/shm_channel.h"

namespace dingofs {
namespace client {
namespace sn {

namespace {

uint64_t SteadyNs() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

class LatencyCollector {
 public:
  struct Sample {
    uint64_t sdk_to_pop{0};
    uint64_t pop_to_shard{0};
    uint64_t shard_to_daos{0};
    uint64_t daos_to_cqe{0};
    uint64_t daemon_total{0};
  };

  void Record(const IoTrace& t) {
    auto& seen_cnt = t.is_write ? write_seen_ : read_seen_;
    const uint64_t idx = seen_cnt.fetch_add(1, std::memory_order_relaxed);
    if (idx >= 4096 && (idx & 63ULL) != 0ULL) {
      return;
    }
    auto diff = [](uint64_t a, uint64_t b) -> uint64_t {
      return (a > 0 && b >= a) ? (b - a) : 0;
    };
    Sample s;
    s.sdk_to_pop = diff(t.t0_sdk_ns, t.t1_pop_ns);
    s.pop_to_shard = diff(t.t1_pop_ns, t.t2_shard_ns);
    s.shard_to_daos = diff(t.t2_shard_ns, t.t3_daos_done_ns);
    s.daos_to_cqe = diff(t.t3_daos_done_ns, t.t4_cqe_ns);
    s.daemon_total = diff(t.t1_pop_ns, t.t4_cqe_ns);
    std::lock_guard<std::mutex> lk(mu_);
    auto& vec = t.is_write ? writes_ : reads_;
    if (vec.size() < 200000) {
      vec.push_back(s);
    }
  }

  void Reset() {
    read_seen_.store(0, std::memory_order_relaxed);
    write_seen_.store(0, std::memory_order_relaxed);
    std::lock_guard<std::mutex> lk(mu_);
    reads_.clear();
    writes_.clear();
  }

  void DumpAndReset(const char* tag) {
    std::vector<Sample> r, w;
    {
      std::lock_guard<std::mutex> lk(mu_);
      r.swap(reads_);
      w.swap(writes_);
    }
    DumpOp(tag, "READ", r);
    DumpOp(tag, "WRITE", w);
  }

 private:
  static void DumpStage(const char* stage, std::vector<uint64_t>& vals) {
    if (vals.empty()) return;
    std::sort(vals.begin(), vals.end());
    double sum = 0.0;
    for (uint64_t v : vals) sum += static_cast<double>(v);
    auto pct = [&](double q) -> double {
      size_t idx = static_cast<size_t>(q * static_cast<double>(vals.size() - 1));
      return static_cast<double>(vals[idx]) / 1000.0;
    };
    const double avg = sum / static_cast<double>(vals.size()) / 1000.0;
    std::fprintf(stderr,
                 "DAEMON_TRACE stage=%s n=%zu avg_us=%.2f p50_us=%.2f "
                 "p95_us=%.2f p99_us=%.2f\n",
                 stage, vals.size(), avg, pct(0.50), pct(0.95), pct(0.99));
    std::fflush(stderr);
    LOG(WARNING) << "DAEMON_TRACE stage=" << stage << " n=" << vals.size()
                 << " avg_us=" << avg << " p50_us=" << pct(0.50)
                 << " p95_us=" << pct(0.95) << " p99_us=" << pct(0.99);
  }

  static void DumpOp(const char* tag, const char* op,
                     const std::vector<Sample>& samples) {
    if (samples.empty()) return;
    std::fprintf(stderr, "=== DAEMON_TRACE_BEGIN tag=%s op=%s n=%zu ===\n",
                 tag, op, samples.size());
    std::vector<uint64_t> a, b, c, d, tot;
    a.reserve(samples.size());
    b.reserve(samples.size());
    c.reserve(samples.size());
    d.reserve(samples.size());
    tot.reserve(samples.size());
    for (const auto& s : samples) {
      a.push_back(s.sdk_to_pop);
      b.push_back(s.pop_to_shard);
      c.push_back(s.shard_to_daos);
      d.push_back(s.daos_to_cqe);
      tot.push_back(s.daemon_total);
    }
    DumpStage("1_sdk_to_pop", a);
    DumpStage("2_pop_to_shard", b);
    DumpStage("3_shard_to_daos", c);
    DumpStage("4_daos_to_cqe", d);
    DumpStage("daemon_total", tot);
  }

  std::atomic<uint64_t> read_seen_{0};
  std::atomic<uint64_t> write_seen_{0};
  std::mutex mu_;
  std::vector<Sample> reads_;
  std::vector<Sample> writes_;
};

struct Session {
  uint64_t id{0};
  int conn_fd{-1};
  int sq_efd{-1};
  int cq_efd{-1};
  PeerCred cred;

  MappedShmRegion ring_region;
  ControlRingMem* ring{nullptr};

  static constexpr uint32_t kMaxSessionSegments = 64;
  struct SegmentSlot {
    void* addr{nullptr};
    size_t size{0};
  };
  std::mutex seg_mu;
  std::array<std::unique_ptr<MappedShmRegion>, kMaxSessionSegments> segments;
  std::array<SegmentSlot, kMaxSessionSegments> seg_pub{};
  std::atomic<uint32_t> segment_count{0};

  uint32_t shadow_sq_head{0};
  std::mutex cq_mu;
  uint32_t shadow_cq_tail{0};
  std::deque<Cqe> pending_cqes;
  std::atomic<bool> has_pending_cqes{false};

  struct OpenHandle {
    uint32_t fd{0};
    Ino ino{0};
    uint16_t flags{0};
    uint64_t seen_wb_err_seq{0};
    uint64_t mds_session_id{0};
  };
  std::mutex fd_mu;
  uint32_t next_fd{3};
  std::unordered_map<uint32_t, OpenHandle> fds;

  static constexpr uint64_t kDrainingBit = (1ULL << 63);
  std::atomic<uint64_t> inflight_state{0};

  bool IsDraining() const noexcept {
    return (inflight_state.load(std::memory_order_acquire) & kDrainingBit) != 0;
  }

  int AddSegment(std::unique_ptr<MappedShmRegion> seg,
                 uint32_t expected_pool_id, uint32_t* out_id) {
    std::lock_guard<std::mutex> lock(seg_mu);
    const uint32_t cur = segment_count.load(std::memory_order_relaxed);
    if (expected_pool_id != cur) {
      return -EINVAL;
    }
    if (cur >= kMaxSessionSegments) {
      return -ENOSPC;
    }
    seg_pub[cur] = SegmentSlot{seg->addr, seg->size};
    segments[cur] = std::move(seg);
    segment_count.store(cur + 1, std::memory_order_release);
    if (out_id != nullptr) {
      *out_id = cur;
    }
    return 0;
  }

  bool ResolveSlice(uint32_t pool_id, uint64_t seg_offset, uint64_t len,
                    uint8_t** out_ptr) const {
    const uint32_t cnt = segment_count.load(std::memory_order_acquire);
    if (pool_id >= cnt) return false;
    const SegmentSlot& slot = seg_pub[pool_id];
    if (slot.addr == nullptr || seg_offset > slot.size ||
        len > slot.size - seg_offset) {
      return false;
    }
    if (out_ptr != nullptr) {
      *out_ptr = static_cast<uint8_t*>(slot.addr) + seg_offset;
    }
    return true;
  }

  bool FlushPendingCqesLocked() {
    if (ring == nullptr || IsDraining() ||
        pending_cqes.empty()) {
      if (pending_cqes.empty()) {
        has_pending_cqes.store(false, std::memory_order_release);
      }
      return false;
    }
    bool pushed_any = false;
    const uint32_t head = ring->cq_head.load(std::memory_order_acquire);
    while (!pending_cqes.empty() &&
           (shadow_cq_tail - head < kShmCqCapacity)) {
      ring->cq[shadow_cq_tail % kShmCqCapacity] = pending_cqes.front();
      pending_cqes.pop_front();
      ++shadow_cq_tail;
      pushed_any = true;
    }
    if (pushed_any) {
      ring->cq_tail.store(shadow_cq_tail, std::memory_order_release);
    }
    const bool still_pending = !pending_cqes.empty();
    has_pending_cqes.store(still_pending, std::memory_order_release);
    if ((pushed_any || still_pending) &&
        ring->cq_need_wakeup.load(std::memory_order_seq_cst) != 0 &&
        cq_efd >= 0) {
      uint64_t one = 1;
      ssize_t w = ::write(cq_efd, &one, sizeof(one));
      (void)w;
    }
    return pushed_any;
  }

  bool FlushPendingCqes() {
    if (!has_pending_cqes.load(std::memory_order_acquire)) {
      return false;
    }
    std::lock_guard<std::mutex> lock(cq_mu);
    return FlushPendingCqesLocked();
  }

  void PushCqe(const Cqe& cqe) {
    if (ring == nullptr) return;
    std::lock_guard<std::mutex> lock(cq_mu);
    if (IsDraining()) return;
    FlushPendingCqesLocked();
    if (pending_cqes.empty()) {
      const uint32_t head = ring->cq_head.load(std::memory_order_acquire);
      if (shadow_cq_tail - head < kShmCqCapacity) {
        ring->cq[shadow_cq_tail % kShmCqCapacity] = cqe;
        ++shadow_cq_tail;
        ring->cq_tail.store(shadow_cq_tail, std::memory_order_release);
        if (ring->cq_need_wakeup.load(std::memory_order_seq_cst) != 0 &&
            cq_efd >= 0) {
          uint64_t one = 1;
          ssize_t w = ::write(cq_efd, &one, sizeof(one));
          (void)w;
        }
        return;
      }
    }
    pending_cqes.push_back(cqe);
    has_pending_cqes.store(true, std::memory_order_release);
    if (ring->cq_need_wakeup.load(std::memory_order_seq_cst) != 0 &&
        cq_efd >= 0) {
      uint64_t one = 1;
      ssize_t w = ::write(cq_efd, &one, sizeof(one));
      (void)w;
    }
  }

  void CloseAllFdsSync(ChunkEngine* engine, IAsyncMeta* meta) {
    std::vector<OpenHandle> copy;
    {
      std::lock_guard<std::mutex> lock(fd_mu);
      copy.reserve(fds.size());
      for (const auto& [k, v] : fds) {
        copy.push_back(v);
      }
      fds.clear();
    }
    for (auto& h : copy) {
      uint64_t seq = h.seen_wb_err_seq;
      engine->Close(h.ino, &seq);
      std::atomic<bool> done{false};
      std::mutex m;
      std::condition_variable cv;
      meta->CloseSession(h.ino, h.mds_session_id, [&](int) {
        std::lock_guard<std::mutex> lk(m);
        done.store(true, std::memory_order_release);
        cv.notify_all();
      });
      std::unique_lock<std::mutex> lk(m);
      cv.wait(lk, [&] { return done.load(std::memory_order_acquire); });
    }
  }

  void UnmapAndClose() {
    {
      std::lock_guard<std::mutex> lock(cq_mu);
      pending_cqes.clear();
      has_pending_cqes.store(false, std::memory_order_release);
      ring = nullptr;
    }
    {
      std::lock_guard<std::mutex> lock(seg_mu);
      const uint32_t cnt = segment_count.exchange(0, std::memory_order_acq_rel);
      for (uint32_t i = 0; i < cnt; ++i) {
        seg_pub[i] = SegmentSlot{};
        segments[i].reset();
      }
    }
    ring_region.Reset();
    if (sq_efd >= 0) {
      ::close(sq_efd);
      sq_efd = -1;
    }
    if (cq_efd >= 0) {
      ::close(cq_efd);
      cq_efd = -1;
    }
    if (conn_fd >= 0) {
      ::close(conn_fd);
      conn_fd = -1;
    }
  }
};

class FlockManager {
 public:
  struct Entry {
    uint64_t session_id{0};
    uint32_t fd{0};
    FlockOp op{FlockOp::kUnlock};
  };

  struct Waiter {
    uint64_t session_id{0};
    uint32_t fd{0};
    FlockOp op{FlockOp::kUnlock};
    std::function<void(int)> cb;
  };

  void RequestLock(Ino ino, uint64_t sid, uint32_t fd, FlockOp op,
                   bool nonblock, std::function<void(int)> cb) {
    std::vector<std::function<void()>> wake_fns;
    {
      std::lock_guard<std::mutex> lock(mu_);
      auto& st = locks_[ino];
      if (op == FlockOp::kUnlock) {
        EraseHolderLocked(&st.holders, sid, fd);
        DrainWaitersLocked(&st, &wake_fns);
        if (st.holders.empty() && st.waiters.empty()) {
          locks_.erase(ino);
        }
      } else if (CanGrantLocked(st.holders, sid, fd, op)) {
        UpsertHolderLocked(&st.holders, sid, fd, op);
        wake_fns.push_back([cb = std::move(cb)]() { cb(0); });
      } else if (nonblock) {
        wake_fns.push_back([cb = std::move(cb)]() { cb(-EWOULDBLOCK); });
      } else {
        st.waiters.push_back(Waiter{sid, fd, op, std::move(cb)});
      }
    }
    if (op == FlockOp::kUnlock) {
      cb(0);
    }
    for (auto& fn : wake_fns) {
      fn();
    }
  }

  void ReleaseSession(uint64_t sid) {
    std::vector<std::function<void()>> wake_fns;
    {
      std::lock_guard<std::mutex> lock(mu_);
      for (auto it = locks_.begin(); it != locks_.end();) {
        auto& st = it->second;
        st.waiters.remove_if([sid, &wake_fns](Waiter& w) {
          if (w.session_id == sid) {
            auto c = std::move(w.cb);
            wake_fns.push_back([c = std::move(c)]() { c(-ECONNRESET); });
            return true;
          }
          return false;
        });
        st.holders.erase(
            std::remove_if(st.holders.begin(), st.holders.end(),
                           [sid](const Entry& e) { return e.session_id == sid; }),
            st.holders.end());
        DrainWaitersLocked(&st, &wake_fns);
        if (st.holders.empty() && st.waiters.empty()) {
          it = locks_.erase(it);
        } else {
          ++it;
        }
      }
    }
    for (auto& fn : wake_fns) {
      fn();
    }
  }

  void ClearAllForShutdown() {
    std::vector<std::function<void()>> wake_fns;
    {
      std::lock_guard<std::mutex> lock(mu_);
      for (auto& [_, st] : locks_) {
        for (auto& w : st.waiters) {
          auto c = std::move(w.cb);
          wake_fns.push_back([c = std::move(c)]() { c(-ESHUTDOWN); });
        }
      }
      locks_.clear();
    }
    for (auto& fn : wake_fns) {
      fn();
    }
  }

 private:
  struct InodeLockState {
    std::vector<Entry> holders;
    std::list<Waiter> waiters;
  };

  static bool CanGrantLocked(const std::vector<Entry>& holders, uint64_t sid,
                             uint32_t fd, FlockOp req) {
    for (const auto& h : holders) {
      if (h.session_id == sid && h.fd == fd) continue;
      if (req == FlockOp::kExclusive || h.op == FlockOp::kExclusive) {
        return false;
      }
    }
    return true;
  }

  static void UpsertHolderLocked(std::vector<Entry>* holders, uint64_t sid,
                                 uint32_t fd, FlockOp op) {
    for (auto& h : *holders) {
      if (h.session_id == sid && h.fd == fd) {
        h.op = op;
        return;
      }
    }
    holders->push_back(Entry{sid, fd, op});
  }

  static void EraseHolderLocked(std::vector<Entry>* holders, uint64_t sid,
                                uint32_t fd) {
    holders->erase(
        std::remove_if(holders->begin(), holders->end(),
                       [sid, fd](const Entry& e) {
                         return e.session_id == sid && e.fd == fd;
                       }),
        holders->end());
  }

  static void DrainWaitersLocked(InodeLockState* st,
                                 std::vector<std::function<void()>>* wakes) {
    for (auto wit = st->waiters.begin(); wit != st->waiters.end();) {
      if (CanGrantLocked(st->holders, wit->session_id, wit->fd, wit->op)) {
        UpsertHolderLocked(&st->holders, wit->session_id, wit->fd, wit->op);
        auto c = std::move(wit->cb);
        wakes->push_back([c = std::move(c)]() { c(0); });
        wit = st->waiters.erase(wit);
      } else {
        ++wit;
      }
    }
  }

  std::mutex mu_;
  std::unordered_map<Ino, InodeLockState> locks_;
};

struct EpollTag {
  enum class Kind : uint8_t { kListen = 0, kWakeup = 1, kConn = 2, kSq = 3 };
  Kind kind{Kind::kListen};
  uint64_t session_id{0};
  int fd{-1};
};

// SPSC-acquire / MPSC-release slab pool used exclusively by sn_dispatch for
// ReadReqCtx and ZcWriteCtx without heap allocation or shared_ptr churn.
template <typename T>
class DispatchCtxPool {
 public:
  static constexpr size_t kSlabSize = 256;

  T* Acquire() {
    if (local_free_ == nullptr) {
      T* batch = returned_.exchange(nullptr, std::memory_order_acq_rel);
      if (batch != nullptr) {
        local_free_ = batch;
      } else {
        auto slab = std::make_unique<T[]>(kSlabSize);
        for (size_t i = kSlabSize; i > 0; --i) {
          T* item = &slab[i - 1];
          item->next = local_free_;
          local_free_ = item;
        }
        slabs_.push_back(std::move(slab));
      }
    }
    T* out = local_free_;
    local_free_ = out->next;
    out->next = nullptr;
    return out;
  }

  void Release(T* item) noexcept {
    T* head = returned_.load(std::memory_order_relaxed);
    do {
      item->next = head;
    } while (!returned_.compare_exchange_weak(
        head, item, std::memory_order_release, std::memory_order_relaxed));
  }

 private:
  T* local_free_{nullptr};
  std::atomic<T*> returned_{nullptr};
  std::vector<std::unique_ptr<T[]>> slabs_;
};

}  // namespace

struct SnDaemon::Impl {
  struct ReadReqCtx {
    ReadReqCtx* next{nullptr};
    Session* s{nullptr};
    Impl* impl{nullptr};
    uint64_t req_id{0};
    Ino ino{0};
    bool traced{false};
    IoTrace trace{};
  };

  struct ZcWriteCtx {
    ZcWriteCtx* next{nullptr};
    Session* s{nullptr};
    Impl* impl{nullptr};
    uint64_t req_id{0};
    Ino ino{0};
    uint64_t off{0};
    uint32_t len{0};
    bool traced{false};
    IoTrace trace{};
  };

  Config cfg;
  ChunkEngine* engine;
  IAsyncMeta* meta;
  DaemonLock lock;
  FlockManager flocks;

  int listen_fd{-1};
  int epoll_fd{-1};
  int wakeup_efd{-1};
  std::unique_ptr<EpollTag> listen_tag;
  std::unique_ptr<EpollTag> wakeup_tag;

  std::atomic<bool> stopping{false};
  std::atomic<uint64_t> next_session_id{1};
  std::atomic<uint64_t> next_mds_session_id{
      (static_cast<uint64_t>(::getpid()) << 32) | 1ULL};
  std::atomic<uint64_t> drained_sessions{0};
  std::atomic<uint64_t> rejected_sqes{0};
  std::atomic<uint32_t> test_after_pop_delay_us{0};

  mutable std::mutex sess_mu;
  std::atomic<uint64_t> sessions_epoch{1};
  std::unordered_map<uint64_t, std::shared_ptr<Session>> sessions;
  std::unordered_map<uint64_t, std::unique_ptr<EpollTag>> conn_tags;
  std::unordered_map<uint64_t, std::unique_ptr<EpollTag>> sq_tags;

  std::mutex drain_mu;
  std::condition_variable drain_cv;
  DispatchCtxPool<ReadReqCtx> read_ctx_pool;
  DispatchCtxPool<ZcWriteCtx> zc_write_ctx_pool;

  LatencyCollector trace_collector;
  std::mutex teardown_mu;
  std::vector<std::thread> teardown_threads;
  std::thread dispatch_thread;

  Impl(Config c, ChunkEngine* e, IAsyncMeta* m)
      : cfg(std::move(c)), engine(e), meta(m) {}

  void NotifyMutated(Ino ino, uint64_t off, uint64_t len) {
    if (cfg.on_inode_mutated && len > 0) {
      cfg.on_inode_mutated(ino, off, len);
    }
  }

  void NotifyInodeAsync(Ino ino, int64_t off, int64_t len,
                        std::function<void()> on_ready) {
    if (cfg.on_inode_mutated && off >= 0 && len > 0) {
      cfg.on_inode_mutated(ino, static_cast<uint64_t>(off),
                           static_cast<uint64_t>(len));
    }
    if (cfg.on_inode_mutated_async) {
      cfg.on_inode_mutated_async(ino, off, len, std::move(on_ready));
      return;
    }
    on_ready();
  }

  void NotifyEntryAsync(Ino parent, const std::string& name, Ino child_ino,
                        bool is_delete, std::function<void()> on_ready) {
    if (cfg.on_entry_mutated_async) {
      cfg.on_entry_mutated_async(parent, name, child_ino, is_delete,
                                 std::move(on_ready));
      return;
    }
    on_ready();
  }

  void AddEpollFd(int fd, uint32_t events, EpollTag* tag) {
    struct epoll_event ev {};
    ev.events = events;
    ev.data.ptr = tag;
    ::epoll_ctl(epoll_fd, EPOLL_CTL_ADD, fd, &ev);
  }

  void DelEpollFd(int fd) {
    if (fd >= 0 && epoll_fd >= 0) {
      ::epoll_ctl(epoll_fd, EPOLL_CTL_DEL, fd, nullptr);
    }
  }

  bool TryBeginSessionOp(Session* s) {
    const uint64_t prev =
        s->inflight_state.fetch_add(1, std::memory_order_acq_rel);
    if ((prev & Session::kDrainingBit) != 0) {
      EndSessionOp(s);
      return false;
    }
    return true;
  }

  void EndSessionOp(Session* s) {
    const uint64_t prev =
        s->inflight_state.fetch_sub(1, std::memory_order_acq_rel);
    if (prev == (Session::kDrainingBit | 1ULL)) {
      std::lock_guard<std::mutex> lock(drain_mu);
      drain_cv.notify_all();
    }
  }

  void DrainSessionAsync(const std::shared_ptr<Session>& s) {
    const uint64_t prev = s->inflight_state.fetch_or(
        Session::kDrainingBit, std::memory_order_acq_rel);
    if ((prev & Session::kDrainingBit) != 0) {
      return;
    }
    DelEpollFd(s->sq_efd);
    DelEpollFd(s->conn_fd);
    {
      std::lock_guard<std::mutex> lock(sess_mu);
      sessions.erase(s->id);
      conn_tags.erase(s->id);
      sq_tags.erase(s->id);
      sessions_epoch.fetch_add(1, std::memory_order_release);
    }

    std::lock_guard<std::mutex> tlock(teardown_mu);
    teardown_threads.emplace_back([this, s]() {
      {
        std::unique_lock<std::mutex> lk(drain_mu);
        drain_cv.wait(lk, [&] {
          return (s->inflight_state.load(std::memory_order_acquire) &
                  ~Session::kDrainingBit) == 0;
        });
      }
      flocks.ReleaseSession(s->id);
      s->CloseAllFdsSync(engine, meta);
      s->UnmapAndClose();
      drained_sessions.fetch_add(1, std::memory_order_acq_rel);
    });
  }

  void AcceptConnections() {
    for (;;) {
      int cfd = ::accept4(listen_fd, nullptr, nullptr, SOCK_CLOEXEC);
      if (cfd < 0) {
        if (errno == EINTR) continue;
        break;
      }
      PeerCred cred;
      if (GetPeerCreds(cfd, &cred) != 0) {
        ::close(cfd);
        continue;
      }
      UdsCtrlMsg msg{};
      std::vector<int> fds;
      if (RecvUdsCtrlMsg(cfd, &msg, &fds) != 0 ||
          msg.type != static_cast<uint32_t>(UdsCtrlType::kHello) ||
          fds.size() != 4 || msg.size == 0) {
        for (int fd : fds) ::close(fd);
        ::close(cfd);
        continue;
      }
      auto s = std::make_shared<Session>();
      s->id = next_session_id.fetch_add(1, std::memory_order_relaxed);
      s->conn_fd = cfd;
      s->cred = std::move(cred);
      const size_t ring_sz =
          ((sizeof(ControlRingMem) + 4095) / 4096) * 4096;
      if (MapReceivedMemfd(fds[0], ring_sz, false, &s->ring_region) != 0) {
        for (int fd : fds) ::close(fd);
        ::close(cfd);
        continue;
      }
      auto seg0 = std::make_unique<MappedShmRegion>();
      if (MapReceivedMemfd(fds[1], static_cast<size_t>(msg.size),
                           (msg.flags & 1U) != 0, seg0.get()) != 0) {
        ::close(fds[1]);
        ::close(fds[2]);
        ::close(fds[3]);
        s->UnmapAndClose();
        continue;
      }
      s->ring = static_cast<ControlRingMem*>(s->ring_region.addr);
      if (s->ring->magic != kShmRingMagic ||
          s->ring->sq_cap != kShmSqCapacity ||
          s->ring->cq_cap != kShmCqCapacity) {
        ::close(fds[2]);
        ::close(fds[3]);
        s->UnmapAndClose();
        continue;
      }
      s->sq_efd = fds[2];
      s->cq_efd = fds[3];
      uint32_t seg0_id = 0;
      (void)s->AddSegment(std::move(seg0), 0, &seg0_id);

      UdsCtrlMsg ack{};
      ack.type = static_cast<uint32_t>(UdsCtrlType::kHelloAck);
      ack.status = 0;
      ack.session_id = s->id;
      if (SendUdsCtrlMsg(cfd, ack, nullptr, 0) != 0) {
        s->UnmapAndClose();
        continue;
      }

      const int cur_fl = ::fcntl(cfd, F_GETFL, 0);
      if (cur_fl >= 0) {
        ::fcntl(cfd, F_SETFL, cur_fl | O_NONBLOCK);
      }

      auto ctag = std::make_unique<EpollTag>();
      ctag->kind = EpollTag::Kind::kConn;
      ctag->session_id = s->id;
      ctag->fd = cfd;
      auto stag = std::make_unique<EpollTag>();
      stag->kind = EpollTag::Kind::kSq;
      stag->session_id = s->id;
      stag->fd = s->sq_efd;

      AddEpollFd(cfd, EPOLLIN | EPOLLRDHUP | EPOLLHUP, ctag.get());
      AddEpollFd(s->sq_efd, EPOLLIN, stag.get());

      std::lock_guard<std::mutex> lock(sess_mu);
      sessions.emplace(s->id, s);
      conn_tags.emplace(s->id, std::move(ctag));
      sq_tags.emplace(s->id, std::move(stag));
      sessions_epoch.fetch_add(1, std::memory_order_release);
    }
  }

  void HandleConnControl(const std::shared_ptr<Session>& s) {
    UdsCtrlMsg msg{};
    std::vector<int> fds;
    const int rrc = RecvUdsCtrlMsg(s->conn_fd, &msg, &fds);
    if (rrc != 0) {
      for (int fd : fds) ::close(fd);
      DrainSessionAsync(s);
      return;
    }
    if (msg.type == static_cast<uint32_t>(UdsCtrlType::kAddSegment)) {
      int ack_rc = 0;
      uint32_t assigned_id = 0;
      if (fds.size() != 1 || msg.size == 0) {
        ack_rc = -EINVAL;
      } else {
        auto seg = std::make_unique<MappedShmRegion>();
        ack_rc = MapReceivedMemfd(fds[0], static_cast<size_t>(msg.size),
                                  (msg.flags & 1U) != 0, seg.get());
        if (ack_rc == 0) {
          ack_rc = s->AddSegment(std::move(seg), msg.pool_id, &assigned_id);
        }
      }
      if (ack_rc != 0) {
        for (int fd : fds) ::close(fd);
      }
      UdsCtrlMsg ack{};
      ack.type = static_cast<uint32_t>(UdsCtrlType::kAddSegmentAck);
      ack.status = ack_rc;
      ack.pool_id = assigned_id;
      if (SendUdsCtrlMsg(s->conn_fd, ack, nullptr, 0) != 0) {
        DrainSessionAsync(s);
      }
      return;
    }
    for (int fd : fds) ::close(fd);
  }

  bool DrainSessionSq(const std::shared_ptr<Session>& s) {
    bool did_work = false;
    uint32_t processed = 0;
    const uint32_t budget =
        (cfg.max_sqes_per_poll > 0) ? cfg.max_sqes_per_poll : 32U;
    ControlRingMem* ring = s->ring;
    while (processed < budget && !s->IsDraining()) {
      const uint32_t tail = ring->sq_tail.load(std::memory_order_acquire);
      const uint32_t head = s->shadow_sq_head;
      if (head == tail) break;
      if (tail - head > kShmSqCapacity) {
        rejected_sqes.fetch_add(1, std::memory_order_relaxed);
        DrainSessionAsync(s);
        return did_work;
      }
      // P1-7: Double-fetch protection: copy SQE once into daemon-private stack.
      Sqe local{};
      std::memcpy(&local, &ring->sq[head % kShmSqCapacity], sizeof(Sqe));
      std::atomic_thread_fence(std::memory_order_acquire);
      const uint32_t dly = test_after_pop_delay_us.load(std::memory_order_relaxed);
      if (dly > 0) {
        std::this_thread::sleep_for(std::chrono::microseconds(dly));
      }
      ++s->shadow_sq_head;
      ring->sq_head.store(s->shadow_sq_head, std::memory_order_release);
      did_work = true;
      ++processed;
      DispatchSqe(s, local);
    }
    return did_work;
  }

  void CompleteSimple(Session* s, uint64_t req_id, int rc, Ino ino = 0,
                      uint32_t bytes_done = 0, uint32_t fd = 0,
                      uint32_t aux32 = 0, uint64_t val64 = 0) {
    Cqe c{};
    c.req_id = req_id;
    c.status = rc;
    c.bytes_done = bytes_done;
    c.ino = ino;
    c.fd = fd;
    c.aux32 = aux32;
    c.val64 = val64;
    s->PushCqe(c);
    EndSessionOp(s);
  }

  void CompleteSimple(const std::shared_ptr<Session>& s, uint64_t req_id,
                      int rc, Ino ino = 0, uint32_t bytes_done = 0,
                      uint32_t fd = 0, uint32_t aux32 = 0,
                      uint64_t val64 = 0) {
    CompleteSimple(s.get(), req_id, rc, ino, bytes_done, fd, aux32, val64);
  }

  bool LookupOpenFd(const std::shared_ptr<Session>& s, uint32_t fd,
                    Session::OpenHandle* out) {
    std::lock_guard<std::mutex> lock(s->fd_mu);
    auto it = s->fds.find(fd);
    if (it == s->fds.end()) return false;
    *out = it->second;
    return true;
  }

  bool ReadStringFromShm(const std::shared_ptr<Session>& s, uint32_t pool_id,
                         uint64_t off, uint32_t len, std::string* out) {
    if (len > 4096) return false;
    uint8_t* ptr = nullptr;
    if (!s->ResolveSlice(pool_id, off, len, &ptr)) return false;
    out->assign(reinterpret_cast<const char*>(ptr), len);
    return true;
  }

  void DispatchSqe(const std::shared_ptr<Session>& s, const Sqe& sqe) {
    if (!TryBeginSessionOp(s.get())) {
      return;
    }
    const ShmOp op = static_cast<ShmOp>(sqe.op);
    switch (op) {
      case ShmOp::kPing: {
        if (sqe.aux32_a == 1) {
          trace_collector.DumpAndReset("PING_DUMP");
          auto st = engine->GetAndResetShardStats(true);
          uint64_t tot_r = 0, tot_w = 0;
          uint64_t tot_ws_rpcs = 0, tot_ws_slices = 0;
          uint64_t min_ops = UINT64_MAX, max_ops = 0;
          std::string per;
          for (size_t i = 0; i < st.size(); ++i) {
            const uint64_t tot = st[i].read_ops + st[i].write_ops;
            tot_r += st[i].read_ops;
            tot_w += st[i].write_ops;
            tot_ws_rpcs += st[i].writeslice_rpcs;
            tot_ws_slices += st[i].writeslice_slices;
            if (tot < min_ops) min_ops = tot;
            if (tot > max_ops) max_ops = tot;
            if (i > 0) per += ",";
            per += std::to_string(st[i].read_ops) + "/" +
                   std::to_string(st[i].write_ops);
          }
          if (min_ops == UINT64_MAX) min_ops = 0;
          const double ratio = (min_ops > 0)
                                   ? static_cast<double>(max_ops) /
                                         static_cast<double>(min_ops)
                                   : 0.0;
          const double avg_batch =
              (tot_ws_rpcs > 0)
                  ? static_cast<double>(tot_ws_slices) /
                        static_cast<double>(tot_ws_rpcs)
                  : 0.0;
          std::fprintf(stderr,
                       "SHARD_DIST read_total=%llu write_total=%llu "
                       "min=%llu max=%llu max_min_ratio=%.2f "
                       "ws_rpcs=%llu ws_slices=%llu avg_batch=%.2f "
                       "per_shard=[%s]\n",
                       static_cast<unsigned long long>(tot_r),
                       static_cast<unsigned long long>(tot_w),
                       static_cast<unsigned long long>(min_ops),
                       static_cast<unsigned long long>(max_ops), ratio,
                       static_cast<unsigned long long>(tot_ws_rpcs),
                       static_cast<unsigned long long>(tot_ws_slices),
                       avg_batch, per.c_str());
          std::fflush(stderr);
          LOG(WARNING) << "SHARD_DIST read_total=" << tot_r
                       << " write_total=" << tot_w << " min=" << min_ops
                       << " max=" << max_ops << " max_min_ratio=" << ratio
                       << " ws_rpcs=" << tot_ws_rpcs
                       << " ws_slices=" << tot_ws_slices
                       << " avg_batch=" << avg_batch
                       << " per_shard=[" << per << "]";
        } else if (sqe.aux32_a == 2) {
          trace_collector.Reset();
          (void)engine->GetAndResetShardStats(true);
        }
        CompleteSimple(s, sqe.req_id, 0);
        return;
      }
      case ShmOp::kRead: {
        Session::OpenHandle h{};
        if (!LookupOpenFd(s, sqe.fd, &h)) {
          CompleteSimple(s, sqe.req_id, -EBADF);
          return;
        }
        if ((h.flags & kSqFlagWrOnly) != 0 && (h.flags & kSqFlagRdWr) == 0) {
          CompleteSimple(s, sqe.req_id, -EBADF);
          return;
        }
        uint8_t* dst = nullptr;
        if (sqe.len > 0 &&
            !s->ResolveSlice(sqe.pool_id, sqe.seg_offset, sqe.len, &dst)) {
          rejected_sqes.fetch_add(1, std::memory_order_relaxed);
          CompleteSimple(s, sqe.req_id, -EINVAL);
          return;
        }
        ReadReqCtx* rctx = read_ctx_pool.Acquire();
        rctx->s = s.get();
        rctx->impl = this;
        rctx->req_id = sqe.req_id;
        rctx->ino = h.ino;
        rctx->traced = cfg.trace_latency;
        IoTrace* trace_ptr = nullptr;
        if (rctx->traced) {
          rctx->trace = IoTrace{};
          rctx->trace.t0_sdk_ns = sqe.aux64;
          rctx->trace.t1_pop_ns = SteadyNs();
          rctx->trace.is_write = false;
          trace_ptr = &rctx->trace;
        }
        engine->ReadAsyncRaw(
            h.ino, sqe.offset, dst, sqe.len,
            [](void* raw, int rc, uint32_t bytes) {
              auto* c = static_cast<ReadReqCtx*>(raw);
              Impl* impl = c->impl;
              Session* sess = c->s;
              const uint64_t req_id = c->req_id;
              const Ino ino = c->ino;
              uint64_t cqe_ts = 0;
              if (c->traced) {
                c->trace.t4_cqe_ns = SteadyNs();
                cqe_ts = c->trace.t4_cqe_ns;
                impl->trace_collector.Record(c->trace);
              }
              impl->read_ctx_pool.Release(c);
              impl->CompleteSimple(sess, req_id, rc, ino, bytes, 0, 0, cqe_ts);
            },
            rctx, trace_ptr);
        return;
      }
      case ShmOp::kWrite: {
        Session::OpenHandle h{};
        if (!LookupOpenFd(s, sqe.fd, &h)) {
          CompleteSimple(s, sqe.req_id, -EBADF);
          return;
        }
        if ((h.flags & (kSqFlagWrOnly | kSqFlagRdWr)) == 0) {
          CompleteSimple(s, sqe.req_id, -EBADF);
          return;
        }
        uint8_t* src = nullptr;
        if (sqe.len > 0 &&
            !s->ResolveSlice(sqe.pool_id, sqe.seg_offset, sqe.len, &src)) {
          rejected_sqes.fetch_add(1, std::memory_order_relaxed);
          CompleteSimple(s, sqe.req_id, -EINVAL);
          return;
        }
        const uint64_t write_off = sqe.offset;
        const bool is_append =
            (h.flags & kSqFlagAppend) != 0 || (sqe.flags & kSqFlagAppend) != 0;
        const bool is_direct = (sqe.flags & kSqFlagDirect) != 0;
        const bool is_sync = (sqe.flags & kSqFlagSync) != 0;

        if (is_append) {
          std::shared_ptr<std::vector<uint8_t>> buf;
          const void* payload = src;
          ChunkEngine::WriteFlags wf;
          wf.o_direct = is_direct;
          wf.o_sync = is_sync;
          wf.is_zero_copy = is_direct;
          if (!is_direct) {
            buf = std::make_shared<std::vector<uint8_t>>(src, src + sqe.len);
            payload = buf->data();
          }
          std::shared_ptr<IoTrace> trace;
          if (cfg.trace_latency) {
            trace = std::make_shared<IoTrace>();
            trace->t0_sdk_ns = sqe.aux64;
            trace->t1_pop_ns = SteadyNs();
            trace->is_write = true;
          }
          const uint32_t wlen = sqe.len;
          const Ino wino = h.ino;
          const uint64_t req_id = sqe.req_id;
          engine->AppendWriteAsync(
              wino, payload, wlen, wf,
              [this, s, buf, trace, req_id, wino, wlen](
                  int rc, uint64_t actual_off) {
                int out_rc = (rc == -kDerCsum) ? -EIO : rc;
                if (out_rc == 0) {
                  NotifyInodeAsync(
                      wino, static_cast<int64_t>(actual_off),
                      static_cast<int64_t>(wlen),
                      [this, s, trace, req_id, wino, wlen]() {
                        uint64_t cqe_ts = 0;
                        if (trace) {
                          trace->t4_cqe_ns = SteadyNs();
                          cqe_ts = trace->t4_cqe_ns;
                          trace_collector.Record(*trace);
                        }
                        CompleteSimple(s, req_id, 0, wino, wlen, 0, 0, cqe_ts);
                      });
                  return;
                }
                CompleteSimple(s, req_id, out_rc, wino, 0);
              },
              trace.get());
          return;
        }

        if (is_direct) {
          ZcWriteCtx* wctx = zc_write_ctx_pool.Acquire();
          wctx->s = s.get();
          wctx->impl = this;
          wctx->req_id = sqe.req_id;
          wctx->ino = h.ino;
          wctx->off = write_off;
          wctx->len = sqe.len;
          wctx->traced = cfg.trace_latency;
          IoTrace* trace_ptr = nullptr;
          if (wctx->traced) {
            wctx->trace = IoTrace{};
            wctx->trace.t0_sdk_ns = sqe.aux64;
            wctx->trace.t1_pop_ns = SteadyNs();
            wctx->trace.is_write = true;
            trace_ptr = &wctx->trace;
          }
          ChunkEngine::WriteFlags wf;
          wf.o_direct = true;
          wf.o_sync = is_sync;
          wf.is_zero_copy = true;
          engine->WriteAsyncRaw(
              h.ino, write_off, src, sqe.len, wf,
              [](void* raw, int rc) {
                auto* c = static_cast<ZcWriteCtx*>(raw);
                Impl* impl = c->impl;
                int out_rc = rc;
                if (out_rc == -kDerCsum) {
                  // P1-7: Client mutated zero-copy buffer mid-flight.
                  out_rc = -EIO;
                }
                if (out_rc == 0) {
                  if (!impl->cfg.on_inode_mutated_async) {
                    impl->NotifyMutated(c->ino, c->off, c->len);
                    Session* sess = c->s;
                    const uint64_t req_id = c->req_id;
                    const Ino ino = c->ino;
                    const uint32_t len = c->len;
                    uint64_t cqe_ts = 0;
                    if (c->traced) {
                      c->trace.t4_cqe_ns = SteadyNs();
                      cqe_ts = c->trace.t4_cqe_ns;
                      impl->trace_collector.Record(c->trace);
                    }
                    impl->zc_write_ctx_pool.Release(c);
                    impl->CompleteSimple(sess, req_id, 0, ino, len, 0, 0,
                                         cqe_ts);
                    return;
                  }
                  impl->NotifyInodeAsync(
                      c->ino, static_cast<int64_t>(c->off),
                      static_cast<int64_t>(c->len), [c]() {
                        Impl* impl2 = c->impl;
                        Session* sess = c->s;
                        const uint64_t req_id = c->req_id;
                        const Ino ino = c->ino;
                        const uint32_t len = c->len;
                        uint64_t cqe_ts = 0;
                        if (c->traced) {
                          c->trace.t4_cqe_ns = SteadyNs();
                          cqe_ts = c->trace.t4_cqe_ns;
                          impl2->trace_collector.Record(c->trace);
                        }
                        impl2->zc_write_ctx_pool.Release(c);
                        impl2->CompleteSimple(sess, req_id, 0, ino, len, 0, 0,
                                              cqe_ts);
                      });
                  return;
                }
                Session* sess = c->s;
                const uint64_t req_id = c->req_id;
                const Ino ino = c->ino;
                impl->zc_write_ctx_pool.Release(c);
                impl->CompleteSimple(sess, req_id, out_rc, ino, 0);
              },
              wctx, trace_ptr);
        } else {
          // P1-7: Buffered writes copy data into daemon private buffer before
          // issuing WriteAsync so client may immediately reuse its SHM buffer.
          auto buf = std::make_shared<std::vector<uint8_t>>(src, src + sqe.len);
          std::shared_ptr<IoTrace> trace;
          if (cfg.trace_latency) {
            trace = std::make_shared<IoTrace>();
            trace->t0_sdk_ns = sqe.aux64;
            trace->t1_pop_ns = SteadyNs();
            trace->is_write = true;
          }
          ChunkEngine::WriteFlags wf;
          wf.o_direct = false;
          wf.o_sync = is_sync;
          wf.is_zero_copy = false;
          const uint32_t wlen = sqe.len;
          const Ino wino = h.ino;
          const uint64_t req_id = sqe.req_id;
          engine->WriteAsync(
              wino, write_off, buf->data(), wlen, wf,
              [this, s, buf, trace, req_id, wino, write_off, wlen](int rc) {
                if (rc == 0) {
                  NotifyInodeAsync(wino, static_cast<int64_t>(write_off),
                                   static_cast<int64_t>(wlen),
                                   [this, s, trace, req_id, wino, wlen]() {
                                     uint64_t cqe_ts = 0;
                                     if (trace) {
                                       trace->t4_cqe_ns = SteadyNs();
                                       cqe_ts = trace->t4_cqe_ns;
                                       trace_collector.Record(*trace);
                                     }
                                     CompleteSimple(s, req_id, 0, wino, wlen,
                                                    0, 0, cqe_ts);
                                   });
                  return;
                }
                CompleteSimple(s, req_id, rc, wino, 0);
              },
              trace.get());
        }
        return;
      }
      case ShmOp::kFsync: {
        Session::OpenHandle h{};
        if (!LookupOpenFd(s, sqe.fd, &h)) {
          CompleteSimple(s, sqe.req_id, -EBADF);
          return;
        }
        uint64_t seq = h.seen_wb_err_seq;
        auto seq_holder = std::make_shared<uint64_t>(seq);
        const uint32_t fd_num = sqe.fd;
        const Ino ino = h.ino;
        const uint64_t req_id = sqe.req_id;
        engine->FsyncAsync(
            ino, seq_holder.get(),
            [this, s, seq_holder, fd_num, ino, req_id](int rc) {
              {
                std::lock_guard<std::mutex> lock(s->fd_mu);
                auto it = s->fds.find(fd_num);
                if (it != s->fds.end()) {
                  it->second.seen_wb_err_seq = *seq_holder;
                }
              }
              CompleteSimple(s, req_id, rc, ino);
            });
        return;
      }
      case ShmOp::kTruncate: {
        const Ino ino = sqe.ino;
        const uint64_t new_len = sqe.offset;
        const uint64_t req_id = sqe.req_id;
        meta->GetAttr(ino, [this, s, ino, new_len, req_id](int grc,
                                                           const Attr& a) {
          if (grc != 0) {
            CompleteSimple(s, req_id, grc, ino);
            return;
          }
          if (!CheckPosixAccess(a, s->cred, kAccessWrite)) {
            CompleteSimple(s, req_id, -EACCES, ino);
            return;
          }
          engine->TruncateAsync(ino, new_len,
                                [this, s, ino, new_len, req_id](int rc) {
                                  if (rc == 0) {
                                    NotifyInodeAsync(
                                        ino, static_cast<int64_t>(new_len), 0,
                                        [this, s, req_id, ino]() {
                                          CompleteSimple(s, req_id, 0, ino);
                                        });
                                    return;
                                  }
                                  CompleteSimple(s, req_id, rc, ino);
                                });
        });
        return;
      }
      case ShmOp::kFallocate: {
        Session::OpenHandle h{};
        if (!LookupOpenFd(s, sqe.fd, &h)) {
          CompleteSimple(s, sqe.req_id, -EBADF);
          return;
        }
        if ((h.flags & (kSqFlagWrOnly | kSqFlagRdWr)) == 0) {
          CompleteSimple(s, sqe.req_id, -EBADF);
          return;
        }
        const auto mode = static_cast<FallocateMode>(sqe.aux32_a);
        const Ino ino = h.ino;
        const uint64_t off = sqe.offset;
        const uint64_t len = sqe.aux64;
        const uint64_t req_id = sqe.req_id;
        engine->FallocateAsync(
            ino, mode, off, len,
            [this, s, ino, mode, off, len, req_id](int rc) {
              if (rc == 0) {
                const int64_t nlen =
                    (mode == FallocateMode::kCollapseRange)
                        ? 0
                        : static_cast<int64_t>(len > 0 ? len : 1);
                NotifyInodeAsync(ino, static_cast<int64_t>(off), nlen,
                                 [this, s, req_id, ino]() {
                                   CompleteSimple(s, req_id, 0, ino);
                                 });
                return;
              }
              CompleteSimple(s, req_id, rc, ino);
            });
        return;
      }
      case ShmOp::kStat:
      case ShmOp::kFstat: {
        Ino ino = sqe.ino;
        if (op == ShmOp::kFstat) {
          Session::OpenHandle h{};
          if (!LookupOpenFd(s, sqe.fd, &h)) {
            CompleteSimple(s, sqe.req_id, -EBADF);
            return;
          }
          ino = h.ino;
        }
        uint8_t* dst = nullptr;
        if (sqe.len < sizeof(ShmAttrWire) ||
            !s->ResolveSlice(sqe.pool_id, sqe.seg_offset, sizeof(ShmAttrWire),
                             &dst)) {
          rejected_sqes.fetch_add(1, std::memory_order_relaxed);
          CompleteSimple(s, sqe.req_id, -EINVAL);
          return;
        }
        const uint64_t req_id = sqe.req_id;
        const uint32_t pool_id = sqe.pool_id;
        const uint64_t seg_off = sqe.seg_offset;
        meta->GetAttr(ino, [this, s, ino, req_id, pool_id, seg_off](
                               int rc, const Attr& mattr) {
          Attr merged = mattr;
          if (rc == 0 && merged.type == FileType::kFile) {
            Attr eng_attr{};
            if (engine->TryGetCachedStat(ino, &eng_attr)) {
              if (eng_attr.length > merged.length ||
                  eng_attr.mtime_ns > merged.mtime_ns) {
                merged.length = eng_attr.length;
                merged.mtime_ns = std::max(merged.mtime_ns, eng_attr.mtime_ns);
              }
            }
            uint8_t* out = nullptr;
            if (!s->ResolveSlice(pool_id, seg_off, sizeof(ShmAttrWire), &out)) {
              CompleteSimple(s, req_id, -EFAULT);
              return;
            }
            EncodeAttrWire(merged, out);
          } else if (rc == 0) {
            uint8_t* out = nullptr;
            if (!s->ResolveSlice(pool_id, seg_off, sizeof(ShmAttrWire), &out)) {
              CompleteSimple(s, req_id, -EFAULT);
              return;
            }
            EncodeAttrWire(merged, out);
          }
          CompleteSimple(s, req_id, rc, ino, rc == 0 ? sizeof(ShmAttrWire) : 0);
        });
        return;
      }
      case ShmOp::kLookup: {
        std::string name;
        if (!ReadStringFromShm(s, sqe.pool_id, sqe.seg_offset, sqe.len,
                               &name)) {
          rejected_sqes.fetch_add(1, std::memory_order_relaxed);
          CompleteSimple(s, sqe.req_id, -EINVAL);
          return;
        }
        const Ino parent = sqe.ino;
        const uint64_t req_id = sqe.req_id;
        const uint32_t pool_id = sqe.pool_id;
        const uint64_t seg_off = sqe.seg_offset;
        const uint32_t out_cap = sqe.aux32_b;
        meta->GetAttr(parent, [this, s, parent, name, req_id, pool_id, seg_off,
                               out_cap](int prc, const Attr& pattr) {
          if (prc != 0) {
            CompleteSimple(s, req_id, prc);
            return;
          }
          if (!CheckPosixAccess(pattr, s->cred, kAccessExec)) {
            CompleteSimple(s, req_id, -EACCES);
            return;
          }
          meta->Lookup(parent, name,
                       [this, s, req_id, pool_id, seg_off, out_cap](
                           int rc, const Attr& attr) {
                         if (rc == 0 && out_cap >= sizeof(ShmAttrWire)) {
                           uint8_t* out = nullptr;
                           if (s->ResolveSlice(pool_id, seg_off,
                                               sizeof(ShmAttrWire), &out)) {
                             EncodeAttrWire(attr, out);
                           }
                         }
                         CompleteSimple(
                             s, req_id, rc, attr.ino,
                             rc == 0 && out_cap >= sizeof(ShmAttrWire)
                                 ? sizeof(ShmAttrWire)
                                 : 0);
                       });
        });
        return;
      }
      case ShmOp::kCreate: {
        std::string name;
        if (!ReadStringFromShm(s, sqe.pool_id, sqe.seg_offset, sqe.len,
                               &name)) {
          rejected_sqes.fetch_add(1, std::memory_order_relaxed);
          CompleteSimple(s, sqe.req_id, -EINVAL);
          return;
        }
        const Ino parent = sqe.ino;
        const uint32_t mode = sqe.aux32_a;
        const uint16_t flags = sqe.flags;
        const bool excl = (flags & kSqFlagExcl) != 0;
        const uint64_t req_id = sqe.req_id;
        const uint32_t pool_id = sqe.pool_id;
        const uint64_t seg_off = sqe.seg_offset;
        const uint32_t out_cap = sqe.aux32_b;
        meta->GetAttr(parent, [this, s, parent, name, mode, flags, excl, req_id,
                               pool_id, seg_off,
                               out_cap](int prc, const Attr& pattr) {
          if (prc != 0) {
            CompleteSimple(s, req_id, prc);
            return;
          }
          if (!CheckPosixAccess(pattr, s->cred, kAccessWrite | kAccessExec)) {
            CompleteSimple(s, req_id, -EACCES);
            return;
          }
          meta->CreateNode(
              parent, name, mode, s->cred.uid, s->cred.gid, excl,
              [this, s, parent, name, flags, req_id, pool_id, seg_off, out_cap](
                  int crc, const Attr& attr) {
                if (crc != 0) {
                  CompleteSimple(s, req_id, crc);
                  return;
                }
                const uint64_t tok = next_mds_session_id.fetch_add(
                    1, std::memory_order_relaxed);
                meta->OpenSession(attr.ino, tok,
                                  [this, s, parent, name, attr, flags, req_id,
                                   pool_id, seg_off, out_cap, tok](int orc) {
                                    if (orc != 0) {
                                      CompleteSimple(s, req_id, orc);
                                      return;
                                    }
                                    engine->OpenAsync(
                                        attr.ino,
                                        [this, s, parent, name, attr, flags,
                                         req_id, pool_id, seg_off, out_cap,
                                         tok](int eorc, uint64_t seq) {
                                          if (eorc != 0) {
                                            meta->CloseSession(attr.ino, tok,
                                                               [](int) {});
                                            CompleteSimple(s, req_id, eorc);
                                            return;
                                          }
                                          uint32_t fd_num = 0;
                                          {
                                            std::lock_guard<std::mutex> lk(
                                                s->fd_mu);
                                            fd_num = s->next_fd++;
                                            s->fds.emplace(
                                                fd_num,
                                                Session::OpenHandle{
                                                    fd_num, attr.ino, flags,
                                                    seq, tok});
                                          }
                                          if (out_cap >= sizeof(ShmAttrWire)) {
                                            uint8_t* out = nullptr;
                                            if (s->ResolveSlice(
                                                    pool_id, seg_off,
                                                    sizeof(ShmAttrWire),
                                                    &out)) {
                                              EncodeAttrWire(attr, out);
                                            }
                                          }
                                          NotifyEntryAsync(
                                              parent, name, attr.ino, false,
                                              [this, s, req_id, ino = attr.ino,
                                               fd_num, tok]() {
                                                CompleteSimple(s, req_id, 0,
                                                               ino, 0, fd_num,
                                                               0, tok);
                                              });
                                        });
                                  });
              });
        });
        return;
      }
      case ShmOp::kOpen: {
        const Ino ino = sqe.ino;
        const uint16_t flags = sqe.flags;
        const uint64_t req_id = sqe.req_id;
        const bool is_reopen =
            (flags & kSqFlagReopen) != 0 && sqe.aux64 != 0;
        const uint64_t reopen_tok = sqe.aux64;
        const uint16_t handle_flags =
            static_cast<uint16_t>(flags & ~kSqFlagReopen);
        int need = 0;
        if ((flags & kSqFlagRdOnly) != 0) need |= kAccessRead;
        if ((flags & kSqFlagWrOnly) != 0) need |= kAccessWrite;
        if ((flags & kSqFlagRdWr) != 0) need |= (kAccessRead | kAccessWrite);
        meta->GetAttr(ino, [this, s, ino, handle_flags, is_reopen, reopen_tok,
                            need, req_id](int grc, const Attr& a) {
          if (grc != 0) {
            CompleteSimple(s, req_id, grc);
            return;
          }
          if (a.type == FileType::kDir && (need & kAccessWrite) != 0) {
            CompleteSimple(s, req_id, -EISDIR);
            return;
          }
          if (!CheckPosixAccess(a, s->cred, need)) {
            CompleteSimple(s, req_id, -EACCES);
            return;
          }
          const bool use_reattach = (is_reopen && a.nlink == 0);
          const uint64_t tok =
              use_reattach
                  ? reopen_tok
                  : next_mds_session_id.fetch_add(1, std::memory_order_relaxed);
          auto after_session = [this, s, ino, handle_flags, req_id, tok](int orc) {
            if (orc != 0) {
              CompleteSimple(s, req_id, orc);
              return;
            }
            engine->OpenAsync(ino, [this, s, ino, handle_flags, req_id, tok](
                                       int eorc, uint64_t seq) {
              if (eorc != 0) {
                meta->CloseSession(ino, tok, [](int) {});
                CompleteSimple(s, req_id, eorc);
                return;
              }
              uint32_t fd_num = 0;
              {
                std::lock_guard<std::mutex> lk(s->fd_mu);
                fd_num = s->next_fd++;
                s->fds.emplace(
                    fd_num, Session::OpenHandle{
                                fd_num, ino, handle_flags, seq, tok});
              }
              CompleteSimple(s, req_id, 0, ino, 0, fd_num, 0, tok);
            });
          };
          if (use_reattach) {
            meta->ReattachOpenSession(ino, tok, std::move(after_session));
          } else {
            meta->OpenSession(ino, tok, std::move(after_session));
          }
        });
        return;
      }
      case ShmOp::kClose: {
        Session::OpenHandle h{};
        {
          std::lock_guard<std::mutex> lk(s->fd_mu);
          auto it = s->fds.find(sqe.fd);
          if (it == s->fds.end()) {
            CompleteSimple(s, sqe.req_id, -EBADF);
            return;
          }
          h = it->second;
          s->fds.erase(it);
        }
        const uint64_t req_id = sqe.req_id;
        flocks.RequestLock(h.ino, s->id, h.fd, FlockOp::kUnlock, true,
                           [](int) {});
        engine->CloseAsync(
            h.ino, h.seen_wb_err_seq,
            [this, s, req_id, h](int crc, uint64_t) {
              meta->CloseSession(h.ino, h.mds_session_id,
                                 [this, s, req_id, crc, h](int rc) {
                                   CompleteSimple(s, req_id,
                                                  crc != 0 ? crc : rc, h.ino);
                                 });
            });
        return;
      }
      case ShmOp::kMkdir: {
        std::string name;
        if (!ReadStringFromShm(s, sqe.pool_id, sqe.seg_offset, sqe.len,
                               &name)) {
          rejected_sqes.fetch_add(1, std::memory_order_relaxed);
          CompleteSimple(s, sqe.req_id, -EINVAL);
          return;
        }
        const Ino parent = sqe.ino;
        const uint32_t mode = sqe.aux32_a;
        const uint64_t req_id = sqe.req_id;
        const uint32_t pool_id = sqe.pool_id;
        const uint64_t seg_off = sqe.seg_offset;
        const uint32_t out_cap = sqe.aux32_b;
        meta->GetAttr(parent, [this, s, parent, name, mode, req_id, pool_id,
                               seg_off, out_cap](int prc, const Attr& pattr) {
          if (prc != 0) {
            CompleteSimple(s, req_id, prc);
            return;
          }
          if (!CheckPosixAccess(pattr, s->cred, kAccessWrite | kAccessExec)) {
            CompleteSimple(s, req_id, -EACCES);
            return;
          }
          meta->Mkdir(parent, name, mode, s->cred.uid, s->cred.gid,
                      [this, s, parent, name, req_id, pool_id, seg_off,
                       out_cap](int rc, const Attr& attr) {
                        if (rc == 0 && out_cap >= sizeof(ShmAttrWire)) {
                          uint8_t* out = nullptr;
                          if (s->ResolveSlice(pool_id, seg_off,
                                              sizeof(ShmAttrWire), &out)) {
                            EncodeAttrWire(attr, out);
                          }
                        }
                        if (rc == 0) {
                          NotifyEntryAsync(
                              parent, name, attr.ino, false,
                              [this, s, req_id, ino = attr.ino]() {
                                CompleteSimple(s, req_id, 0, ino);
                              });
                          return;
                        }
                        CompleteSimple(s, req_id, rc, attr.ino);
                      });
        });
        return;
      }
      case ShmOp::kRmdir:
      case ShmOp::kUnlink: {
        std::string name;
        if (!ReadStringFromShm(s, sqe.pool_id, sqe.seg_offset, sqe.len,
                               &name)) {
          rejected_sqes.fetch_add(1, std::memory_order_relaxed);
          CompleteSimple(s, sqe.req_id, -EINVAL);
          return;
        }
        const Ino parent = sqe.ino;
        const uint64_t req_id = sqe.req_id;
        meta->GetAttr(parent, [this, s, op, parent, name, req_id](
                                  int prc, const Attr& pattr) {
          if (prc != 0) {
            CompleteSimple(s, req_id, prc);
            return;
          }
          if (!CheckPosixAccess(pattr, s->cred, kAccessWrite | kAccessExec)) {
            CompleteSimple(s, req_id, -EACCES);
            return;
          }
          if (op == ShmOp::kRmdir) {
            meta->Rmdir(parent, name,
                        [this, s, parent, name, req_id](int rc) {
                          if (rc == 0) {
                            NotifyEntryAsync(
                                parent, name, 0, false,
                                [this, s, req_id]() {
                                  CompleteSimple(s, req_id, 0);
                                });
                            return;
                          }
                          CompleteSimple(s, req_id, rc);
                        });
          } else {
            meta->Unlink(parent, name,
                         [this, s, parent, name, req_id](int rc) {
                           if (rc == 0) {
                             NotifyEntryAsync(
                                 parent, name, 0, false,
                                 [this, s, req_id]() {
                                   CompleteSimple(s, req_id, 0);
                                 });
                             return;
                           }
                           CompleteSimple(s, req_id, rc);
                         });
          }
        });
        return;
      }
      case ShmOp::kRename: {
        const uint64_t total = static_cast<uint64_t>(sqe.len) + sqe.aux32_a;
        uint8_t* ptr = nullptr;
        if (sqe.len > 4096 || sqe.aux32_a > 4096 ||
            !s->ResolveSlice(sqe.pool_id, sqe.seg_offset, total, &ptr)) {
          rejected_sqes.fetch_add(1, std::memory_order_relaxed);
          CompleteSimple(s, sqe.req_id, -EINVAL);
          return;
        }
        std::string old_name(reinterpret_cast<const char*>(ptr), sqe.len);
        std::string new_name(reinterpret_cast<const char*>(ptr + sqe.len),
                             sqe.aux32_a);
        const Ino old_p = sqe.ino;
        const Ino new_p = sqe.parent2;
        const uint64_t req_id = sqe.req_id;
        meta->GetAttr(old_p, [this, s, old_p, old_name, new_p, new_name,
                              req_id](int prc, const Attr& pattr) {
          if (prc != 0) {
            CompleteSimple(s, req_id, prc);
            return;
          }
          if (!CheckPosixAccess(pattr, s->cred, kAccessWrite | kAccessExec)) {
            CompleteSimple(s, req_id, -EACCES);
            return;
          }
          meta->GetAttr(new_p, [this, s, old_p, old_name, new_p, new_name,
                                req_id](int nrc, const Attr& npattr) {
            if (nrc != 0) {
              CompleteSimple(s, req_id, nrc);
              return;
            }
            if (!CheckPosixAccess(npattr, s->cred, kAccessWrite | kAccessExec)) {
              CompleteSimple(s, req_id, -EACCES);
              return;
            }
            meta->Rename(
                old_p, old_name, new_p, new_name,
                [this, s, old_p, old_name, new_p, new_name, req_id](int rc) {
                  if (rc == 0) {
                    NotifyEntryAsync(
                        old_p, old_name, 0, false,
                        [this, s, new_p, new_name, req_id]() {
                          NotifyEntryAsync(new_p, new_name, 0, false,
                                           [this, s, req_id]() {
                                             CompleteSimple(s, req_id, 0);
                                           });
                        });
                    return;
                  }
                  CompleteSimple(s, req_id, rc);
                });
          });
        });
        return;
      }
      case ShmOp::kLink: {
        std::string new_name;
        if (!ReadStringFromShm(s, sqe.pool_id, sqe.seg_offset, sqe.len,
                               &new_name)) {
          rejected_sqes.fetch_add(1, std::memory_order_relaxed);
          CompleteSimple(s, sqe.req_id, -EINVAL);
          return;
        }
        const Ino ino = sqe.ino;
        const Ino new_p = sqe.parent2;
        const uint64_t req_id = sqe.req_id;
        const uint32_t pool_id = sqe.pool_id;
        const uint64_t seg_off = sqe.seg_offset;
        const uint32_t out_cap = sqe.aux32_b;
        meta->GetAttr(new_p, [this, s, ino, new_p, new_name, req_id, pool_id,
                              seg_off, out_cap](int prc, const Attr& npattr) {
          if (prc != 0) {
            CompleteSimple(s, req_id, prc);
            return;
          }
          if (!CheckPosixAccess(npattr, s->cred, kAccessWrite | kAccessExec)) {
            CompleteSimple(s, req_id, -EACCES);
            return;
          }
          meta->Link(ino, new_p, new_name,
                     [this, s, new_p, new_name, req_id, pool_id, seg_off,
                      out_cap](int rc, const Attr& attr) {
                       if (rc == 0 && out_cap >= sizeof(ShmAttrWire)) {
                         uint8_t* out = nullptr;
                         if (s->ResolveSlice(pool_id, seg_off,
                                             sizeof(ShmAttrWire), &out)) {
                           EncodeAttrWire(attr, out);
                         }
                       }
                       if (rc == 0) {
                         NotifyEntryAsync(
                             new_p, new_name, attr.ino, false,
                             [this, s, req_id, cino = attr.ino]() {
                               CompleteSimple(s, req_id, 0, cino);
                             });
                         return;
                       }
                       CompleteSimple(s, req_id, rc, attr.ino);
                     });
        });
        return;
      }
      case ShmOp::kSymlink: {
        const uint64_t total = static_cast<uint64_t>(sqe.len) + sqe.aux32_a;
        uint8_t* ptr = nullptr;
        if (sqe.len > 4096 || sqe.aux32_a > 4096 ||
            !s->ResolveSlice(sqe.pool_id, sqe.seg_offset, total, &ptr)) {
          rejected_sqes.fetch_add(1, std::memory_order_relaxed);
          CompleteSimple(s, sqe.req_id, -EINVAL);
          return;
        }
        std::string name(reinterpret_cast<const char*>(ptr), sqe.len);
        std::string target(reinterpret_cast<const char*>(ptr + sqe.len),
                           sqe.aux32_a);
        const Ino parent = sqe.ino;
        const uint64_t req_id = sqe.req_id;
        const uint32_t pool_id = sqe.pool_id;
        const uint64_t seg_off = sqe.seg_offset;
        const uint32_t out_cap = sqe.aux32_b;
        meta->GetAttr(parent, [this, s, parent, name, target, req_id, pool_id,
                               seg_off, out_cap](int prc, const Attr& pattr) {
          if (prc != 0) {
            CompleteSimple(s, req_id, prc);
            return;
          }
          if (!CheckPosixAccess(pattr, s->cred, kAccessWrite | kAccessExec)) {
            CompleteSimple(s, req_id, -EACCES);
            return;
          }
          meta->Symlink(
              parent, name, target, s->cred.uid, s->cred.gid,
              [this, s, parent, name, req_id, pool_id, seg_off, out_cap](
                  int rc, const Attr& attr) {
                if (rc == 0 && out_cap >= sizeof(ShmAttrWire)) {
                  uint8_t* out = nullptr;
                  if (s->ResolveSlice(pool_id, seg_off, sizeof(ShmAttrWire),
                                      &out)) {
                    EncodeAttrWire(attr, out);
                  }
                }
                if (rc == 0) {
                  NotifyEntryAsync(parent, name, attr.ino, false,
                                   [this, s, req_id, cino = attr.ino]() {
                                     CompleteSimple(s, req_id, 0, cino);
                                   });
                  return;
                }
                CompleteSimple(s, req_id, rc, attr.ino);
              });
        });
        return;
      }
      case ShmOp::kReadlink: {
        uint8_t* dst = nullptr;
        if (sqe.len == 0 ||
            !s->ResolveSlice(sqe.pool_id, sqe.seg_offset, sqe.len, &dst)) {
          rejected_sqes.fetch_add(1, std::memory_order_relaxed);
          CompleteSimple(s, sqe.req_id, -EINVAL);
          return;
        }
        const Ino ino = sqe.ino;
        const uint64_t req_id = sqe.req_id;
        const uint32_t pool_id = sqe.pool_id;
        const uint64_t seg_off = sqe.seg_offset;
        const uint32_t cap = sqe.len;
        meta->Readlink(ino, [this, s, ino, req_id, pool_id, seg_off, cap](
                                int rc, const std::string& target) {
          uint32_t copied = 0;
          if (rc == 0) {
            if (target.size() > cap) {
              rc = -ERANGE;
            } else {
              uint8_t* out = nullptr;
              if (s->ResolveSlice(pool_id, seg_off, target.size(), &out)) {
                std::memcpy(out, target.data(), target.size());
                copied = static_cast<uint32_t>(target.size());
              } else {
                rc = -EFAULT;
              }
            }
          }
          CompleteSimple(s, req_id, rc, ino, copied);
        });
        return;
      }
      case ShmOp::kReaddir: {
        uint8_t* dst = nullptr;
        if (sqe.len == 0 ||
            !s->ResolveSlice(sqe.pool_id, sqe.seg_offset, sqe.len, &dst)) {
          rejected_sqes.fetch_add(1, std::memory_order_relaxed);
          CompleteSimple(s, sqe.req_id, -EINVAL);
          return;
        }
        const Ino dir = sqe.ino;
        const uint64_t req_id = sqe.req_id;
        const uint32_t pool_id = sqe.pool_id;
        const uint64_t seg_off = sqe.seg_offset;
        const uint32_t cap = sqe.len;
        meta->GetAttr(dir, [this, s, dir, req_id, pool_id, seg_off, cap](
                               int grc, const Attr& dattr) {
          if (grc != 0) {
            CompleteSimple(s, req_id, grc);
            return;
          }
          if (!CheckPosixAccess(dattr, s->cred, kAccessRead)) {
            CompleteSimple(s, req_id, -EACCES);
            return;
          }
          meta->Readdir(dir, [this, s, dir, req_id, pool_id, seg_off, cap](
                                 int rc, const std::vector<DirEntry>& entries) {
            if (rc != 0) {
              CompleteSimple(s, req_id, rc, dir);
              return;
            }
            size_t need = 0;
            for (const auto& e : entries) {
              need += sizeof(Ino) + sizeof(uint8_t) + sizeof(uint16_t) +
                      e.name.size();
            }
            if (need > cap) {
              CompleteSimple(s, req_id, -ERANGE, dir,
                             static_cast<uint32_t>(need));
              return;
            }
            uint8_t* out = nullptr;
            if (!s->ResolveSlice(pool_id, seg_off, need, &out)) {
              CompleteSimple(s, req_id, -EFAULT, dir);
              return;
            }
            size_t off = 0;
            for (const auto& e : entries) {
              std::memcpy(out + off, &e.ino, sizeof(Ino));
              off += sizeof(Ino);
              const uint8_t t = static_cast<uint8_t>(e.type);
              out[off++] = t;
              const uint16_t nlen = static_cast<uint16_t>(e.name.size());
              std::memcpy(out + off, &nlen, sizeof(uint16_t));
              off += sizeof(uint16_t);
              std::memcpy(out + off, e.name.data(), nlen);
              off += nlen;
            }
            CompleteSimple(s, req_id, 0, dir, static_cast<uint32_t>(off), 0,
                           static_cast<uint32_t>(entries.size()));
          });
        });
        return;
      }
      case ShmOp::kSetAttr: {
        uint8_t* ptr = nullptr;
        if (sqe.len < sizeof(ShmSetAttrWire) ||
            sqe.aux32_b < sizeof(ShmAttrWire) ||
            !s->ResolveSlice(sqe.pool_id, sqe.seg_offset,
                             std::max<uint64_t>(sqe.len, sqe.aux32_b), &ptr)) {
          rejected_sqes.fetch_add(1, std::memory_order_relaxed);
          CompleteSimple(s, sqe.req_id, -EINVAL);
          return;
        }
        ShmSetAttrWire w{};
        std::memcpy(&w, ptr, sizeof(w));
        SetAttrReq req;
        req.has_mode = (w.mask & kSetAttrMode) != 0;
        req.mode = w.mode;
        req.has_uid = (w.mask & kSetAttrUid) != 0;
        req.uid = w.uid;
        req.has_gid = (w.mask & kSetAttrGid) != 0;
        req.gid = w.gid;
        req.has_size = (w.mask & kSetAttrSize) != 0;
        req.size = w.size;
        req.has_atime = (w.mask & kSetAttrAtime) != 0;
        req.atime_ns = w.atime_ns;
        req.has_mtime = (w.mask & kSetAttrMtime) != 0;
        req.mtime_ns = w.mtime_ns;

        const Ino ino = sqe.ino;
        const uint64_t req_id = sqe.req_id;
        const uint32_t pool_id = sqe.pool_id;
        const uint64_t seg_off = sqe.seg_offset;
        meta->GetAttr(ino, [this, s, ino, req, req_id, pool_id, seg_off](
                               int grc, const Attr& cur) {
          if (grc != 0) {
            CompleteSimple(s, req_id, grc, ino);
            return;
          }
          if (s->cred.uid != 0) {
            if ((req.has_uid && req.uid != cur.uid) ||
                (req.has_gid && req.gid != cur.gid &&
                 s->cred.uid != cur.uid)) {
              CompleteSimple(s, req_id, -EPERM, ino);
              return;
            }
            if ((req.has_mode || req.has_atime || req.has_mtime) &&
                s->cred.uid != cur.uid) {
              CompleteSimple(s, req_id, -EPERM, ino);
              return;
            }
            if (req.has_size && !CheckPosixAccess(cur, s->cred, kAccessWrite)) {
              CompleteSimple(s, req_id, -EACCES, ino);
              return;
            }
          }
          auto finish_meta = [this, s, ino, req, req_id, pool_id, seg_off]() {
            const int64_t n_off = req.has_size ? static_cast<int64_t>(req.size) : -1;
            SetAttrReq r2 = req;
            if (r2.has_size && !r2.has_mode && !r2.has_uid && !r2.has_gid &&
                !r2.has_atime && !r2.has_mtime) {
              meta->GetAttr(
                  ino, [this, s, ino, req_id, pool_id, seg_off, n_off](
                           int rc, const Attr& out_a) {
                    if (rc == 0) {
                      uint8_t* out = nullptr;
                      if (s->ResolveSlice(pool_id, seg_off, sizeof(ShmAttrWire),
                                          &out)) {
                        EncodeAttrWire(out_a, out);
                      }
                      NotifyInodeAsync(ino, n_off, 0, [this, s, req_id, ino]() {
                        CompleteSimple(s, req_id, 0, ino, sizeof(ShmAttrWire));
                      });
                      return;
                    }
                    CompleteSimple(s, req_id, rc, ino, 0);
                  });
              return;
            }
            r2.has_size = false;
            meta->SetAttr(
                ino, r2,
                [this, s, ino, req_id, pool_id, seg_off, n_off](
                    int rc, const Attr& out_a) {
                  if (rc == 0) {
                    uint8_t* out = nullptr;
                    if (s->ResolveSlice(pool_id, seg_off, sizeof(ShmAttrWire),
                                        &out)) {
                      EncodeAttrWire(out_a, out);
                    }
                    NotifyInodeAsync(ino, n_off, 0, [this, s, req_id, ino]() {
                      CompleteSimple(s, req_id, 0, ino, sizeof(ShmAttrWire));
                    });
                    return;
                  }
                  CompleteSimple(s, req_id, rc, ino, 0);
                });
          };
          if (req.has_size) {
            engine->TruncateAsync(ino, req.size,
                                  [this, s, ino, req_id,
                                   finish_meta](int trc) {
                                    if (trc != 0) {
                                      CompleteSimple(s, req_id, trc, ino);
                                      return;
                                    }
                                    finish_meta();
                                  });
          } else {
            finish_meta();
          }
        });
        return;
      }
      case ShmOp::kSetXattr: {
        const uint64_t total = static_cast<uint64_t>(sqe.len) + sqe.aux32_a;
        uint8_t* ptr = nullptr;
        if (sqe.len > 4096 || sqe.aux32_a > 65536 ||
            !s->ResolveSlice(sqe.pool_id, sqe.seg_offset, total, &ptr)) {
          rejected_sqes.fetch_add(1, std::memory_order_relaxed);
          CompleteSimple(s, sqe.req_id, -EINVAL);
          return;
        }
        std::string name(reinterpret_cast<const char*>(ptr), sqe.len);
        std::string val(reinterpret_cast<const char*>(ptr + sqe.len),
                        sqe.aux32_a);
        const auto xf = static_cast<XattrFlags>(sqe.aux32_b);
        const Ino ino = sqe.ino;
        const uint64_t req_id = sqe.req_id;
        meta->SetXattr(ino, name, val, xf,
                       [this, s, req_id, ino](int rc) {
                         CompleteSimple(s, req_id, rc, ino);
                       });
        return;
      }
      case ShmOp::kGetXattr: {
        std::string name;
        if (!ReadStringFromShm(s, sqe.pool_id, sqe.seg_offset, sqe.len,
                               &name)) {
          rejected_sqes.fetch_add(1, std::memory_order_relaxed);
          CompleteSimple(s, sqe.req_id, -EINVAL);
          return;
        }
        const Ino ino = sqe.ino;
        const uint64_t req_id = sqe.req_id;
        const uint32_t pool_id = sqe.pool_id;
        const uint64_t seg_off = sqe.seg_offset;
        const uint32_t cap = sqe.aux32_b;
        meta->GetXattr(ino, name,
                       [this, s, ino, req_id, pool_id, seg_off, cap](
                           int rc, const std::string& val) {
                         uint32_t copied = 0;
                         if (rc == 0) {
                           if (val.size() > cap) {
                             rc = -ERANGE;
                             copied = static_cast<uint32_t>(val.size());
                           } else {
                             uint8_t* out = nullptr;
                             if (s->ResolveSlice(pool_id, seg_off, val.size(),
                                                 &out)) {
                               std::memcpy(out, val.data(), val.size());
                               copied = static_cast<uint32_t>(val.size());
                             } else {
                               rc = -EFAULT;
                             }
                           }
                         }
                         CompleteSimple(s, req_id, rc, ino, copied);
                       });
        return;
      }
      case ShmOp::kRemoveXattr: {
        std::string name;
        if (!ReadStringFromShm(s, sqe.pool_id, sqe.seg_offset, sqe.len,
                               &name)) {
          rejected_sqes.fetch_add(1, std::memory_order_relaxed);
          CompleteSimple(s, sqe.req_id, -EINVAL);
          return;
        }
        const Ino ino = sqe.ino;
        const uint64_t req_id = sqe.req_id;
        meta->RemoveXattr(ino, name,
                          [this, s, req_id, ino](int rc) {
                            CompleteSimple(s, req_id, rc, ino);
                          });
        return;
      }
      case ShmOp::kListXattr: {
        uint8_t* dst = nullptr;
        if (sqe.len == 0 ||
            !s->ResolveSlice(sqe.pool_id, sqe.seg_offset, sqe.len, &dst)) {
          rejected_sqes.fetch_add(1, std::memory_order_relaxed);
          CompleteSimple(s, sqe.req_id, -EINVAL);
          return;
        }
        const Ino ino = sqe.ino;
        const uint64_t req_id = sqe.req_id;
        const uint32_t pool_id = sqe.pool_id;
        const uint64_t seg_off = sqe.seg_offset;
        const uint32_t cap = sqe.len;
        meta->ListXattr(
            ino, [this, s, ino, req_id, pool_id, seg_off, cap](
                     int rc, const std::vector<std::string>& names) {
              if (rc != 0) {
                CompleteSimple(s, req_id, rc, ino);
                return;
              }
              size_t need = 0;
              for (const auto& n : names) need += n.size() + 1;
              if (need > cap) {
                CompleteSimple(s, req_id, -ERANGE, ino,
                               static_cast<uint32_t>(need));
                return;
              }
              uint8_t* out = nullptr;
              if (!s->ResolveSlice(pool_id, seg_off, need, &out)) {
                CompleteSimple(s, req_id, -EFAULT, ino);
                return;
              }
              size_t off = 0;
              for (const auto& n : names) {
                std::memcpy(out + off, n.data(), n.size());
                off += n.size();
                out[off++] = '\0';
              }
              CompleteSimple(s, req_id, 0, ino, static_cast<uint32_t>(off), 0,
                             static_cast<uint32_t>(names.size()));
            });
        return;
      }
      case ShmOp::kFlock: {
        Session::OpenHandle h{};
        if (!LookupOpenFd(s, sqe.fd, &h)) {
          CompleteSimple(s, sqe.req_id, -EBADF);
          return;
        }
        const auto fop = static_cast<FlockOp>(sqe.aux32_a);
        const bool nonblock = sqe.aux32_b != 0;
        const uint64_t req_id = sqe.req_id;
        flocks.RequestLock(h.ino, s->id, h.fd, fop, nonblock,
                           [this, s, req_id, ino = h.ino](int rc) {
                             CompleteSimple(s, req_id, rc, ino);
                           });
        return;
      }
      default: {
        rejected_sqes.fetch_add(1, std::memory_order_relaxed);
        CompleteSimple(s, sqe.req_id, -ENOTSUP);
        return;
      }
    }
  }

  void DispatchLoop() {
    ::pthread_setname_np(::pthread_self(), "sn_dispatch");
    if (cfg.dispatch_cpu >= 0) {
      cpu_set_t cs;
      CPU_ZERO(&cs);
      CPU_SET(cfg.dispatch_cpu, &cs);
      (void)::pthread_setaffinity_np(::pthread_self(), sizeof(cs), &cs);
    }
    uint64_t active_until_ns = 0;
    bool had_recent_work = false;
    uint32_t idle_spin_iters = 0;
    uint64_t cached_epoch = 0;
    uint32_t epoll_poll_ticks = 0;
    std::vector<std::shared_ptr<Session>> snap;
    struct epoll_event events[64];

    while (!stopping.load(std::memory_order_acquire)) {
      if (sessions_epoch.load(std::memory_order_acquire) != cached_epoch) {
        std::lock_guard<std::mutex> lock(sess_mu);
        snap.clear();
        snap.reserve(sessions.size());
        for (const auto& [_, s] : sessions) {
          if (!s->IsDraining()) {
            snap.push_back(s);
          }
        }
        cached_epoch = sessions_epoch.load(std::memory_order_relaxed);
      }

      bool any_work = false;
      bool any_pending_cqe = false;
      for (const auto& s : snap) {
        if (s->FlushPendingCqes()) {
          any_work = true;
        }
        if (DrainSessionSq(s)) {
          any_work = true;
        }
        if (s->has_pending_cqes.load(std::memory_order_acquire)) {
          any_pending_cqe = true;
        }
      }
      if (any_work) {
        had_recent_work = true;
        idle_spin_iters = 0;
        if ((++epoll_poll_ticks & 63U) == 0U) {
          const int ne = ::epoll_wait(epoll_fd, events, 64, 0);
          for (int i = 0; i < ne; ++i) {
            HandleEpollEvent(events[i]);
          }
        }
        continue;
      }

      if (had_recent_work) {
        had_recent_work = false;
        idle_spin_iters = 0;
        active_until_ns =
            (cfg.busy_spin_us > 0)
                ? (SteadyNs() + uint64_t{cfg.busy_spin_us} * 1000ULL)
                : 0;
      }

      if (active_until_ns != 0) {
        ++idle_spin_iters;
        if ((idle_spin_iters & 31U) == 0U && SteadyNs() >= active_until_ns) {
          active_until_ns = 0;
        } else {
          blockcache::CpuRelax();
          if ((++epoll_poll_ticks & 63U) == 0U) {
            const int ne = ::epoll_wait(epoll_fd, events, 64, 0);
            for (int i = 0; i < ne; ++i) {
              HandleEpollEvent(events[i]);
            }
          }
          continue;
        }
      }

      for (const auto& s : snap) {
        s->ring->sq_need_wakeup.store(1, std::memory_order_seq_cst);
      }
      bool missed = false;
      for (const auto& s : snap) {
        if (s->shadow_sq_head !=
            s->ring->sq_tail.load(std::memory_order_acquire)) {
          missed = true;
          break;
        }
      }
      if (missed) {
        for (const auto& s : snap) {
          s->ring->sq_need_wakeup.store(0, std::memory_order_relaxed);
        }
        continue;
      }

      const int ne =
          ::epoll_wait(epoll_fd, events, 64, any_pending_cqe ? 1 : 10);
      for (const auto& s : snap) {
        s->ring->sq_need_wakeup.store(0, std::memory_order_relaxed);
      }
      for (int i = 0; i < ne; ++i) {
        HandleEpollEvent(events[i]);
      }
    }
  }

  void HandleEpollEvent(const struct epoll_event& ev) {
    auto* tag = static_cast<EpollTag*>(ev.data.ptr);
    if (tag == nullptr) return;
    switch (tag->kind) {
      case EpollTag::Kind::kListen:
        AcceptConnections();
        break;
      case EpollTag::Kind::kWakeup: {
        uint64_t v = 0;
        while (::read(wakeup_efd, &v, sizeof(v)) > 0) {
        }
        break;
      }
      case EpollTag::Kind::kConn: {
        std::shared_ptr<Session> s;
        {
          std::lock_guard<std::mutex> lock(sess_mu);
          auto it = sessions.find(tag->session_id);
          if (it != sessions.end()) s = it->second;
        }
        if (!s) break;
        if ((ev.events & (EPOLLERR | EPOLLHUP | EPOLLRDHUP)) != 0) {
          DrainSessionAsync(s);
        } else if ((ev.events & EPOLLIN) != 0) {
          HandleConnControl(s);
        }
        break;
      }
      case EpollTag::Kind::kSq: {
        uint64_t v = 0;
        while (::read(tag->fd, &v, sizeof(v)) > 0) {
        }
        std::shared_ptr<Session> s;
        {
          std::lock_guard<std::mutex> lock(sess_mu);
          auto it = sessions.find(tag->session_id);
          if (it != sessions.end()) s = it->second;
        }
        if (s) {
          DrainSessionSq(s);
        }
        break;
      }
    }
  }
};

SnDaemon::SnDaemon(Config cfg, ChunkEngine* engine, IAsyncMeta* meta)
    : impl_(std::make_unique<Impl>(std::move(cfg), engine, meta)) {}

SnDaemon::~SnDaemon() { Stop(); }

int SnDaemon::Start() {
  if (running_.load(std::memory_order_acquire)) {
    return 0;
  }
  if (impl_->engine == nullptr || impl_->meta == nullptr ||
      impl_->cfg.uds_path.empty()) {
    return -EINVAL;
  }
  if (!impl_->cfg.lock_path.empty()) {
    const int lrc = impl_->lock.Acquire(impl_->cfg.lock_path);
    if (lrc != 0) {
      LOG(ERROR) << "Failed to acquire daemon lock " << impl_->cfg.lock_path
                 << ": " << lrc;
      return lrc;
    }
  }
  CheckFiMrCacheMonitor();

  ::unlink(impl_->cfg.uds_path.c_str());
  const int lfd =
      ::socket(AF_UNIX, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
  if (lfd < 0) {
    const int err = -errno;
    impl_->lock.Release();
    return err;
  }
  struct sockaddr_un addr {};
  addr.sun_family = AF_UNIX;
  if (impl_->cfg.uds_path.size() >= sizeof(addr.sun_path)) {
    ::close(lfd);
    impl_->lock.Release();
    return -ENAMETOOLONG;
  }
  std::snprintf(addr.sun_path, sizeof(addr.sun_path), "%s",
                impl_->cfg.uds_path.c_str());
  if (::bind(lfd, reinterpret_cast<struct sockaddr*>(&addr), sizeof(addr)) !=
          0 ||
      ::listen(lfd, 128) != 0) {
    const int err = -errno;
    ::close(lfd);
    impl_->lock.Release();
    return err;
  }

  const int ep = ::epoll_create1(EPOLL_CLOEXEC);
  const int wefd = ::eventfd(0, EFD_CLOEXEC | EFD_NONBLOCK);
  if (ep < 0 || wefd < 0) {
    const int err = -errno;
    if (ep >= 0) ::close(ep);
    if (wefd >= 0) ::close(wefd);
    ::close(lfd);
    impl_->lock.Release();
    return err;
  }

  impl_->listen_fd = lfd;
  impl_->epoll_fd = ep;
  impl_->wakeup_efd = wefd;
  impl_->stopping.store(false, std::memory_order_release);

  impl_->listen_tag = std::make_unique<EpollTag>();
  impl_->listen_tag->kind = EpollTag::Kind::kListen;
  impl_->listen_tag->fd = lfd;
  impl_->wakeup_tag = std::make_unique<EpollTag>();
  impl_->wakeup_tag->kind = EpollTag::Kind::kWakeup;
  impl_->wakeup_tag->fd = wefd;

  impl_->AddEpollFd(lfd, EPOLLIN, impl_->listen_tag.get());
  impl_->AddEpollFd(wefd, EPOLLIN, impl_->wakeup_tag.get());

  running_.store(true, std::memory_order_release);
  impl_->dispatch_thread = std::thread([this]() { impl_->DispatchLoop(); });
  return 0;
}

void SnDaemon::Stop() {
  if (!running_.exchange(false, std::memory_order_acq_rel)) {
    return;
  }
  impl_->stopping.store(true, std::memory_order_release);
  if (impl_->wakeup_efd >= 0) {
    uint64_t one = 1;
    ssize_t w = ::write(impl_->wakeup_efd, &one, sizeof(one));
    (void)w;
  }
  if (impl_->dispatch_thread.joinable()) {
    impl_->dispatch_thread.join();
  }
  if (impl_->cfg.trace_latency) {
    impl_->trace_collector.DumpAndReset("STOP");
  }

  impl_->flocks.ClearAllForShutdown();

  std::vector<std::shared_ptr<Session>> rem;
  {
    std::lock_guard<std::mutex> lock(impl_->sess_mu);
    for (const auto& [_, s] : impl_->sessions) {
      rem.push_back(s);
    }
  }
  for (const auto& s : rem) {
    impl_->DrainSessionAsync(s);
  }

  std::vector<std::thread> tthreads;
  {
    std::lock_guard<std::mutex> tlock(impl_->teardown_mu);
    tthreads.swap(impl_->teardown_threads);
  }
  for (auto& t : tthreads) {
    if (t.joinable()) t.join();
  }

  if (impl_->listen_fd >= 0) {
    ::close(impl_->listen_fd);
    impl_->listen_fd = -1;
  }
  if (impl_->epoll_fd >= 0) {
    ::close(impl_->epoll_fd);
    impl_->epoll_fd = -1;
  }
  if (impl_->wakeup_efd >= 0) {
    ::close(impl_->wakeup_efd);
    impl_->wakeup_efd = -1;
  }
  if (!impl_->cfg.uds_path.empty()) {
    ::unlink(impl_->cfg.uds_path.c_str());
  }
  impl_->lock.Release();
}

size_t SnDaemon::ActiveSessionCount() const {
  std::lock_guard<std::mutex> lock(impl_->sess_mu);
  return impl_->sessions.size();
}

uint64_t SnDaemon::TotalDrainedSessions() const noexcept {
  return impl_->drained_sessions.load(std::memory_order_acquire);
}

uint64_t SnDaemon::RejectedSqeCount() const noexcept {
  return impl_->rejected_sqes.load(std::memory_order_acquire);
}

void SnDaemon::SetTestAfterPopDelayUs(uint32_t us) {
  impl_->test_after_pop_delay_us.store(us, std::memory_order_relaxed);
}

}  // namespace sn
}  // namespace client
}  // namespace dingofs
