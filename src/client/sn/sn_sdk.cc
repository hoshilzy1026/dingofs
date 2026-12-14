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

#include "client/sn/sn_sdk.h"

#include <fcntl.h>
#include <poll.h>
#include <pthread.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <functional>
#include <mutex>
#include <new>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

namespace dingofs {
namespace client {
namespace sn {

namespace {

inline size_t AlignUp(size_t v, size_t align) {
  return (v + align - 1) & ~(align - 1);
}

inline uint16_t PosixFlagsToSqFlags(int posix_flags) {
  uint16_t f = 0;
  const int acc = posix_flags & O_ACCMODE;
  if (acc == O_RDONLY) f |= kSqFlagRdOnly;
  if (acc == O_WRONLY) f |= kSqFlagWrOnly;
  if (acc == O_RDWR) f |= kSqFlagRdWr;
#ifdef O_DIRECT
  if ((posix_flags & O_DIRECT) != 0) f |= kSqFlagDirect;
#endif
  if ((posix_flags & O_SYNC) != 0) f |= kSqFlagSync;
  if ((posix_flags & O_EXCL) != 0) f |= kSqFlagExcl;
  if ((posix_flags & O_APPEND) != 0) f |= kSqFlagAppend;
  if ((posix_flags & O_CREAT) != 0) f |= kSqFlagCreat;
  return f;
}

class AtforkRegistry {
 public:
  static AtforkRegistry& Instance() {
    static AtforkRegistry* inst = new AtforkRegistry();
    return *inst;
  }

  void Register(SnSdkClient* c) {
    EnsureInstalled();
    std::lock_guard<std::mutex> lk(mu_);
    clients_.insert(c);
  }

  void Unregister(SnSdkClient* c) {
    std::lock_guard<std::mutex> lk(mu_);
    clients_.erase(c);
  }

 private:
  AtforkRegistry() = default;

  void EnsureInstalled() {
    std::call_once(once_, []() {
      ::pthread_atfork(&Prepare, &Parent, &Child);
    });
  }

  static void Prepare() { Instance().mu_.lock(); }
  static void Parent() { Instance().mu_.unlock(); }
  static void Child() {
    auto& self = Instance();
    for (SnSdkClient* c : self.clients_) {
      c->NotifyForkChild();
    }
    self.mu_.unlock();
  }

  std::once_flag once_;
  std::mutex mu_;
  std::unordered_set<SnSdkClient*> clients_;
};

}  // namespace

struct SnSdkClient::Impl {
  struct FreeBlock {
    uint64_t off{0};
    uint64_t len{0};
  };

  struct ArenaSegment {
    uint32_t pool_id{0};
    MappedShmRegion region;
    std::vector<FreeBlock> free_list;
  };

  struct OpenFdEntry {
    uint32_t client_fd{0};
    uint32_t daemon_fd{0};
    Ino ino{0};
    uint16_t sq_flags{0};
    bool dead{false};
    uint64_t mds_session_token{0};
  };

  struct WaitState {
    std::mutex mu;
    std::condition_variable cv;
    bool done{false};
    bool disconnected{false};
    bool trace_cqe{false};
    uint64_t t0_ns{0};
    Cqe cqe{};
  };

  enum class OpClass {
    kIdempotentRead,
    kNonIdempotent,
  };

  Config cfg;
  mutable std::mutex conn_mu;
  std::mutex sq_mu;
  std::mutex arena_mu;
  std::mutex waiters_mu;
  std::mutex fd_mu;

  int sock_fd{-1};
  int sq_efd{-1};
  int cq_efd{-1};
  MappedShmRegion ring_region;
  ControlRingMem* ring{nullptr};
  uint64_t session_id{0};

  std::vector<std::unique_ptr<ArenaSegment>> segments;
  std::unordered_map<uint32_t, OpenFdEntry> open_fds;
  uint32_t next_client_fd{1};

  std::atomic<bool> connected{false};
  std::atomic<bool> needs_reconnect{false};
  std::atomic<bool> forked_detached{false};
  std::atomic<uint64_t> next_req_id{1};
  std::atomic<uint64_t> replay_count{0};

  bool poller_active{false};
  std::unordered_map<uint64_t, std::shared_ptr<WaitState>> waiters;
  std::mutex trace_mu;
  std::vector<uint64_t> cqe_to_sdk_samples;
  std::vector<uint64_t> e2e_samples;

  static uint64_t SteadyNs() {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(
            std::chrono::steady_clock::now().time_since_epoch())
            .count());
  }

  explicit Impl(Config c) : cfg(std::move(c)) {}

  void ResetRingHeaders(ControlRingMem* r) {
    std::memset(r, 0, sizeof(ControlRingMem));
    r->magic = kShmRingMagic;
    r->version = 1;
    r->sq_cap = kShmSqCapacity;
    r->cq_cap = kShmCqCapacity;
  }

  void DropTransportFdsLocked(bool unmap_arena) {
    connected.store(false, std::memory_order_release);
    if (sock_fd >= 0) {
      ::close(sock_fd);
      sock_fd = -1;
    }
    if (sq_efd >= 0) {
      ::close(sq_efd);
      sq_efd = -1;
    }
    if (cq_efd >= 0) {
      ::close(cq_efd);
      cq_efd = -1;
    }
    ring = nullptr;
    ring_region.Reset();
    session_id = 0;
    if (unmap_arena) {
      std::lock_guard<std::mutex> alk(arena_mu);
      segments.clear();
    }
  }

  int EstablishUdsSessionLocked() {
    if (cfg.uds_path.empty()) return -EINVAL;

    MappedShmRegion new_ring_reg;
    int rc = AllocControlRing(&new_ring_reg);
    if (rc != 0) return rc;
    auto* new_ring = static_cast<ControlRingMem*>(new_ring_reg.addr);
    ResetRingHeaders(new_ring);

    {
      std::lock_guard<std::mutex> alk(arena_mu);
      if (segments.empty()) {
        auto seg0 = std::make_unique<ArenaSegment>();
        seg0->pool_id = 0;
        const size_t seg_sz = std::max<size_t>(cfg.initial_segment_bytes, 4096);
        rc = AllocMemfdSegment(seg_sz, cfg.prefer_hugepages,
                               cfg.hugepage_reserve_pages, &seg0->region);
        if (rc != 0) return rc;
        seg0->free_list.push_back({0, seg0->region.size});
        segments.push_back(std::move(seg0));
      }
    }

    int sfd = ::socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    if (sfd < 0) return -errno;

    struct timeval tv {};
    tv.tv_sec = cfg.rpc_timeout_ms / 1000;
    tv.tv_usec = static_cast<suseconds_t>((cfg.rpc_timeout_ms % 1000) * 1000);
    ::setsockopt(sfd, SOL_SOCKET, SO_RCVTIMEO, &tv, sizeof(tv));
    ::setsockopt(sfd, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));

    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    if (cfg.uds_path.size() >= sizeof(addr.sun_path)) {
      ::close(sfd);
      return -ENAMETOOLONG;
    }
    std::memcpy(addr.sun_path, cfg.uds_path.c_str(), cfg.uds_path.size() + 1);
    if (::connect(sfd, reinterpret_cast<const sockaddr*>(&addr),
                  sizeof(addr)) != 0) {
      const int err = -errno;
      ::close(sfd);
      return err;
    }

    int sefd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    int cefd = ::eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (sefd < 0 || cefd < 0) {
      const int err = -errno;
      if (sefd >= 0) ::close(sefd);
      if (cefd >= 0) ::close(cefd);
      ::close(sfd);
      return err;
    }

    int hello_fds[4] = {};
    uint64_t seg0_sz = 0;
    uint32_t seg0_flags = 0;
    {
      std::lock_guard<std::mutex> alk(arena_mu);
      hello_fds[0] = new_ring_reg.fd;
      hello_fds[1] = segments[0]->region.fd;
      hello_fds[2] = sefd;
      hello_fds[3] = cefd;
      seg0_sz = segments[0]->region.size;
      seg0_flags = segments[0]->region.used_hugepages ? 1U : 0U;
    }

    UdsCtrlMsg hello{};
    hello.type = static_cast<uint32_t>(UdsCtrlType::kHello);
    hello.pool_id = 0;
    hello.flags = seg0_flags;
    hello.size = seg0_sz;
    rc = SendUdsCtrlMsg(sfd, hello, hello_fds, 4);
    if (rc != 0) {
      ::close(sefd);
      ::close(cefd);
      ::close(sfd);
      return rc;
    }

    UdsCtrlMsg ack{};
    rc = RecvUdsCtrlMsg(sfd, &ack, nullptr);
    if (rc != 0 ||
        ack.type != static_cast<uint32_t>(UdsCtrlType::kHelloAck) ||
        ack.status != 0) {
      ::close(sefd);
      ::close(cefd);
      ::close(sfd);
      return rc != 0 ? rc : (ack.status != 0 ? ack.status : -EPROTO);
    }

    // Re-attach any additional existing segments (pool_id >= 1) in order.
    {
      std::lock_guard<std::mutex> alk(arena_mu);
      for (size_t i = 1; i < segments.size(); ++i) {
        UdsCtrlMsg add{};
        add.type = static_cast<uint32_t>(UdsCtrlType::kAddSegment);
        add.pool_id = static_cast<uint32_t>(i);
        add.flags = segments[i]->region.used_hugepages ? 1U : 0U;
        add.size = segments[i]->region.size;
        const int fd1 = segments[i]->region.fd;
        rc = SendUdsCtrlMsg(sfd, add, &fd1, 1);
        if (rc == 0) {
          UdsCtrlMsg aack{};
          rc = RecvUdsCtrlMsg(sfd, &aack, nullptr);
          if (rc == 0 && aack.status != 0) rc = aack.status;
        }
        if (rc != 0) {
          ::close(sefd);
          ::close(cefd);
          ::close(sfd);
          return rc;
        }
      }
    }

    sock_fd = sfd;
    sq_efd = sefd;
    cq_efd = cefd;
    ring_region = std::move(new_ring_reg);
    ring = new_ring;
    session_id = ack.session_id;
    connected.store(true, std::memory_order_release);
    needs_reconnect.store(false, std::memory_order_release);
    return 0;
  }

  int SendAddSegmentLocked(uint32_t pool_id, const MappedShmRegion& reg) {
    UdsCtrlMsg add{};
    add.type = static_cast<uint32_t>(UdsCtrlType::kAddSegment);
    add.pool_id = pool_id;
    add.flags = reg.used_hugepages ? 1U : 0U;
    add.size = reg.size;
    int rc = SendUdsCtrlMsg(sock_fd, add, &reg.fd, 1);
    if (rc != 0) return rc;
    UdsCtrlMsg ack{};
    rc = RecvUdsCtrlMsg(sock_fd, &ack, nullptr);
    if (rc != 0) return rc;
    if (ack.type != static_cast<uint32_t>(UdsCtrlType::kAddSegmentAck)) {
      return -EPROTO;
    }
    return ack.status;
  }

  void MarkAllWaitersDisconnectedLocked() {
    connected.store(false, std::memory_order_release);
    needs_reconnect.store(true, std::memory_order_release);
    std::lock_guard<std::mutex> wlk(waiters_mu);
    for (auto& kv : waiters) {
      std::lock_guard<std::mutex> slk(kv.second->mu);
      kv.second->disconnected = true;
      kv.second->done = true;
      kv.second->cv.notify_all();
    }
    waiters.clear();
  }

  int EnqueueAndWaitRaw(Sqe sqe, Cqe* out_cqe) {
    if (!connected.load(std::memory_order_acquire) || ring == nullptr) {
      return -ENOTCONN;
    }

    auto ws = std::make_shared<WaitState>();
    if (cfg.trace_latency &&
        (sqe.op == static_cast<uint16_t>(ShmOp::kRead) ||
         sqe.op == static_cast<uint16_t>(ShmOp::kWrite))) {
      const uint64_t now_ns = SteadyNs();
      sqe.aux64 = now_ns;
      ws->trace_cqe = true;
      ws->t0_ns = now_ns;
    }
    {
      std::lock_guard<std::mutex> wlk(waiters_mu);
      if (sqe.req_id == 0) {
        sqe.req_id = next_req_id.fetch_add(1, std::memory_order_relaxed);
      }
      waiters[sqe.req_id] = ws;
    }

    // Push SQE into SQ ring.
    bool pushed = false;
    {
      std::lock_guard<std::mutex> slk(sq_mu);
      const auto deadline = std::chrono::steady_clock::now() +
                            std::chrono::milliseconds(cfg.rpc_timeout_ms);
      for (;;) {
        if (!connected.load(std::memory_order_acquire) || ring == nullptr) {
          break;
        }
        const uint32_t head = ring->sq_head.load(std::memory_order_acquire);
        const uint32_t tail = ring->sq_tail.load(std::memory_order_relaxed);
        if (tail - head < ring->sq_cap) {
          const uint32_t idx = tail & (ring->sq_cap - 1);
          ring->sq[idx] = sqe;
          ring->sq_tail.store(tail + 1, std::memory_order_release);
          if (ring->sq_need_wakeup.load(std::memory_order_seq_cst) != 0) {
            uint64_t one = 1;
            ssize_t wr = ::write(sq_efd, &one, sizeof(one));
            (void)wr;
          }
          pushed = true;
          break;
        }
        if (std::chrono::steady_clock::now() >= deadline) break;
        std::this_thread::yield();
      }
    }

    if (!pushed) {
      std::lock_guard<std::mutex> wlk(waiters_mu);
      waiters.erase(sqe.req_id);
      return connected.load(std::memory_order_acquire) ? -EAGAIN : -ENOTCONN;
    }

    const auto deadline = std::chrono::steady_clock::now() +
                          std::chrono::milliseconds(cfg.rpc_timeout_ms);

    // Leader-follower CQ polling.
    for (;;) {
      bool became_poller = false;
      {
        std::unique_lock<std::mutex> wlk(waiters_mu);
        {
          std::lock_guard<std::mutex> slk(ws->mu);
          if (ws->done) {
            if (ws->disconnected) return -ENOTCONN;
            if (out_cqe) *out_cqe = ws->cqe;
            return 0;
          }
        }
        if (!poller_active) {
          poller_active = true;
          became_poller = true;
        }
      }

      if (!became_poller) {
        std::unique_lock<std::mutex> slk(ws->mu);
        if (!ws->done) {
          ws->cv.wait_for(slk, std::chrono::milliseconds(5));
        }
        if (ws->done) {
          if (ws->disconnected) return -ENOTCONN;
          if (out_cqe) *out_cqe = ws->cqe;
          return 0;
        }
        if (!connected.load(std::memory_order_acquire)) {
          std::lock_guard<std::mutex> wlk(waiters_mu);
          waiters.erase(sqe.req_id);
          return -ENOTCONN;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
          std::lock_guard<std::mutex> wlk(waiters_mu);
          waiters.erase(sqe.req_id);
          return -ETIMEDOUT;
        }
        continue;
      }

      // We are the active CQ poller until our waiter finishes or times out.
      const auto spin_end = std::chrono::steady_clock::now() +
                            std::chrono::microseconds(cfg.cq_spin_us);
      bool timed_out = false;
      bool broken = false;

      for (;;) {
        DrainCqAndDispatch();
        {
          std::lock_guard<std::mutex> slk(ws->mu);
          if (ws->done) break;
        }
        if (!connected.load(std::memory_order_acquire)) {
          broken = true;
          break;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
          timed_out = true;
          break;
        }
        if (std::chrono::steady_clock::now() < spin_end) {
          continue;
        }

        // Arm cq_need_wakeup and re-check before sleeping in poll().
        ring->cq_need_wakeup.store(1, std::memory_order_seq_cst);
        if (ring->cq_head.load(std::memory_order_acquire) !=
            ring->cq_tail.load(std::memory_order_acquire)) {
          ring->cq_need_wakeup.store(0, std::memory_order_release);
          continue;
        }

        struct pollfd pfds[2] = {};
        pfds[0].fd = cq_efd;
        pfds[0].events = POLLIN;
        pfds[1].fd = sock_fd;
        pfds[1].events = POLLRDHUP | POLLHUP | POLLERR;
        const int prc = ::poll(pfds, 2, 20);
        ring->cq_need_wakeup.store(0, std::memory_order_release);

        if (pfds[0].revents & POLLIN) {
          uint64_t val = 0;
          while (::read(cq_efd, &val, sizeof(val)) > 0) {
          }
        }
        if ((prc > 0) &&
            (pfds[1].revents & (POLLHUP | POLLERR | POLLRDHUP | POLLNVAL))) {
          broken = true;
          break;
        }
      }

      if (broken) {
        MarkAllWaitersDisconnectedLocked();
      } else if (timed_out) {
        std::lock_guard<std::mutex> wlk(waiters_mu);
        waiters.erase(sqe.req_id);
      }

      // Release poller role and wake next pending waiter to take over polling.
      {
        std::lock_guard<std::mutex> wlk(waiters_mu);
        poller_active = false;
        for (auto& kv : waiters) {
          std::lock_guard<std::mutex> slk(kv.second->mu);
          kv.second->cv.notify_one();
          break;
        }
      }

      if (broken) return -ENOTCONN;
      if (timed_out) return -ETIMEDOUT;

      std::lock_guard<std::mutex> slk(ws->mu);
      if (ws->disconnected) return -ENOTCONN;
      if (out_cqe) *out_cqe = ws->cqe;
      return 0;
    }
  }

  void DrainCqAndDispatch() {
    if (!ring) return;
    uint32_t head = ring->cq_head.load(std::memory_order_acquire);
    const uint32_t tail = ring->cq_tail.load(std::memory_order_acquire);
    if (head == tail) return;

    const uint32_t mask = ring->cq_cap - 1;
    std::vector<Cqe> batch;
    batch.reserve(tail - head);
    while (head != tail) {
      batch.push_back(ring->cq[head & mask]);
      ++head;
    }
    ring->cq_head.store(head, std::memory_order_release);

    std::vector<std::pair<uint64_t, uint64_t>> trace_obs;
    {
      std::lock_guard<std::mutex> wlk(waiters_mu);
      for (const auto& cqe : batch) {
        auto it = waiters.find(cqe.req_id);
        if (it == waiters.end()) continue;
        auto ws = it->second;
        waiters.erase(it);
        if (ws->trace_cqe && cqe.val64 != 0) {
          const uint64_t t5 = SteadyNs();
          const uint64_t c2s = (t5 >= cqe.val64) ? (t5 - cqe.val64) : 0;
          const uint64_t e2e = (t5 >= ws->t0_ns) ? (t5 - ws->t0_ns) : 0;
          trace_obs.emplace_back(c2s, e2e);
        }
        std::lock_guard<std::mutex> slk(ws->mu);
        ws->cqe = cqe;
        ws->done = true;
        ws->cv.notify_all();
      }
    }
    if (!trace_obs.empty()) {
      std::lock_guard<std::mutex> tlk(trace_mu);
      for (const auto& p : trace_obs) {
        if (cqe_to_sdk_samples.size() < 200000) {
          cqe_to_sdk_samples.push_back(p.first);
          e2e_samples.push_back(p.second);
        }
      }
    }
  }

  int ReconnectAndRestoreFdsLocked(bool is_fork_child) {
    if (is_fork_child) {
      DropTransportFdsLocked(/*unmap_arena=*/true);
    } else {
      DropTransportFdsLocked(/*unmap_arena=*/false);
    }

    int rc = EstablishUdsSessionLocked();
    if (rc != 0) return rc;

    std::vector<std::pair<uint32_t, OpenFdEntry>> snapshot;
    {
      std::lock_guard<std::mutex> flk(fd_mu);
      for (const auto& kv : open_fds) {
        if (!kv.second.dead) snapshot.push_back(kv);
      }
    }

    for (auto& kv : snapshot) {
      Sqe sqe{};
      sqe.op = static_cast<uint16_t>(ShmOp::kOpen);
      sqe.ino = kv.second.ino;
      sqe.flags = static_cast<uint16_t>(kv.second.sq_flags | kSqFlagReopen);
      sqe.aux64 = kv.second.mds_session_token;
      Cqe cqe{};
      const int orc = EnqueueAndWaitRaw(sqe, &cqe);
      std::lock_guard<std::mutex> flk(fd_mu);
      auto it = open_fds.find(kv.first);
      if (it != open_fds.end()) {
        if (orc == 0 && cqe.status == 0) {
          it->second.daemon_fd = cqe.fd;
          it->second.mds_session_token = cqe.val64;
        } else {
          it->second.dead = true;
        }
      }
    }
    return 0;
  }

  int EnsureReadyForCall() {
    if (forked_detached.load(std::memory_order_acquire) ||
        !connected.load(std::memory_order_acquire) ||
        needs_reconnect.load(std::memory_order_acquire)) {
      std::lock_guard<std::mutex> lk(conn_mu);
      const bool is_fork =
          forked_detached.exchange(false, std::memory_order_acq_rel);
      if (is_fork) {
        return ReconnectAndRestoreFdsLocked(/*is_fork_child=*/true);
      }
      if (!connected.load(std::memory_order_acquire) ||
          needs_reconnect.load(std::memory_order_acquire)) {
        if (sock_fd < 0 && segments.empty() && open_fds.empty()) {
          return EstablishUdsSessionLocked();
        }
        return ReconnectAndRestoreFdsLocked(/*is_fork_child=*/false);
      }
    }
    return 0;
  }

  bool TranslateFd(uint32_t client_fd, uint32_t* out_daemon_fd,
                   uint16_t* out_flags = nullptr) {
    std::lock_guard<std::mutex> flk(fd_mu);
    auto it = open_fds.find(client_fd);
    if (it == open_fds.end() || it->second.dead) return false;
    *out_daemon_fd = it->second.daemon_fd;
    if (out_flags) *out_flags = it->second.sq_flags;
    return true;
  }

  template <typename BuildSqeFn>
  int CallOp(OpClass op_class, BuildSqeFn&& build_sqe, Cqe* out_cqe) {
    int rrc = EnsureReadyForCall();
    if (rrc != 0) return rrc;

    Sqe sqe{};
    int brc = build_sqe(&sqe);
    if (brc != 0) return brc;

    Cqe cqe{};
    int rc = EnqueueAndWaitRaw(sqe, &cqe);
    if (rc == 0) {
      if (out_cqe) *out_cqe = cqe;
      return cqe.status;
    }

    if (rc == -ENOTCONN) {
      if (op_class != OpClass::kIdempotentRead) {
        // N7: NEVER replay direct/append writes or non-idempotent ops.
        needs_reconnect.store(true, std::memory_order_release);
        return -EIO;
      }
      // Strictly idempotent read-only op: reconnect, restore fds, replay once.
      {
        std::lock_guard<std::mutex> lk(conn_mu);
        rrc = ReconnectAndRestoreFdsLocked(/*is_fork_child=*/false);
        if (rrc != 0) return -EIO;
      }
      Sqe retry_sqe{};
      brc = build_sqe(&retry_sqe);
      if (brc != 0) return brc;
      retry_sqe.req_id = 0;  // assign fresh req_id on new ring
      rc = EnqueueAndWaitRaw(retry_sqe, &cqe);
      if (rc == 0) {
        replay_count.fetch_add(1, std::memory_order_relaxed);
        if (out_cqe) *out_cqe = cqe;
        return cqe.status;
      }
      return rc == -ENOTCONN ? -EIO : rc;
    }
    return rc;
  }

  int AllocShmImpl(size_t size, ShmBuf* out) {
    if (!out || size == 0) return -EINVAL;
    int rrc = EnsureReadyForCall();
    if (rrc != 0) return rrc;

    const size_t align = size <= 512 ? 64 : 4096;
    const size_t need = AlignUp(size, align);

    auto try_alloc_from_existing = [&](ShmBuf* dest) -> bool {
      std::lock_guard<std::mutex> alk(arena_mu);
      for (auto& seg : segments) {
        for (size_t i = 0; i < seg->free_list.size(); ++i) {
          auto& blk = seg->free_list[i];
          const uint64_t aligned_off = AlignUp(blk.off, align);
          const uint64_t pad = aligned_off - blk.off;
          if (blk.len >= pad + need) {
            dest->pool_id = seg->pool_id;
            dest->offset = aligned_off;
            dest->size = static_cast<uint32_t>(size);
            dest->ptr = static_cast<uint8_t*>(seg->region.addr) + aligned_off;

            const uint64_t end = aligned_off + need;
            const uint64_t orig_end = blk.off + blk.len;
            if (pad > 0 && orig_end > end) {
              blk.len = pad;
              seg->free_list.insert(seg->free_list.begin() + i + 1,
                                    FreeBlock{end, orig_end - end});
            } else if (pad > 0) {
              blk.len = pad;
            } else if (orig_end > end) {
              blk.off = end;
              blk.len = orig_end - end;
            } else {
              seg->free_list.erase(seg->free_list.begin() + i);
            }
            return true;
          }
        }
      }
      return false;
    };

    if (try_alloc_from_existing(out)) return 0;

    // Expand by appending a new memfd segment under conn_mu -> arena_mu order
    // (never mremap existing segments).
    std::lock_guard<std::mutex> clk(conn_mu);
    if (try_alloc_from_existing(out)) return 0;
    if (sock_fd < 0) return -ENOTCONN;

    const size_t raw_seg_sz = std::max(cfg.expand_segment_bytes, need);
    const size_t seg_sz = cfg.prefer_hugepages
                              ? AlignUp(raw_seg_sz, 2ULL * 1024 * 1024)
                              : AlignUp(raw_seg_sz, 4096);
    auto new_seg = std::make_unique<ArenaSegment>();
    {
      std::lock_guard<std::mutex> alk(arena_mu);
      new_seg->pool_id = static_cast<uint32_t>(segments.size());
    }
    int rc = AllocMemfdSegment(seg_sz, cfg.prefer_hugepages,
                               cfg.hugepage_reserve_pages, &new_seg->region);
    if (rc != 0) return rc;

    rc = SendAddSegmentLocked(new_seg->pool_id, new_seg->region);
    if (rc != 0) return rc;

    out->pool_id = new_seg->pool_id;
    out->offset = 0;
    out->size = static_cast<uint32_t>(size);
    out->ptr = new_seg->region.addr;
    if (new_seg->region.size > need) {
      new_seg->free_list.push_back(FreeBlock{need, new_seg->region.size - need});
    }
    std::lock_guard<std::mutex> alk(arena_mu);
    segments.push_back(std::move(new_seg));
    return 0;
  }

  void FreeShmImpl(const ShmBuf& buf) {
    if (!buf.Valid()) return;
    const size_t align = buf.size <= 512 ? 64 : 4096;
    const size_t len = AlignUp(buf.size, align);
    std::lock_guard<std::mutex> alk(arena_mu);
    if (buf.pool_id >= segments.size()) return;
    auto& fl = segments[buf.pool_id]->free_list;
    fl.push_back(FreeBlock{buf.offset, len});
    std::sort(fl.begin(), fl.end(),
              [](const FreeBlock& a, const FreeBlock& b) {
                return a.off < b.off;
              });
    std::vector<FreeBlock> merged;
    merged.reserve(fl.size());
    for (const auto& b : fl) {
      if (!merged.empty() && merged.back().off + merged.back().len == b.off) {
        merged.back().len += b.len;
      } else {
        merged.push_back(b);
      }
    }
    fl.swap(merged);
  }
};

namespace {

struct ScopedShmBuf {
  SnSdkClient* sdk{nullptr};
  ShmBuf buf;
  ~ScopedShmBuf() {
    if (sdk && buf.Valid()) sdk->FreeShm(buf);
  }
};

}  // namespace

SnSdkClient::SnSdkClient(Config cfg)
    : impl_(std::make_unique<Impl>(std::move(cfg))) {
  AtforkRegistry::Instance().Register(this);
}

SnSdkClient::~SnSdkClient() {
  AtforkRegistry::Instance().Unregister(this);
  Close();
}

int SnSdkClient::Connect() {
  std::lock_guard<std::mutex> lk(impl_->conn_mu);
  if (impl_->connected.load(std::memory_order_acquire) &&
      !impl_->forked_detached.load(std::memory_order_acquire)) {
    return 0;
  }
  if (impl_->forked_detached.exchange(false, std::memory_order_acq_rel)) {
    return impl_->ReconnectAndRestoreFdsLocked(/*is_fork_child=*/true);
  }
  return impl_->EstablishUdsSessionLocked();
}

void SnSdkClient::Close() {
  if (!impl_) return;
  std::vector<uint32_t> fds_to_close;
  {
    std::lock_guard<std::mutex> flk(impl_->fd_mu);
    for (const auto& kv : impl_->open_fds) {
      if (!kv.second.dead) fds_to_close.push_back(kv.first);
    }
  }
  if (impl_->connected.load(std::memory_order_acquire) &&
      !impl_->forked_detached.load(std::memory_order_acquire)) {
    for (uint32_t fd : fds_to_close) {
      CloseFd(fd);
    }
  }
  std::lock_guard<std::mutex> lk(impl_->conn_mu);
  impl_->DropTransportFdsLocked(/*unmap_arena=*/true);
  std::lock_guard<std::mutex> flk(impl_->fd_mu);
  impl_->open_fds.clear();
}

bool SnSdkClient::IsConnected() const noexcept {
  return impl_->connected.load(std::memory_order_acquire) &&
         !impl_->forked_detached.load(std::memory_order_acquire);
}

int SnSdkClient::AllocShm(size_t size, ShmBuf* out) {
  return impl_->AllocShmImpl(size, out);
}

void SnSdkClient::FreeShm(const ShmBuf& buf) { impl_->FreeShmImpl(buf); }

size_t SnSdkClient::SegmentCount() const {
  std::lock_guard<std::mutex> alk(impl_->arena_mu);
  return impl_->segments.size();
}

bool SnSdkClient::LastSegmentUsedHugePages() const {
  std::lock_guard<std::mutex> alk(impl_->arena_mu);
  if (impl_->segments.empty()) return false;
  return impl_->segments.back()->region.used_hugepages;
}

int SnSdkClient::Ping() {
  Cqe cqe{};
  return impl_->CallOp(
      Impl::OpClass::kIdempotentRead,
      [](Sqe* s) {
        s->op = static_cast<uint16_t>(ShmOp::kPing);
        return 0;
      },
      &cqe);
}

int SnSdkClient::Stat(Ino ino, Attr* out) {
  if (!out) return -EINVAL;
  ScopedShmBuf sb{this, {}};
  int rc = AllocShm(sizeof(ShmAttrWire), &sb.buf);
  if (rc != 0) return rc;
  Cqe cqe{};
  rc = impl_->CallOp(
      Impl::OpClass::kIdempotentRead,
      [&](Sqe* s) {
        s->op = static_cast<uint16_t>(ShmOp::kStat);
        s->ino = ino;
        s->len = sizeof(ShmAttrWire);
        s->pool_id = sb.buf.pool_id;
        s->seg_offset = sb.buf.offset;
        return 0;
      },
      &cqe);
  if (rc == 0) {
    DecodeAttrWire(sb.buf.ptr, out);
  }
  return rc;
}

int SnSdkClient::Fstat(uint32_t fd, Attr* out) {
  if (!out) return -EINVAL;
  ScopedShmBuf sb{this, {}};
  int rc = AllocShm(sizeof(ShmAttrWire), &sb.buf);
  if (rc != 0) return rc;
  Cqe cqe{};
  rc = impl_->CallOp(
      Impl::OpClass::kIdempotentRead,
      [&](Sqe* s) {
        uint32_t dfd = 0;
        if (!impl_->TranslateFd(fd, &dfd)) return -EBADF;
        s->op = static_cast<uint16_t>(ShmOp::kFstat);
        s->fd = dfd;
        s->len = sizeof(ShmAttrWire);
        s->pool_id = sb.buf.pool_id;
        s->seg_offset = sb.buf.offset;
        return 0;
      },
      &cqe);
  if (rc == 0) {
    DecodeAttrWire(sb.buf.ptr, out);
  }
  return rc;
}

int SnSdkClient::Lookup(Ino parent, const std::string& name, Attr* out) {
  if (name.empty() || name.size() > 4096) return -EINVAL;
  const size_t buf_sz = std::max<size_t>(name.size(), sizeof(ShmAttrWire));
  ScopedShmBuf sb{this, {}};
  int rc = AllocShm(buf_sz, &sb.buf);
  if (rc != 0) return rc;
  Cqe cqe{};
  rc = impl_->CallOp(
      Impl::OpClass::kIdempotentRead,
      [&](Sqe* s) {
        std::memcpy(sb.buf.ptr, name.data(), name.size());
        s->op = static_cast<uint16_t>(ShmOp::kLookup);
        s->ino = parent;
        s->len = static_cast<uint32_t>(name.size());
        s->aux32_b = static_cast<uint32_t>(buf_sz);
        s->pool_id = sb.buf.pool_id;
        s->seg_offset = sb.buf.offset;
        return 0;
      },
      &cqe);
  if (rc == 0 && out) {
    DecodeAttrWire(sb.buf.ptr, out);
  }
  return rc;
}

int SnSdkClient::Mkdir(Ino parent, const std::string& name, uint32_t mode,
                       Attr* out) {
  if (name.empty() || name.size() > 4096) return -EINVAL;
  const size_t buf_sz = std::max<size_t>(name.size(), sizeof(ShmAttrWire));
  ScopedShmBuf sb{this, {}};
  int rc = AllocShm(buf_sz, &sb.buf);
  if (rc != 0) return rc;
  std::memcpy(sb.buf.ptr, name.data(), name.size());
  Cqe cqe{};
  rc = impl_->CallOp(
      Impl::OpClass::kNonIdempotent,
      [&](Sqe* s) {
        s->op = static_cast<uint16_t>(ShmOp::kMkdir);
        s->ino = parent;
        s->aux32_a = mode;
        s->len = static_cast<uint32_t>(name.size());
        s->aux32_b = static_cast<uint32_t>(buf_sz);
        s->pool_id = sb.buf.pool_id;
        s->seg_offset = sb.buf.offset;
        return 0;
      },
      &cqe);
  if (rc == 0 && out) {
    DecodeAttrWire(sb.buf.ptr, out);
  }
  return rc;
}

int SnSdkClient::Create(Ino parent, const std::string& name, uint32_t mode,
                        int posix_flags, uint32_t* out_fd, Attr* out_attr) {
  if (!out_fd || name.empty() || name.size() > 4096) return -EINVAL;
  const size_t buf_sz = std::max<size_t>(name.size(), sizeof(ShmAttrWire));
  ScopedShmBuf sb{this, {}};
  int rc = AllocShm(buf_sz, &sb.buf);
  if (rc != 0) return rc;
  std::memcpy(sb.buf.ptr, name.data(), name.size());
  const uint16_t sq_flags = PosixFlagsToSqFlags(posix_flags);
  Cqe cqe{};
  rc = impl_->CallOp(
      Impl::OpClass::kNonIdempotent,
      [&](Sqe* s) {
        s->op = static_cast<uint16_t>(ShmOp::kCreate);
        s->ino = parent;
        s->aux32_a = mode;
        s->flags = sq_flags;
        s->len = static_cast<uint32_t>(name.size());
        s->aux32_b = static_cast<uint32_t>(buf_sz);
        s->pool_id = sb.buf.pool_id;
        s->seg_offset = sb.buf.offset;
        return 0;
      },
      &cqe);
  if (rc == 0) {
    if (out_attr) DecodeAttrWire(sb.buf.ptr, out_attr);
    std::lock_guard<std::mutex> flk(impl_->fd_mu);
    const uint32_t cfd = impl_->next_client_fd++;
    impl_->open_fds.emplace(
        cfd, Impl::OpenFdEntry{cfd, cqe.fd, cqe.ino, sq_flags, false,
                               cqe.val64});
    *out_fd = cfd;
  }
  return rc;
}

int SnSdkClient::Open(Ino ino, int posix_flags, uint32_t* out_fd) {
  if (!out_fd) return -EINVAL;
  const uint16_t sq_flags = PosixFlagsToSqFlags(posix_flags);
  Cqe cqe{};
  const int rc = impl_->CallOp(
      Impl::OpClass::kNonIdempotent,
      [&](Sqe* s) {
        s->op = static_cast<uint16_t>(ShmOp::kOpen);
        s->ino = ino;
        s->flags = sq_flags;
        return 0;
      },
      &cqe);
  if (rc == 0) {
    std::lock_guard<std::mutex> flk(impl_->fd_mu);
    const uint32_t cfd = impl_->next_client_fd++;
    impl_->open_fds.emplace(
        cfd, Impl::OpenFdEntry{cfd, cqe.fd, ino, sq_flags, false,
                               cqe.val64});
    *out_fd = cfd;
  }
  return rc;
}

int SnSdkClient::CloseFd(uint32_t fd) {
  uint32_t dfd = 0;
  if (!impl_->TranslateFd(fd, &dfd)) return -EBADF;
  Cqe cqe{};
  const int rc = impl_->CallOp(
      Impl::OpClass::kNonIdempotent,
      [&](Sqe* s) {
        s->op = static_cast<uint16_t>(ShmOp::kClose);
        s->fd = dfd;
        return 0;
      },
      &cqe);
  std::lock_guard<std::mutex> flk(impl_->fd_mu);
  impl_->open_fds.erase(fd);
  return rc;
}

int SnSdkClient::Unlink(Ino parent, const std::string& name) {
  if (name.empty() || name.size() > 4096) return -EINVAL;
  ScopedShmBuf sb{this, {}};
  int rc = AllocShm(name.size(), &sb.buf);
  if (rc != 0) return rc;
  std::memcpy(sb.buf.ptr, name.data(), name.size());
  Cqe cqe{};
  return impl_->CallOp(
      Impl::OpClass::kNonIdempotent,
      [&](Sqe* s) {
        s->op = static_cast<uint16_t>(ShmOp::kUnlink);
        s->ino = parent;
        s->len = static_cast<uint32_t>(name.size());
        s->pool_id = sb.buf.pool_id;
        s->seg_offset = sb.buf.offset;
        return 0;
      },
      &cqe);
}

int SnSdkClient::Rmdir(Ino parent, const std::string& name) {
  if (name.empty() || name.size() > 4096) return -EINVAL;
  ScopedShmBuf sb{this, {}};
  int rc = AllocShm(name.size(), &sb.buf);
  if (rc != 0) return rc;
  std::memcpy(sb.buf.ptr, name.data(), name.size());
  Cqe cqe{};
  return impl_->CallOp(
      Impl::OpClass::kNonIdempotent,
      [&](Sqe* s) {
        s->op = static_cast<uint16_t>(ShmOp::kRmdir);
        s->ino = parent;
        s->len = static_cast<uint32_t>(name.size());
        s->pool_id = sb.buf.pool_id;
        s->seg_offset = sb.buf.offset;
        return 0;
      },
      &cqe);
}

int SnSdkClient::Rename(Ino old_parent, const std::string& old_name,
                        Ino new_parent, const std::string& new_name) {
  if (old_name.empty() || new_name.empty() || old_name.size() > 4096 ||
      new_name.size() > 4096) {
    return -EINVAL;
  }
  ScopedShmBuf sb{this, {}};
  int rc = AllocShm(old_name.size() + new_name.size(), &sb.buf);
  if (rc != 0) return rc;
  std::memcpy(sb.buf.ptr, old_name.data(), old_name.size());
  std::memcpy(static_cast<uint8_t*>(sb.buf.ptr) + old_name.size(),
              new_name.data(), new_name.size());
  Cqe cqe{};
  return impl_->CallOp(
      Impl::OpClass::kNonIdempotent,
      [&](Sqe* s) {
        s->op = static_cast<uint16_t>(ShmOp::kRename);
        s->ino = old_parent;
        s->parent2 = new_parent;
        s->len = static_cast<uint32_t>(old_name.size());
        s->aux32_a = static_cast<uint32_t>(new_name.size());
        s->pool_id = sb.buf.pool_id;
        s->seg_offset = sb.buf.offset;
        return 0;
      },
      &cqe);
}

int SnSdkClient::Link(Ino ino, Ino new_parent, const std::string& new_name,
                      Attr* out) {
  if (new_name.empty() || new_name.size() > 4096) return -EINVAL;
  const size_t buf_sz = std::max<size_t>(new_name.size(), sizeof(ShmAttrWire));
  ScopedShmBuf sb{this, {}};
  int rc = AllocShm(buf_sz, &sb.buf);
  if (rc != 0) return rc;
  std::memcpy(sb.buf.ptr, new_name.data(), new_name.size());
  Cqe cqe{};
  rc = impl_->CallOp(
      Impl::OpClass::kNonIdempotent,
      [&](Sqe* s) {
        s->op = static_cast<uint16_t>(ShmOp::kLink);
        s->ino = ino;
        s->parent2 = new_parent;
        s->len = static_cast<uint32_t>(new_name.size());
        s->aux32_b = static_cast<uint32_t>(buf_sz);
        s->pool_id = sb.buf.pool_id;
        s->seg_offset = sb.buf.offset;
        return 0;
      },
      &cqe);
  if (rc == 0 && out) {
    DecodeAttrWire(sb.buf.ptr, out);
  }
  return rc;
}

int SnSdkClient::Symlink(Ino parent, const std::string& name,
                         const std::string& target, Attr* out) {
  if (name.empty() || target.empty() || name.size() > 4096 ||
      target.size() > 4096) {
    return -EINVAL;
  }
  const size_t buf_sz =
      std::max<size_t>(name.size() + target.size(), sizeof(ShmAttrWire));
  ScopedShmBuf sb{this, {}};
  int rc = AllocShm(buf_sz, &sb.buf);
  if (rc != 0) return rc;
  std::memcpy(sb.buf.ptr, name.data(), name.size());
  std::memcpy(static_cast<uint8_t*>(sb.buf.ptr) + name.size(), target.data(),
              target.size());
  Cqe cqe{};
  rc = impl_->CallOp(
      Impl::OpClass::kNonIdempotent,
      [&](Sqe* s) {
        s->op = static_cast<uint16_t>(ShmOp::kSymlink);
        s->ino = parent;
        s->len = static_cast<uint32_t>(name.size());
        s->aux32_a = static_cast<uint32_t>(target.size());
        s->aux32_b = static_cast<uint32_t>(buf_sz);
        s->pool_id = sb.buf.pool_id;
        s->seg_offset = sb.buf.offset;
        return 0;
      },
      &cqe);
  if (rc == 0 && out) {
    DecodeAttrWire(sb.buf.ptr, out);
  }
  return rc;
}

int SnSdkClient::Readlink(Ino ino, std::string* out) {
  if (!out) return -EINVAL;
  size_t cap = 4096;
  for (int attempt = 0; attempt < 3; ++attempt) {
    ScopedShmBuf sb{this, {}};
    int rc = AllocShm(cap, &sb.buf);
    if (rc != 0) return rc;
    Cqe cqe{};
    rc = impl_->CallOp(
        Impl::OpClass::kIdempotentRead,
        [&](Sqe* s) {
          s->op = static_cast<uint16_t>(ShmOp::kReadlink);
          s->ino = ino;
          s->len = static_cast<uint32_t>(cap);
          s->pool_id = sb.buf.pool_id;
          s->seg_offset = sb.buf.offset;
          return 0;
        },
        &cqe);
    if (rc == 0) {
      out->assign(static_cast<const char*>(sb.buf.ptr), cqe.bytes_done);
      return 0;
    }
    if (rc != -ERANGE) return rc;
    cap *= 4;
  }
  return -ERANGE;
}

int SnSdkClient::Readdir(Ino dir, std::vector<DirEntry>* out) {
  if (!out) return -EINVAL;
  size_t cap = 8192;
  for (int attempt = 0; attempt < 3; ++attempt) {
    ScopedShmBuf sb{this, {}};
    int rc = AllocShm(cap, &sb.buf);
    if (rc != 0) return rc;
    Cqe cqe{};
    rc = impl_->CallOp(
        Impl::OpClass::kIdempotentRead,
        [&](Sqe* s) {
          s->op = static_cast<uint16_t>(ShmOp::kReaddir);
          s->ino = dir;
          s->len = static_cast<uint32_t>(cap);
          s->pool_id = sb.buf.pool_id;
          s->seg_offset = sb.buf.offset;
          return 0;
        },
        &cqe);
    if (rc == 0) {
      out->clear();
      const uint8_t* p = static_cast<const uint8_t*>(sb.buf.ptr);
      size_t off = 0;
      const size_t total = cqe.bytes_done;
      while (off + sizeof(Ino) + sizeof(uint8_t) + sizeof(uint16_t) <= total) {
        DirEntry e;
        std::memcpy(&e.ino, p + off, sizeof(Ino));
        off += sizeof(Ino);
        e.type = static_cast<FileType>(p[off++]);
        uint16_t nlen = 0;
        std::memcpy(&nlen, p + off, sizeof(uint16_t));
        off += sizeof(uint16_t);
        if (off + nlen > total) return -EPROTO;
        e.name.assign(reinterpret_cast<const char*>(p + off), nlen);
        off += nlen;
        out->push_back(std::move(e));
      }
      return 0;
    }
    if (rc == -ERANGE && cqe.bytes_done > cap) {
      cap = cqe.bytes_done;
      continue;
    }
    return rc;
  }
  return -ERANGE;
}

int SnSdkClient::SetAttr(Ino ino, const SetAttrReq& req, Attr* out) {
  const size_t buf_sz = std::max(sizeof(ShmSetAttrWire), sizeof(ShmAttrWire));
  ScopedShmBuf sb{this, {}};
  int rc = AllocShm(buf_sz, &sb.buf);
  if (rc != 0) return rc;

  ShmSetAttrWire w{};
  if (req.has_mode) {
    w.mask |= kSetAttrMode;
    w.mode = req.mode;
  }
  if (req.has_uid) {
    w.mask |= kSetAttrUid;
    w.uid = req.uid;
  }
  if (req.has_gid) {
    w.mask |= kSetAttrGid;
    w.gid = req.gid;
  }
  if (req.has_size) {
    w.mask |= kSetAttrSize;
    w.size = req.size;
  }
  if (req.has_atime) {
    w.mask |= kSetAttrAtime;
    w.atime_ns = req.atime_ns;
  }
  if (req.has_mtime) {
    w.mask |= kSetAttrMtime;
    w.mtime_ns = req.mtime_ns;
  }
  std::memcpy(sb.buf.ptr, &w, sizeof(w));

  Cqe cqe{};
  rc = impl_->CallOp(
      Impl::OpClass::kNonIdempotent,
      [&](Sqe* s) {
        s->op = static_cast<uint16_t>(ShmOp::kSetAttr);
        s->ino = ino;
        s->len = sizeof(ShmSetAttrWire);
        s->aux32_b = static_cast<uint32_t>(buf_sz);
        s->pool_id = sb.buf.pool_id;
        s->seg_offset = sb.buf.offset;
        return 0;
      },
      &cqe);
  if (rc == 0 && out) {
    DecodeAttrWire(sb.buf.ptr, out);
  }
  return rc;
}

int SnSdkClient::Truncate(Ino ino, uint64_t new_len) {
  Cqe cqe{};
  return impl_->CallOp(
      Impl::OpClass::kNonIdempotent,
      [&](Sqe* s) {
        s->op = static_cast<uint16_t>(ShmOp::kTruncate);
        s->ino = ino;
        s->offset = new_len;
        return 0;
      },
      &cqe);
}

int SnSdkClient::Fallocate(uint32_t fd, FallocateMode mode, uint64_t off,
                           uint64_t len) {
  Cqe cqe{};
  return impl_->CallOp(
      Impl::OpClass::kNonIdempotent,
      [&](Sqe* s) {
        uint32_t dfd = 0;
        if (!impl_->TranslateFd(fd, &dfd)) return -EBADF;
        s->op = static_cast<uint16_t>(ShmOp::kFallocate);
        s->fd = dfd;
        s->aux32_a = static_cast<uint32_t>(mode);
        s->offset = off;
        s->aux64 = len;
        return 0;
      },
      &cqe);
}

int SnSdkClient::Fsync(uint32_t fd) {
  Cqe cqe{};
  return impl_->CallOp(
      Impl::OpClass::kNonIdempotent,
      [&](Sqe* s) {
        uint32_t dfd = 0;
        if (!impl_->TranslateFd(fd, &dfd)) return -EBADF;
        s->op = static_cast<uint16_t>(ShmOp::kFsync);
        s->fd = dfd;
        return 0;
      },
      &cqe);
}

int SnSdkClient::Flock(uint32_t fd, FlockOp op, bool nonblock) {
  Cqe cqe{};
  return impl_->CallOp(
      Impl::OpClass::kNonIdempotent,
      [&](Sqe* s) {
        uint32_t dfd = 0;
        if (!impl_->TranslateFd(fd, &dfd)) return -EBADF;
        s->op = static_cast<uint16_t>(ShmOp::kFlock);
        s->fd = dfd;
        s->aux32_a = static_cast<uint32_t>(op);
        s->aux32_b = nonblock ? 1U : 0U;
        return 0;
      },
      &cqe);
}

int SnSdkClient::SetXattr(Ino ino, const std::string& name,
                          const std::string& val, XattrFlags flags) {
  if (name.size() > 4096 || val.size() > 65536) return -EINVAL;
  ScopedShmBuf sb{this, {}};
  const size_t total = name.size() + val.size();
  int rc = AllocShm(std::max<size_t>(total, 1), &sb.buf);
  if (rc != 0) return rc;
  if (!name.empty()) std::memcpy(sb.buf.ptr, name.data(), name.size());
  if (!val.empty()) {
    std::memcpy(static_cast<uint8_t*>(sb.buf.ptr) + name.size(), val.data(),
                val.size());
  }
  Cqe cqe{};
  return impl_->CallOp(
      Impl::OpClass::kNonIdempotent,
      [&](Sqe* s) {
        s->op = static_cast<uint16_t>(ShmOp::kSetXattr);
        s->ino = ino;
        s->len = static_cast<uint32_t>(name.size());
        s->aux32_a = static_cast<uint32_t>(val.size());
        s->aux32_b = static_cast<uint32_t>(flags);
        s->pool_id = sb.buf.pool_id;
        s->seg_offset = sb.buf.offset;
        return 0;
      },
      &cqe);
}

int SnSdkClient::GetXattr(Ino ino, const std::string& name, std::string* out) {
  if (!out || name.size() > 4096) return -EINVAL;
  size_t cap = 4096;
  for (int attempt = 0; attempt < 3; ++attempt) {
    const size_t buf_sz = std::max(name.size(), cap);
    ScopedShmBuf sb{this, {}};
    int rc = AllocShm(buf_sz, &sb.buf);
    if (rc != 0) return rc;
    Cqe cqe{};
    rc = impl_->CallOp(
        Impl::OpClass::kIdempotentRead,
        [&](Sqe* s) {
          if (!name.empty()) std::memcpy(sb.buf.ptr, name.data(), name.size());
          s->op = static_cast<uint16_t>(ShmOp::kGetXattr);
          s->ino = ino;
          s->len = static_cast<uint32_t>(name.size());
          s->aux32_b = static_cast<uint32_t>(cap);
          s->pool_id = sb.buf.pool_id;
          s->seg_offset = sb.buf.offset;
          return 0;
        },
        &cqe);
    if (rc == 0) {
      out->assign(static_cast<const char*>(sb.buf.ptr), cqe.bytes_done);
      return 0;
    }
    if (rc == -ERANGE && cqe.bytes_done > cap) {
      cap = cqe.bytes_done;
      continue;
    }
    return rc;
  }
  return -ERANGE;
}

int SnSdkClient::RemoveXattr(Ino ino, const std::string& name) {
  if (name.size() > 4096) return -EINVAL;
  ScopedShmBuf sb{this, {}};
  int rc = AllocShm(std::max<size_t>(name.size(), 1), &sb.buf);
  if (rc != 0) return rc;
  if (!name.empty()) std::memcpy(sb.buf.ptr, name.data(), name.size());
  Cqe cqe{};
  return impl_->CallOp(
      Impl::OpClass::kNonIdempotent,
      [&](Sqe* s) {
        s->op = static_cast<uint16_t>(ShmOp::kRemoveXattr);
        s->ino = ino;
        s->len = static_cast<uint32_t>(name.size());
        s->pool_id = sb.buf.pool_id;
        s->seg_offset = sb.buf.offset;
        return 0;
      },
      &cqe);
}

int SnSdkClient::ListXattr(Ino ino, std::vector<std::string>* out) {
  if (!out) return -EINVAL;
  size_t cap = 4096;
  for (int attempt = 0; attempt < 3; ++attempt) {
    ScopedShmBuf sb{this, {}};
    int rc = AllocShm(cap, &sb.buf);
    if (rc != 0) return rc;
    Cqe cqe{};
    rc = impl_->CallOp(
        Impl::OpClass::kIdempotentRead,
        [&](Sqe* s) {
          s->op = static_cast<uint16_t>(ShmOp::kListXattr);
          s->ino = ino;
          s->len = static_cast<uint32_t>(cap);
          s->pool_id = sb.buf.pool_id;
          s->seg_offset = sb.buf.offset;
          return 0;
        },
        &cqe);
    if (rc == 0) {
      out->clear();
      const char* p = static_cast<const char*>(sb.buf.ptr);
      size_t off = 0;
      while (off < cqe.bytes_done) {
        size_t slen = ::strnlen(p + off, cqe.bytes_done - off);
        out->emplace_back(p + off, slen);
        off += slen + 1;
      }
      return 0;
    }
    if (rc == -ERANGE && cqe.bytes_done > cap) {
      cap = cqe.bytes_done;
      continue;
    }
    return rc;
  }
  return -ERANGE;
}

int SnSdkClient::PreadShm(uint32_t fd, uint64_t offset, const ShmBuf& dst,
                          uint32_t len, uint32_t* bytes_read) {
  if (len > 0 && (!dst.Valid() || len > dst.size)) return -EINVAL;
  Cqe cqe{};
  const int rc = impl_->CallOp(
      Impl::OpClass::kIdempotentRead,
      [&](Sqe* s) {
        uint32_t dfd = 0;
        if (!impl_->TranslateFd(fd, &dfd)) return -EBADF;
        s->op = static_cast<uint16_t>(ShmOp::kRead);
        s->fd = dfd;
        s->offset = offset;
        s->len = len;
        s->pool_id = dst.pool_id;
        s->seg_offset = dst.offset;
        return 0;
      },
      &cqe);
  if (bytes_read && rc == 0) *bytes_read = cqe.bytes_done;
  return rc;
}

int SnSdkClient::PwriteShm(uint32_t fd, uint64_t offset, const ShmBuf& src,
                           uint32_t len, bool o_direct, bool o_sync,
                           bool o_append, uint32_t* bytes_written) {
  if (len > 0 && (!src.Valid() || len > src.size)) return -EINVAL;
  uint16_t wflags = 0;
  if (o_direct) wflags |= kSqFlagDirect;
  if (o_sync) wflags |= kSqFlagSync;
  if (o_append) wflags |= kSqFlagAppend;

  Cqe cqe{};
  const int rc = impl_->CallOp(
      Impl::OpClass::kNonIdempotent,
      [&](Sqe* s) {
        uint32_t dfd = 0;
        if (!impl_->TranslateFd(fd, &dfd)) return -EBADF;
        s->op = static_cast<uint16_t>(ShmOp::kWrite);
        s->fd = dfd;
        s->flags = wflags;
        s->offset = offset;
        s->len = len;
        s->pool_id = src.pool_id;
        s->seg_offset = src.offset;
        return 0;
      },
      &cqe);
  if (bytes_written && rc == 0) *bytes_written = cqe.bytes_done;
  return rc;
}

int SnSdkClient::Pread(uint32_t fd, uint64_t offset, void* dst, uint32_t len,
                       uint32_t* bytes_read) {
  if (len > 0 && !dst) return -EINVAL;
  ScopedShmBuf sb{this, {}};
  if (len > 0) {
    int arc = AllocShm(len, &sb.buf);
    if (arc != 0) return arc;
  }
  uint32_t nread = 0;
  const int rc = PreadShm(fd, offset, sb.buf, len, &nread);
  if (rc == 0 && nread > 0) {
    std::memcpy(dst, sb.buf.ptr, nread);
  }
  if (bytes_read && rc == 0) *bytes_read = nread;
  return rc;
}

int SnSdkClient::Pwrite(uint32_t fd, uint64_t offset, const void* src,
                        uint32_t len, bool o_direct, bool o_sync,
                        uint32_t* bytes_written) {
  if (len > 0 && !src) return -EINVAL;
  ScopedShmBuf sb{this, {}};
  if (len > 0) {
    int arc = AllocShm(len, &sb.buf);
    if (arc != 0) return arc;
    std::memcpy(sb.buf.ptr, src, len);
  }
  return PwriteShm(fd, offset, sb.buf, len, o_direct, o_sync,
                   /*o_append=*/false, bytes_written);
}

int SnSdkClient::WriteAppend(uint32_t fd, const void* src, uint32_t len,
                             bool o_direct, uint32_t* bytes_written) {
  if (len > 0 && !src) return -EINVAL;
  ScopedShmBuf sb{this, {}};
  if (len > 0) {
    int arc = AllocShm(len, &sb.buf);
    if (arc != 0) return arc;
    std::memcpy(sb.buf.ptr, src, len);
  }
  return PwriteShm(fd, 0, sb.buf, len, o_direct, /*o_sync=*/false,
                   /*o_append=*/true, bytes_written);
}

void SnSdkClient::ResetLatencyTrace() {
  if (IsConnected()) {
    Cqe cqe{};
    impl_->CallOp(
        Impl::OpClass::kIdempotentRead,
        [](Sqe* s) {
          s->op = static_cast<uint16_t>(ShmOp::kPing);
          s->aux32_a = 2;
          return 0;
        },
        &cqe);
  }
  std::lock_guard<std::mutex> tlk(impl_->trace_mu);
  impl_->cqe_to_sdk_samples.clear();
  impl_->e2e_samples.clear();
}

void SnSdkClient::DumpLatencyTrace(const char* label) {
  if (IsConnected()) {
    Cqe cqe{};
    impl_->CallOp(
        Impl::OpClass::kIdempotentRead,
        [](Sqe* s) {
          s->op = static_cast<uint16_t>(ShmOp::kPing);
          s->aux32_a = 1;
          return 0;
        },
        &cqe);
  }
  std::vector<uint64_t> c2s, e2e;
  {
    std::lock_guard<std::mutex> tlk(impl_->trace_mu);
    c2s.swap(impl_->cqe_to_sdk_samples);
    e2e.swap(impl_->e2e_samples);
  }
  auto print_vec = [&](const char* stage, std::vector<uint64_t>& v) {
    if (v.empty()) return;
    std::sort(v.begin(), v.end());
    double sum = 0.0;
    for (uint64_t x : v) sum += static_cast<double>(x);
    auto pct = [&](double q) -> double {
      size_t idx = static_cast<size_t>(q * static_cast<double>(v.size() - 1));
      return static_cast<double>(v[idx]) / 1000.0;
    };
    std::printf(
        "SDK_TRACE label=%s stage=%s n=%zu avg_us=%.2f p50_us=%.2f "
        "p95_us=%.2f p99_us=%.2f\n",
        label, stage, v.size(),
        sum / static_cast<double>(v.size()) / 1000.0, pct(0.50),
        pct(0.95), pct(0.99));
  };
  print_vec("5_cqe_to_sdk", c2s);
  print_vec("sdk_e2e", e2e);
}

uint64_t SnSdkClient::ReplayCount() const noexcept {
  return impl_->replay_count.load(std::memory_order_relaxed);
}

uint64_t SnSdkClient::SessionId() const noexcept {
  std::lock_guard<std::mutex> lk(impl_->conn_mu);
  return impl_->session_id;
}

ControlRingMem* SnSdkClient::RawRingForTest() {
  std::lock_guard<std::mutex> lk(impl_->conn_mu);
  return impl_->ring;
}

int SnSdkClient::SubmitRawSqeForTest(const Sqe& sqe, Cqe* out_cqe) {
  int rrc = impl_->EnsureReadyForCall();
  if (rrc != 0) return rrc;
  return impl_->EnqueueAndWaitRaw(sqe, out_cqe);
}

uint32_t SnSdkClient::ResolveDaemonFdForTest(uint32_t client_fd) const {
  uint32_t dfd = 0;
  return impl_->TranslateFd(client_fd, &dfd) ? dfd : 0;
}

void SnSdkClient::NotifyForkChild() {
  if (impl_) {
    impl_->forked_detached.store(true, std::memory_order_release);
  }
}

}  // namespace sn
}  // namespace client
}  // namespace dingofs
