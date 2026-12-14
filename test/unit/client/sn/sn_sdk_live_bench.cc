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

#include <fcntl.h>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <signal.h>
#include <sys/wait.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <latch>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "client/sn/chunk_engine.h"
#include "client/sn/daemon_lock.h"
#include "client/sn/libdaos_transport.h"
#include "client/sn/memory_async_meta.h"
#include "client/sn/shm_channel.h"
#include "client/sn/sn_daemon.h"
#include "client/sn/sn_runtime.h"
#include "client/sn/sn_sdk.h"
#include "common/blockaccess/daos/daos_common.h"

DEFINE_string(role, "coordinator", "coordinator | t9_worker | bench_worker");
DEFINE_string(external_uds, "",
              "Connect to an external running dingofs_sn_daemon UDS instead of "
              "spawning an in-process daemon");
DEFINE_string(file_prefix, "", "Prefix for created benchmark files");
DEFINE_string(pool, "tank", "DAOS pool name");
DEFINE_string(cont, "", "DAOS container UUID or name");
DEFINE_string(mode, "all", "all | t9 | latency | bench");
DEFINE_uint32(cores, 8, "CoreReactor shards");
DEFINE_int32(base_cpu, 32, "Starting NUMA1 physical CPU (-1 for unpinned)");
DEFINE_uint32(obj_shards, 1024, "DAOS object shards");
DEFINE_uint32(ec_cell_sz, 131072, "DAOS EC cell size");
DEFINE_uint32(full_stripe_bytes, 262144, "DAOS full stripe threshold");
DEFINE_uint32(latency_iters, 2000, "1-core QD=1 latency iterations");
DEFINE_uint32(cq_spin_us, 200, "SDK CQ busy-spin window in microseconds");
DEFINE_bool(trace_latency, false,
            "Enable 5-stage latency breakdown capture in latency and bench modes");
DEFINE_uint32(num_clients, 8, "Multi-process SDK client workers for bench");
DEFINE_uint32(ops_per_client, 8000, "4K ops per worker process");
DEFINE_uint32(bw_ops_per_client, 512, "1M ops per worker process");
DEFINE_uint32(client_qd_4k, 4, "QD per client process for 4K");
DEFINE_uint32(client_qd_1m, 4, "QD per client process for 1M");
DEFINE_uint32(bench_secs, 0,
              "If >0, run each bench op for this many seconds");
DEFINE_uint32(bench_repeats, 1, "Number of repeats per bench op");
DEFINE_uint32(files_per_worker, 32, "4K/1M files per worker process");
DEFINE_uint32(prefill_blocks_4k, 16, "4K blocks prefilled per 4K file");
DEFINE_string(only_op, "", "Optional single op in bench mode: R4K | W4K");

// Worker IPC flags
DEFINE_string(uds, "", "Daemon UDS socket path");
DEFINE_uint32(worker_id, 0, "Worker index");
DEFINE_uint32(worker_tag, 0, "Pattern tag");
DEFINE_uint64(worker_ino, 0, "Target inode");
DEFINE_string(worker_inos, "", "Comma-separated target inodes");
DEFINE_int32(ready_fd, -1, "Pipe write fd to signal ready");
DEFINE_int32(go_fd, -1, "Pipe read fd for start barrier");
DEFINE_int32(report_fd, -1, "Pipe write fd for metrics");
DEFINE_string(bench_op, "R4K", "R4K | W4K | R1M | W1M");
DEFINE_uint32(bench_ops, 3000, "Ops for bench_worker");
DEFINE_uint32(bench_qd, 4, "Queue depth for bench_worker");

namespace dingofs {
namespace client {
namespace sn {
namespace {

uint64_t NowNs() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

void ClearCloexec(int fd) {
  int flags = ::fcntl(fd, F_GETFD);
  if (flags >= 0) {
    ::fcntl(fd, F_SETFD, flags & ~FD_CLOEXEC);
  }
}

double PercentileUs(std::vector<uint64_t> lats_ns, double pct) {
  if (lats_ns.empty()) return 0.0;
  std::sort(lats_ns.begin(), lats_ns.end());
  size_t idx = static_cast<size_t>(pct * static_cast<double>(lats_ns.size() - 1));
  return static_cast<double>(lats_ns[idx]) / 1000.0;
}

int RunT9Worker() {
  SnSdkClient::Config cfg;
  cfg.uds_path = FLAGS_uds;
  cfg.initial_segment_bytes = 4ULL * 1024 * 1024;
  cfg.expand_segment_bytes = 4ULL * 1024 * 1024;
  cfg.prefer_hugepages = true;
  cfg.hugepage_reserve_pages = 8;
  cfg.cq_spin_us = 50;
  cfg.rpc_timeout_ms = 10000;

  SnSdkClient sdk(cfg);
  if (sdk.Connect() != 0) {
    std::fprintf(stderr, "t9_worker connect failed\n");
    return 2;
  }
  if (!sdk.LastSegmentUsedHugePages()) {
    std::fprintf(stderr, "t9_worker did not allocate MFD_HUGETLB hugepages\n");
    return 3;
  }

  uint32_t fd = 0;
  const std::string fname =
      "t9_" + std::to_string(FLAGS_worker_tag) + "_" +
      std::to_string(FLAGS_worker_id);
  if (sdk.Create(kRootIno, fname, 0644, O_RDWR, &fd) != 0) {
    std::fprintf(stderr, "t9_worker Create failed\n");
    return 4;
  }

  ShmBuf sbuf{};
  constexpr uint32_t kWriteSz = 262144;
  if (sdk.AllocShm(kWriteSz, &sbuf) != 0) {
    std::fprintf(stderr, "t9_worker AllocShm failed\n");
    return 5;
  }
  const uint8_t pat = static_cast<uint8_t>(0x20 + (FLAGS_worker_id * 13) +
                                           FLAGS_worker_tag);
  std::memset(sbuf.ptr, pat, kWriteSz);
  if (sdk.PwriteShm(fd, 0, sbuf, kWriteSz, /*o_direct=*/true) != 0) {
    std::fprintf(stderr, "t9_worker 256K PwriteShm failed\n");
    return 6;
  }
  if (sdk.Fsync(fd) != 0) {
    std::fprintf(stderr, "t9_worker Fsync failed\n");
    return 7;
  }
  std::memset(sbuf.ptr, 0, kWriteSz);
  uint32_t rb = 0;
  if (sdk.PreadShm(fd, 0, sbuf, kWriteSz, &rb) != 0 || rb != kWriteSz) {
    std::fprintf(stderr, "t9_worker 256K PreadShm failed\n");
    return 8;
  }
  for (uint32_t i = 0; i < kWriteSz; ++i) {
    if (static_cast<const uint8_t*>(sbuf.ptr)[i] != pat) {
      std::fprintf(stderr, "t9_worker verify mismatch at %u\n", i);
      return 9;
    }
  }

  if (FLAGS_ready_fd >= 0) {
    char b = '1';
    ssize_t w = ::write(FLAGS_ready_fd, &b, 1);
    (void)w;
    ::close(FLAGS_ready_fd);
  }

  // Keep executing zero-copy RDMA I/O over MFD_HUGETLB until killed by SIGKILL.
  for (uint64_t iter = 0;; ++iter) {
    std::memset(sbuf.ptr, static_cast<int>(pat ^ (iter & 0x3F)), 4096);
    sdk.PwriteShm(fd, (iter % 16) * 4096ULL, sbuf, 4096, /*o_direct=*/true);
    sdk.PreadShm(fd, 0, sbuf, 4096, &rb);
  }
}

struct BenchWorkerReport {
  uint64_t ok{0};
  uint64_t err{0};
  uint64_t elapsed_ns{0};
  double p50_us{0.0};
  double p99_us{0.0};
};

int RunBenchWorker() {
  SnSdkClient::Config cfg;
  cfg.uds_path = FLAGS_uds;
  cfg.initial_segment_bytes = 4ULL * 1024 * 1024;
  cfg.expand_segment_bytes = 4ULL * 1024 * 1024;
  cfg.prefer_hugepages = true;
  cfg.hugepage_reserve_pages = 8;
  cfg.cq_spin_us = FLAGS_cq_spin_us;
  cfg.rpc_timeout_ms = 20000;
  cfg.trace_latency = FLAGS_trace_latency;

  SnSdkClient sdk(cfg);
  if (sdk.Connect() != 0) return 2;

  std::vector<Ino> target_inos;
  if (!FLAGS_worker_inos.empty()) {
    size_t pos = 0;
    while (pos < FLAGS_worker_inos.size()) {
      size_t comma = FLAGS_worker_inos.find(',', pos);
      if (comma == std::string::npos) comma = FLAGS_worker_inos.size();
      target_inos.push_back(static_cast<Ino>(
          std::strtoull(FLAGS_worker_inos.substr(pos, comma - pos).c_str(),
                        nullptr, 10)));
      pos = comma + 1;
    }
  } else {
    target_inos.push_back(static_cast<Ino>(FLAGS_worker_ino));
  }
  if (target_inos.empty()) return 3;

  std::vector<uint32_t> fds;
  fds.reserve(target_inos.size());
  for (Ino ino : target_inos) {
    uint32_t fd = 0;
    if (sdk.Open(ino, O_RDWR, &fd) != 0) return 3;
    fds.push_back(fd);
  }

  const bool is_write = (FLAGS_bench_op == "W4K" || FLAGS_bench_op == "W1M");
  const bool is_ec_4k = (FLAGS_bench_op == "R4K_EC");
  const uint32_t io_sz =
      (FLAGS_bench_op == "R1M" || FLAGS_bench_op == "W1M") ? 1048576U : 4096U;
  const uint32_t qd = std::max<uint32_t>(1, FLAGS_bench_qd);

  std::vector<ShmBuf> bufs(qd);
  for (uint32_t q = 0; q < qd; ++q) {
    if (sdk.AllocShm(io_sz, &bufs[q]) != 0) return 4;
    std::memset(bufs[q].ptr, static_cast<int>(0x41 + (FLAGS_worker_id & 0x1F)),
                io_sz);
  }

  const uint32_t prefill_blks =
      std::max<uint32_t>(1, FLAGS_prefill_blocks_4k);
  const uint32_t warm_ops =
      std::max<uint32_t>(16, static_cast<uint32_t>(fds.size()));
  for (uint32_t w = 0; w < warm_ops; ++w) {
    const uint32_t wfd = fds[w % fds.size()];
    const uint64_t off = (w % prefill_blks) * static_cast<uint64_t>(io_sz);
    if (is_write) {
      sdk.PwriteShm(wfd, off, bufs[0], io_sz, /*o_direct=*/true);
    } else {
      uint32_t rb = 0;
      sdk.PreadShm(wfd, off, bufs[0], io_sz, &rb);
    }
  }

  if (FLAGS_ready_fd >= 0) {
    char r = 49;
    ssize_t wr = ::write(FLAGS_ready_fd, &r, 1);
    (void)wr;
    ::close(FLAGS_ready_fd);
  }
  if (FLAGS_go_fd >= 0) {
    char g = 0;
    ssize_t rr = ::read(FLAGS_go_fd, &g, 1);
    (void)rr;
    ::close(FLAGS_go_fd);
  }

  std::atomic<uint32_t> next_op{0};
  std::atomic<uint64_t> ok_cnt{0};
  std::atomic<uint64_t> err_cnt{0};
  std::mutex lmu;
  std::vector<uint64_t> lats_ns;
  if (FLAGS_bench_secs == 0) {
    lats_ns.reserve(FLAGS_bench_ops);
  }

  const uint64_t t0 = NowNs();
  const uint64_t end_ns =
      FLAGS_bench_secs > 0
          ? (t0 + uint64_t{FLAGS_bench_secs} * 1000000000ULL)
          : 0;
  std::vector<std::thread> threads;
  threads.reserve(qd);
  for (uint32_t q = 0; q < qd; ++q) {
    threads.emplace_back([&, q]() {
      std::vector<uint64_t> local_lats;
      local_lats.reserve(FLAGS_bench_secs > 0 ? 16384
                                              : (FLAGS_bench_ops / qd + 8));
      uint64_t t_ok = 0, t_err = 0;
      uint64_t step = q * 17ULL;
      for (;;) {
        uint64_t idx = 0;
        if (FLAGS_bench_secs > 0) {
          if (NowNs() >= end_ns) break;
          idx = step++;
        } else {
          const uint32_t cur = next_op.fetch_add(1, std::memory_order_relaxed);
          if (cur >= FLAGS_bench_ops) break;
          idx = cur;
        }
        const uint32_t f_slot = static_cast<uint32_t>(idx % fds.size());
        const uint32_t wfd = fds[f_slot];
        const uint32_t page_idx =
            is_ec_4k
                ? static_cast<uint32_t>((idx * 37ULL + q * 13ULL) & 255ULL)
                : static_cast<uint32_t>(idx % prefill_blks);
        const uint64_t off = page_idx * static_cast<uint64_t>(io_sz);
        const uint64_t s0 = NowNs();
        int rc = 0;
        if (is_write) {
          rc = sdk.PwriteShm(wfd, off, bufs[q], io_sz, /*o_direct=*/true);
        } else {
          uint32_t rb = 0;
          rc = sdk.PreadShm(wfd, off, bufs[q], io_sz, &rb);
          if (rc == 0 && rb != io_sz) rc = -EIO;
          if (rc == 0 && is_ec_4k) {
            const uint8_t exp = static_cast<uint8_t>(
                ((page_idx * 17U) ^ (FLAGS_worker_id * 31U + f_slot + 0x5AU)) &
                0xFFU);
            const auto* p = static_cast<const uint8_t*>(bufs[q].ptr);
            if (p[0] != exp || p[2047] != exp || p[4095] != exp) {
              rc = -EIO;
            } else if (qd == 1) {
              for (uint32_t k = 0; k < 4096; ++k) {
                if (p[k] != exp) {
                  rc = -EIO;
                  break;
                }
              }
            }
          }
        }
        const uint64_t dt = NowNs() - s0;
        if (rc == 0) {
          ++t_ok;
          if (FLAGS_bench_secs == 0 ||
              ((t_ok & 7ULL) == 0ULL && local_lats.size() < 200000)) {
            local_lats.push_back(dt);
          }
        } else {
          ++t_err;
        }
      }
      ok_cnt.fetch_add(t_ok, std::memory_order_relaxed);
      err_cnt.fetch_add(t_err, std::memory_order_relaxed);
      std::lock_guard<std::mutex> lk(lmu);
      lats_ns.insert(lats_ns.end(), local_lats.begin(), local_lats.end());
    });
  }
  for (auto& t : threads) t.join();
  const uint64_t t1 = NowNs();

  for (const auto& b : bufs) sdk.FreeShm(b);
  for (uint32_t wfd : fds) sdk.CloseFd(wfd);
  sdk.Close();

  BenchWorkerReport rep;
  rep.ok = ok_cnt.load();
  rep.err = err_cnt.load();
  rep.elapsed_ns = (t1 > t0) ? (t1 - t0) : 1;
  rep.p50_us = PercentileUs(lats_ns, 0.50);
  rep.p99_us = PercentileUs(lats_ns, 0.99);

  if (FLAGS_report_fd >= 0) {
    ssize_t wr = ::write(FLAGS_report_fd, &rep, sizeof(rep));
    (void)wr;
    ::close(FLAGS_report_fd);
  }
  return rep.err == 0 ? 0 : 1;
}

bool RunLiveT9(const std::string& exe_path, const std::string& uds_path,
               SnDaemon* daemon) {
  std::string mon;
  const bool mon_ok = CheckFiMrCacheMonitor(&mon);
  const uint64_t hp_before = ReadHugePagesFree();
  std::printf("T9_START fi_mr_cache_monitor=%s hugepages_free_before=%llu\n",
              mon_ok ? mon.c_str() : "unset",
              static_cast<unsigned long long>(hp_before));
  if (hp_before < 16) {
    std::fprintf(stderr, "T9 requires >=16 free hugepages, got %llu\n",
                 static_cast<unsigned long long>(hp_before));
    return false;
  }

  // Create canary file before spawning T9 workers.
  SnSdkClient::Config pcfg;
  pcfg.uds_path = uds_path;
  pcfg.initial_segment_bytes = 2ULL * 1024 * 1024;
  pcfg.prefer_hugepages = true;
  pcfg.hugepage_reserve_pages = 8;
  SnSdkClient parent_sdk(pcfg);
  if (parent_sdk.Connect() != 0) {
    std::fprintf(stderr, "parent_sdk connect failed\n");
    return false;
  }
  uint32_t cfd = 0;
  if (parent_sdk.Create(kRootIno, "canary_live", 0644, O_RDWR, &cfd) != 0) {
    std::fprintf(stderr, "canary create failed\n");
    return false;
  }
  std::vector<uint8_t> canary(4096, 0xC3);
  if (parent_sdk.Pwrite(cfd, 0, canary.data(), canary.size(), true) != 0 ||
      parent_sdk.Fsync(cfd) != 0) {
    std::fprintf(stderr, "canary write failed\n");
    return false;
  }
  const uint64_t hp_with_parent = ReadHugePagesFree();

  uint64_t min_hp_during = hp_with_parent;
  constexpr int kRounds = 3;
  constexpr int kWorkers = 4;

  for (int r = 0; r < kRounds; ++r) {
    struct Child {
      pid_t pid;
      int ready_r;
    };
    std::vector<Child> children;
    for (int w = 0; w < kWorkers; ++w) {
      int rpipe[2] = {-1, -1};
      if (::pipe(rpipe) != 0) return false;
      ClearCloexec(rpipe[1]);
      std::string uds_arg = "--uds=" + uds_path;
      std::string wid_arg = "--worker_id=" + std::to_string(w);
      std::string tag_arg = "--worker_tag=" + std::to_string(r);
      std::string rfd_arg = "--ready_fd=" + std::to_string(rpipe[1]);

      pid_t pid = ::fork();
      if (pid < 0) return false;
      if (pid == 0) {
        ::close(rpipe[0]);
        char* argv[] = {
            const_cast<char*>(exe_path.c_str()),
            const_cast<char*>("--role=t9_worker"),
            const_cast<char*>(uds_arg.c_str()),
            const_cast<char*>(wid_arg.c_str()),
            const_cast<char*>(tag_arg.c_str()),
            const_cast<char*>(rfd_arg.c_str()),
            nullptr,
        };
        ::execv(exe_path.c_str(), argv);
        ::_exit(127);
      }
      ::close(rpipe[1]);
      children.push_back({pid, rpipe[0]});
    }

    for (const auto& c : children) {
      char ch = 0;
      if (::read(c.ready_r, &ch, 1) != 1) {
        std::fprintf(stderr, "T9 child exited before ready\n");
        for (const auto& k : children) ::kill(k.pid, SIGKILL);
        return false;
      }
      ::close(c.ready_r);
    }

    const uint64_t hp_during = ReadHugePagesFree();
    min_hp_during = std::min(min_hp_during, hp_during);
    std::this_thread::sleep_for(std::chrono::milliseconds(15));

    for (const auto& c : children) ::kill(c.pid, SIGKILL);
    for (const auto& c : children) {
      int st = 0;
      ::waitpid(c.pid, &st, 0);
    }
  }

  for (int i = 0; i < 600 && daemon->ActiveSessionCount() > 1; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  const uint64_t hp_after_workers = ReadHugePagesFree();

  std::vector<uint8_t> cr(4096, 0);
  uint32_t rb = 0;
  if (parent_sdk.Pread(cfd, 0, cr.data(), cr.size(), &rb) != 0 || rb != 4096 ||
      cr != canary) {
    std::fprintf(stderr, "T9 canary verification failed\n");
    return false;
  }
  const uint64_t expected_drained =
      daemon->TotalDrainedSessions() + 1ULL;  // +1 for parent_sdk
  parent_sdk.CloseFd(cfd);
  parent_sdk.Close();

  for (int i = 0; i < 600 &&
                  (daemon->ActiveSessionCount() > 0 ||
                   daemon->TotalDrainedSessions() < expected_drained);
       ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  const uint64_t hp_after_all = ReadHugePagesFree();

  std::printf(
      "PASS LIVE_T9 hp_before=%llu hp_with_parent=%llu min_hp_during=%llu "
      "hp_after_workers=%llu hp_after_all=%llu drained=%llu expected=%llu active=%zu\n",
      static_cast<unsigned long long>(hp_before),
      static_cast<unsigned long long>(hp_with_parent),
      static_cast<unsigned long long>(min_hp_during),
      static_cast<unsigned long long>(hp_after_workers),
      static_cast<unsigned long long>(hp_after_all),
      static_cast<unsigned long long>(daemon->TotalDrainedSessions()),
      static_cast<unsigned long long>(expected_drained),
      daemon->ActiveSessionCount());

  return min_hp_during < hp_with_parent &&
         hp_after_workers == hp_with_parent && hp_after_all == hp_before &&
         daemon->TotalDrainedSessions() >= expected_drained &&
         daemon->ActiveSessionCount() == 0;
}

bool RunLiveLatency(const std::string& uds_path) {
  SnSdkClient::Config cfg;
  cfg.uds_path = uds_path;
  cfg.initial_segment_bytes = 4ULL * 1024 * 1024;
  cfg.prefer_hugepages = true;
  cfg.hugepage_reserve_pages = 8;
  cfg.cq_spin_us = FLAGS_cq_spin_us;
  cfg.rpc_timeout_ms = 10000;
  cfg.trace_latency = FLAGS_trace_latency;

  SnSdkClient sdk(cfg);
  if (sdk.Connect() != 0) return false;

  uint32_t rfd = 0, wfd = 0;
  if (sdk.Create(kRootIno, FLAGS_file_prefix + "lat_r4k", 0644, O_RDWR, &rfd) !=
      0) {
    return false;
  }
  if (sdk.Create(kRootIno, FLAGS_file_prefix + "lat_w4k", 0644, O_RDWR, &wfd) !=
      0) {
    return false;
  }

  ShmBuf buf{};
  if (sdk.AllocShm(1048576, &buf) != 0) return false;
  std::memset(buf.ptr, 0x5E, 1048576);
  // Pre-fill lat_r4k with 64 separate 4K RP blocks (matching RP_2G1 read path).
  for (uint32_t i = 0; i < 64; ++i) {
    if (sdk.PwriteShm(rfd, i * 4096ULL, buf, 4096, true) != 0) {
      return false;
    }
  }
  if (sdk.Fsync(rfd) != 0) return false;

  // Warmup 200 reads & writes.
  uint32_t rb = 0;
  for (int i = 0; i < 200; ++i) {
    sdk.PreadShm(rfd, (i % 64) * 4096ULL, buf, 4096, &rb);
    sdk.PwriteShm(wfd, (i % 64) * 4096ULL, buf, 4096, true);
  }

  auto measure = [&](const char* name, uint32_t target_fd, bool is_write) {
    if (FLAGS_trace_latency) {
      sdk.ResetLatencyTrace();
    }
    std::vector<uint64_t> lats;
    lats.reserve(FLAGS_latency_iters);
    const uint64_t t0 = NowNs();
    for (uint32_t i = 0; i < FLAGS_latency_iters; ++i) {
      const uint64_t off = (i % 64) * 4096ULL;
      const uint64_t s0 = NowNs();
      int rc = 0;
      if (is_write) {
        rc = sdk.PwriteShm(target_fd, off, buf, 4096, /*o_direct=*/true);
      } else {
        uint32_t got = 0;
        rc = sdk.PreadShm(target_fd, off, buf, 4096, &got);
        if (rc == 0 && got != 4096) rc = -EIO;
      }
      const uint64_t dt = NowNs() - s0;
      if (rc != 0) {
        std::fprintf(stderr, "latency %s failed rc=%d\n", name, rc);
        return false;
      }
      lats.push_back(dt);
    }
    const uint64_t t1 = NowNs();
    double sum_ns = 0.0;
    for (uint64_t x : lats) sum_ns += static_cast<double>(x);
    const double avg_us = sum_ns / static_cast<double>(lats.size()) / 1000.0;
    const double p50_us = PercentileUs(lats, 0.50);
    const double p99_us = PercentileUs(lats, 0.99);
    const double iops =
        static_cast<double>(lats.size()) * 1e9 / static_cast<double>(t1 - t0);
    std::printf(
        "SDK_LAT %s cores=%u iters=%u avg_us=%.2f p50_us=%.2f p99_us=%.2f "
        "iops=%.0f huge=%d\n",
        name, FLAGS_cores, FLAGS_latency_iters, avg_us, p50_us, p99_us, iops,
        sdk.LastSegmentUsedHugePages() ? 1 : 0);
    if (FLAGS_trace_latency) {
      sdk.DumpLatencyTrace(name);
    }
    return true;
  };

  bool ok = measure("R4K_QD1", rfd, false) &&
            measure("W4K_DIRECT_QD1", wfd, true);
  sdk.FreeShm(buf);
  sdk.CloseFd(rfd);
  sdk.CloseFd(wfd);
  sdk.Close();
  return ok;
}

bool RunLiveBench(const std::string& exe_path, const std::string& uds_path,
                  ChunkEngine* engine) {
  const uint32_t nclients = FLAGS_num_clients;
  SnSdkClient::Config cfg;
  cfg.uds_path = uds_path;
  cfg.initial_segment_bytes = 4ULL * 1024 * 1024;
  cfg.prefer_hugepages = true;
  cfg.hugepage_reserve_pages = 8;
  SnSdkClient setup_sdk(cfg);
  if (setup_sdk.Connect() != 0) return false;

  const uint32_t kFilesPerWorker =
      std::max<uint32_t>(1, FLAGS_files_per_worker);
  const uint32_t prefill_blks =
      std::max<uint32_t>(1, FLAGS_prefill_blocks_4k);
  std::vector<Ino> inos_4k(nclients * kFilesPerWorker, 0);
  std::vector<Ino> inos_1m(nclients * kFilesPerWorker, 0);
  std::vector<uint8_t> seed(1048576, 0x77);
  ShmBuf seed_shm{};
  if (engine == nullptr) {
    if (setup_sdk.AllocShm(1048576, &seed_shm) != 0) return false;
    std::memset(seed_shm.ptr, 0x77, 1048576);
  }
  for (uint32_t i = 0; i < nclients * kFilesPerWorker; ++i) {
    uint32_t fd = 0;
    Attr a4{};
    if (setup_sdk.Create(kRootIno,
                         FLAGS_file_prefix + "bench4k_" + std::to_string(i),
                         0644, O_RDWR, &fd, &a4) != 0) {
      if (seed_shm.Valid()) setup_sdk.FreeShm(seed_shm);
      return false;
    }
    inos_4k[i] = a4.ino;
    if (engine != nullptr) {
      setup_sdk.CloseFd(fd);
      for (uint32_t k = 0; k < prefill_blks; ++k) {
        ChunkEngine::WriteFlags wf;
        wf.o_direct = true;
        if (engine->Write(a4.ino, k * 4096ULL, seed.data(), 4096, wf) != 0) {
          return false;
        }
      }
      if (engine->Fsync(a4.ino) != 0) return false;
    } else if (FLAGS_only_op == "R4K_EC") {
      const uint32_t w_id = i / kFilesPerWorker;
      const uint32_t f_slot = i % kFilesPerWorker;
      auto* dst = static_cast<uint8_t*>(seed_shm.ptr);
      for (uint32_t p = 0; p < 256; ++p) {
        const uint8_t val = static_cast<uint8_t>(
            ((p * 17U) ^ (w_id * 31U + f_slot + 0x5AU)) & 0xFFU);
        std::memset(dst + p * 4096U, val, 4096);
      }
      if (setup_sdk.PwriteShm(fd, 0, seed_shm, 1048576, true) != 0) {
        setup_sdk.FreeShm(seed_shm);
        return false;
      }
      if (setup_sdk.Fsync(fd) != 0 || setup_sdk.CloseFd(fd) != 0) {
        setup_sdk.FreeShm(seed_shm);
        return false;
      }
    } else {
      for (uint32_t k = 0; k < prefill_blks; ++k) {
        if (setup_sdk.PwriteShm(fd, k * 4096ULL, seed_shm, 4096, true) != 0) {
          setup_sdk.FreeShm(seed_shm);
          return false;
        }
      }
      if (setup_sdk.Fsync(fd) != 0 || setup_sdk.CloseFd(fd) != 0) {
        setup_sdk.FreeShm(seed_shm);
        return false;
      }
    }

    if (FLAGS_bw_ops_per_client > 0) {
      Attr a1{};
      if (setup_sdk.Create(kRootIno,
                           FLAGS_file_prefix + "bench1m_" + std::to_string(i),
                           0644, O_RDWR, &fd, &a1) != 0) {
        if (seed_shm.Valid()) setup_sdk.FreeShm(seed_shm);
        return false;
      }
      inos_1m[i] = a1.ino;
      if (engine != nullptr) {
        setup_sdk.CloseFd(fd);
        for (uint32_t m = 0; m < 16; ++m) {
          ChunkEngine::WriteFlags wf;
          wf.o_direct = true;
          if (engine->Write(a1.ino, m * 1048576ULL, seed.data(), 1048576, wf) !=
              0) {
            return false;
          }
        }
        if (engine->Fsync(a1.ino) != 0) return false;
      } else {
        for (uint32_t m = 0; m < 16; ++m) {
          if (setup_sdk.PwriteShm(fd, m * 1048576ULL, seed_shm, 1048576, true) !=
              0) {
            setup_sdk.FreeShm(seed_shm);
            return false;
          }
        }
        if (setup_sdk.Fsync(fd) != 0 || setup_sdk.CloseFd(fd) != 0) {
          setup_sdk.FreeShm(seed_shm);
          return false;
        }
      }
    }
  }
  if (seed_shm.Valid()) setup_sdk.FreeShm(seed_shm);

  auto run_op = [&](const std::string& op, uint32_t io_sz,
                    const std::vector<Ino>& target_list, uint32_t ops_per,
                    uint32_t qd_per, double* out_iops = nullptr,
                    double* out_p50 = nullptr, double* out_p99 = nullptr) {
    struct WProc {
      pid_t pid;
      int ready_r;
      int go_w;
      int rep_r;
    };
    std::vector<WProc> procs;
    for (uint32_t i = 0; i < nclients; ++i) {
      int rpipe[2], gpipe[2], ppipe[2];
      if (::pipe(rpipe) != 0 || ::pipe(gpipe) != 0 || ::pipe(ppipe) != 0) {
        return false;
      }
      ClearCloexec(rpipe[1]);
      ClearCloexec(gpipe[0]);
      ClearCloexec(ppipe[1]);

      std::string uds_arg = "--uds=" + uds_path;
      std::string wid_arg = "--worker_id=" + std::to_string(i);
      std::string inos_str;
      for (uint32_t k = 0; k < kFilesPerWorker; ++k) {
        if (k > 0) inos_str.push_back(',');
        inos_str += std::to_string(target_list[i * kFilesPerWorker + k]);
      }
      std::string ino_arg = "--worker_inos=" + inos_str;
      std::string op_arg = "--bench_op=" + op;
      std::string ops_arg = "--bench_ops=" + std::to_string(ops_per);
      std::string qd_arg = "--bench_qd=" + std::to_string(qd_per);
      std::string rfd_arg = "--ready_fd=" + std::to_string(rpipe[1]);
      std::string gfd_arg = "--go_fd=" + std::to_string(gpipe[0]);
      std::string pfd_arg = "--report_fd=" + std::to_string(ppipe[1]);
      std::string cqs_arg = "--cq_spin_us=" + std::to_string(FLAGS_cq_spin_us);
      std::string secs_arg = "--bench_secs=" + std::to_string(FLAGS_bench_secs);
      std::string pf_arg = "--prefill_blocks_4k=" + std::to_string(prefill_blks);
      std::string tr_arg = std::string("--trace_latency=") +
                           (FLAGS_trace_latency ? "true" : "false");

      pid_t pid = ::fork();
      if (pid < 0) return false;
      if (pid == 0) {
        ::close(rpipe[0]);
        ::close(gpipe[1]);
        ::close(ppipe[0]);
        char* argv[] = {
            const_cast<char*>(exe_path.c_str()),
            const_cast<char*>("--role=bench_worker"),
            const_cast<char*>(uds_arg.c_str()),
            const_cast<char*>(wid_arg.c_str()),
            const_cast<char*>(ino_arg.c_str()),
            const_cast<char*>(op_arg.c_str()),
            const_cast<char*>(ops_arg.c_str()),
            const_cast<char*>(qd_arg.c_str()),
            const_cast<char*>(rfd_arg.c_str()),
            const_cast<char*>(gfd_arg.c_str()),
            const_cast<char*>(pfd_arg.c_str()),
            const_cast<char*>(cqs_arg.c_str()),
            const_cast<char*>(secs_arg.c_str()),
            const_cast<char*>(pf_arg.c_str()),
            const_cast<char*>(tr_arg.c_str()),
            nullptr,
        };
        ::execv(exe_path.c_str(), argv);
        ::_exit(127);
      }
      ::close(rpipe[1]);
      ::close(gpipe[0]);
      ::close(ppipe[1]);
      procs.push_back({pid, rpipe[0], gpipe[1], ppipe[0]});
    }

    for (const auto& p : procs) {
      char r = 0;
      if (::read(p.ready_r, &r, 1) != 1) return false;
      ::close(p.ready_r);
    }

    setup_sdk.ResetLatencyTrace();
    const uint64_t t0 = NowNs();
    for (const auto& p : procs) {
      char g = '1';
      ssize_t wr = ::write(p.go_w, &g, 1);
      (void)wr;
      ::close(p.go_w);
    }

    uint64_t sum_ok = 0, sum_err = 0;
    double max_p50 = 0.0, max_p99 = 0.0;
    for (const auto& p : procs) {
      BenchWorkerReport rep{};
      ssize_t rr = ::read(p.rep_r, &rep, sizeof(rep));
      ::close(p.rep_r);
      int st = 0;
      ::waitpid(p.pid, &st, 0);
      if (rr != sizeof(rep)) return false;
      sum_ok += rep.ok;
      sum_err += rep.err;
      max_p50 = std::max(max_p50, rep.p50_us);
      max_p99 = std::max(max_p99, rep.p99_us);
    }
    const uint64_t t1 = NowNs();
    const double secs = static_cast<double>(t1 - t0) / 1e9;
    const double iops = static_cast<double>(sum_ok) / secs;
    const double gibs =
        (static_cast<double>(sum_ok) * io_sz) / secs / (1024.0 * 1024.0 * 1024.0);
    std::printf(
        "SDK_BENCH %s cores=%u procs=%u qd_total=%u files=%u ok=%llu err=%llu "
        "iops=%.0f bw_GiB_s=%.3f max_p50_us=%.1f max_p99_us=%.1f\n",
        op.c_str(), FLAGS_cores, nclients, nclients * qd_per,
        nclients * kFilesPerWorker,
        static_cast<unsigned long long>(sum_ok),
        static_cast<unsigned long long>(sum_err), iops, gibs, max_p50,
        max_p99);
    std::string lbl = "BENCH_" + op;
    setup_sdk.DumpLatencyTrace(lbl.c_str());
    if (out_iops) *out_iops = iops;
    if (out_p50) *out_p50 = max_p50;
    if (out_p99) *out_p99 = max_p99;
    return sum_err == 0;
  };

  auto run_repeated = [&](const std::string& op, uint32_t io_sz,
                          const std::vector<Ino>& target_list,
                          uint32_t ops_per, uint32_t qd_per) -> bool {
    const uint32_t reps = std::max<uint32_t>(1, FLAGS_bench_repeats);
    std::vector<double> viops, vp50, vp99;
    for (uint32_t r = 0; r < reps; ++r) {
      double iops = 0, p50 = 0, p99 = 0;
      if (!run_op(op, io_sz, target_list, ops_per, qd_per, &iops, &p50, &p99)) {
        return false;
      }
      viops.push_back(iops);
      vp50.push_back(p50);
      vp99.push_back(p99);
    }
    if (reps > 1) {
      std::sort(viops.begin(), viops.end());
      std::sort(vp50.begin(), vp50.end());
      std::sort(vp99.begin(), vp99.end());
      const size_t mid = reps / 2;
      std::printf(
          "SDK_BENCH_MEDIAN %s cores=%u procs=%u qd_total=%u files=%u reps=%u "
          "med_iops=%.0f med_p50_us=%.1f med_p99_us=%.1f\n",
          op.c_str(), FLAGS_cores, nclients, nclients * qd_per,
          nclients * kFilesPerWorker, reps, viops[mid], vp50[mid], vp99[mid]);
    }
    return true;
  };

  bool ok = true;
  if (FLAGS_only_op.empty() || FLAGS_only_op == "R4K") {
    ok = ok && run_repeated("R4K", 4096, inos_4k, FLAGS_ops_per_client,
                            FLAGS_client_qd_4k);
  }
  if (ok && (FLAGS_only_op.empty() || FLAGS_only_op == "W4K")) {
    ok = ok && run_repeated("W4K", 4096, inos_4k, FLAGS_ops_per_client,
                            FLAGS_client_qd_4k);
  }
  if (ok && FLAGS_only_op == "R4K_EC") {
    ok = ok && run_repeated("R4K_EC", 4096, inos_4k, FLAGS_ops_per_client,
                            FLAGS_client_qd_4k);
  }
  if (ok && FLAGS_bw_ops_per_client > 0) {
    ok = run_op("R1M", 1048576, inos_1m, FLAGS_bw_ops_per_client,
                FLAGS_client_qd_1m) &&
         run_op("W1M", 1048576, inos_1m, FLAGS_bw_ops_per_client,
                FLAGS_client_qd_1m);
  }
  setup_sdk.Close();
  return ok;
}

}  // namespace
}  // namespace sn
}  // namespace client
}  // namespace dingofs

int main(int argc, char** argv) {
  google::InitGoogleLogging(argv[0]);
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  FLAGS_stderrthreshold = google::ERROR;

  if (FLAGS_role == "t9_worker") {
    return dingofs::client::sn::RunT9Worker();
  }
  if (FLAGS_role == "bench_worker") {
    return dingofs::client::sn::RunBenchWorker();
  }

  if (!FLAGS_external_uds.empty()) {
    using namespace dingofs::client::sn;
    char exe_buf[4096] = {};
    ssize_t nexe = ::readlink("/proc/self/exe", exe_buf, sizeof(exe_buf) - 1);
    const std::string exe_path =
        (nexe > 0) ? std::string(exe_buf, static_cast<size_t>(nexe))
                   : argv[0];
    bool ok = true;
    if (FLAGS_mode == "all" || FLAGS_mode == "latency") {
      ok &= RunLiveLatency(FLAGS_external_uds);
    }
    if (ok && (FLAGS_mode == "all" || FLAGS_mode == "bench")) {
      ok &= RunLiveBench(exe_path, FLAGS_external_uds, nullptr);
    }
    std::printf("SN_LIVE_DONE mode=%s status=%s\n", FLAGS_mode.c_str(),
                ok ? "OK" : "FAIL");
    return ok ? 0 : 1;
  }

  if (FLAGS_cont.empty()) {
    std::fprintf(stderr, "--cont is required\n");
    return 1;
  }

  using namespace dingofs::client::sn;
  LibdaosTransport::Config tcfg;
  tcfg.options.pool = FLAGS_pool;
  tcfg.options.container = FLAGS_cont;
  tcfg.options.fs_id = 1;
  tcfg.options.obj_shards = FLAGS_obj_shards;
  tcfg.options.dkey_buckets = 64;
  tcfg.options.rp_oclass = "RP_2G1";
  tcfg.options.ec_oclass = "EC_2P1G1";
  tcfg.options.ec_cell_sz = FLAGS_ec_cell_sz;
  tcfg.options.full_stripe_bytes = FLAGS_full_stripe_bytes;
  tcfg.max_inflight_per_shard = 512;

  std::string err;
  if (!dingofs::blockaccess::NormalizeAndValidateDaosLayout(&tcfg.options,
                                                            &err)) {
    std::fprintf(stderr, "Layout error: %s\n", err.c_str());
    return 1;
  }

  LibdaosTransport transport(tcfg);
  if (transport.Init() != 0) {
    std::fprintf(stderr, "LibdaosTransport::Init failed\n");
    return 1;
  }

  SnRuntime::Options rcfg;
  rcfg.shards = FLAGS_cores;
  if (FLAGS_base_cpu >= 0) {
    for (uint32_t i = 0; i < FLAGS_cores; ++i) {
      rcfg.cpu_of_shard.push_back(FLAGS_base_cpu + static_cast<int>(i));
    }
  }
  rcfg.poll_mode = PollMode::kLowLatency;
  rcfg.prewarm = true;

  SnRuntime runtime(rcfg, &transport);
  if (runtime.Start() != 0) {
    std::fprintf(stderr, "SnRuntime::Start failed\n");
    return 1;
  }

  MemoryAsyncMeta::Config mcfg;
  mcfg.chunk_size = 64ULL * 1024 * 1024;
  mcfg.compacted_ttl_ms = 180000;
  MemoryAsyncMeta meta(mcfg);
  {
    SetAttrReq root_rw;
    root_rw.has_mode = true;
    root_rw.mode = 0777;
    std::latch l(1);
    meta.SetAttr(kRootIno, root_rw, [&](int, const Attr&) { l.count_down(); });
    l.wait();
  }

  ChunkEngine::Config ecfg;
  ecfg.daos_opts = tcfg.options;
  ecfg.chunk_size = 64ULL * 1024 * 1024;
  ecfg.block_size = 1048576;
  ecfg.direct_write_threshold = 262144;
  ecfg.max_inflight_writes_per_chunk = 512;

  ChunkEngine engine(ecfg, &runtime, &meta);
  if (engine.Init() != 0) {
    std::fprintf(stderr, "ChunkEngine::Init failed\n");
    return 1;
  }

  const std::string tag = std::to_string(static_cast<long>(::getpid()));
  SnDaemon::Config dcfg;
  dcfg.uds_path = "/tmp/dingofs_sn_live_" + tag + ".sock";
  dcfg.lock_path = "/tmp/dingofs_sn_live_" + tag + ".lock";
  dcfg.client_id = "sn-live-" + tag;
  dcfg.busy_spin_us = 100;

  SnDaemon daemon(dcfg, &engine, &meta);
  if (daemon.Start() != 0) {
    std::fprintf(stderr, "SnDaemon::Start failed\n");
    return 1;
  }

  char exe_buf[4096] = {};
  ssize_t nexe = ::readlink("/proc/self/exe", exe_buf, sizeof(exe_buf) - 1);
  const std::string exe_path =
      (nexe > 0) ? std::string(exe_buf, static_cast<size_t>(nexe)) : argv[0];

  bool ok = true;
  if (FLAGS_mode == "all" || FLAGS_mode == "t9") {
    ok &= RunLiveT9(exe_path, dcfg.uds_path, &daemon);
  }
  if (ok && (FLAGS_mode == "all" || FLAGS_mode == "latency")) {
    ok &= RunLiveLatency(dcfg.uds_path);
  }
  if (ok && (FLAGS_mode == "all" || FLAGS_mode == "bench")) {
    ok &= RunLiveBench(exe_path, dcfg.uds_path, &engine);
  }

  daemon.Stop();
  ::unlink(dcfg.lock_path.c_str());
  engine.Stop();
  runtime.Stop();
  transport.Close();
  std::printf("SN_LIVE_DONE mode=%s status=%s\n", FLAGS_mode.c_str(),
              ok ? "OK" : "FAIL");
  return ok ? 0 : 1;
}
