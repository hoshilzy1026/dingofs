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

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <time.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <latch>
#include <memory>
#include <mutex>
#include <numeric>
#include <string>
#include <vector>

#include "client/sn/chunk_engine.h"
#include "client/sn/libdaos_transport.h"
#include "client/sn/memory_async_meta.h"
#include "client/sn/sn_runtime.h"
#include "common/blockaccess/daos/daos_common.h"

DEFINE_string(pool, "tank", "DAOS pool name or UUID");
DEFINE_string(cont, "", "DAOS container name or UUID");
DEFINE_string(mode, "all", "Run mode: all | tests | bench");
DEFINE_uint32(cores, 8, "Number of CoreReactor shards");
DEFINE_int32(base_cpu, 32, "Starting NUMA1 physical CPU (-1 for unpinned)");
DEFINE_string(sn_poll_mode, "low_latency", "low_latency or power_save");
DEFINE_uint32(obj_shards, 1024, "DAOS object shards");
DEFINE_uint32(ec_cell_sz, 131072, "DAOS EC cell size");
DEFINE_uint32(full_stripe_bytes, 262144, "DAOS full stripe threshold");
DEFINE_uint32(ops_per_shard, 25000, "4K ops per shard in bench");
DEFINE_uint32(bw_ops_per_shard, 768, "1M ops per shard in bench");
DEFINE_uint32(qd, 32, "Total concurrent queue depth for 4K bench");
DEFINE_uint32(bw_qd, 16, "Total concurrent queue depth for 1M bench");
DEFINE_uint32(num_files, 1024, "Pre-created file count for 4K bench");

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

uint64_t ProcessCpuNs() {
  struct timespec ts {};
  clock_gettime(CLOCK_PROCESS_CPUTIME_ID, &ts);
  return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL +
         static_cast<uint64_t>(ts.tv_nsec);
}

double ReadVmRssMiB() {
  std::ifstream f("/proc/self/status");
  std::string line;
  while (std::getline(f, line)) {
    if (line.rfind("VmRSS:", 0) == 0) {
      unsigned long kb = 0;
      if (std::sscanf(line.c_str() + 6, "%lu", &kb) == 1) {
        return static_cast<double>(kb) / 1024.0;
      }
    }
  }
  return 0.0;
}

void SyncTransportPut(SnRuntime* rt, IDaosTransport* tr, unsigned shard,
                      const blockaccess::DaosKeyRoute& route, const void* data,
                      uint32_t len, int* out_rc) {
  struct Req {
    IDaosTransport* tr;
    unsigned shard;
    blockaccess::DaosKeyRoute route;
    const void* data;
    uint32_t len;
    int rc{0};
    std::latch done{1};
  } req{tr, shard, route, data, len};
  IoCtx* work = new IoCtx();
  work->Reset();
  work->user_ctx = &req;
  work->run = [](blockcache::InboxWork* w) {
    auto* c = static_cast<IoCtx*>(w);
    auto* r = static_cast<Req*>(c->user_ctx);
    delete c;
    int rc = r->tr->SubmitPut(
        r->shard, r->route, r->data, r->len,
        [](void* ctx, int cb_rc, uint32_t) {
          auto* rr = static_cast<Req*>(ctx);
          rr->rc = cb_rc;
          rr->done.count_down();
        },
        r);
    if (rc != 0) {
      r->rc = rc;
      r->done.count_down();
    }
  };
  rt->PostWork(shard, work);
  req.done.wait();
  if (out_rc != nullptr) *out_rc = req.rc;
}

void SyncTransportPunch(SnRuntime* rt, IDaosTransport* tr, unsigned shard,
                        const blockaccess::DaosKeyRoute& route, int* out_rc) {
  struct Req {
    IDaosTransport* tr;
    unsigned shard;
    blockaccess::DaosKeyRoute route;
    int rc{0};
    std::latch done{1};
  } req{tr, shard, route};
  IoCtx* work = new IoCtx();
  work->Reset();
  work->user_ctx = &req;
  work->run = [](blockcache::InboxWork* w) {
    auto* c = static_cast<IoCtx*>(w);
    auto* r = static_cast<Req*>(c->user_ctx);
    delete c;
    int rc = r->tr->SubmitPunch(
        r->shard, r->route,
        [](void* ctx, int cb_rc, uint32_t) {
          auto* rr = static_cast<Req*>(ctx);
          rr->rc = cb_rc;
          rr->done.count_down();
        },
        r);
    if (rc != 0) {
      r->rc = rc;
      r->done.count_down();
    }
  };
  rt->PostWork(shard, work);
  req.done.wait();
  if (out_rc != nullptr) *out_rc = req.rc;
}

#define CHECK_OK(expr, msg)                                                \
  do {                                                                     \
    if (!(expr)) {                                                         \
      std::fprintf(stderr, "FAIL [%s:%d] %s\n", __FILE__, __LINE__, msg); \
      return false;                                                        \
    }                                                                      \
  } while (0)

bool RunLiveTests(SnRuntime* rt, LibdaosTransport* tr, MemoryAsyncMeta* meta,
                  ChunkEngine* eng, const blockaccess::DaosOptions& dopt) {
  // 1. LIVE_T1: 4K buffered + 256K direct overlapping -> read -> fsync -> remount
  {
    const Ino ino = 9001;
    CHECK_OK(eng->CreateFile(ino, 0) == 0, "T1 create");
    std::vector<uint8_t> b1(4096, 0x11);
    std::vector<uint8_t> d2(262144, 0x22);
    CHECK_OK(eng->Write(ino, 0, b1.data(), b1.size()) == 0, "T1 buf write");
    ChunkEngine::WriteFlags wf;
    wf.o_direct = true;
    CHECK_OK(eng->Write(ino, 0, d2.data(), d2.size(), wf) == 0, "T1 dir write");
    std::vector<uint8_t> rbuf(262144, 0);
    uint32_t rb = 0;
    CHECK_OK(eng->Read(ino, 0, rbuf.data(), rbuf.size(), &rb) == 0, "T1 read1");
    CHECK_OK(rb == 262144 && rbuf == d2, "T1 local verify");
    CHECK_OK(eng->Fsync(ino) == 0, "T1 fsync");
    eng->InvalidateLocalCachesForTest(ino);
    CHECK_OK(eng->Open(ino) == 0, "T1 reopen");
    std::fill(rbuf.begin(), rbuf.end(), 0);
    CHECK_OK(eng->Read(ino, 0, rbuf.data(), rbuf.size(), &rb) == 0, "T1 read2");
    CHECK_OK(rb == 262144 && rbuf == d2, "T1 remount verify");
    std::printf("PASS LIVE_T1\n");
  }

  // 2. LIVE_T2: Cross-chunk extend -> immediate Stat + hole zero read + EOF short read
  {
    const Ino ino = 9002;
    CHECK_OK(eng->CreateFile(ino, 0) == 0, "T2 create");
    const uint64_t cross_off = 65ULL * 1024ULL * 1024ULL;
    std::vector<uint8_t> d(4096, 0x33);
    CHECK_OK(eng->Write(ino, cross_off, d.data(), 4096) == 0, "T2 write");
    Attr a{};
    CHECK_OK(eng->Stat(ino, &a) == 0 && a.length == cross_off + 4096, "T2 stat");
    std::vector<uint8_t> zbuf(4096, 0xFF);
    uint32_t rb = 0;
    CHECK_OK(eng->Read(ino, 0, zbuf.data(), 4096, &rb) == 0 && rb == 4096, "T2 hole");
    CHECK_OK(zbuf == std::vector<uint8_t>(4096, 0), "T2 hole zeros");
    std::vector<uint8_t> ebuf(8192, 0xFF);
    CHECK_OK(eng->Read(ino, cross_off, ebuf.data(), 8192, &rb) == 0 && rb == 4096,
             "T2 short read");
    CHECK_OK(std::memcmp(ebuf.data(), d.data(), 4096) == 0, "T2 data");
    CHECK_OK(eng->Read(ino, cross_off + 4096, ebuf.data(), 4096, &rb) == 0 &&
                 rb == 0,
             "T2 beyond EOF");
    std::printf("PASS LIVE_T2\n");
  }

  // 3. LIVE_T4: 4K RP + 1M EC roundtrip
  {
    const Ino ino = 9004;
    CHECK_OK(eng->CreateFile(ino, 0) == 0, "T4 create");
    ChunkEngine::WriteFlags wf;
    wf.o_direct = true;
    std::vector<uint8_t> d4k(4096, 0x44);
    std::vector<uint8_t> d1m(1048576, 0x55);
    CHECK_OK(eng->Write(ino, 0, d4k.data(), 4096, wf) == 0, "T4 put 4k");
    CHECK_OK(eng->Write(ino, 1048576, d1m.data(), 1048576, wf) == 0,
             "T4 put 1m");
    CHECK_OK(eng->Fsync(ino) == 0, "T4 fsync");
    eng->InvalidateLocalCachesForTest(ino);
    CHECK_OK(eng->Open(ino) == 0, "T4 open");
    std::vector<uint8_t> r4k(4096, 0);
    std::vector<uint8_t> r1m(1048576, 0);
    uint32_t rb = 0;
    CHECK_OK(eng->Read(ino, 0, r4k.data(), 4096, &rb) == 0 && r4k == d4k,
             "T4 get 4k");
    CHECK_OK(eng->Read(ino, 1048576, r1m.data(), 1048576, &rb) == 0 &&
                 r1m == d1m,
             "T4 get 1m");
    std::printf("PASS LIVE_T4\n");
  }

  // 4. LIVE_T5: Compaction past 180s + missing S1 refreshes S2, missing S2 -> EIO
  {
    const Ino ino = 9005;
    CHECK_OK(eng->CreateFile(ino, 0) == 0, "T5 create");
    std::vector<uint8_t> d(4096, 0x66);
    CHECK_OK(eng->Write(ino, 0, d.data(), 4096) == 0, "T5 write");
    CHECK_OK(eng->Fsync(ino) == 0, "T5 fsync");
    std::vector<uint8_t> rbuf(4096, 0);
    uint32_t rb = 0;
    CHECK_OK(eng->Read(ino, 0, rbuf.data(), 4096, &rb) == 0 && rbuf == d,
             "T5 warm read");
    std::vector<Slice> old_sl;
    meta->ReadSlice(ino, 0, 0, true,
                    [&](int, uint64_t, const std::vector<Slice>& sl,
                        const std::vector<SliceId>&) { old_sl = sl; });
    CHECK_OK(old_sl.size() == 1, "T5 old slice");
    SliceId s1 = old_sl[0].id;
    SliceId s2 = 0;
    meta->AllocSliceId(1, [&](int, SliceId base, uint32_t) { s2 = base; });
    const auto route1 = blockaccess::RouteDaosBlock(s1, 0, 4096, dopt);
    const auto route2 = blockaccess::RouteDaosBlock(s2, 0, 4096, dopt);
    int prc = 0;
    SyncTransportPut(rt, tr, 0, route2, d.data(), 4096, &prc);
    CHECK_OK(prc == 0, "T5 put s2");
    SyncTransportPunch(rt, tr, 0, route1, &prc);
    CHECK_OK(prc == 0, "T5 punch s1");
    CHECK_OK(meta->CompactChunk(ino, 0, {{s2, 0, 4096, 0, 4096, false}}) == 0,
             "T5 compact");
    meta->AdvanceClockMs(185000);
    std::fill(rbuf.begin(), rbuf.end(), 0);
    CHECK_OK(eng->Read(ino, 0, rbuf.data(), 4096, &rb) == 0 && rbuf == d,
             "T5 refresh read s2");
    SyncTransportPunch(rt, tr, 0, route2, &prc);
    CHECK_OK(prc == 0, "T5 punch s2");
    CHECK_OK(eng->Read(ino, 0, rbuf.data(), 4096, &rb) == -EIO,
             "T5 double missing EIO");
    std::printf("PASS LIVE_T5\n");
  }

  // 5. LIVE_T14_T21_T27: Truncate fence rollback, >old_len extend, brand-new chunk 3
  {
    const Ino ino = 9027;
    CHECK_OK(eng->CreateFile(ino, 0) == 0, "T27 create");
    std::vector<uint8_t> orig(131072, 0x71);
    CHECK_OK(eng->Write(ino, 0, orig.data(), orig.size()) == 0, "T27 init write");
    CHECK_OK(eng->Fsync(ino) == 0, "T27 fsync1");

    meta->FailNextOp(MemoryAsyncMeta::OpType::kSetAttrSize, -EIO);
    CHECK_OK(eng->Truncate(ino, 32768) == -EIO, "T14 truncate fail");
    std::vector<uint8_t> check_orig(131072, 0);
    uint32_t rb = 0;
    CHECK_OK(eng->Read(ino, 0, check_orig.data(), check_orig.size(), &rb) == 0 &&
                 check_orig == orig,
             "T14 data preserved");

    auto hold_sa = meta->HoldNextOp(MemoryAsyncMeta::OpType::kSetAttrSize);
    std::latch tdone(1);
    int trc = -1;
    eng->TruncateAsync(ino, 32768, [&](int rc) {
      trc = rc;
      tdone.count_down();
    });
    CHECK_OK(hold_sa->WaitArrived(), "T27 hold arrived");

    const uint64_t new_chunk_off = 192ULL * 1024ULL * 1024ULL + 4096ULL;
    std::vector<uint8_t> bnew(4096, 0x79);
    ChunkEngine::WriteFlags wf;
    wf.o_direct = true;
    CHECK_OK(eng->Write(ino, new_chunk_off, bnew.data(), 4096, wf) == 0,
             "T27 brand new chunk write");
    hold_sa->Release();
    tdone.wait();
    CHECK_OK(trc == 0, "T27 trunc ok");
    CHECK_OK(eng->Fsync(ino) == 0, "T27 fsync2");
    eng->InvalidateLocalCachesForTest(ino);
    CHECK_OK(eng->Open(ino) == 0, "T27 reopen");
    Attr a{};
    CHECK_OK(eng->Stat(ino, &a) == 0 && a.length == new_chunk_off + 4096,
             "T27 stat");
    std::vector<uint8_t> out(4096, 0);
    CHECK_OK(eng->Read(ino, new_chunk_off, out.data(), 4096, &rb) == 0 &&
                 out == bnew,
             "T27 brand new read");
    std::printf("PASS LIVE_T14_T21_T27\n");
  }

  // 6. LIVE_T23_T28: CollapseRange + uncertain -ETIMEDOUT no-double-collapse
  {
    const Ino ino = 9028;
    CHECK_OK(eng->CreateFile(ino, 0) == 0, "T28 create");
    std::vector<uint8_t> d0(16384, 0x81);
    std::vector<uint8_t> d1(16384, 0x82);
    std::vector<uint8_t> d2(16384, 0x83);
    CHECK_OK(eng->Write(ino, 0, d0.data(), 16384) == 0, "T28 w0");
    CHECK_OK(eng->Write(ino, 16384, d1.data(), 16384) == 0, "T28 w1");
    CHECK_OK(eng->Write(ino, 32768, d2.data(), 16384) == 0, "T28 w2");

    meta->SetUncertainNextOp(MemoryAsyncMeta::OpType::kFallocate, -ETIMEDOUT);
    CHECK_OK(
        eng->Fallocate(ino, FallocateMode::kCollapseRange, 16384, 16384) == 0,
        "T28 uncertain collapse");
    Attr a{};
    CHECK_OK(eng->Stat(ino, &a) == 0 && a.length == 32768, "T28 no double");
    eng->InvalidateLocalCachesForTest(ino);
    CHECK_OK(eng->Open(ino) == 0, "T28 reopen");
    std::vector<uint8_t> out(32768, 0);
    uint32_t rb = 0;
    CHECK_OK(eng->Read(ino, 0, out.data(), 32768, &rb) == 0 && rb == 32768,
             "T28 read");
    CHECK_OK(out[0] == 0x81 && out[16383] == 0x81 && out[16384] == 0x83 &&
                 out[32767] == 0x83,
             "T28 verify content");
    std::printf("PASS LIVE_T23_T28\n");
  }

  return true;
}

void PrintBenchStat(const char* label, uint32_t shards, uint32_t qd,
                    uint32_t blk_bytes, uint64_t ops, uint64_t wall_ns,
                    uint64_t cpu_ns, std::vector<double>& lats_us) {
  std::sort(lats_us.begin(), lats_us.end());
  const double wall_s = static_cast<double>(wall_ns) / 1e9;
  const double iops = static_cast<double>(ops) / wall_s;
  const double gib_s =
      (static_cast<double>(ops) * blk_bytes / (1024.0 * 1024.0 * 1024.0)) /
      wall_s;
  const double avg_us =
      std::accumulate(lats_us.begin(), lats_us.end(), 0.0) /
      static_cast<double>(lats_us.size());
  const double p50 = lats_us[lats_us.size() / 2];
  const double p99 = lats_us[(lats_us.size() * 99) / 100];
  const double cpu_pct =
      wall_ns > 0 ? (static_cast<double>(cpu_ns) * 100.0 / wall_ns) : 0.0;
  std::printf(
      "RESULT %s shards=%u qd=%u ops=%llu iops=%.0f bw_GiB_s=%.3f "
      "avg_us=%.2f p50_us=%.2f p99_us=%.2f cpu_pct=%.1f\n",
      label, shards, qd, static_cast<unsigned long long>(ops), iops, gib_s,
      avg_us, p50, p99, cpu_pct);
}

bool RunBench(SnRuntime* rt, ChunkEngine* eng) {
  const uint32_t shards = FLAGS_cores;
  const uint32_t nfiles = FLAGS_num_files;
  const uint32_t n1m = 256;

  std::vector<std::vector<Ino>> r4k_inos(shards);
  std::vector<std::vector<Ino>> w4k_inos(shards);
  std::vector<std::vector<Ino>> r1m_inos(shards);

  auto pipeline_prep = [&](const char* name, uint32_t total, uint32_t qd,
                           auto&& issue_fn) -> bool {
    std::atomic<uint32_t> next_i{0};
    std::atomic<int> err{0};
    std::latch done(total);
    std::function<void(uint32_t)> step = [&](uint32_t slot) {
      const uint32_t i = next_i.fetch_add(1, std::memory_order_relaxed);
      if (i >= total) return;
      issue_fn(i, slot, [&, slot](int rc) {
        if (rc != 0) {
          int z = 0;
          err.compare_exchange_strong(z, rc);
        }
        done.count_down();
        step(slot);
      });
    };
    for (uint32_t s = 0; s < std::min(qd, total); ++s) {
      step(s);
    }
    done.wait();
    if (err.load() != 0) {
      std::printf("ERROR %s err=%d\n", name, err.load());
      return false;
    }
    return true;
  };

  std::vector<uint8_t> w4k(4096, 0xAB);
  std::vector<uint8_t> w1m(1048576, 0xCD);
  for (uint32_t i = 0; i < nfiles; ++i) {
    const Ino ino = 1ULL + i;
    if (eng->CreateFile(ino, 0) != 0) return false;
    r4k_inos[eng->InoCoreOf(ino)].push_back(ino);
  }
  if (!pipeline_prep("prep4k", nfiles, 32,
                     [&](uint32_t i, uint32_t, std::function<void(int)> cb) {
                       eng->WriteAsync(1ULL + i, 0, w4k.data(), 4096,
                                       {.o_sync = true}, std::move(cb));
                     })) {
    return false;
  }
  {
    std::vector<uint8_t> tmp(32 * 4096ULL);
    if (!pipeline_prep("warm4k", nfiles, 32,
                       [&](uint32_t i, uint32_t slot,
                           std::function<void(int)> cb) {
                         eng->ReadAsync(1ULL + i, 0,
                                        tmp.data() + slot * 4096ULL, 4096,
                                        [cb = std::move(cb)](int rc, uint32_t) {
                                          cb(rc);
                                        });
                       })) {
      return false;
    }
  }
  for (uint32_t i = 0; i < n1m; ++i) {
    const Ino ino = 10001ULL + i;
    if (eng->CreateFile(ino, 0) != 0) return false;
    r1m_inos[eng->InoCoreOf(ino)].push_back(ino);
  }
  if (!pipeline_prep("prep1m", n1m, 32,
                     [&](uint32_t i, uint32_t, std::function<void(int)> cb) {
                       eng->WriteAsync(10001ULL + i, 0, w1m.data(), 1048576,
                                       {.o_sync = true}, std::move(cb));
                     })) {
    return false;
  }
  {
    // Pipeline warm1m with per-slot dedicated 1 MiB buffers (avoids CRC races).
    constexpr uint32_t kWarmQd = 16;
    std::vector<uint8_t> tmp(kWarmQd * 1048576ULL);
    std::atomic<uint32_t> next_i{0};
    std::atomic<int> err{0};
    std::latch done(n1m);
    std::function<void(uint32_t)> launch_w = [&](uint32_t slot) {
      const uint32_t i = next_i.fetch_add(1, std::memory_order_relaxed);
      if (i >= n1m) return;
      eng->ReadAsync(10001ULL + i, 0, tmp.data() + slot * 1048576ULL, 1048576,
                     [&, slot](int rc, uint32_t) {
                       if (rc != 0) err.store(rc);
                       done.count_down();
                       launch_w(slot);
                     });
    };
    for (uint32_t s = 0; s < std::min(kWarmQd, n1m); ++s) {
      launch_w(s);
    }
    done.wait();
    if (err.load() != 0) {
      std::printf("ERROR warm1m err=%d\n", err.load());
      return false;
    }
  }

  for (uint32_t i = 0; i < nfiles; ++i) {
    const Ino ino = 20001ULL + i;
    if (eng->CreateFile(ino, 0) != 0) return false;
    w4k_inos[eng->InoCoreOf(ino)].push_back(ino);
  }
  for (uint32_t s = 0; s < shards; ++s) {
    if (r4k_inos[s].empty() || w4k_inos[s].empty() || r1m_inos[s].empty()) {
      std::printf("ERROR shard %u has empty file bucket\n", s);
      return false;
    }
  }

  auto run_io = [&](const char* label, bool is_write, uint32_t blk_bytes,
                    uint32_t ops_per_shard, uint32_t qd_per_shard,
                    const std::vector<std::vector<Ino>>& shard_inos,
                    uint64_t write_base_off, bool report) -> bool {
    struct ShardBenchCtx;
    struct SlotState {
      ShardBenchCtx* sc{nullptr};
      uint32_t slot{0};
      uint32_t idx{0};
      uint64_t op_t0{0};
    };
    struct ShardBenchCtx {
      SnRuntime* rt{nullptr};
      ChunkEngine* eng{nullptr};
      unsigned sid{0};
      bool is_write{false};
      uint32_t blk_bytes{0};
      uint32_t ops_target{0};
      uint32_t qd{0};
      uint64_t write_base_off{0};
      const std::vector<Ino>* inos{nullptr};
      std::vector<uint8_t> bufs;
      std::vector<double> lats;
      std::vector<SlotState> slot_states;
      uint32_t launched{0};
      uint32_t completed{0};
      int errs{0};
      std::latch* all_done{nullptr};
      IoCtx kick_ctx;

      static void OnReadDone(void* raw, int rc, uint32_t) {
        auto* ss = static_cast<SlotState*>(raw);
        auto* sc = ss->sc;
        sc->lats[ss->idx] =
            static_cast<double>(NowNs() - ss->op_t0) / 1000.0;
        if (rc != 0) ++sc->errs;
        if (++sc->completed == sc->ops_target) {
          sc->all_done->count_down();
          return;
        }
        sc->LaunchSlot(ss->slot);
      }

      static void OnWriteDone(void* raw, int rc) {
        auto* ss = static_cast<SlotState*>(raw);
        auto* sc = ss->sc;
        sc->lats[ss->idx] =
            static_cast<double>(NowNs() - ss->op_t0) / 1000.0;
        if (rc != 0) ++sc->errs;
        if (++sc->completed == sc->ops_target) {
          sc->all_done->count_down();
          return;
        }
        sc->LaunchSlot(ss->slot);
      }

      void LaunchSlot(uint32_t slot) {
        if (launched >= ops_target) return;
        const uint32_t idx = launched++;
        const Ino ino = (*inos)[idx % inos->size()];
        uint8_t* ptr = bufs.data() + static_cast<size_t>(slot) * blk_bytes;
        SlotState& ss = slot_states[slot];
        ss.idx = idx;
        ss.op_t0 = NowNs();
        if (!is_write) {
          eng->ReadAsyncRaw(ino, 0, ptr, blk_bytes, &ShardBenchCtx::OnReadDone,
                            &ss);
        } else {
          const uint64_t off =
              write_base_off +
              static_cast<uint64_t>(idx / inos->size()) * blk_bytes;
          eng->WriteAsyncRaw(ino, off, ptr, blk_bytes, {.o_direct = true},
                             &ShardBenchCtx::OnWriteDone, &ss);
        }
      }
    };

    std::latch all_done(shards);
    std::vector<ShardBenchCtx> sctxs(shards);
    for (uint32_t s = 0; s < shards; ++s) {
      auto& sc = sctxs[s];
      sc.rt = rt;
      sc.eng = eng;
      sc.sid = s;
      sc.is_write = is_write;
      sc.blk_bytes = blk_bytes;
      sc.ops_target = ops_per_shard;
      sc.qd = std::min(qd_per_shard, ops_per_shard);
      sc.write_base_off = write_base_off;
      sc.inos = &shard_inos[s];
      sc.bufs.assign(static_cast<size_t>(sc.qd) * blk_bytes,
                     is_write ? 0x6B : 0x5A);
      sc.lats.assign(ops_per_shard, 0.0);
      sc.slot_states.resize(sc.qd);
      for (uint32_t slot = 0; slot < sc.qd; ++slot) {
        sc.slot_states[slot].sc = &sc;
        sc.slot_states[slot].slot = slot;
      }
      sc.all_done = &all_done;
      sc.kick_ctx.Reset();
      sc.kick_ctx.user_ctx = &sc;
      sc.kick_ctx.run = [](blockcache::InboxWork* w) {
        auto* ctx = static_cast<IoCtx*>(w);
        auto* sc = static_cast<ShardBenchCtx*>(ctx->user_ctx);
        for (uint32_t slot = 0; slot < sc->qd; ++slot) {
          sc->LaunchSlot(slot);
        }
      };
    }

    const uint64_t cpu0 = ProcessCpuNs();
    const uint64_t t0 = NowNs();
    for (uint32_t s = 0; s < shards; ++s) {
      rt->PostWork(s, &sctxs[s].kick_ctx);
    }
    all_done.wait();
    const uint64_t t1 = NowNs();
    const uint64_t cpu1 = ProcessCpuNs();

    int total_errs = 0;
    uint64_t total_ops = 0;
    std::vector<double> all_lats;
    all_lats.reserve(static_cast<size_t>(shards) * ops_per_shard);
    for (uint32_t s = 0; s < shards; ++s) {
      total_errs += sctxs[s].errs;
      total_ops += sctxs[s].ops_target;
      all_lats.insert(all_lats.end(), sctxs[s].lats.begin(),
                      sctxs[s].lats.end());
    }
    if (total_errs != 0) {
      std::printf("ERROR %s errs=%d\n", label, total_errs);
      return false;
    }
    if (report) {
      PrintBenchStat(label, shards, shards * qd_per_shard, blk_bytes, total_ops,
                     t1 - t0, cpu1 - cpu0, all_lats);
    }
    return true;
  };

  // Brief 4K warm pass after 1M prep/warm so caches & EQs are fresh for R4K.
  if (!run_io("WARM_R4K", false, 4096, std::max<uint32_t>(512, FLAGS_qd * 4),
              FLAGS_qd, r4k_inos, 0, false)) {
    return false;
  }

  const uint32_t qd4k_per_shard = (shards == 1 && FLAGS_qd == 1) ? 1 : FLAGS_qd;
  const uint32_t qd1m_per_shard = (shards == 1) ? 1 : FLAGS_bw_qd;

  if (!run_io("R4K", false, 4096, FLAGS_ops_per_shard, qd4k_per_shard,
              r4k_inos, 0, true)) {
    return false;
  }
  if (!run_io("W4K", true, 4096, FLAGS_ops_per_shard, qd4k_per_shard,
              w4k_inos, 0, true)) {
    return false;
  }
  if (shards >= 8) {
    if (!run_io("R1M", false, 1048576, FLAGS_bw_ops_per_shard, qd1m_per_shard,
                r1m_inos, 0, true)) {
      return false;
    }
    if (!run_io("W1M", true, 1048576, FLAGS_bw_ops_per_shard, qd1m_per_shard,
                w4k_inos, 4194304ULL, true)) {
      return false;
    }
  }
  return true;
}

}  // namespace
}  // namespace sn
}  // namespace client
}  // namespace dingofs

int main(int argc, char** argv) {
  google::InitGoogleLogging(argv[0]);
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  FLAGS_stderrthreshold = google::ERROR;

  if (FLAGS_cont.empty()) {
    std::fprintf(stderr, "--cont is required\n");
    return 1;
  }

  using namespace dingofs::client::sn;
  const double rss0 = ReadVmRssMiB();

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
  int rc = transport.Init();
  if (rc != 0) {
    std::fprintf(stderr, "LibdaosTransport::Init failed: %d\n", rc);
    return 1;
  }
  const double rss1 = ReadVmRssMiB();

  SnRuntime::Options rcfg;
  rcfg.shards = FLAGS_cores;
  if (FLAGS_base_cpu >= 0) {
    for (uint32_t i = 0; i < FLAGS_cores; ++i) {
      rcfg.cpu_of_shard.push_back(FLAGS_base_cpu + static_cast<int>(i));
    }
  }
  rcfg.poll_mode = (FLAGS_sn_poll_mode == "power_save") ? PollMode::kPowerSave
                                                     : PollMode::kLowLatency;
  rcfg.prewarm = true;

  SnRuntime runtime(rcfg, &transport);
  rc = runtime.Start();
  if (rc != 0) {
    std::fprintf(stderr, "SnRuntime::Start failed: %d\n", rc);
    return 1;
  }

  MemoryAsyncMeta::Config mcfg;
  mcfg.chunk_size = 64ULL * 1024 * 1024;
  mcfg.compacted_ttl_ms = 180000;
  MemoryAsyncMeta meta(mcfg);

  ChunkEngine::Config ecfg;
  ecfg.daos_opts = tcfg.options;
  ecfg.chunk_size = 64ULL * 1024 * 1024;
  ecfg.block_size = 1048576;
  ecfg.direct_write_threshold = 262144;
  ecfg.max_inflight_writes_per_chunk = 512;

  ChunkEngine engine(ecfg, &runtime, &meta);
  rc = engine.Init();
  if (rc != 0) {
    std::fprintf(stderr, "ChunkEngine::Init failed: %d\n", rc);
    return 1;
  }
  const double rss2 = ReadVmRssMiB();
  std::printf("RSS init_before=%.1fMiB after_daos_oh=%.1fMiB after_eq_prewarm=%.1fMiB\n",
              rss0, rss1, rss2);

  bool ok = true;
  if (FLAGS_mode == "all" || FLAGS_mode == "tests") {
    ok &= RunLiveTests(&runtime, &transport, &meta, &engine, tcfg.options);
  }
  if (ok && (FLAGS_mode == "all" || FLAGS_mode == "bench")) {
    ok &= RunBench(&runtime, &engine);
  }

  const double rss3 = ReadVmRssMiB();
  std::printf("RSS end=%.1fMiB poll_mode=%s status=%s\n", rss3,
              FLAGS_sn_poll_mode.c_str(), ok ? "OK" : "FAIL");

  engine.Stop();
  runtime.Stop();
  transport.Close();
  return ok ? 0 : 1;
}
