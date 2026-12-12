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

#include <gtest/gtest.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <latch>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_set>
#include <vector>

#include "blockcache/core/runtime/smp.h"
#include "client/sn/chunk_engine.h"
#include "client/sn/mds_lease.h"
#include "client/sn/memory_async_meta.h"
#include "client/sn/mock_daos_transport.h"
#include "client/sn/offline_gc.h"
#include "client/sn/slice_journal.h"
#include "client/sn/sn_runtime.h"
#include "common/blockaccess/daos/daos_common.h"

namespace dingofs {
namespace client {
namespace sn {
namespace {

using blockaccess::DaosOptions;

DaosOptions MakeTestDaosOpts() {
  DaosOptions opts;
  opts.pool = "tank";
  opts.container = "sn_journal_test";
  opts.fs_id = 1;
  opts.obj_shards = 16;
  opts.dkey_buckets = 64;
  opts.rp_oclass = "RP_2G1";
  opts.ec_oclass = "EC_2P1G1";
  opts.ec_cell_sz = 32768;
  opts.full_stripe_bytes = 65536;
  return opts;
}

int PutSliceBlock(SnRuntime* runtime, IDaosTransport* tr,
                  const DaosOptions& opts, SliceId sid,
                  const std::vector<uint8_t>& data) {
  (void)runtime;
  const auto route = blockaccess::RouteDaosBlock(
      sid, 0, static_cast<uint32_t>(data.size()), opts);
  std::latch done(1);
  int out_rc = -EIO;
  blockcache::RunOnAndWait(0, [&]() -> blockcache::Future<> {
    struct Ctx {
      std::latch* l;
      int* rc;
    };
    auto* c = new Ctx{&done, &out_rc};
    const int src = tr->SubmitPut(
        0, route, data.data(), static_cast<uint32_t>(data.size()),
        +[](void* p, int rc, uint32_t) {
          auto* ctx = static_cast<Ctx*>(p);
          *ctx->rc = rc;
          ctx->l->count_down();
          delete ctx;
        },
        c);
    if (src != 0) {
      out_rc = src;
      done.count_down();
      delete c;
    }
    return blockcache::MakeReadyFuture<>();
  });
  done.wait();
  return out_rc;
}

TEST(SnJournalTest,
     T12_Kill9MidWriteRestartQuietPeriodReconcileZeroOrphansZeroFalseDelete) {
  constexpr uint64_t kChunk = 256ULL * 1024ULL;
  constexpr uint32_t kBlock = 64U * 1024U;
  const DaosOptions dopt = MakeTestDaosOpts();

  MockDaosTransport daos;
  SnRuntime::Options ropts;
  ropts.shards = 4;
  SnRuntime runtime(ropts, &daos);
  ASSERT_EQ(runtime.Start(), 0);

  MemoryAsyncMeta::Config mcfg;
  mcfg.chunk_size = kChunk;
  mcfg.compacted_ttl_ms = 180000;
  MemoryAsyncMeta meta(mcfg);

  ChunkEngine::Config ecfg;
  ecfg.daos_opts = dopt;
  ecfg.chunk_size = kChunk;
  ecfg.block_size = kBlock;
  ecfg.direct_write_threshold = 32U * 1024U;
  ChunkEngine engine(ecfg, &runtime, &meta);
  ASSERT_EQ(engine.Init(), 0);

  const Ino ino = 1001;
  ASSERT_EQ(engine.CreateFile(ino, 0), 0);
  ASSERT_EQ(engine.Open(ino), 0);

  std::vector<uint8_t> committed(16384, 0x3C);
  ASSERT_EQ(engine.Write(ino, 0, committed.data(), committed.size()), 0);
  ASSERT_EQ(engine.Fsync(ino), 0);

  // Inspect committed slice_id from MDS and build an OPEN journal range around
  // committed + delayed (FIN arriving during quiet period) + orphan slice.
  SliceId committed_sid = 0;
  {
    std::latch l(1);
    meta.ReadSlice(ino, 0, 0, true,
                   [&](int rc, uint64_t, const std::vector<Slice>& sl,
                       const std::vector<SliceId>&) {
                     EXPECT_EQ(rc, 0);
                     if (!sl.empty()) committed_sid = sl[0].id;
                     l.count_down();
                   });
    l.wait();
  }
  ASSERT_GT(committed_sid, 0U);

  MockJournalStore journal;
  const std::string cid = "cli-t12";
  SliceJournalManager jmgr(cid, &journal);
  ASSERT_EQ(jmgr.RecordWritableIno(ino), 0);
  const SliceId range_start = committed_sid;
  const SliceId range_end = committed_sid + 6;
  ASSERT_EQ(jmgr.OpenNewRange(range_start, range_end), 0);

  const SliceId delayed_sid = committed_sid + 2;
  const SliceId orphan_sid = committed_sid + 4;
  std::vector<uint8_t> delayed_data(4096, 0x7E);
  std::vector<uint8_t> orphan_data(4096, 0xEE);
  ASSERT_EQ(PutSliceBlock(&runtime, &daos, dopt, delayed_sid, delayed_data), 0);
  ASSERT_EQ(PutSliceBlock(&runtime, &daos, dopt, orphan_sid, orphan_data), 0);

  // Inject delayed WriteSlice landing during D3 quiet period (before Pass 2).
  std::thread late_fin([&]() {
    std::this_thread::sleep_for(std::chrono::milliseconds(40));
    Slice s;
    s.id = delayed_sid;
    s.pos = 16384;
    s.size = 4096;
    s.off = 0;
    s.len = 4096;
    std::latch l(1);
    meta.WriteSlice(ino, 0, {s}, [&](int rc, uint64_t, uint64_t) {
      EXPECT_EQ(rc, 0);
      l.count_down();
    });
    l.wait();
  });

  JournalReconciler::Config rcfg;
  rcfg.chunk_size = kChunk;
  rcfg.block_size = kBlock;
  rcfg.quiet_period_ms = 140;
  JournalReconciler reconciler(
      rcfg, &journal, &meta,
      MakeTransportPunchSliceFn(&runtime, &daos, dopt, kChunk, kBlock));

  JournalStats stats;
  ASSERT_EQ(reconciler.ReconcileSelfRestart(cid, "owner-t12-restart", 1000,
                                            &stats),
            0);
  late_fin.join();

  EXPECT_EQ(stats.ranges_closed, 1U);
  EXPECT_EQ(stats.slices_punched, 1U);  // ONLY orphan_sid punched!
  EXPECT_GE(stats.skipped_referenced, 2U);

  // Orphan block gone, delayed & committed blocks preserved.
  EXPECT_FALSE(daos.Exists(
      blockaccess::RouteDaosBlock(orphan_sid, 0, 4096, dopt)));
  EXPECT_TRUE(daos.Exists(
      blockaccess::RouteDaosBlock(delayed_sid, 0, 4096, dopt)));
  EXPECT_TRUE(daos.Exists(
      blockaccess::RouteDaosBlock(committed_sid, 0, 16384, dopt)));

  engine.InvalidateLocalCachesForTest(ino);
  ASSERT_EQ(engine.Open(ino), 0);
  std::vector<uint8_t> rbuf(16384 + 4096, 0);
  uint32_t rb = 0;
  ASSERT_EQ(engine.Read(ino, 0, rbuf.data(), rbuf.size(), &rb), 0);
  ASSERT_EQ(rb, rbuf.size());
  EXPECT_EQ(0, std::memcmp(rbuf.data(), committed.data(), 16384));
  EXPECT_EQ(0, std::memcmp(rbuf.data() + 16384, delayed_data.data(), 4096));

  engine.Stop();
  runtime.Stop();
}

TEST(SnJournalTest,
     T17_MdsOnlyPartitionSelfFencePeerTakeoverAnd3StepRecoveryZeroDanglingRef) {
  constexpr uint64_t kChunk = 256ULL * 1024ULL;
  constexpr uint32_t kBlock = 64U * 1024U;
  const DaosOptions dopt = MakeTestDaosOpts();

  MockDaosTransport daos;
  SnRuntime::Options ropts;
  ropts.shards = 4;
  SnRuntime runtime(ropts, &daos);
  ASSERT_EQ(runtime.Start(), 0);

  MemoryAsyncMeta::Config mcfg;
  mcfg.chunk_size = kChunk;
  MemoryAsyncMeta meta(mcfg);

  ChunkEngine::Config ecfg;
  ecfg.daos_opts = dopt;
  ecfg.chunk_size = kChunk;
  ecfg.block_size = kBlock;
  ChunkEngine engine(ecfg, &runtime, &meta);
  ASSERT_EQ(engine.Init(), 0);

  const Ino ino = 1002;
  ASSERT_EQ(engine.CreateFile(ino, 0), 0);
  ASSERT_EQ(engine.Open(ino), 0);
  std::vector<uint8_t> good_data(8192, 0x41);
  ASSERT_EQ(engine.Write(ino, 0, good_data.data(), good_data.size()), 0);
  ASSERT_EQ(engine.Fsync(ino), 0);

  SliceId committed_sid = 0;
  {
    std::latch l(1);
    meta.ReadSlice(ino, 0, 0, true,
                   [&](int rc, uint64_t, const std::vector<Slice>& sl,
                       const std::vector<SliceId>&) {
                     EXPECT_EQ(rc, 0);
                     if (!sl.empty()) committed_sid = sl[0].id;
                     l.count_down();
                   });
    l.wait();
  }
  ASSERT_GT(committed_sid, 0U);

  MockJournalStore journal;
  const std::string cid = "node-a";
  const std::string node_a_owner = "node-a-inst1";
  SliceJournalManager jmgr(cid, &journal);
  ASSERT_EQ(jmgr.RecordWritableIno(ino), 0);
  ASSERT_EQ(jmgr.OpenNewRange(committed_sid, committed_sid + 6), 0);

  // Orphan block uploaded to DAOS (DAOS alive during MDS-only partition).
  const SliceId orphan_sid = committed_sid + 3;
  ASSERT_EQ(
      PutSliceBlock(&runtime, &daos, dopt, orphan_sid,
                    std::vector<uint8_t>(4096, 0xFA)),
      0);

  // Cut Node A -> MDS heartbeat while keeping DAOS reachable.
  std::atomic<bool> mds_partitioned{false};
  std::atomic<bool> taken_over_seen{false};
  std::atomic<bool> invalidated_seen{false};
  std::atomic<bool> fresh_range_seen{false};

  MdsLeaseMonitor::Config lcfg;
  lcfg.mds_offline_period_ms = 500;
  lcfg.self_fence_ms = 240;
  lcfg.safety_margin_ms = 60;
  lcfg.heartbeat_interval_ms = 40;
  lcfg.compacted_slice_ttl_ms = 400;
  lcfg.reconcile_extra_margin_ms = 100;
  lcfg.try_realtime_priority = false;

  MdsLeaseMonitor::Hooks lhooks;
  lhooks.send_heartbeat =
      [&](const std::map<Ino, std::vector<std::string>>&,
          MdsLeaseMonitor::HeartbeatDoneCb done) {
        done(mds_partitioned.load() ? -ETIMEDOUT : 0, 1);
      };
  lhooks.on_self_fence = [&]() { engine.SetSelfFenced(true); };
  lhooks.on_recover_check_taken_over = [&]() -> bool {
    const bool t = jmgr.WasTakenOverByPeer(node_a_owner);
    taken_over_seen.store(t, std::memory_order_release);
    return t;
  };
  lhooks.on_recover_invalidate_uncommitted = [&](bool taken_over) {
    if (taken_over) {
      invalidated_seen.store(true, std::memory_order_release);
      engine.MarkAllUncommittedLostEio();
    }
  };
  lhooks.on_recover_alloc_fresh_range = [&]() -> int {
    SliceId new_base = committed_sid + 100;
    const int r = jmgr.OpenNewRange(new_base, new_base + 16);
    if (r == 0) fresh_range_seen.store(true, std::memory_order_release);
    return r;
  };
  lhooks.on_recover_complete = [&](bool) { engine.SetSelfFenced(false); };

  MdsLeaseMonitor lease(lcfg, std::move(lhooks));
  ASSERT_EQ(lease.Start(), 0);

  mds_partitioned.store(true);
  const auto dead_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (!engine.IsSelfFenced() &&
         std::chrono::steady_clock::now() < dead_deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  ASSERT_TRUE(engine.IsSelfFenced());

  // Writes fail immediately during self-fence.
  std::vector<uint8_t> bad(4096, 0x99);
  EXPECT_EQ(engine.Write(ino, 0, bad.data(), bad.size()), -EIO);

  // Peer reconciler must wait dynamic ReconcileWaitMs() = 500 + 400 + 100 = 1000ms.
  const uint64_t wait_ms = lease.config().ReconcileWaitMs();
  EXPECT_EQ(wait_ms, 1000ULL);
  const uint64_t dead_since = 50000;

  JournalReconciler::Config rcfg;
  rcfg.chunk_size = kChunk;
  rcfg.block_size = kBlock;
  rcfg.quiet_period_ms = 0;
  JournalReconciler peer_reconciler(
      rcfg, &journal, &meta,
      MakeTransportPunchSliceFn(&runtime, &daos, dopt, kChunk, kBlock));

  EXPECT_EQ(peer_reconciler.ReconcileDeadPeer(
                cid, "peer-b", dead_since, dead_since + wait_ms - 1, wait_ms),
            -EAGAIN);

  JournalStats peer_stats;
  ASSERT_EQ(peer_reconciler.ReconcileDeadPeer(
                cid, "peer-b", dead_since, dead_since + wait_ms, wait_ms,
                &peer_stats),
            0);
  EXPECT_EQ(peer_stats.slices_punched, 1U);
  EXPECT_FALSE(daos.Exists(
      blockaccess::RouteDaosBlock(orphan_sid, 0, 4096, dopt)));

  // Heal MDS partition -> Node A executes D2 3-step recovery.
  mds_partitioned.store(false);
  const auto rec_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(2);
  while (engine.IsSelfFenced() &&
         std::chrono::steady_clock::now() < rec_deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  EXPECT_FALSE(engine.IsSelfFenced());
  EXPECT_TRUE(taken_over_seen.load());
  EXPECT_TRUE(invalidated_seen.load());
  EXPECT_TRUE(fresh_range_seen.load());

  // Verify zero dangling references and committed file data intact.
  std::vector<uint8_t> rbuf(8192, 0);
  uint32_t rb = 0;
  ASSERT_EQ(engine.Read(ino, 0, rbuf.data(), rbuf.size(), &rb), 0);
  EXPECT_EQ(rbuf, good_data);

  lease.Stop();
  engine.Stop();
  runtime.Stop();
}

TEST(SnJournalTest,
     T18_LongLivedOpenFileMultiRangeRolloverKill9ZeroLeakZeroFalseDelete) {
  constexpr uint64_t kChunk = 256ULL * 1024ULL;
  constexpr uint32_t kBlock = 64U * 1024U;
  const DaosOptions dopt = MakeTestDaosOpts();

  MockDaosTransport daos;
  SnRuntime::Options ropts;
  ropts.shards = 4;
  SnRuntime runtime(ropts, &daos);
  ASSERT_EQ(runtime.Start(), 0);

  MemoryAsyncMeta::Config mcfg;
  mcfg.chunk_size = kChunk;
  MemoryAsyncMeta meta(mcfg);

  const Ino ino = 2001;
  {
    std::latch l(1);
    meta.CreateFile(ino, 0, [&](int rc, const Attr&) {
      EXPECT_EQ(rc, 0);
      l.count_down();
    });
    l.wait();
  }

  MockJournalStore journal;
  const std::string cid = "cli-t18";
  SliceJournalManager jmgr(cid, &journal);
  ASSERT_EQ(jmgr.RecordWritableIno(ino), 0);

  // Roll over across 3 disjoint ranges while file remains open writable.
  ASSERT_EQ(jmgr.OpenNewRange(10, 14), 0);
  ASSERT_EQ(jmgr.OpenNewRange(14, 18), 0);
  ASSERT_EQ(jmgr.OpenNewRange(18, 22), 0);

  std::vector<Ino> persisted_inos;
  ASSERT_EQ(journal.ListActiveInos(cid, &persisted_inos), 0);
  ASSERT_EQ(persisted_inos.size(), 1U);
  EXPECT_EQ(persisted_inos[0], ino);

  const std::vector<SliceId> committed_sids = {11, 15, 19};
  for (size_t i = 0; i < committed_sids.size(); ++i) {
    const SliceId sid = committed_sids[i];
    std::vector<uint8_t> buf(4096, static_cast<uint8_t>(0x10 + i));
    ASSERT_EQ(PutSliceBlock(&runtime, &daos, dopt, sid, buf), 0);
    Slice s;
    s.id = sid;
    s.pos = static_cast<uint32_t>(i * 4096);
    s.size = 4096;
    s.off = 0;
    s.len = 4096;
    std::latch l(1);
    meta.WriteSlice(ino, 0, {s}, [&](int rc, uint64_t, uint64_t) {
      EXPECT_EQ(rc, 0);
      l.count_down();
    });
    l.wait();
  }

  // Orphan slices left in range 1 and range 3 before kill -9.
  ASSERT_EQ(PutSliceBlock(&runtime, &daos, dopt, 12,
                          std::vector<uint8_t>(4096, 0xAA)),
            0);
  ASSERT_EQ(PutSliceBlock(&runtime, &daos, dopt, 20,
                          std::vector<uint8_t>(4096, 0xBB)),
            0);

  JournalReconciler::Config rcfg;
  rcfg.chunk_size = kChunk;
  rcfg.block_size = kBlock;
  rcfg.quiet_period_ms = 10;
  JournalReconciler reconciler(
      rcfg, &journal, &meta,
      MakeTransportPunchSliceFn(&runtime, &daos, dopt, kChunk, kBlock));

  JournalStats stats;
  ASSERT_EQ(reconciler.ReconcileSelfRestart(cid, "owner-t18", 5000, &stats), 0);
  EXPECT_EQ(stats.ranges_closed, 3U);
  EXPECT_EQ(stats.slices_punched, 2U);  // sids 12 & 20 punched!
  EXPECT_EQ(stats.skipped_referenced, 3U);

  for (SliceId sid : committed_sids) {
    EXPECT_TRUE(
        daos.Exists(blockaccess::RouteDaosBlock(sid, 0, 4096, dopt)));
  }
  EXPECT_FALSE(daos.Exists(blockaccess::RouteDaosBlock(12, 0, 4096, dopt)));
  EXPECT_FALSE(daos.Exists(blockaccess::RouteDaosBlock(20, 0, 4096, dopt)));

  runtime.Stop();
}

TEST(SnJournalTest,
     T25_DeadReconcilerLeaseExpiryPreemptedViaDaosTxZeroSplitBrain) {
  MockJournalStore store;
  const std::string cid = "dead-cli";

  // Inject -DER_TX_RESTART contention before initial acquire succeeds.
  store.InjectNextTxRestart(3);
  OwnerLockRecord lock1;
  uint64_t tx_restarts = 0;
  ASSERT_EQ(store.AcquireOwnerLock(cid, "reconciler-1", /*lease_ms=*/1000,
                                   /*clock_skew_ms=*/200, /*now_ms=*/10000,
                                   &lock1, &tx_restarts),
            0);
  EXPECT_EQ(tx_restarts, 3U);
  EXPECT_EQ(lock1.lock_owner, "reconciler-1");
  EXPECT_EQ(lock1.fence_gen, 1U);

  // Reconciler 1 "dies" (kill -9) without releasing lock. Within lease + skew
  // margin (<= 11000 + 200 = 11200), Reconciler 2 gets -EBUSY (no split-brain).
  OwnerLockRecord lock2;
  EXPECT_EQ(store.AcquireOwnerLock(cid, "reconciler-2", 1000, 200, 11100, &lock2),
            -EBUSY);
  EXPECT_EQ(store.AcquireOwnerLock(cid, "reconciler-2", 1000, 200, 11200, &lock2),
            -EBUSY);

  // Past lease + clock_skew_ms (11201+), Reconciler 2 preempts atomically!
  ASSERT_EQ(
      store.AcquireOwnerLock(cid, "reconciler-2", 1000, 200, 11201, &lock2), 0);
  EXPECT_EQ(lock2.lock_owner, "reconciler-2");
  EXPECT_EQ(lock2.fence_gen, 2U);

  // Stale Reconciler 1 cannot renew or release Reconciler 2's lock.
  EXPECT_EQ(store.RenewOwnerLock(cid, "reconciler-1", 20000), -EPERM);
  EXPECT_EQ(store.ReleaseOwnerLock(cid, "reconciler-1"), -EPERM);
  ASSERT_EQ(store.ReleaseOwnerLock(cid, "reconciler-2"), 0);

  // 8-thread contention storm: strictly 1 winner acquires the lock!
  std::atomic<int> winners{0};
  std::latch start_gate(1);
  std::vector<std::thread> racers;
  for (int t = 0; t < 8; ++t) {
    racers.emplace_back([&, t]() {
      start_gate.wait();
      OwnerLockRecord tmp;
      if (store.AcquireOwnerLock(cid, "racer-" + std::to_string(t), 1000, 200,
                                 20000, &tmp) == 0) {
        winners.fetch_add(1, std::memory_order_relaxed);
      }
    });
  }
  start_gate.count_down();
  for (auto& th : racers) th.join();
  EXPECT_EQ(winners.load(), 1);
}

TEST(SnJournalTest, Layer3_OfflineMarkSweepTwoRoundConfirmationAndCodecCheck) {
  struct ScriptedScanner final : public IOfflineMetaScanner {
    uint32_t codec_ver{kSnMdsCodecVersion};
    int round{0};
    std::unordered_set<SliceId> refs_r1;
    std::unordered_set<SliceId> refs_r2;
    SliceId watermark{10000};

    uint32_t CodecVersion() const override { return codec_ver; }
    int ScanReferencedSlices(std::unordered_set<SliceId>* out_refs,
                             SliceId* out_alloc_watermark) override {
      ++round;
      *out_refs = (round == 1) ? refs_r1 : refs_r2;
      *out_alloc_watermark = watermark;
      return 0;
    }
  };

  MockJournalStore journal;
  // Live client holds OPEN range [45, 60).
  ASSERT_EQ(journal.PutRange("live-cli", RangeRecord{45, 60, RangeState::kOpen}),
            0);
  // Closed range does NOT protect slice 8.
  ASSERT_EQ(
      journal.PutRange("old-cli", RangeRecord{1, 40, RangeState::kClosed}), 0);

  // Version mismatch must refuse to run with -EPROTO.
  {
    ScriptedScanner bad_scanner;
    bad_scanner.codec_ver = kSnMdsCodecVersion + 1;
    OfflineGc gc(OfflineGc::Config{});
    EXPECT_EQ(gc.RunTwoRoundSweep(&bad_scanner, &journal, {8}, nullptr),
              -EPROTO);
  }

  ScriptedScanner scanner;
  scanner.refs_r1 = {5};
  scanner.refs_r2 = {5, 12};  // sid 12 appears referenced in round 2!
  scanner.watermark = 10000;

  OfflineGc::Config gcfg;
  gcfg.expected_codec_version = kSnMdsCodecVersion;
  gcfg.safety_watermark_margin = 100;  // safe_hi = 9900
  OfflineGc gc(gcfg);

  std::vector<SliceId> punched;
  OfflineGc::Stats st;
  ASSERT_EQ(
      gc.RunTwoRoundSweep(
          &scanner, &journal, {5, 8, 12, 50, 9950},
          [&](SliceId sid) -> int {
            punched.push_back(sid);
            return 1;
          },
          &st),
      0);

  ASSERT_EQ(punched.size(), 1U);
  EXPECT_EQ(punched[0], 8U);
  EXPECT_EQ(st.round1_candidates, 2U);  // 8 and 12
  EXPECT_EQ(st.round2_confirmed, 1U);   // only 8 confirmed in round 2!
  EXPECT_EQ(st.punched, 1U);
  EXPECT_EQ(st.skipped_live_journal, 1U);  // 50 protected by OPEN range
  EXPECT_EQ(st.skipped_watermark, 1U);     // 9950 >= 9900
  EXPECT_EQ(st.skipped_race_recheck, 1U);  // 12 saved by round 2 recheck
}

}  // namespace
}  // namespace sn
}  // namespace client
}  // namespace dingofs
