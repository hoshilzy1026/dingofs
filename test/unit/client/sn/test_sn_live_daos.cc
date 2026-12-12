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

#include <daos.h>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include <atomic>
#include <cstdint>
#include <cstring>
#include <latch>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "blockcache/core/runtime/smp.h"
#include "client/sn/libdaos_transport.h"
#include "client/sn/memory_async_meta.h"
#include "client/sn/slice_journal.h"
#include "client/sn/sn_runtime.h"
#include "client/sn/types.h"
#include "common/blockaccess/daos/daos_common.h"

DEFINE_string(pool, "tank", "Live DAOS pool label");
DEFINE_string(cont, "", "Live DAOS container label");

namespace dingofs {
namespace client {
namespace sn {
namespace {

using blockaccess::DaosOptions;

DaosOptions MakeLiveDaosOpts() {
  DaosOptions opts;
  opts.pool = FLAGS_pool;
  opts.container = FLAGS_cont;
  opts.fs_id = 99033;
  opts.obj_shards = 16;
  opts.dkey_buckets = 64;
  opts.rp_oclass = "RP_2G1";
  opts.ec_oclass = "EC_2P1G1";
  opts.ec_cell_sz = 32768;
  opts.full_stripe_bytes = 65536;
  return opts;
}

int SubmitSyncPut(IDaosTransport* tr, const DaosOptions& opts, SliceId sid,
                  const std::vector<uint8_t>& data) {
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

int SubmitSyncGet(IDaosTransport* tr, const DaosOptions& opts, SliceId sid,
                  std::vector<uint8_t>* buf) {
  const auto route = blockaccess::RouteDaosBlock(
      sid, 0, static_cast<uint32_t>(buf->size()), opts);
  std::latch done(1);
  int out_rc = -EIO;
  blockcache::RunOnAndWait(0, [&]() -> blockcache::Future<> {
    struct Ctx {
      std::latch* l;
      int* rc;
    };
    auto* c = new Ctx{&done, &out_rc};
    const int src = tr->SubmitGet(
        0, route, buf->data(), static_cast<uint32_t>(buf->size()),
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

TEST(SnLiveDaosTest,
     LiveLibdaosJournal_TxOwnerLockContentionAndRangesAndInos) {
  ASSERT_FALSE(FLAGS_cont.empty()) << "--cont is required";

  LibdaosTransport::Config tcfg;
  tcfg.options = MakeLiveDaosOpts();
  LibdaosTransport tr(tcfg);
  ASSERT_EQ(tr.Init(), 0);

  LibdaosJournalStore::Config jcfg;
  jcfg.coh = tr.ContainerHandle();
  jcfg.fs_id = tcfg.options.fs_id;
  jcfg.rp_oclass = tcfg.options.rp_oclass;
  jcfg.otype = "DAOS_OT_MULTI_HASHED";
  jcfg.max_tx_retries = 32;
  LibdaosJournalStore store(jcfg);
  ASSERT_EQ(store.Init(), 0);

  const std::string cid = "live-journal-cli-1";
  OwnerLockRecord lock_a;
  uint64_t restarts = 0;
  ASSERT_EQ(store.AcquireOwnerLock(cid, "owner-A", 5000, 1000, 10000, &lock_a,
                                   &restarts),
            0);
  EXPECT_EQ(lock_a.lock_owner, "owner-A");
  EXPECT_GE(lock_a.fence_gen, 1ULL);

  // Lease active -> second peer must get -EBUSY.
  OwnerLockRecord lock_b;
  EXPECT_EQ(store.AcquireOwnerLock(cid, "owner-B", 5000, 1000, 12000, &lock_b,
                                   &restarts),
            -EBUSY);

  // After lease + skew (10000 + 5000 + 1000 = 16000), owner-B preempts cleanly.
  ASSERT_EQ(store.AcquireOwnerLock(cid, "owner-B", 5000, 1000, 17000, &lock_b,
                                   &restarts),
            0);
  EXPECT_EQ(lock_b.lock_owner, "owner-B");
  EXPECT_EQ(lock_b.fence_gen, lock_a.fence_gen + 1);

  EXPECT_EQ(store.RenewOwnerLock(cid, "owner-A", 99999), -EPERM);
  EXPECT_EQ(store.RenewOwnerLock(cid, "owner-B", 23000), 0);

  // 4-thread concurrent daos_tx contention across multiple expiry windows.
  std::mutex gens_mu;
  std::set<uint64_t> observed_gens;
  uint64_t tx_restarts_total = restarts;
  std::atomic<uint64_t> total_wins{0};
  constexpr int kThreads = 4;
  std::vector<std::thread> racers;
  for (int t = 0; t < kThreads; ++t) {
    racers.emplace_back([&, t]() {
      const std::string owner = "racer-" + std::to_string(t);
      uint64_t local_restarts = 0;
      for (int round = 0; round < 6; ++round) {
        const uint64_t ts = 30000ULL + static_cast<uint64_t>(round) * 10000ULL;
        OwnerLockRecord rec;
        const int rc = store.AcquireOwnerLock(cid, owner, 5000, 1000, ts, &rec,
                                              &local_restarts);
        EXPECT_TRUE(rc == 0 || rc == -EBUSY) << "unexpected rc=" << rc;
        if (rc == 0) {
          total_wins.fetch_add(1, std::memory_order_relaxed);
          std::lock_guard<std::mutex> lk(gens_mu);
          EXPECT_TRUE(observed_gens.insert(rec.fence_gen).second)
              << "duplicate fence_gen=" << rec.fence_gen;
        }
      }
      std::lock_guard<std::mutex> lk(gens_mu);
      tx_restarts_total += local_restarts;
    });
  }
  for (auto& th : racers) th.join();
  EXPECT_GE(total_wins.load(), 6ULL);

  OwnerLockRecord final_owner;
  ASSERT_EQ(store.ReadOwnerLock(cid, &final_owner), 0);
  EXPECT_EQ(store.ReleaseOwnerLock(cid, final_owner.lock_owner), 0);

  // Range lifecycle (OPEN -> list -> CLOSED) and active inode tracking.
  ASSERT_EQ(store.PutRange(cid, RangeRecord{1000, 2024, RangeState::kOpen}), 0);
  ASSERT_EQ(store.PutRange(cid, RangeRecord{2024, 3048, RangeState::kOpen}), 0);
  std::vector<RangeRecord> ranges;
  ASSERT_EQ(store.ListRanges(cid, &ranges), 0);
  EXPECT_GE(ranges.size(), 2U);

  ASSERT_EQ(store.PutRange(cid, RangeRecord{1000, 2024, RangeState::kClosed}),
            0);
  ranges.clear();
  ASSERT_EQ(store.ListRanges(cid, &ranges), 0);
  bool found_closed_1000 = false;
  for (const auto& r : ranges) {
    if (r.range_start == 1000 && r.range_end == 2024 &&
        r.state == RangeState::kClosed) {
      found_closed_1000 = true;
    }
  }
  EXPECT_TRUE(found_closed_1000);

  ASSERT_EQ(store.PutActiveIno(cid, 5001), 0);
  ASSERT_EQ(store.PutActiveIno(cid, 5002), 0);
  std::vector<Ino> inos;
  ASSERT_EQ(store.ListActiveInos(cid, &inos), 0);
  EXPECT_EQ(inos.size(), 2U);
  ASSERT_EQ(store.RemoveActiveIno(cid, 5001), 0);
  inos.clear();
  ASSERT_EQ(store.ListActiveInos(cid, &inos), 0);
  ASSERT_EQ(inos.size(), 1U);
  EXPECT_EQ(inos[0], 5002ULL);

  std::vector<std::string> clients;
  ASSERT_EQ(store.ListClients(&clients), 0);
  EXPECT_NE(std::find(clients.begin(), clients.end(), cid), clients.end());

  store.Close();
  tr.Close();
}

TEST(SnLiveDaosTest,
     LiveLibdaosJournal_SelfRestartReconcilePunchesOrphanPreservesCommitted) {
  ASSERT_FALSE(FLAGS_cont.empty()) << "--cont is required";

  const DaosOptions dopt = MakeLiveDaosOpts();
  LibdaosTransport::Config tcfg;
  tcfg.options = dopt;
  LibdaosTransport tr(tcfg);
  ASSERT_EQ(tr.Init(), 0);

  SnRuntime::Options rcfg;
  rcfg.shards = 2;
  rcfg.prewarm = true;
  SnRuntime runtime(rcfg, &tr);
  ASSERT_EQ(runtime.Start(), 0);

  LibdaosJournalStore::Config jcfg;
  jcfg.coh = tr.ContainerHandle();
  jcfg.fs_id = dopt.fs_id;
  jcfg.rp_oclass = dopt.rp_oclass;
  jcfg.otype = "DAOS_OT_MULTI_HASHED";
  LibdaosJournalStore store(jcfg);
  ASSERT_EQ(store.Init(), 0);

  MemoryAsyncMeta::Config mcfg;
  mcfg.chunk_size = 256ULL * 1024ULL;
  MemoryAsyncMeta meta(mcfg);

  const Ino ino = 1001;
  {
    std::latch l(1);
    meta.CreateFile(ino, 0, [&](int rc, const Attr&) {
      EXPECT_EQ(rc, 0);
      l.count_down();
    });
    l.wait();
  }

  SliceId s_committed = 0;
  {
    std::latch l(1);
    meta.AllocSliceId(16, [&](int rc, SliceId base, uint32_t) {
      EXPECT_EQ(rc, 0);
      s_committed = base;
      l.count_down();
    });
    l.wait();
  }
  const SliceId s_orphan = s_committed + 1;

  const std::vector<uint8_t> committed_data(16384, 0x5A);
  const std::vector<uint8_t> orphan_data(16384, 0xA5);
  ASSERT_EQ(SubmitSyncPut(&tr, dopt, s_committed, committed_data), 0);
  ASSERT_EQ(SubmitSyncPut(&tr, dopt, s_orphan, orphan_data), 0);

  // Register only s_committed in MDS metadata.
  {
    Slice s;
    s.id = s_committed;
    s.pos = 0;
    s.len = static_cast<uint32_t>(committed_data.size());
    s.size = s.len;
    std::latch l(1);
    meta.WriteSlice(ino, 0, {s}, [&](int rc, uint64_t, uint64_t) {
      EXPECT_EQ(rc, 0);
      l.count_down();
    });
    l.wait();
  }

  const std::string cid = "live-journal-cli-reconcile";
  SliceJournalManager jmgr(cid, &store);
  ASSERT_EQ(jmgr.RecordWritableIno(ino), 0);
  ASSERT_EQ(jmgr.OpenNewRange(s_committed, s_committed + 4), 0);

  JournalReconciler::Config jrcfg;
  jrcfg.chunk_size = 256ULL * 1024ULL;
  jrcfg.block_size = 64U * 1024U;
  jrcfg.quiet_period_ms = 50;
  JournalReconciler reconciler(
      jrcfg, &store, &meta,
      MakeTransportPunchSliceFn(&runtime, &tr, dopt, jrcfg.chunk_size,
                                jrcfg.block_size));

  JournalStats stats;
  ASSERT_EQ(reconciler.ReconcileSelfRestart(cid, "owner-live-1", 50000, &stats),
            0);
  EXPECT_GE(stats.slices_punched, 1ULL);
  EXPECT_GE(stats.skipped_referenced, 1ULL);

  std::vector<uint8_t> read_orphan(16384, 0);
  EXPECT_EQ(SubmitSyncGet(&tr, dopt, s_orphan, &read_orphan), kErrBlockMissing);

  std::vector<uint8_t> read_committed(16384, 0);
  ASSERT_EQ(SubmitSyncGet(&tr, dopt, s_committed, &read_committed), 0);
  EXPECT_EQ(read_committed, committed_data);

  store.Close();
  runtime.Stop();
  tr.Close();
}

TEST(SnLiveDaosTest, LiveLibdaos_P1_9_ErrorClassificationAndZeroSpuriousRebuild) {
  ASSERT_FALSE(FLAGS_cont.empty()) << "--cont is required";

  EXPECT_TRUE(IsDaosHandleInvalidError(-DER_NO_HDL));
  EXPECT_FALSE(IsDaosHandleInvalidError(-DER_EXCLUDED));
  EXPECT_FALSE(IsDaosHandleInvalidError(-DER_STALE));
  EXPECT_FALSE(IsDaosHandleInvalidError(-DER_TIMEDOUT));
  EXPECT_FALSE(IsDaosHandleInvalidError(-DER_UNREACH));

  LibdaosTransport::Config tcfg;
  tcfg.options = MakeLiveDaosOpts();
  LibdaosTransport tr(tcfg);
  ASSERT_EQ(tr.Init(), 0);
  EXPECT_EQ(tr.HandleRebuildCount(), 0ULL);
  tr.Close();
}

}  // namespace
}  // namespace sn
}  // namespace client
}  // namespace dingofs

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  google::InitGoogleLogging(argv[0]);
  FLAGS_stderrthreshold = google::WARNING;
  return RUN_ALL_TESTS();
}
