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
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <latch>
#include <memory>
#include <thread>
#include <vector>

#include "blockcache/core/runtime/smp.h"
#include "client/sn/chunk_engine.h"
#include "client/sn/memory_async_meta.h"
#include "client/sn/mock_daos_transport.h"
#include "client/sn/sn_runtime.h"
#include "common/blockaccess/daos/daos_common.h"

namespace dingofs {
namespace client {
namespace sn {
namespace {

struct Harness {
  MockDaosTransport transport;
  std::unique_ptr<MemoryAsyncMeta> meta;
  std::unique_ptr<SnRuntime> runtime;
  std::unique_ptr<ChunkEngine> engine;

  explicit Harness(uint64_t chunk_size = 1024ULL * 1024ULL,
                   uint32_t block_size = 64U * 1024U,
                   PollMode poll_mode = PollMode::kLowLatency,
                   size_t max_inflight_chunk = 64,
                   uint32_t writeslice_batch_max = 64,
                   uint32_t writeslice_batch_delay_us = 0) {
    MemoryAsyncMeta::Config mcfg;
    mcfg.chunk_size = chunk_size;
    mcfg.compacted_ttl_ms = 180000;
    meta = std::make_unique<MemoryAsyncMeta>(mcfg);

    SnRuntime::Options rcfg;
    rcfg.shards = 4;  // Matches process-wide GlobalInit shard count
    rcfg.poll_mode = poll_mode;
    runtime = std::make_unique<SnRuntime>(rcfg, &transport);
    EXPECT_EQ(runtime->Start(), 0);

    ChunkEngine::Config ecfg;
    ecfg.daos_opts.pool = "tank";
    ecfg.daos_opts.fs_id = 1;
    ecfg.daos_opts.ec_oclass = "EC_2P1G1";
    ecfg.daos_opts.ec_cell_sz = 65536;
    ecfg.daos_opts.full_stripe_bytes = 262144;
    std::string err;
    EXPECT_TRUE(blockaccess::NormalizeAndValidateDaosLayout(&ecfg.daos_opts,
                                                            &err))
        << err;
    ecfg.chunk_size = chunk_size;
    ecfg.block_size = block_size;
    ecfg.direct_write_threshold = 256U * 1024U;
    ecfg.max_buffered_slice_bytes = 512U * 1024U;
    ecfg.max_inflight_writes_per_chunk = max_inflight_chunk;
    ecfg.writeslice_batch_max_slices = writeslice_batch_max;
    ecfg.writeslice_batch_delay_us = writeslice_batch_delay_us;

    engine = std::make_unique<ChunkEngine>(ecfg, runtime.get(), meta.get());
    EXPECT_EQ(engine->Init(), 0);
  }

  ~Harness() {
    if (engine) engine->Stop();
    if (runtime) runtime->Stop();
  }
};

std::vector<uint8_t> Pattern(size_t len, uint8_t fill) {
  return std::vector<uint8_t>(len, fill);
}

void SyncTransportPut(SnRuntime* rt, IDaosTransport* tr, unsigned shard,
                      const blockaccess::DaosKeyRoute& route, const void* data,
                      uint32_t len) {
  struct Req {
    IDaosTransport* tr;
    unsigned shard;
    blockaccess::DaosKeyRoute route;
    const void* data;
    uint32_t len;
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
        [](void* ctx, int, uint32_t) {
          static_cast<Req*>(ctx)->done.count_down();
        },
        r);
    if (rc != 0) r->done.count_down();
  };
  rt->PostWork(shard, work);
  req.done.wait();
}

void SyncTransportPunch(SnRuntime* rt, IDaosTransport* tr, unsigned shard,
                        const blockaccess::DaosKeyRoute& route) {
  struct Req {
    IDaosTransport* tr;
    unsigned shard;
    blockaccess::DaosKeyRoute route;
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
        [](void* ctx, int, uint32_t) {
          static_cast<Req*>(ctx)->done.count_down();
        },
        r);
    if (rc != 0) r->done.count_down();
  };
  rt->PostWork(shard, work);
  req.done.wait();
}

TEST(ChunkEngineTest, T1_DirectAndBufferedInterleaveOrderAndRemount) {
  Harness h;
  ASSERT_EQ(h.engine->CreateFile(1001, 0), 0);

  // Buffered 4K write (pattern 0x11) at [0, 4096), seq=1.
  auto b1 = Pattern(4096, 0x11);
  ASSERT_EQ(h.engine->Write(1001, 0, b1.data(), b1.size()), 0);

  // Overlapping direct >=256K write (pattern 0x22) at [0, 262144), seq=2.
  auto d2 = Pattern(262144, 0x22);
  ChunkEngine::WriteFlags direct;
  direct.o_direct = true;
  ASSERT_EQ(h.engine->Write(1001, 0, d2.data(), d2.size(), direct), 0);

  // Local read before fsync must return seq=2 (0x22), never overwritten by 0x11.
  std::vector<uint8_t> rbuf(262144, 0);
  uint32_t rbytes = 0;
  ASSERT_EQ(h.engine->Read(1001, 0, rbuf.data(), rbuf.size(), &rbytes), 0);
  EXPECT_EQ(rbytes, 262144u);
  EXPECT_EQ(rbuf, d2);

  // Fsync commits seq=1 then seq=2 in strict write_seq order; remount must
  // read seq=2 from MDS+DAOS (P0-1).
  ASSERT_EQ(h.engine->Fsync(1001), 0);
  h.engine->InvalidateLocalCachesForTest(1001);
  ASSERT_EQ(h.engine->Open(1001), 0);

  std::fill(rbuf.begin(), rbuf.end(), 0);
  ASSERT_EQ(h.engine->Read(1001, 0, rbuf.data(), rbuf.size(), &rbytes), 0);
  EXPECT_EQ(rbytes, 262144u);
  EXPECT_EQ(rbuf, d2);
}

TEST(ChunkEngineTest, T2_ExtendWriteImmediateCrossChunkStatAndHoleEofRead) {
  // chunk_size = 1 MiB. Chunk 0 is on InoCore, Chunk 3 (3 MiB) may hash to
  // another core; verify immediate Stat & hole/EOF reads without waiting Fsync.
  Harness h(1024ULL * 1024ULL, 64U * 1024U);
  ASSERT_EQ(h.engine->CreateFile(1002, 0), 0);

  const uint64_t write_off = 3ULL * 1024ULL * 1024ULL;
  auto data = Pattern(4096, 0x33);
  ASSERT_EQ(h.engine->Write(1002, write_off, data.data(), 4096), 0);

  Attr attr{};
  ASSERT_EQ(h.engine->Stat(1002, &attr), 0);
  EXPECT_EQ(attr.length, write_off + 4096);

  // Reading hole in chunk 0 (within EOF) -> 4096 zero bytes.
  std::vector<uint8_t> hole_buf(4096, 0xFF);
  uint32_t rbytes = 0;
  ASSERT_EQ(h.engine->Read(1002, 0, hole_buf.data(), 4096, &rbytes), 0);
  EXPECT_EQ(rbytes, 4096u);
  EXPECT_EQ(hole_buf, Pattern(4096, 0));

  // Reading spanning EOF -> short read of 4096 bytes.
  std::vector<uint8_t> eof_buf(8192, 0xFF);
  ASSERT_EQ(h.engine->Read(1002, write_off, eof_buf.data(), 8192, &rbytes), 0);
  EXPECT_EQ(rbytes, 4096u);
  EXPECT_EQ(std::memcmp(eof_buf.data(), data.data(), 4096), 0);

  // Reading strictly past EOF -> 0 bytes.
  ASSERT_EQ(h.engine->Read(1002, write_off + 4096, eof_buf.data(), 4096,
                           &rbytes),
            0);
  EXPECT_EQ(rbytes, 0u);
}

TEST(ChunkEngineTest, T3_DelayedWriteSliceConcurrentWriteFsyncTruncatePunchHole) {
  Harness h(1024ULL * 1024ULL, 64U * 1024U);
  ASSERT_EQ(h.engine->CreateFile(1003, 0), 0);

  auto p1 = Pattern(65536, 0x41);
  ASSERT_EQ(h.engine->Write(1003, 0, p1.data(), 65536), 0);

  // Hold WriteSlice inside Fsync, then concurrently start Truncate(32768).
  // Truncate must fence/wait until WriteSlice + FlushFile drain before SetAttr.
  auto hold_ws = h.meta->HoldNextOp(MemoryAsyncMeta::OpType::kWriteSlice);
  std::latch fsync_done(1), trunc_done(1);
  int fsync_rc = -1, trunc_rc = -1;

  h.engine->FsyncAsync(1003, nullptr, [&](int rc) {
    fsync_rc = rc;
    fsync_done.count_down();
  });
  ASSERT_TRUE(hold_ws->WaitArrived());

  h.engine->TruncateAsync(1003, 32768, [&](int rc) {
    trunc_rc = rc;
    trunc_done.count_down();
  });
  std::this_thread::sleep_for(std::chrono::milliseconds(5));
  hold_ws->Release();

  fsync_done.wait();
  trunc_done.wait();
  EXPECT_EQ(fsync_rc, 0);
  EXPECT_EQ(trunc_rc, 0);

  // PunchHole [8192, 16384), then verify final length and exact zeros in hole.
  ASSERT_EQ(h.engine->Fallocate(1003, FallocateMode::kPunchHole, 8192, 8192),
            0);
  Attr a{};
  ASSERT_EQ(h.engine->Stat(1003, &a), 0);
  EXPECT_EQ(a.length, 32768u);

  h.engine->InvalidateLocalCachesForTest(1003);
  ASSERT_EQ(h.engine->Open(1003), 0);
  std::vector<uint8_t> out(32768, 0);
  uint32_t rb = 0;
  ASSERT_EQ(h.engine->Read(1003, 0, out.data(), out.size(), &rb), 0);
  EXPECT_EQ(rb, 32768u);
  for (uint32_t i = 0; i < 32768; ++i) {
    uint8_t exp = (i >= 8192 && i < 16384) ? 0x00 : 0x41;
    EXPECT_EQ(out[i], exp) << "mismatch at offset " << i;
  }
}

TEST(ChunkEngineTest, T4_4KODirectRoutesToRpTableAndGcLeavesZeroResidue) {
  Harness h;
  ASSERT_EQ(h.engine->CreateFile(1004, 0), 0);

  auto d = Pattern(4096, 0x55);
  ChunkEngine::WriteFlags flags;
  flags.o_direct = true;
  ASSERT_EQ(h.engine->Write(1004, 0, d.data(), 4096, flags), 0);
  ASSERT_EQ(h.engine->Fsync(1004), 0);

  // Check DAOS: 1 block exists in RP table (not EC table).
  std::vector<Slice> slices;
  int rrc = -1;
  h.meta->ReadSlice(1004, 0, 0, true,
                    [&](int rc, uint64_t, const std::vector<Slice>& sl,
                        const std::vector<SliceId>&) {
                      rrc = rc;
                      slices = sl;
                    });
  ASSERT_EQ(rrc, 0);
  ASSERT_EQ(slices.size(), 1u);

  blockaccess::DaosOptions dopt;
  dopt.pool = "tank";
  dopt.ec_oclass = "EC_2P1G1";
  dopt.ec_cell_sz = 65536;
  dopt.full_stripe_bytes = 262144;
  std::string err;
  ASSERT_TRUE(blockaccess::NormalizeAndValidateDaosLayout(&dopt, &err)) << err;

  const auto rp_route = blockaccess::RouteDaosBlock(slices[0].id, 0, 4096, dopt);
  const auto ec_route =
      blockaccess::RouteDaosBlock(slices[0].id, 0, 262144, dopt);
  EXPECT_FALSE(rp_route.use_ec);
  EXPECT_TRUE(ec_route.use_ec);
  EXPECT_TRUE(h.transport.Exists(rp_route));
  EXPECT_FALSE(h.transport.Exists(ec_route));

  // Verify read works cleanly.
  std::vector<uint8_t> rbuf(4096, 0);
  uint32_t rb = 0;
  ASSERT_EQ(h.engine->Read(1004, 0, rbuf.data(), 4096, &rb), 0);
  EXPECT_EQ(rbuf, d);

  // Simulate GC punching via route derived strictly from block_size=4096.
  SyncTransportPunch(h.runtime.get(), &h.transport, 0, rp_route);
  EXPECT_EQ(h.transport.BlockCount(), 0u);
}

TEST(ChunkEngineTest, T5_CompactionPast180sStaleCacheRefreshesNeverZeroFills) {
  Harness h;
  ASSERT_EQ(h.engine->CreateFile(1005, 0), 0);

  auto d = Pattern(4096, 0x66);
  ASSERT_EQ(h.engine->Write(1005, 0, d.data(), 4096), 0);
  ASSERT_EQ(h.engine->Fsync(1005), 0);

  // First read populates cached view with S1.
  std::vector<uint8_t> rbuf(4096, 0);
  uint32_t rb = 0;
  ASSERT_EQ(h.engine->Read(1005, 0, rbuf.data(), 4096, &rb), 0);
  EXPECT_EQ(rbuf, d);

  std::vector<Slice> old_sl;
  h.meta->ReadSlice(1005, 0, 0, true,
                    [&](int, uint64_t, const std::vector<Slice>& sl,
                        const std::vector<SliceId>&) { old_sl = sl; });
  ASSERT_EQ(old_sl.size(), 1u);
  const SliceId s1 = old_sl[0].id;

  // Backend allocates compacted slice S2, writes data to DAOS under S2,
  // compacts MDS metadata, advances clock > 180s, and deletes S1 from DAOS.
  SliceId s2 = 0;
  h.meta->AllocSliceId(1, [&](int, SliceId base, uint32_t) { s2 = base; });
  blockaccess::DaosOptions dopt;
  dopt.pool = "tank";
  dopt.ec_oclass = "EC_2P1G1";
  dopt.ec_cell_sz = 65536;
  dopt.full_stripe_bytes = 262144;
  std::string err;
  ASSERT_TRUE(blockaccess::NormalizeAndValidateDaosLayout(&dopt, &err)) << err;
  const auto r1 = blockaccess::RouteDaosBlock(s1, 0, 4096, dopt);
  const auto r2 = blockaccess::RouteDaosBlock(s2, 0, 4096, dopt);

  SyncTransportPut(h.runtime.get(), &h.transport, 0, r2, d.data(), 4096);
  SyncTransportPunch(h.runtime.get(), &h.transport, 0, r1);

  ASSERT_EQ(h.meta->CompactChunk(1005, 0, {{s2, 0, 4096, 0, 4096, false}}), 0);
  h.meta->AdvanceClockMs(185000);

  // Cached reader hits missing S1 (-DER_NONEXIST -> kErrBlockMissing), MUST
  // refresh ReadSlice and retry S2 cleanly returning 0x66 (never zeros!).
  std::fill(rbuf.begin(), rbuf.end(), 0);
  ASSERT_EQ(h.engine->Read(1005, 0, rbuf.data(), 4096, &rb), 0);
  EXPECT_EQ(rb, 4096u);
  EXPECT_EQ(rbuf, d);

  // If S2 is ALSO missing, Read MUST fail with -EIO (never silent zeros!).
  SyncTransportPunch(h.runtime.get(), &h.transport, 0, r2);

  EXPECT_EQ(h.engine->Read(1005, 0, rbuf.data(), 4096, &rb), -EIO);
}

TEST(ChunkEngineTest, T6_QuotaExceededAndBackpressureNeverReturnEagainFsyncReportsErr) {
  // Small max_inflight_writes_per_chunk=3 to verify backpressure queuing.
  Harness h(1024ULL * 1024ULL, 64U * 1024U, PollMode::kLowLatency, 3);
  ASSERT_EQ(h.engine->CreateFile(1006, 0), 0);

  auto hold_ws = h.meta->HoldNextOp(MemoryAsyncMeta::OpType::kWriteSlice);
  ChunkEngine::WriteFlags direct;
  direct.o_direct = true;

  constexpr int kTotal = 8;
  std::atomic<int> eagain_cnt{0};
  std::atomic<int> ok_cnt{0};
  std::latch all_writes(kTotal);
  std::vector<uint8_t> buf(4096, 0x77);
  for (int i = 0; i < kTotal; ++i) {
    h.engine->WriteAsync(1006, static_cast<uint64_t>(i) * 8192, buf.data(), 4096,
                         direct, [&](int rc) {
                           if (rc == -EAGAIN) ++eagain_cnt;
                           if (rc == 0) ++ok_cnt;
                           all_writes.count_down();
                         });
  }
  ASSERT_TRUE(hold_ws->WaitArrived());
  hold_ws->Release();
  all_writes.wait();
  EXPECT_EQ(eagain_cnt.load(), 0);
  EXPECT_EQ(ok_cnt.load(), kTotal);
  ASSERT_EQ(h.engine->Fsync(1006), 0);

  // Quota check: buffered write succeeds locally, Fsync / Close surfaces -EDQUOT.
  uint64_t seen_seq = 0;
  ASSERT_EQ(h.engine->Open(1006, &seen_seq), 0);
  h.meta->SetQuotaBytes(h.meta->UsedBytes() + 1024);  // less than 4096
  ASSERT_EQ(h.engine->Write(1006, 131072, buf.data(), 4096), 0);
  EXPECT_EQ(h.engine->Fsync(1006, &seen_seq), -EDQUOT);
}

TEST(ChunkEngineTest, T11_WriteSliceRetry60sArbitrationAnd120sStickyEioNoPunch) {
  Harness h;
  ASSERT_EQ(h.engine->CreateFile(1011, 0), 0);
  auto d = Pattern(4096, 0x88);

  // Part A: 60s <= elapsed < 120s -> WriteSlice timed out AFTER server applied
  // it -> ReadSlice arbitration sees slice present and succeeds WITHOUT resend!
  ASSERT_EQ(h.engine->Write(1011, 0, d.data(), 4096), 0);
  auto hold1 = h.meta->HoldNextOp(MemoryAsyncMeta::OpType::kWriteSlice);
  h.meta->SetUncertainNextOp(MemoryAsyncMeta::OpType::kWriteSlice, -ETIMEDOUT);

  std::latch fsync1(1);
  int rc1 = -1;
  h.engine->FsyncAsync(1011, nullptr, [&](int rc) {
    rc1 = rc;
    fsync1.count_down();
  });
  ASSERT_TRUE(hold1->WaitArrived());
  h.engine->AdvanceNowMsForTest(65000);
  hold1->Release();  // Applies to MDS and returns -ETIMEDOUT -> arbitrates OK!
  fsync1.wait();
  EXPECT_EQ(rc1, 0);

  // Part B: >= 120s -> NEVER resends, NEVER L1 punches DAOS blocks, returns -EIO.
  ASSERT_EQ(h.engine->Write(1011, 8192, d.data(), 4096), 0);
  const size_t before_blocks = h.transport.BlockCount();
  auto hold2 = h.meta->HoldNextOp(MemoryAsyncMeta::OpType::kWriteSlice);

  std::latch fsync2(1);
  int rc2 = 0;
  h.engine->FsyncAsync(1011, nullptr, [&](int rc) {
    rc2 = rc;
    fsync2.count_down();
  });
  ASSERT_TRUE(hold2->WaitArrived());
  h.engine->AdvanceNowMsForTest(125000);
  hold2->FailWithoutApply(-ETIMEDOUT);
  fsync2.wait();
  EXPECT_EQ(rc2, -EIO);
  // Block uploaded to DAOS was NOT L1-punched (>= 120s rule).
  EXPECT_GT(h.transport.BlockCount(), before_blocks);
}

TEST(ChunkEngineTest, T13_OutOfOrderWriteSliceSerializationPerChunk) {
  Harness h;
  ASSERT_EQ(h.engine->CreateFile(1013, 0), 0);

  auto d1 = Pattern(4096, 0x1A);
  auto d2 = Pattern(4096, 0x2B);
  ChunkEngine::WriteFlags direct;
  direct.o_direct = true;

  // Hold first WriteSlice; issue second WriteSlice on same chunk -> N1 must
  // strictly serialize RPCs so second WriteSlice does NOT even arrive at MDS
  // until first WriteSlice finishes!
  auto hold1 = h.meta->HoldNextOp(MemoryAsyncMeta::OpType::kWriteSlice);
  auto hold2 = h.meta->HoldNextOp(MemoryAsyncMeta::OpType::kWriteSlice);

  ASSERT_EQ(h.engine->Write(1013, 0, d1.data(), 4096, direct), 0);
  ASSERT_TRUE(hold1->WaitArrived());

  ASSERT_EQ(h.engine->Write(1013, 0, d2.data(), 4096, direct), 0);
  std::this_thread::sleep_for(std::chrono::milliseconds(10));
  EXPECT_FALSE(hold2->HasArrived());

  hold1->Release();
  ASSERT_TRUE(hold2->WaitArrived());
  hold2->Release();
  ASSERT_EQ(h.engine->Fsync(1013), 0);

  h.engine->InvalidateLocalCachesForTest(1013);
  ASSERT_EQ(h.engine->Open(1013), 0);
  std::vector<uint8_t> rbuf(4096, 0);
  uint32_t rb = 0;
  ASSERT_EQ(h.engine->Read(1013, 0, rbuf.data(), 4096, &rb), 0);
  EXPECT_EQ(rbuf, d2);
}

TEST(ChunkEngineTest, T14_TruncateConcurrentWriteAndSetAttrFailureZeroDataLoss) {
  Harness h(1024ULL * 1024ULL, 64U * 1024U);
  ASSERT_EQ(h.engine->CreateFile(1014, 0), 0);

  // Pre-existing data [0..131072) (128 KiB, uncommitted buffered!).
  auto orig = Pattern(131072, 0x91);
  ASSERT_EQ(h.engine->Write(1014, 0, orig.data(), orig.size()), 0);

  // Hold SetAttrSize inside Truncate(65536), then inject -EIO on SetAttrSize,
  // while concurrently writing new data in [65536, 98304).
  auto hold_sa = h.meta->HoldNextOp(MemoryAsyncMeta::OpType::kSetAttrSize);
  h.meta->FailNextOp(MemoryAsyncMeta::OpType::kSetAttrSize, -EIO);

  std::latch trunc_done(1);
  int trunc_rc = 0;
  h.engine->TruncateAsync(1014, 65536, [&](int rc) {
    trunc_rc = rc;
    trunc_done.count_down();
  });
  // Wait for fence to propagate (InodePub epoch odd).
  std::this_thread::sleep_for(std::chrono::milliseconds(10));

  // Concurrent write into [65536, 81920) during fence.
  auto mid = Pattern(16384, 0x92);
  ASSERT_EQ(h.engine->Write(1014, 65536, mid.data(), mid.size()), 0);

  // Now fail SetAttrSize -> RollbackFence restores full original data + mid!
  trunc_done.wait();
  EXPECT_EQ(trunc_rc, -EIO);

  ASSERT_EQ(h.engine->Fsync(1014), 0);
  h.engine->InvalidateLocalCachesForTest(1014);
  ASSERT_EQ(h.engine->Open(1014), 0);

  Attr a{};
  ASSERT_EQ(h.engine->Stat(1014, &a), 0);
  EXPECT_EQ(a.length, 131072u);

  std::vector<uint8_t> out(131072, 0);
  uint32_t rb = 0;
  ASSERT_EQ(h.engine->Read(1014, 0, out.data(), out.size(), &rb), 0);
  EXPECT_EQ(rb, 131072u);
  for (uint32_t i = 0; i < 131072; ++i) {
    uint8_t exp = (i >= 65536 && i < 81920) ? 0x92 : 0x91;
    EXPECT_EQ(out[i], exp) << "at " << i;
  }
}

TEST(ChunkEngineTest, T15_BufferedDirectBufferedTailMergeAndPureSeqOverlayRead) {
  Harness h;
  ASSERT_EQ(h.engine->CreateFile(1015, 0), 0);

  // seq=1: buffered [0, 8192) = 0xA1
  auto s1 = Pattern(8192, 0xA1);
  ASSERT_EQ(h.engine->Write(1015, 0, s1.data(), 8192), 0);

  // seq=2: direct >= 256K [0, 262144) = 0xB2 (uploaded to DAOS, commit_q back)
  auto s2 = Pattern(262144, 0xB2);
  ChunkEngine::WriteFlags direct;
  direct.o_direct = true;
  ASSERT_EQ(h.engine->Write(1015, 0, s2.data(), 262144, direct), 0);

  // seq=3: buffered [0, 4096) = 0xC3 (MUST NOT merge into seq=1; must stay at tail!)
  auto s3 = Pattern(4096, 0xC3);
  ASSERT_EQ(h.engine->Write(1015, 0, s3.data(), 4096), 0);

  auto verify = [&]() {
    std::vector<uint8_t> out(262144, 0);
    uint32_t rb = 0;
    ASSERT_EQ(h.engine->Read(1015, 0, out.data(), out.size(), &rb), 0);
    EXPECT_EQ(rb, 262144u);
    for (uint32_t i = 0; i < 4096; ++i) {
      EXPECT_EQ(out[i], 0xC3) << "at " << i;
    }
    for (uint32_t i = 4096; i < 262144; ++i) {
      EXPECT_EQ(out[i], 0xB2) << "at " << i;
    }
  };

  // Overlay read before Fsync (mixes kBuffering seq=1, kUploaded seq=2, kBuffering seq=3).
  verify();

  // Fsync & remount read from MDS+DAOS must yield identical result.
  ASSERT_EQ(h.engine->Fsync(1015), 0);
  h.engine->InvalidateLocalCachesForTest(1015);
  ASSERT_EQ(h.engine->Open(1015), 0);
  verify();
}

TEST(ChunkEngineTest, T20_DualModeSlowOpInflightDoesNotStallEngine4KRead) {
  for (PollMode mode : {PollMode::kLowLatency, PollMode::kPowerSave}) {
    Harness h(1024ULL * 1024ULL, 64U * 1024U, mode);
    ASSERT_EQ(h.engine->CreateFile(1020, 0), 0);

    auto data = Pattern(4096, 0xD4);
    ChunkEngine::WriteFlags sync_f;
    sync_f.o_sync = true;
    ASSERT_EQ(h.engine->Write(1020, 0, data.data(), 4096, sync_f), 0);
    ASSERT_EQ(h.engine->Write(1020, 65536, data.data(), 4096, sync_f), 0);

    h.engine->InvalidateLocalCachesForTest(1020);
    ASSERT_EQ(h.engine->Open(1020), 0);

    // Trigger 25 ms delay on next DAOS Get (slow op).
    h.transport.SetNextDelayUs(25000);
    std::vector<uint8_t> slow_buf(4096, 0), fast_buf(4096, 0);
    std::latch slow_done(1), fast_done(1);
    int slow_rc = -1, fast_rc = -1;

    h.engine->ReadAsync(1020, 0, slow_buf.data(), 4096, [&](int rc, uint32_t) {
      slow_rc = rc;
      slow_done.count_down();
    });
    std::this_thread::sleep_for(std::chrono::milliseconds(2));

    const auto t0 = std::chrono::steady_clock::now();
    h.engine->ReadAsync(1020, 65536, fast_buf.data(), 4096,
                        [&](int rc, uint32_t) {
                          fast_rc = rc;
                          fast_done.count_down();
                        });
    fast_done.wait();
    const auto fast_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - t0)
                             .count();
    EXPECT_EQ(fast_rc, 0);
    EXPECT_LT(fast_ms, 15);

    slow_done.wait();
    EXPECT_EQ(slow_rc, 0);
    EXPECT_EQ(slow_buf, data);
    EXPECT_EQ(fast_buf, data);
  }
}

TEST(ChunkEngineTest, T21_TruncateFenceConcurrentExtendBeyondOldLenPreserved) {
  // old_len = 64K, truncate to 32K, during fence extend write to [96K, 100K) on same chunk.
  Harness h(1024ULL * 1024ULL, 64U * 1024U);
  ASSERT_EQ(h.engine->CreateFile(1021, 0), 0);

  auto orig = Pattern(65536, 0xE1);
  ASSERT_EQ(h.engine->Write(1021, 0, orig.data(), 65536), 0);
  ASSERT_EQ(h.engine->Fsync(1021), 0);

  auto hold_sa = h.meta->HoldNextOp(MemoryAsyncMeta::OpType::kSetAttrSize);
  std::latch trunc_done(1);
  int trunc_rc = -1;
  h.engine->TruncateAsync(1021, 32768, [&](int rc) {
    trunc_rc = rc;
    trunc_done.count_down();
  });
  ASSERT_TRUE(hold_sa->WaitArrived());

  // Concurrent extension past old_len=65536 during fence! Must be deferred
  // until Unfence, then committed cleanly and NOT discarded or zeroed out.
  auto ext = Pattern(4096, 0xE2);
  ASSERT_EQ(h.engine->Write(1021, 98304, ext.data(), 4096), 0);

  hold_sa->Release();
  trunc_done.wait();
  EXPECT_EQ(trunc_rc, 0);

  ASSERT_EQ(h.engine->Fsync(1021), 0);
  h.engine->InvalidateLocalCachesForTest(1021);
  ASSERT_EQ(h.engine->Open(1021), 0);

  Attr a{};
  ASSERT_EQ(h.engine->Stat(1021, &a), 0);
  EXPECT_EQ(a.length, 98304u + 4096u);

  std::vector<uint8_t> out(a.length, 0);
  uint32_t rb = 0;
  ASSERT_EQ(h.engine->Read(1021, 0, out.data(), out.size(), &rb), 0);
  EXPECT_EQ(rb, a.length);
  EXPECT_EQ(out[0], 0xE1);
  EXPECT_EQ(out[32768], 0x00);  // truncated region zeroed
  EXPECT_EQ(out[98304], 0xE2);  // concurrent extension preserved!
}

TEST(ChunkEngineTest, T22_TruncateDrainsHeldFlushFileNoLengthRebound) {
  Harness h(1024ULL * 1024ULL, 64U * 1024U);
  ASSERT_EQ(h.engine->CreateFile(1022, 0), 0);

  auto orig = Pattern(65536, 0xF1);
  ASSERT_EQ(h.engine->Write(1022, 0, orig.data(), 65536), 0);

  // Hold FlushFile inside Fsync, then issue Truncate(16384). SetAttrSize MUST
  // NOT run until FlushFile completes, so length does NOT rebound back to 65536!
  auto hold_flush = h.meta->HoldNextOp(MemoryAsyncMeta::OpType::kFlushFile);
  std::latch fsync_done(1), trunc_done(1);
  int fsync_rc = -1, trunc_rc = -1;

  h.engine->FsyncAsync(1022, nullptr, [&](int rc) {
    fsync_rc = rc;
    fsync_done.count_down();
  });
  ASSERT_TRUE(hold_flush->WaitArrived());

  auto hold_sa = h.meta->HoldNextOp(MemoryAsyncMeta::OpType::kSetAttrSize);
  h.engine->TruncateAsync(1022, 16384, [&](int rc) {
    trunc_rc = rc;
    trunc_done.count_down();
  });
  std::this_thread::sleep_for(std::chrono::milliseconds(10));
  EXPECT_FALSE(hold_sa->HasArrived());

  hold_flush->Release();
  fsync_done.wait();
  EXPECT_EQ(fsync_rc, 0);

  ASSERT_TRUE(hold_sa->WaitArrived());
  hold_sa->Release();
  trunc_done.wait();
  EXPECT_EQ(trunc_rc, 0);

  Attr mds_attr{};
  h.meta->GetAttr(1022, [&](int, const Attr& a) { mds_attr = a; });
  EXPECT_EQ(mds_attr.length, 16384u);
}

TEST(ChunkEngineTest, T23_MultiChunkDirtyCollapseRangeFullFileVerification) {
  // chunk_size = 1 MiB. Write dirty data across chunks 0, 1, 2 without Fsync,
  // then COLLAPSE_RANGE [512K, 1536K) (1 MiB) and verify full content + length.
  Harness h(1024ULL * 1024ULL, 64U * 1024U);
  ASSERT_EQ(h.engine->CreateFile(1023, 0), 0);

  auto c0a = Pattern(512 * 1024, 0x11);
  auto c0b = Pattern(512 * 1024, 0x22);
  auto c1a = Pattern(512 * 1024, 0x33);
  auto c1b = Pattern(512 * 1024, 0x44);
  auto c2 = Pattern(512 * 1024, 0x55);

  ASSERT_EQ(h.engine->Write(1023, 0, c0a.data(), c0a.size()), 0);
  ASSERT_EQ(h.engine->Write(1023, 512 * 1024, c0b.data(), c0b.size()), 0);
  ASSERT_EQ(h.engine->Write(1023, 1024 * 1024, c1a.data(), c1a.size()), 0);
  ASSERT_EQ(h.engine->Write(1023, 1536 * 1024, c1b.data(), c1b.size()), 0);
  ASSERT_EQ(h.engine->Write(1023, 2048 * 1024, c2.data(), c2.size()), 0);

  ASSERT_EQ(h.engine->Fallocate(1023, FallocateMode::kCollapseRange, 512 * 1024,
                                1024 * 1024),
            0);

  Attr a{};
  ASSERT_EQ(h.engine->Stat(1023, &a), 0);
  EXPECT_EQ(a.length, 1536ULL * 1024ULL);

  std::vector<uint8_t> out(a.length, 0);
  uint32_t rb = 0;
  ASSERT_EQ(h.engine->Read(1023, 0, out.data(), out.size(), &rb), 0);
  EXPECT_EQ(rb, a.length);
  EXPECT_EQ(out[0], 0x11);
  EXPECT_EQ(out[512 * 1024 - 1], 0x11);
  EXPECT_EQ(out[512 * 1024], 0x44);
  EXPECT_EQ(out[1024 * 1024 - 1], 0x44);
  EXPECT_EQ(out[1024 * 1024], 0x55);
  EXPECT_EQ(out[1536 * 1024 - 1], 0x55);

  // Remount verification.
  h.engine->InvalidateLocalCachesForTest(1023);
  ASSERT_EQ(h.engine->Open(1023), 0);
  std::fill(out.begin(), out.end(), 0);
  ASSERT_EQ(h.engine->Read(1023, 0, out.data(), out.size(), &rb), 0);
  EXPECT_EQ(out[0], 0x11);
  EXPECT_EQ(out[512 * 1024], 0x44);
  EXPECT_EQ(out[1024 * 1024], 0x55);
}

TEST(ChunkEngineTest, T27_TruncateFenceFirstWriteToBrandNewChunkBeyondOldLen) {
  // chunk_size = 1 MiB. File initially 64K (only chunk 0 has state).
  // Truncate(32K) fences; during fence write FIRST EVER data to chunk 2
  // (brand new chunk with NO prior ChunkState!). E1 requires InodePub to
  // notify chunk 2 so it defers MDS WriteSlice until Unfence.
  Harness h(1024ULL * 1024ULL, 64U * 1024U);
  ASSERT_EQ(h.engine->CreateFile(1027, 0), 0);

  auto orig = Pattern(65536, 0x71);
  ASSERT_EQ(h.engine->Write(1027, 0, orig.data(), 65536), 0);
  ASSERT_EQ(h.engine->Fsync(1027), 0);

  auto hold_sa = h.meta->HoldNextOp(MemoryAsyncMeta::OpType::kSetAttrSize);
  std::latch trunc_done(1);
  int trunc_rc = -1;
  h.engine->TruncateAsync(1027, 32768, [&](int rc) {
    trunc_rc = rc;
    trunc_done.count_down();
  });
  ASSERT_TRUE(hold_sa->WaitArrived());

  const uint64_t new_chunk_off = 2ULL * 1024ULL * 1024ULL + 4096ULL;
  auto brand_new = Pattern(4096, 0x72);
  ChunkEngine::WriteFlags direct;
  direct.o_direct = true;
  ASSERT_EQ(h.engine->Write(1027, new_chunk_off, brand_new.data(), 4096, direct),
            0);

  hold_sa->Release();
  trunc_done.wait();
  EXPECT_EQ(trunc_rc, 0);

  ASSERT_EQ(h.engine->Fsync(1027), 0);
  h.engine->InvalidateLocalCachesForTest(1027);
  ASSERT_EQ(h.engine->Open(1027), 0);

  Attr a{};
  ASSERT_EQ(h.engine->Stat(1027, &a), 0);
  EXPECT_EQ(a.length, new_chunk_off + 4096);

  std::vector<uint8_t> out(4096, 0);
  uint32_t rb = 0;
  ASSERT_EQ(h.engine->Read(1027, new_chunk_off, out.data(), 4096, &rb), 0);
  EXPECT_EQ(rb, 4096u);
  EXPECT_EQ(out, brand_new);
}

TEST(ChunkEngineTest, T28_UncertainSetAttrPunchHoleAndNoDoubleCollapseRange) {
  Harness h(1024ULL * 1024ULL, 64U * 1024U);
  ASSERT_EQ(h.engine->CreateFile(1028, 0), 0);

  auto d = Pattern(32768, 0x81);
  ASSERT_EQ(h.engine->Write(1028, 0, d.data(), 32768), 0);
  ASSERT_EQ(h.engine->Fsync(1028), 0);

  // Uncertain SetAttrSize (applied on MDS, returns -ETIMEDOUT) -> safe retry.
  h.meta->SetUncertainNextOp(MemoryAsyncMeta::OpType::kSetAttrSize, -ETIMEDOUT);
  ASSERT_EQ(h.engine->Truncate(1028, 24576), 0);
  Attr a{};
  ASSERT_EQ(h.engine->Stat(1028, &a), 0);
  EXPECT_EQ(a.length, 24576u);

  // Uncertain PUNCH_HOLE -> safe retry.
  h.meta->SetUncertainNextOp(MemoryAsyncMeta::OpType::kFallocate, -ETIMEDOUT);
  ASSERT_EQ(h.engine->Fallocate(1028, FallocateMode::kPunchHole, 4096, 4096),
            0);

  // Uncertain COLLAPSE_RANGE (applied [8192, 16384), length 24576 -> 16384,
  // returns -ETIMEDOUT): Engine MUST NOT resend COLLAPSE_RANGE (which would
  // collapse twice to 8192!); must arbitrate via GetAttr and succeed at 16384.
  h.meta->SetUncertainNextOp(MemoryAsyncMeta::OpType::kFallocate, -ETIMEDOUT);
  ASSERT_EQ(h.engine->Fallocate(1028, FallocateMode::kCollapseRange, 8192, 8192),
            0);
  ASSERT_EQ(h.engine->Stat(1028, &a), 0);
  EXPECT_EQ(a.length, 16384u);
}

TEST(ChunkEngineTest, CrossChunkReadUncachedAsync) {
  Harness h(1024ULL * 1024ULL, 64U * 1024U);
  ASSERT_EQ(h.engine->CreateFile(1029, 0), 0);

  const uint64_t off = 1024ULL * 1024ULL - 4096ULL;
  auto payload = Pattern(8192, 0x6D);
  ASSERT_EQ(h.engine->Write(1029, off, payload.data(), payload.size()), 0);
  ASSERT_EQ(h.engine->Fsync(1029), 0);

  // Drop InodePub and local chunk views so ReadAsync hits uncached !pub path.
  h.engine->InvalidateLocalCachesForTest(1029);

  std::vector<uint8_t> out(8192, 0);
  std::latch done(1);
  int rrc = -1;
  uint32_t rbytes = 0;
  h.engine->ReadAsync(1029, off, out.data(), out.size(),
                      [&](int rc, uint32_t bytes) {
                        rrc = rc;
                        rbytes = bytes;
                        done.count_down();
                      });
  done.wait();
  EXPECT_EQ(rrc, 0);
  EXPECT_EQ(rbytes, 8192U);
  EXPECT_EQ(out, payload);
}

TEST(ChunkEngineTest, FsyncNoSameShardInline) {
  Harness h(1024ULL * 1024ULL, 64U * 1024U);
  const Ino ino = 1030;
  ASSERT_EQ(h.engine->CreateFile(ino, 0), 0);
  const unsigned ino_shard = h.engine->InoCoreOf(ino);

  // Pick a chunk whose owner shard differs from ino_shard.
  ChunkIdx target_cidx = 1;
  while (h.engine->ChunkCoreOf(ino, target_cidx) == ino_shard) {
    ++target_cidx;
  }

  const uint64_t write_off = target_cidx * (1024ULL * 1024ULL);
  auto payload = Pattern(4096, 0x5A);

  std::atomic<bool> on_ino_shard{false};
  std::atomic<bool> write_acked{false};
  std::atomic<int> fsync_rc{-1};
  std::latch fsync_done(1);

  // Occupy ino_shard briefly while another shard finishes buffered WriteAsync
  // (which pushes MarkDirty into ino_shard MPSC inbox before write_acked=true).
  // Then call FsyncAsync FROM ino_shard itself: EnqueueToShard must queue behind
  // MarkDirty in the inbox rather than inlining ahead of it.
  std::thread caller([&]() {
    blockcache::RunOnAndWait(ino_shard, [&]() -> blockcache::Future<> {
      on_ino_shard.store(true, std::memory_order_release);
      while (!write_acked.load(std::memory_order_acquire)) {
        std::this_thread::yield();
      }
      h.engine->FsyncAsync(ino, nullptr, [&](int rc) {
        fsync_rc.store(rc, std::memory_order_release);
        fsync_done.count_down();
      });
      co_return;
    });
  });

  while (!on_ino_shard.load(std::memory_order_acquire)) {
    std::this_thread::yield();
  }
  std::latch w_done(1);
  int wrc = -1;
  h.engine->WriteAsync(ino, write_off, payload.data(), payload.size(), {},
                       [&](int rc) {
                         wrc = rc;
                         w_done.count_down();
                       });
  w_done.wait();
  ASSERT_EQ(wrc, 0);
  write_acked.store(true, std::memory_order_release);

  caller.join();
  fsync_done.wait();
  EXPECT_EQ(fsync_rc.load(), 0);

  // Verify MarkDirty was NOT bypassed: chunk slice must be committed in MDS.
  std::latch rs_done(1);
  int rsrc = -1;
  std::vector<Slice> slices;
  h.meta->ReadSlice(
      ino, target_cidx, 0, true,
      [&](int rc, uint64_t, const std::vector<Slice>& s,
          const std::vector<SliceId>&) {
                      rsrc = rc;
                      slices = s;
                      rs_done.count_down();
                    });
  rs_done.wait();
  EXPECT_EQ(rsrc, 0);
  EXPECT_FALSE(slices.empty());
}

TEST(ChunkEngineTest, WriteSliceBatchCoalescingAndTimerFlush) {
  Harness h(1024ULL * 1024ULL, 64U * 1024U, PollMode::kLowLatency, 64, 16,
            25000);
  const Ino ino = 1031;
  ASSERT_EQ(h.engine->CreateFile(ino, 0), 0);

  auto sum_ws = [&]() {
    auto stats = h.engine->GetAndResetShardStats(false);
    std::pair<uint64_t, uint64_t> tot{0, 0};
    for (const auto& st : stats) {
      tot.first += st.writeslice_rpcs;
      tot.second += st.writeslice_slices;
    }
    return tot;
  };

  ChunkEngine::WriteFlags wf;
  wf.o_direct = true;
  wf.o_sync = false;
  for (uint32_t i = 0; i < 10; ++i) {
    auto data = Pattern(4096, static_cast<uint8_t>(0x30 + i));
    ASSERT_EQ(h.engine->Write(ino, i * 8192ULL, data.data(), 4096, wf), 0);
  }

  // Red Line 1: overlay view sees all 10 writes immediately while WriteSlice is
  // still coalescing in commit_q.
  for (uint32_t i = 0; i < 10; ++i) {
    std::vector<uint8_t> out(4096, 0);
    uint32_t rb = 0;
    ASSERT_EQ(h.engine->Read(ino, i * 8192ULL, out.data(), 4096, &rb), 0);
    EXPECT_EQ(rb, 4096U);
    EXPECT_EQ(out, Pattern(4096, static_cast<uint8_t>(0x30 + i)));
  }
  EXPECT_EQ(sum_ws().first, 0ULL);

  // Wait for shard batch timer (25ms) to flush all 10 slices in a single RPC.
  bool flushed = false;
  for (int attempt = 0; attempt < 60; ++attempt) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
    if (sum_ws().second == 10ULL) {
      flushed = true;
      break;
    }
  }
  ASSERT_TRUE(flushed);
  const auto ws = sum_ws();
  EXPECT_EQ(ws.first, 1ULL);
  EXPECT_EQ(ws.second, 10ULL);

  // Invalidate local caches (simulate remount) and verify durability via MDS.
  h.engine->InvalidateLocalCachesForTest(ino);
  for (uint32_t i = 0; i < 10; ++i) {
    std::vector<uint8_t> out(4096, 0);
    uint32_t rb = 0;
    ASSERT_EQ(h.engine->Read(ino, i * 8192ULL, out.data(), 4096, &rb), 0);
    EXPECT_EQ(rb, 4096U);
    EXPECT_EQ(out, Pattern(4096, static_cast<uint8_t>(0x30 + i)));
  }
}

TEST(ChunkEngineTest, WriteSliceBatchImmediateBypassOnFsyncMaxAndTruncate) {
  Harness h(1024ULL * 1024ULL, 64U * 1024U, PollMode::kLowLatency, 64, 4,
            5000000);
  const Ino ino = 1032;
  ASSERT_EQ(h.engine->CreateFile(ino, 0), 0);

  auto sum_ws = [&]() {
    auto stats = h.engine->GetAndResetShardStats(false);
    std::pair<uint64_t, uint64_t> tot{0, 0};
    for (const auto& st : stats) {
      tot.first += st.writeslice_rpcs;
      tot.second += st.writeslice_slices;
    }
    return tot;
  };

  ChunkEngine::WriteFlags wf_async;
  wf_async.o_direct = true;
  wf_async.o_sync = false;

  // Subcase A: reaching max_batch (4) flushes immediately without waiting 5s.
  const auto t0 = std::chrono::steady_clock::now();
  for (uint32_t i = 0; i < 4; ++i) {
    auto data = Pattern(4096, static_cast<uint8_t>(0x40 + i));
    ASSERT_EQ(h.engine->Write(ino, i * 8192ULL, data.data(), 4096, wf_async),
              0);
  }
  bool max_flushed = false;
  for (int attempt = 0; attempt < 50; ++attempt) {
    if (sum_ws().second == 4ULL) {
      max_flushed = true;
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  ASSERT_TRUE(max_flushed);
  EXPECT_LT(std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - t0)
                .count(),
            500);
  EXPECT_EQ(sum_ws().first, 1ULL);

  // Subcase B: Fsync bypasses the 5s batch timer immediately.
  const auto t1 = std::chrono::steady_clock::now();
  for (uint32_t i = 4; i < 6; ++i) {
    auto data = Pattern(4096, static_cast<uint8_t>(0x40 + i));
    ASSERT_EQ(h.engine->Write(ino, i * 8192ULL, data.data(), 4096, wf_async),
              0);
  }
  ASSERT_EQ(h.engine->Fsync(ino), 0);
  EXPECT_LT(std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - t1)
                .count(),
            500);
  EXPECT_EQ(sum_ws().second, 6ULL);

  // Subcase C: O_SYNC bypasses the 5s batch timer immediately.
  const auto t2 = std::chrono::steady_clock::now();
  ChunkEngine::WriteFlags wf_sync;
  wf_sync.o_direct = true;
  wf_sync.o_sync = true;
  auto sync_data = Pattern(4096, 0x77);
  ASSERT_EQ(h.engine->Write(ino, 6 * 8192ULL, sync_data.data(), 4096, wf_sync),
            0);
  EXPECT_LT(std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - t2)
                .count(),
            500);
  EXPECT_EQ(sum_ws().second, 7ULL);

  // Subcase D: Truncate bypasses the 5s batch timer cleanly.
  const auto t3 = std::chrono::steady_clock::now();
  for (uint32_t i = 7; i < 9; ++i) {
    auto data = Pattern(4096, static_cast<uint8_t>(0x50 + i));
    ASSERT_EQ(h.engine->Write(ino, i * 8192ULL, data.data(), 4096, wf_async),
              0);
  }
  const uint64_t trunc_len = 5 * 8192ULL;
  ASSERT_EQ(h.engine->Truncate(ino, trunc_len), 0);
  EXPECT_LT(std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - t3)
                .count(),
            500);
  Attr attr{};
  ASSERT_EQ(h.engine->Stat(ino, &attr), 0);
  EXPECT_EQ(attr.length, trunc_len);

  h.engine->InvalidateLocalCachesForTest(ino);
  std::vector<uint8_t> check(4096, 0);
  uint32_t rb = 0;
  ASSERT_EQ(h.engine->Read(ino, 4 * 8192ULL, check.data(), 4096, &rb), 0);
  EXPECT_EQ(rb, 4096U);
  EXPECT_EQ(check, Pattern(4096, 0x44));
  rb = 0;
  ASSERT_EQ(h.engine->Read(ino, trunc_len, check.data(), 4096, &rb), 0);
  EXPECT_EQ(rb, 0U);
}

TEST(ChunkEngineTest, EcBlockSubRangeReadZeroBounceAndPatternIntegrity) {
  // chunk_size=4 MiB, block_size=1 MiB, full_stripe=256 KiB -> 1 MiB blocks
  // route to EC_2P1G1. Verify sub-block 4K reads across cells & block boundary.
  Harness h(4ULL * 1024ULL * 1024ULL, 1024U * 1024U);
  const Ino ino = 1033;
  ASSERT_EQ(h.engine->CreateFile(ino, 0), 0);

  std::vector<uint8_t> two_mb(2U * 1024U * 1024U);
  for (uint32_t p = 0; p < 512; ++p) {
    std::memset(two_mb.data() + p * 4096U,
                static_cast<int>((p * 17U) ^ 0xA5U), 4096);
  }
  ChunkEngine::WriteFlags wf;
  wf.o_direct = true;
  wf.o_sync = true;
  ASSERT_EQ(h.engine->Write(ino, 0, two_mb.data(), two_mb.size(), wf), 0);
  ASSERT_EQ(h.engine->Fsync(ino), 0);

  // Drop local committed view and reload cleanly from MDS + DAOS.
  h.engine->InvalidateLocalCachesForTest(ino);

  for (uint32_t page : {0U, 1U, 31U, 32U, 64U, 129U, 255U, 256U, 511U}) {
    std::vector<uint8_t> out(4096, 0);
    uint32_t rb = 0;
    ASSERT_EQ(h.engine->Read(ino, page * 4096ULL, out.data(), 4096, &rb), 0);
    EXPECT_EQ(rb, 4096U);
    EXPECT_EQ(out, Pattern(4096, static_cast<uint8_t>((page * 17U) ^ 0xA5U)));
  }

  // Second read hits raw single-block fast path with view already loaded.
  for (uint32_t page : {3U, 127U, 254U, 300U}) {
    std::vector<uint8_t> out(4096, 0);
    uint32_t rb = 0;
    ASSERT_EQ(h.engine->Read(ino, page * 4096ULL, out.data(), 4096, &rb), 0);
    EXPECT_EQ(rb, 4096U);
    EXPECT_EQ(out, Pattern(4096, static_cast<uint8_t>((page * 17U) ^ 0xA5U)));
  }

  // Cross-block 8K read spanning block 0 [1M-4K, 1M) and block 1 [1M, 1M+4K).
  {
    std::vector<uint8_t> out(8192, 0);
    uint32_t rb = 0;
    ASSERT_EQ(
        h.engine->Read(ino, 1048576ULL - 4096ULL, out.data(), 8192, &rb), 0);
    EXPECT_EQ(rb, 8192U);
    EXPECT_EQ(std::memcmp(out.data(), two_mb.data() + 1048576ULL - 4096ULL,
                          8192),
              0);
  }

  // P0-8: Punching block 0 in DAOS must NOT silently zero-fill on range read.
  std::latch rs_done(1);
  std::vector<Slice> mds_slices;
  h.meta->ReadSlice(ino, 0, 0, true,
                    [&](int, uint64_t, const std::vector<Slice>& sl,
                        const std::vector<SliceId>&) {
                      mds_slices = sl;
                      rs_done.count_down();
                    });
  rs_done.wait();
  ASSERT_FALSE(mds_slices.empty());

  blockaccess::DaosOptions dopts;
  dopts.pool = "tank";
  dopts.fs_id = 1;
  dopts.ec_oclass = "EC_2P1G1";
  dopts.ec_cell_sz = 65536;
  dopts.full_stripe_bytes = 262144;
  std::string err;
  ASSERT_TRUE(blockaccess::NormalizeAndValidateDaosLayout(&dopts, &err)) << err;
  const auto route0 = blockaccess::RouteDaosBlock(mds_slices.back().id, 0,
                                                  1048576U, dopts);
  ASSERT_TRUE(route0.use_ec);
  SyncTransportPunch(h.runtime.get(), &h.transport, 0, route0);

  std::vector<uint8_t> missing_out(4096, 0x7E);
  uint32_t mrb = 0;
  EXPECT_EQ(h.engine->Read(ino, 4096ULL, missing_out.data(), 4096, &mrb), -EIO);
}

TEST(ChunkEngineTest, FlatViewOverlapsHolesAndManySlicesIntegrity) {
  Harness h(4ULL * 1024ULL * 1024ULL, 1024U * 1024U);
  const Ino ino = 1034;
  ASSERT_EQ(h.engine->CreateFile(ino, 0), 0);

  const uint32_t total_len = 256U * 4096U;
  std::vector<uint8_t> oracle(total_len, 0);
  ChunkEngine::WriteFlags wf;
  wf.o_direct = true;
  wf.o_sync = true;

  auto write_and_record = [&](uint32_t off, uint32_t len, uint8_t val,
                              bool direct_mode = true) {
    std::vector<uint8_t> data(len, val);
    ChunkEngine::WriteFlags flags;
    flags.o_direct = direct_mode;
    flags.o_sync = direct_mode;
    ASSERT_EQ(h.engine->Write(ino, off, data.data(), len, flags), 0);
    std::memcpy(oracle.data() + off, data.data(), len);
  };

  // 1) Write 256 sequential 4K O_DIRECT slices -> 256 spans in flat_view.
  for (uint32_t i = 0; i < 256U; ++i) {
    write_and_record(i * 4096U, 4096U, static_cast<uint8_t>((i * 13U) ^ 0x5A));
  }
  ASSERT_EQ(h.engine->Fsync(ino), 0);

  // Fast-path O(log N) lookup across early/middle/last spans (both warm & reload).
  for (int reload = 0; reload < 2; ++reload) {
    if (reload == 1) h.engine->InvalidateLocalCachesForTest(ino);
    for (uint32_t idx : {0U, 1U, 63U, 127U, 200U, 255U}) {
      std::vector<uint8_t> out(4096, 0);
      uint32_t rb = 0;
      ASSERT_EQ(h.engine->Read(ino, idx * 4096ULL, out.data(), 4096, &rb), 0);
      EXPECT_EQ(rb, 4096U);
      EXPECT_EQ(std::memcmp(out.data(), oracle.data() + idx * 4096U, 4096), 0);
    }
  }

  // 2) Exercise all 4 overlap topologies in ApplyCommittedSliceToFlatView:
  //    a) Write 16K base slice [0, 16K) (covers 4 slices)
  write_and_record(0U, 16384U, 0xA1);
  //    b) Middle split (has_left && has_right): overwrite [4K, 12K)
  write_and_record(4096U, 8192U, 0xB2);
  //    c) Left overlap (has_left): overwrite [12K, 20K)
  write_and_record(12288U, 8192U, 0xC3);
  //    d) Right overlap (has_right): overwrite [2K, 6K)
  write_and_record(2048U, 4096U, 0xD4);
  //    e) Complete cover: overwrite [32K, 48K) over 4 adjacent 4K slices
  write_and_record(32768U, 16384U, 0xE5);
  ASSERT_EQ(h.engine->Fsync(ino), 0);

  // 3) Punch hole [40K, 44K) inside the [32K, 48K) span (split with zero hole).
  ASSERT_EQ(h.engine->Fallocate(ino, FallocateMode::kPunchHole, 40960U, 4096U), 0);
  std::memset(oracle.data() + 40960U, 0, 4096U);

  auto verify_regions = [&](bool expect_uncommitted_overlay) {
    (void)expect_uncommitted_overlay;
    struct Range { uint32_t off; uint32_t len; };
    for (Range r : {
             Range{0U, 2048U},     // single-span left slice remainder
             Range{2048U, 4096U},  // single-span right-overlap overwrite
             Range{8192U, 4096U},  // split middle slice
             Range{12288U, 8192U}, // left-overlap overwrite
             Range{32768U, 4096U}, // pre-hole span (single-span fast path)
             Range{40960U, 4096U}, // pure hole -> zeros (kHole fast path)
             Range{44032U, 4096U}, // post-hole span (single-span fast path)
             Range{38912U, 8192U}, // multi-span crossing [38K, 46K) incl hole
             Range{0U, 65536U},    // full sweep of first 64K
         }) {
      std::vector<uint8_t> out(r.len, 0x77);
      uint32_t rb = 0;
      ASSERT_EQ(h.engine->Read(ino, r.off, out.data(), r.len, &rb), 0);
      EXPECT_EQ(rb, r.len);
      EXPECT_EQ(std::memcmp(out.data(), oracle.data() + r.off, r.len), 0)
          << "mismatch at off=" << r.off << " len=" << r.len;
    }
  };

  verify_regions(false);
  h.engine->InvalidateLocalCachesForTest(ino);
  verify_regions(false);

  // 4) Uncommitted buffered overlay (!commit_q.empty()) on top of flat_view.
  write_and_record(4096U, 6144U, 0xF6, /*direct_mode=*/false);
  write_and_record(40960U, 2048U, 0x99, /*direct_mode=*/false);
  verify_regions(true);

  ASSERT_EQ(h.engine->Fsync(ino), 0);
  verify_regions(false);
  h.engine->InvalidateLocalCachesForTest(ino);
  verify_regions(false);
}

}  // namespace
}  // namespace sn
}  // namespace client
}  // namespace dingofs
