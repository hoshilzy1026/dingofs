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
#include <mutex>
#include <thread>
#include <vector>

#include "client/sn/io_ctx.h"
#include "client/sn/mock_daos_transport.h"
#include "client/sn/sn_runtime.h"
#include "common/blockaccess/daos/daos_common.h"

namespace dingofs {
namespace client {
namespace sn {
namespace {

using blockaccess::DaosKeyRoute;
using blockaccess::DaosOptions;
using blockaccess::NormalizeAndValidateDaosLayout;
using blockaccess::RouteDaosBlock;

TEST(IoCtxAndBufPoolTest, ZeroAllocAcquireExhaustRelease) {
  IoCtxPool ctx_pool(4);
  EXPECT_EQ(ctx_pool.capacity(), 4u);
  EXPECT_EQ(ctx_pool.in_use(), 0u);

  std::vector<IoCtx*> held;
  for (int i = 0; i < 4; ++i) {
    IoCtx* c = ctx_pool.Acquire();
    ASSERT_NE(c, nullptr);
    held.push_back(c);
  }
  EXPECT_EQ(ctx_pool.in_use(), 4u);
  EXPECT_EQ(ctx_pool.Acquire(), nullptr);

  for (IoCtx* c : held) {
    ctx_pool.Release(c);
  }
  EXPECT_EQ(ctx_pool.in_use(), 0u);
  IoCtx* again = ctx_pool.Acquire();
  ASSERT_NE(again, nullptr);
  ctx_pool.Release(again);

  BufPool buf_pool(3, 4096);
  EXPECT_EQ(buf_pool.capacity(), 3u);
  std::vector<uint8_t*> bufs;
  for (int i = 0; i < 3; ++i) {
    uint8_t* p = buf_pool.Acquire();
    ASSERT_NE(p, nullptr);
    EXPECT_EQ(reinterpret_cast<uintptr_t>(p) % 4096, 0u);
    bufs.push_back(p);
  }
  EXPECT_EQ(buf_pool.Acquire(), nullptr);
  for (uint8_t* p : bufs) {
    buf_pool.Release(p);
  }
  EXPECT_EQ(buf_pool.in_use(), 0u);
}

TEST(SnRuntimeTest, StartStopFourShardsAndHandleInvalidClassificationP1_9) {
  MockDaosTransport transport;
  SnRuntime::Options opts;
  opts.shards = 4;
  opts.poll_mode = PollMode::kLowLatency;
  SnRuntime rt(opts, &transport);
  ASSERT_EQ(rt.Start(), 0);
  EXPECT_EQ(rt.ShardCount(), 4u);
  rt.Stop();

  EXPECT_TRUE(IsDaosHandleInvalidError(-kDerNoHdl));
  EXPECT_FALSE(IsDaosHandleInvalidError(-kDerExcluded));
  EXPECT_FALSE(IsDaosHandleInvalidError(-kDerStale));
  EXPECT_FALSE(IsDaosHandleInvalidError(-kDerTimedout));
  EXPECT_FALSE(IsDaosHandleInvalidError(-kDerUnreach));
  EXPECT_FALSE(IsDaosHandleInvalidError(-kDerNonexist));
}

TEST(SnRuntimeTest, MpscInboxLinearizesCrossProducerOrderP0_3) {
  MockDaosTransport transport;
  SnRuntime::Options opts;
  opts.shards = 4;
  SnRuntime rt(opts, &transport);
  ASSERT_EQ(rt.Start(), 0);

  constexpr int kProducers = 3;
  constexpr int kPerProducer = 500;
  std::vector<IoCtx> items(kProducers * kPerProducer);

  struct SharedObs {
    std::vector<int64_t> last_seen;
    bool order_ok{true};
    std::atomic<int> processed{0};
    std::latch done{1};
    explicit SharedObs(int np) : last_seen(np, -1) {}
  } obs(kProducers);

  for (int p = 0; p < kProducers; ++p) {
    for (int s = 0; s < kPerProducer; ++s) {
      IoCtx& ctx = items[p * kPerProducer + s];
      ctx.Reset();
      ctx.owner_shard = static_cast<uint16_t>(p);
      ctx.write_seq = static_cast<SeqNo>(s);
      ctx.user_ctx = &obs;
      ctx.run = [](blockcache::InboxWork* w) {
        auto* c = static_cast<IoCtx*>(w);
        auto* o = static_cast<SharedObs*>(c->user_ctx);
        const int prod = static_cast<int>(c->owner_shard);
        const int64_t seq = static_cast<int64_t>(c->write_seq);
        if (o->last_seen[prod] + 1 != seq) {
          o->order_ok = false;
        }
        o->last_seen[prod] = seq;
        if (o->processed.fetch_add(1, std::memory_order_acq_rel) + 1 ==
            kProducers * kPerProducer) {
          o->done.count_down();
        }
      };
    }
  }

  std::latch start_gate(1);
  std::vector<std::thread> threads;
  for (int p = 0; p < kProducers; ++p) {
    threads.emplace_back([&, p] {
      start_gate.wait();
      for (int s = 0; s < kPerProducer; ++s) {
        ASSERT_TRUE(rt.PostWork(0, &items[p * kPerProducer + s]));
      }
    });
  }
  start_gate.count_down();
  for (auto& t : threads) {
    t.join();
  }
  obs.done.wait();
  EXPECT_TRUE(obs.order_ok);
  for (int p = 0; p < kProducers; ++p) {
    EXPECT_EQ(obs.last_seen[p], kPerProducer - 1);
  }

  // Verify causal cross-producer happens-before: Producer 1 posts MarkDirty,
  // then notifies Producer 2 which posts Fsync to shard 0 -> MarkDirty MUST
  // execute before Fsync on shard 0.
  std::vector<int> trace;
  std::latch fsync_done(1);
  IoCtx dirty_ctx;
  dirty_ctx.Reset();
  dirty_ctx.user_ctx = &trace;
  dirty_ctx.run = [](blockcache::InboxWork* w) {
    auto* c = static_cast<IoCtx*>(w);
    static_cast<std::vector<int>*>(c->user_ctx)->push_back(1);
  };
  IoCtx fsync_ctx;
  fsync_ctx.Reset();
  fsync_ctx.user_ctx = &trace;
  fsync_ctx.buf = &fsync_done;
  fsync_ctx.run = [](blockcache::InboxWork* w) {
    auto* c = static_cast<IoCtx*>(w);
    static_cast<std::vector<int>*>(c->user_ctx)->push_back(2);
    static_cast<std::latch*>(c->buf)->count_down();
  };

  std::latch posted_dirty(1);
  std::thread t1([&] {
    ASSERT_TRUE(rt.PostWork(0, &dirty_ctx));
    posted_dirty.count_down();
  });
  std::thread t2([&] {
    posted_dirty.wait();
    ASSERT_TRUE(rt.PostWork(0, &fsync_ctx));
  });
  t1.join();
  t2.join();
  fsync_done.wait();
  ASSERT_EQ(trace.size(), 2u);
  EXPECT_EQ(trace[0], 1);
  EXPECT_EQ(trace[1], 2);

  rt.Stop();
}

struct SyncOpState {
  MockDaosTransport* tr{nullptr};
  DaosKeyRoute route;
  const void* put_buf{nullptr};
  void* get_buf{nullptr};
  uint32_t len{0};
  int rc{0};
  uint32_t bytes{0};
  std::latch done{1};
};

void DoneCb(void* ctx, int rc, uint32_t bytes) {
  auto* st = static_cast<SyncOpState*>(ctx);
  st->rc = rc;
  st->bytes = bytes;
  st->done.count_down();
}

TEST(SnRuntimeTest, MissingBlockAndTableMismatchReturnErrBlockMissingP0_5_P0_8) {
  MockDaosTransport transport;
  SnRuntime::Options opts;
  opts.shards = 4;
  SnRuntime rt(opts, &transport);
  ASSERT_EQ(rt.Start(), 0);

  DaosOptions dopt;
  dopt.pool = "tank";
  std::string err;
  ASSERT_TRUE(NormalizeAndValidateDaosLayout(&dopt, &err)) << err;

  const DaosKeyRoute rp_route = RouteDaosBlock(10, 0, 4096, dopt);
  const DaosKeyRoute ec_route = RouteDaosBlock(10, 0, 262144, dopt);
  ASSERT_FALSE(rp_route.use_ec);
  ASSERT_TRUE(ec_route.use_ec);

  // 1. Reading non-existent block -> kErrBlockMissing (never silent zeros).
  std::vector<uint8_t> rbuf(4096, 0xAA);
  {
    SyncOpState st;
    st.tr = &transport;
    st.route = rp_route;
    st.get_buf = rbuf.data();
    st.len = 4096;
    IoCtx work;
    work.Reset();
    work.user_ctx = &st;
    work.run = [](blockcache::InboxWork* w) {
      auto* s = static_cast<SyncOpState*>(static_cast<IoCtx*>(w)->user_ctx);
      int rc = s->tr->SubmitGet(0, s->route, s->get_buf, s->len, DoneCb, s);
      if (rc != 0) DoneCb(s, rc, 0);
    };
    ASSERT_TRUE(rt.PostWork(0, &work));
    st.done.wait();
    EXPECT_EQ(st.rc, kErrBlockMissing);
  }

  // 2. Write 4K to RP table, then try reading from EC table -> kErrBlockMissing.
  std::vector<uint8_t> wbuf(4096, 0x5A);
  {
    SyncOpState st;
    st.tr = &transport;
    st.route = rp_route;
    st.put_buf = wbuf.data();
    st.len = 4096;
    IoCtx work;
    work.Reset();
    work.user_ctx = &st;
    work.run = [](blockcache::InboxWork* w) {
      auto* s = static_cast<SyncOpState*>(static_cast<IoCtx*>(w)->user_ctx);
      int rc = s->tr->SubmitPut(0, s->route, s->put_buf, s->len, DoneCb, s);
      if (rc != 0) DoneCb(s, rc, 0);
    };
    ASSERT_TRUE(rt.PostWork(0, &work));
    st.done.wait();
    EXPECT_EQ(st.rc, 0);
  }

  {
    SyncOpState st;
    st.tr = &transport;
    st.route = ec_route;
    st.get_buf = rbuf.data();
    st.len = 4096;
    IoCtx work;
    work.Reset();
    work.user_ctx = &st;
    work.run = [](blockcache::InboxWork* w) {
      auto* s = static_cast<SyncOpState*>(static_cast<IoCtx*>(w)->user_ctx);
      int rc = s->tr->SubmitGet(0, s->route, s->get_buf, s->len, DoneCb, s);
      if (rc != 0) DoneCb(s, rc, 0);
    };
    ASSERT_TRUE(rt.PostWork(0, &work));
    st.done.wait();
    EXPECT_EQ(st.rc, kErrBlockMissing);
  }

  // 3. Reading from RP table succeeds with exact bytes.
  {
    SyncOpState st;
    st.tr = &transport;
    st.route = rp_route;
    st.get_buf = rbuf.data();
    st.len = 4096;
    IoCtx work;
    work.Reset();
    work.user_ctx = &st;
    work.run = [](blockcache::InboxWork* w) {
      auto* s = static_cast<SyncOpState*>(static_cast<IoCtx*>(w)->user_ctx);
      int rc = s->tr->SubmitGet(0, s->route, s->get_buf, s->len, DoneCb, s);
      if (rc != 0) DoneCb(s, rc, 0);
    };
    ASSERT_TRUE(rt.PostWork(0, &work));
    st.done.wait();
    EXPECT_EQ(st.rc, 0);
    EXPECT_EQ(st.bytes, 4096u);
    EXPECT_EQ(rbuf, wbuf);
  }

  rt.Stop();
}

TEST(SnRuntimeTest, InflightSlowOpDoesNotStallInLowLatencyOrPowerSaveN8_B2) {
  DaosOptions dopt;
  dopt.pool = "tank";
  std::string err;
  ASSERT_TRUE(NormalizeAndValidateDaosLayout(&dopt, &err)) << err;
  const DaosKeyRoute slow_r = RouteDaosBlock(100, 0, 4096, dopt);
  const DaosKeyRoute fast_r = RouteDaosBlock(101, 0, 4096, dopt);

  for (PollMode mode : {PollMode::kLowLatency, PollMode::kPowerSave}) {
    MockDaosTransport transport;
    SnRuntime::Options opts;
    opts.shards = 4;
    opts.poll_mode = mode;
    SnRuntime rt(opts, &transport);
    ASSERT_EQ(rt.Start(), 0);

    std::vector<uint8_t> data(4096, 0x33);
    for (const auto& r : {slow_r, fast_r}) {
      SyncOpState st;
      st.tr = &transport;
      st.route = r;
      st.put_buf = data.data();
      st.len = 4096;
      IoCtx work;
      work.Reset();
      work.user_ctx = &st;
      work.run = [](blockcache::InboxWork* w) {
        auto* s = static_cast<SyncOpState*>(static_cast<IoCtx*>(w)->user_ctx);
        int rc = s->tr->SubmitPut(0, s->route, s->put_buf, s->len, DoneCb, s);
        if (rc != 0) DoneCb(s, rc, 0);
      };
      ASSERT_TRUE(rt.PostWork(0, &work));
      st.done.wait();
      ASSERT_EQ(st.rc, 0);
    }

    // Inject 25 ms delay on slow_r (> Reactor idle_poll_us = 200 us).
    transport.SetKeyDelayUs(slow_r, 25000);
    std::vector<uint8_t> r_slow(4096, 0);
    SyncOpState slow_st;
    slow_st.tr = &transport;
    slow_st.route = slow_r;
    slow_st.get_buf = r_slow.data();
    slow_st.len = 4096;
    IoCtx slow_work;
    slow_work.Reset();
    slow_work.user_ctx = &slow_st;
    slow_work.run = [](blockcache::InboxWork* w) {
      auto* s = static_cast<SyncOpState*>(static_cast<IoCtx*>(w)->user_ctx);
      int rc = s->tr->SubmitGet(0, s->route, s->get_buf, s->len, DoneCb, s);
      if (rc != 0) DoneCb(s, rc, 0);
    };
    ASSERT_TRUE(rt.PostWork(0, &slow_work));

    // Meanwhile submit fast op on the same shard; must finish well before slow.
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
    std::vector<uint8_t> r_fast(4096, 0);
    SyncOpState fast_st;
    fast_st.tr = &transport;
    fast_st.route = fast_r;
    fast_st.get_buf = r_fast.data();
    fast_st.len = 4096;
    IoCtx fast_work;
    fast_work.Reset();
    fast_work.user_ctx = &fast_st;
    fast_work.run = [](blockcache::InboxWork* w) {
      auto* s = static_cast<SyncOpState*>(static_cast<IoCtx*>(w)->user_ctx);
      int rc = s->tr->SubmitGet(0, s->route, s->get_buf, s->len, DoneCb, s);
      if (rc != 0) DoneCb(s, rc, 0);
    };
    const auto t0 = std::chrono::steady_clock::now();
    ASSERT_TRUE(rt.PostWork(0, &fast_work));
    fast_st.done.wait();
    const auto fast_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - t0)
                             .count();
    EXPECT_EQ(fast_st.rc, 0);
    EXPECT_LT(fast_ms, 15);

    slow_st.done.wait();
    EXPECT_EQ(slow_st.rc, 0);
    EXPECT_EQ(r_slow, data);
    if (mode == PollMode::kPowerSave) {
      EXPECT_GT(transport.PollBlockSleeps(0), 0u);
    } else {
      EXPECT_EQ(transport.PollBlockSleeps(0), 0u);
    }
    rt.Stop();
  }
}

TEST(MockDaosTransportTest, SubmitGetRangeOffsetsAndBoundsP0_8) {
  MockDaosTransport transport;
  SnRuntime::Options opts;
  opts.shards = 4;
  opts.poll_mode = PollMode::kLowLatency;
  SnRuntime rt(opts, &transport);
  ASSERT_EQ(rt.Start(), 0);

  blockaccess::DaosOptions dopts;
  dopts.pool = "tank";
  dopts.fs_id = 1;
  dopts.ec_oclass = "EC_2P1G1";
  dopts.ec_cell_sz = 65536;
  dopts.full_stripe_bytes = 262144;
  std::string err;
  ASSERT_TRUE(blockaccess::NormalizeAndValidateDaosLayout(&dopts, &err)) << err;
  const uint32_t full_blk = 1048576;
  const auto route = blockaccess::RouteDaosBlock(77, 0, full_blk, dopts);
  ASSERT_TRUE(route.use_ec);

  std::vector<uint8_t> blk(full_blk);
  for (uint32_t p = 0; p < 256; ++p) {
    std::memset(blk.data() + p * 4096, static_cast<int>((p * 17U) ^ 0xA5U),
                4096);
  }

  struct SyncOpState {
    std::latch done{1};
    int rc{-1};
    uint32_t bytes{0};
  };
  auto done_cb = +[](void* ctx, int rc, uint32_t bytes) {
    auto* st = static_cast<SyncOpState*>(ctx);
    st->rc = rc;
    st->bytes = bytes;
    st->done.count_down();
  };

  SyncOpState put_st;
  IoCtx put_w;
  put_w.Reset();
  put_w.user_ctx = &put_st;
  struct PutCtx {
    MockDaosTransport* tr;
    blockaccess::DaosKeyRoute route;
    const void* buf;
    uint32_t len;
    DaosDoneFn cb;
    SyncOpState* st;
  } pctx{&transport, route, blk.data(), full_blk, done_cb, &put_st};
  put_w.user_ctx = &pctx;
  put_w.run = [](blockcache::InboxWork* w) {
    auto* c = static_cast<PutCtx*>(static_cast<IoCtx*>(w)->user_ctx);
    int rc = c->tr->SubmitPut(0, c->route, c->buf, c->len, c->cb, c->st);
    if (rc != 0) c->cb(c->st, rc, 0);
  };
  ASSERT_TRUE(rt.PostWork(0, &put_w));
  put_st.done.wait();
  ASSERT_EQ(put_st.rc, 0);

  for (uint32_t p : {0U, 1U, 31U, 32U, 64U, 129U, 255U}) {
    std::vector<uint8_t> out(4096, 0);
    SyncOpState get_st;
    struct GetCtx {
      MockDaosTransport* tr;
      blockaccess::DaosKeyRoute route;
      uint32_t off;
      void* buf;
      uint32_t len;
      DaosDoneFn cb;
      SyncOpState* st;
    } gctx{&transport, route, p * 4096U, out.data(), 4096U, done_cb, &get_st};
    IoCtx get_w;
    get_w.Reset();
    get_w.user_ctx = &gctx;
    get_w.run = [](blockcache::InboxWork* w) {
      auto* c = static_cast<GetCtx*>(static_cast<IoCtx*>(w)->user_ctx);
      int rc = c->tr->SubmitGetRange(0, c->route, c->off, c->buf, c->len,
                                     c->cb, c->st);
      if (rc != 0) c->cb(c->st, rc, 0);
    };
    ASSERT_TRUE(rt.PostWork(0, &get_w));
    get_st.done.wait();
    ASSERT_EQ(get_st.rc, 0);
    ASSERT_EQ(get_st.bytes, 4096U);
    std::vector<uint8_t> exp(4096, static_cast<uint8_t>((p * 17U) ^ 0xA5U));
    EXPECT_EQ(out, exp);
  }

  // Out-of-bounds range must return kErrBlockMissing (never zero-fill).
  std::vector<uint8_t> oob(4096, 0x11);
  SyncOpState oob_st;
  struct GetCtx2 {
    MockDaosTransport* tr;
    blockaccess::DaosKeyRoute route;
    void* buf;
    DaosDoneFn cb;
    SyncOpState* st;
  } octx{&transport, route, oob.data(), done_cb, &oob_st};
  IoCtx oob_w;
  oob_w.Reset();
  oob_w.user_ctx = &octx;
  oob_w.run = [](blockcache::InboxWork* w) {
    auto* c = static_cast<GetCtx2*>(static_cast<IoCtx*>(w)->user_ctx);
    int rc = c->tr->SubmitGetRange(0, c->route, 1048576U - 2048U, c->buf,
                                   4096U, c->cb, c->st);
    if (rc != 0) c->cb(c->st, rc, 0);
  };
  ASSERT_TRUE(rt.PostWork(0, &oob_w));
  oob_st.done.wait();
  EXPECT_EQ(oob_st.rc, kErrBlockMissing);
  rt.Stop();
}

}  // namespace
}  // namespace sn
}  // namespace client
}  // namespace dingofs
