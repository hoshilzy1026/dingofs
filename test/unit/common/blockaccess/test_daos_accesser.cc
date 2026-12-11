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

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <limits>
#include <list>
#include <memory>
#include <string>
#include <unordered_set>
#include <vector>

#include "common/block/block_key.h"
#include "common/block/tensor_key.h"
#include "common/blockaccess/block_accesser.h"
#include "common/blockaccess/daos/daos_accesser.h"
#include "common/blockaccess/daos/daos_common.h"

namespace dingofs {
namespace blockaccess {
namespace unit_test {

namespace {

struct ScopedDaosSubmitFlags {
  bool orig_fake = FLAGS_use_fake_block_access;
  bool orig_inline = FLAGS_daos_inline_submit;
  ~ScopedDaosSubmitFlags() {
    FLAGS_use_fake_block_access = orig_fake;
    FLAGS_daos_inline_submit = orig_inline;
  }
};

}  // namespace

TEST(DaosLayoutTest, NormalizesDefaultsAndComputesFullStripeBytes) {
  DaosOptions opts;
  opts.pool = "tank";
  opts.layout_version = 0;
  opts.otype.clear();
  opts.obj_shards = 0;
  opts.dkey_buckets = 0;
  opts.rp_oclass.clear();
  opts.ec_oclass.clear();
  opts.ec_cell_sz = 0;
  opts.full_stripe_bytes = 0;
  opts.rd_lvl = 0;
  opts.csum.clear();
  opts.csum_chunk_size = 0;

  std::string err;
  ASSERT_TRUE(NormalizeAndValidateDaosLayout(&opts, &err)) << err;
  EXPECT_EQ(opts.layout_version, 1u);
  EXPECT_EQ(opts.otype, "DAOS_OT_MULTI_UINT64");
  EXPECT_EQ(opts.obj_shards, 1024u);
  EXPECT_EQ(opts.dkey_buckets, 64u);
  EXPECT_EQ(opts.rp_oclass, "RP_2G1");
  EXPECT_EQ(opts.ec_oclass, "EC_2P1G1");
  EXPECT_EQ(opts.ec_cell_sz, 65536u);
  EXPECT_EQ(opts.full_stripe_bytes, 262144u);
  EXPECT_EQ(opts.rd_lvl, 2u);
  EXPECT_EQ(opts.csum, "crc32");
  EXPECT_EQ(opts.csum_chunk_size, 32768u);

  // Custom EC_4P2G1 + 64 KiB cell size -> 256 KiB full stripe.
  DaosOptions ec4;
  ec4.pool = "tank";
  ec4.otype = "multi_hashed";
  ec4.rp_oclass = "rp_3g1";
  ec4.ec_oclass = "oc_ec_4p2g1";
  ec4.ec_cell_sz = 65536;
  ec4.full_stripe_bytes = 0;
  ec4.rd_fac = 0;  // RF:0 is valid
  ec4.csum = "OFF";
  ec4.csum_server_verify = true;
  ASSERT_TRUE(NormalizeAndValidateDaosLayout(&ec4, &err)) << err;
  EXPECT_EQ(ec4.otype, "DAOS_OT_MULTI_HASHED");
  EXPECT_EQ(ec4.rp_oclass, "RP_3G1");
  EXPECT_EQ(ec4.ec_oclass, "OC_EC_4P2G1");
  EXPECT_EQ(ec4.full_stripe_bytes, 4u * 65536u);
  EXPECT_EQ(ec4.rd_fac, 0u);
  EXPECT_EQ(ec4.csum, "off");
  EXPECT_FALSE(ec4.csum_server_verify);

  // Disabling EC ("NONE" or "off") clears ec_oclass and full_stripe_bytes.
  DaosOptions no_ec;
  no_ec.pool = "tank";
  no_ec.ec_oclass = "none";
  no_ec.full_stripe_bytes = 262144;
  ASSERT_TRUE(NormalizeAndValidateDaosLayout(&no_ec, &err)) << err;
  EXPECT_TRUE(no_ec.ec_oclass.empty());
  EXPECT_EQ(no_ec.full_stripe_bytes, 0u);
}

TEST(DaosLayoutTest, RejectsInvalidAddressingAndContainerParameters) {
  std::string err;
  EXPECT_FALSE(NormalizeAndValidateDaosLayout(nullptr, &err));

  {
    DaosOptions opts;  // empty pool
    EXPECT_FALSE(NormalizeAndValidateDaosLayout(&opts, &err));
  }
  {
    DaosOptions opts;
    opts.pool = "tank";
    opts.obj_shards = 1000;  // not power of 2
    EXPECT_FALSE(NormalizeAndValidateDaosLayout(&opts, &err));
  }
  {
    DaosOptions opts;
    opts.pool = "tank";
    opts.obj_shards = 131072;  // > 65536
    EXPECT_FALSE(NormalizeAndValidateDaosLayout(&opts, &err));
  }
  {
    DaosOptions opts;
    opts.pool = "tank";
    opts.dkey_buckets = 12;  // not power of 2
    EXPECT_FALSE(NormalizeAndValidateDaosLayout(&opts, &err));
  }
  {
    DaosOptions opts;
    opts.pool = "tank";
    opts.otype = "DAOS_OT_ARRAY_BYTE";
    EXPECT_FALSE(NormalizeAndValidateDaosLayout(&opts, &err));
  }
  {
    DaosOptions opts;
    opts.pool = "tank";
    opts.ec_cell_sz = 6000;  // not multiple of 4096
    EXPECT_FALSE(NormalizeAndValidateDaosLayout(&opts, &err));
  }
  {
    DaosOptions opts;
    opts.pool = "tank";
    opts.ec_oclass = "RP_2G1";  // replica class placed in ec_oclass
    EXPECT_FALSE(NormalizeAndValidateDaosLayout(&opts, &err));
  }
  {
    DaosOptions opts;
    opts.pool = "tank";
    opts.rd_fac = 5;  // > 4
    EXPECT_FALSE(NormalizeAndValidateDaosLayout(&opts, &err));
  }
  {
    DaosOptions opts;
    opts.pool = "tank";
    opts.csum = "sha256";
    EXPECT_FALSE(NormalizeAndValidateDaosLayout(&opts, &err));
  }
}

TEST(DaosLayoutTest, SerializesAndVerifiesContainerAttrDetectingAnyDrift) {
  DaosOptions base;
  base.pool = "tank";
  base.fs_id = 101;
  base.fs_name = "prod_\"quoted\"\\fs";
  std::string err;
  ASSERT_TRUE(NormalizeAndValidateDaosLayout(&base, &err)) << err;

  EXPECT_EQ(DaosFsLayoutAttrName(101), "dingofs.fs.101.layout");
  const std::string json = SerializeDaosLayoutAttr(base);
  EXPECT_TRUE(VerifyDaosLayoutAttrJson(json, base, &err)) << err;

  // Every single layout field drift must be caught at mount time.
  auto expect_drift = [&](auto mutator) {
    DaosOptions drifted = base;
    mutator(&drifted);
    std::string verr;
    EXPECT_FALSE(VerifyDaosLayoutAttrJson(json, drifted, &verr));
    EXPECT_FALSE(verr.empty());
  };

  expect_drift([](DaosOptions* o) { o->fs_id = 102; });
  expect_drift([](DaosOptions* o) { o->layout_version = 2; });
  expect_drift([](DaosOptions* o) { o->otype = "DAOS_OT_MULTI_HASHED"; });
  expect_drift([](DaosOptions* o) { o->obj_shards = 512; });
  expect_drift([](DaosOptions* o) { o->dkey_buckets = 32; });
  expect_drift([](DaosOptions* o) { o->rp_oclass = "RP_3G1"; });
  expect_drift([](DaosOptions* o) { o->ec_oclass = "EC_4P2G1"; });
  expect_drift([](DaosOptions* o) { o->ec_cell_sz = 131072; });
  expect_drift([](DaosOptions* o) { o->full_stripe_bytes = 524288; });

  EXPECT_FALSE(VerifyDaosLayoutAttrJson("{broken_json", base, &err));
}

TEST(DaosAddressingTest, BitPacks64BitAkeyWithDomainSeparationAndZeroCollision) {
  // Standard prefixed and unprefixed BlockKeys produce identical packed akey.
  BlockKey bk(123456789ULL, 3U, 4194304U);
  const auto p_store = ParseDingoBlockKey(bk.StoreKey(), 0);
  const auto p_file = ParseDingoBlockKey(bk.Filename(), 0);
  const auto p_prefixed = ParseDingoBlockKey("myfs/" + bk.StoreKey(), 0);

  const uint64_t expected_akey = (123456789ULL << 20) | 3ULL;
  EXPECT_EQ(p_store.akey_u64, expected_akey);
  EXPECT_EQ(p_file.akey_u64, expected_akey);
  EXPECT_EQ(p_prefixed.akey_u64, expected_akey);
  EXPECT_EQ(p_store.block_size, 4194304u);
  EXPECT_TRUE(p_store.has_intrinsic_size);
  EXPECT_EQ(p_store.akey_u64 >> 63, 0u);  // Domain 0 (inline)

  // Regression: (slice_id=0, index=0) vs (slice_id=0, index=1) must NOT collide.
  const auto p00 = ParseDingoBlockKey("0_0_4096");
  const auto p01 = ParseDingoBlockKey("0_1_4096");
  const auto p10 = ParseDingoBlockKey("1_0_4096");
  EXPECT_EQ(p00.akey_u64, 0ULL);
  EXPECT_EQ(p01.akey_u64, 1ULL);
  EXPECT_EQ(p10.akey_u64, 1ULL << 20);
  EXPECT_NE(p00.akey_u64, p01.akey_u64);

  // Max inline boundary: slice_id = 2^43 - 1, index = 2^20 - 1.
  const uint64_t max_inline_slice = (1ULL << 43) - 1;
  const uint32_t max_inline_idx = (1U << 20) - 1;
  const std::string max_key = std::to_string(max_inline_slice) + "_" +
                              std::to_string(max_inline_idx) + "_262144";
  const auto p_max = ParseDingoBlockKey(max_key);
  EXPECT_EQ(p_max.akey_u64, 0x7FFFFFFFFFFFFFFFULL);
  EXPECT_TRUE(p_max.has_intrinsic_size);
  EXPECT_EQ(p_max.block_size, 262144u);

  // Overflow slice_id = 2^43 switches to Domain 1 (bit 63 == 1), still keeps size.
  const std::string ovf_key =
      std::to_string(1ULL << 43) + "_0_4194304";
  const auto p_ovf = ParseDingoBlockKey(ovf_key);
  EXPECT_EQ(p_ovf.akey_u64 >> 63, 1u);
  EXPECT_TRUE(p_ovf.has_intrinsic_size);
  EXPECT_EQ(p_ovf.block_size, 4194304u);

  // Non-BlockKey (TensorKey) uses Domain 1 (bit 63 == 1) and has_intrinsic_size=false.
  TensorKey tk("llama", 1, 0, "abcdef0123456789", "bfloat16");
  const auto p_tensor = ParseDingoBlockKey(tk.StoreKey(), 4194304);
  EXPECT_EQ(p_tensor.akey_u64 >> 63, 1u);
  EXPECT_FALSE(p_tensor.has_intrinsic_size);

  // Injectivity & in-slice monotonicity across 10,000 BlockKeys.
  std::unordered_set<uint64_t> seen;
  seen.reserve(10000);
  for (uint64_t sid = 1; sid <= 625; ++sid) {
    uint64_t prev = 0;
    for (uint32_t idx = 0; idx < 16; ++idx) {
      BlockKey k(sid, idx, 4194304);
      const auto parsed = ParseDingoBlockKey(k.StoreKey());
      EXPECT_TRUE(seen.insert(parsed.akey_u64).second);
      if (idx > 0) {
        EXPECT_GT(parsed.akey_u64, prev);
      }
      prev = parsed.akey_u64;
    }
  }
  EXPECT_EQ(seen.size(), 10000u);
}

TEST(DaosAddressingTest, DualRedundancyAndPutGetDeleteRoutingConsistency) {
  DaosOptions opts;
  opts.pool = "tank";
  opts.obj_shards = 64;
  opts.dkey_buckets = 16;
  opts.rp_oclass = "RP_2G1";
  opts.ec_oclass = "EC_2P1G1";
  opts.ec_cell_sz = 65536;
  opts.full_stripe_bytes = 0;
  std::string err;
  ASSERT_TRUE(NormalizeAndValidateDaosLayout(&opts, &err)) << err;
  ASSERT_EQ(opts.full_stripe_bytes, 262144u);

  // Small tail / random write blocks (< 256 KiB, including 128 KiB) -> RP table.
  BlockKey small_k(5001, 0, 4096);
  BlockKey small_128k(5001, 2, 131072);
  BlockKey edge_rp_k(5001, 1, 262143);
  EXPECT_FALSE(RouteDaosBlockKey(small_k.StoreKey(), 4096, opts).use_ec);
  EXPECT_FALSE(RouteDaosBlockKey(small_128k.StoreKey(), 131072, opts).use_ec);
  EXPECT_FALSE(RouteDaosBlockKey(edge_rp_k.StoreKey(), 262143, opts).use_ec);

  // Full stripe (256 KiB) and 4 MiB blocks -> EC table, AND Get/Range/Delete
  // (where fallback_size == 0) MUST route identically to Put!
  BlockKey stripe_k(5002, 0, 262144);
  BlockKey full_k(5002, 1, 4194304);
  const auto put_route = RouteDaosBlockKey(full_k.StoreKey(), 4194304, opts);
  const auto get_route = RouteDaosBlockKey(full_k.StoreKey(), 0, opts);
  EXPECT_TRUE(RouteDaosBlockKey(stripe_k.StoreKey(), 0, opts).use_ec);
  EXPECT_TRUE(put_route.use_ec);
  EXPECT_EQ(put_route.use_ec, get_route.use_ec);
  EXPECT_EQ(put_route.shard_index, get_route.shard_index);
  EXPECT_EQ(put_route.bucket_index, get_route.bucket_index);
  EXPECT_EQ(put_route.dkey_u64, get_route.dkey_u64);
  EXPECT_EQ(put_route.akey_u64, get_route.akey_u64);

  // Regression: TensorKey carries no size in key string, so Put(size=4MiB) and
  // Get/Delete(fallback_size=0) must BOTH route to RP (use_ec=false)!
  TensorKey tk("model", 2, 0, "deadbeefcafe1234", "float16");
  const auto tk_put = RouteDaosBlockKey(tk.StoreKey(), 4194304, opts);
  const auto tk_get = RouteDaosBlockKey(tk.StoreKey(), 0, opts);
  EXPECT_FALSE(tk_put.use_ec);
  EXPECT_FALSE(tk_get.use_ec);
  EXPECT_EQ(tk_put.shard_index, tk_get.shard_index);
  EXPECT_EQ(tk_put.bucket_index, tk_get.bucket_index);
  EXPECT_EQ(tk_put.akey_u64, tk_get.akey_u64);

  // Distribution across all 64 OID shards and 16 dkey buckets (1..16).
  std::vector<uint32_t> shard_hits(opts.obj_shards, 0);
  std::vector<uint32_t> bucket_hits(opts.dkey_buckets, 0);
  for (uint64_t sid = 1; sid <= 4096; ++sid) {
    for (uint32_t idx = 0; idx < 4; ++idx) {
      BlockKey k(sid, idx, 4194304);
      const auto r = RouteDaosBlockKey(k.StoreKey(), 0, opts);
      ASSERT_LT(r.shard_index, opts.obj_shards);
      ASSERT_LT(r.bucket_index, opts.dkey_buckets);
      EXPECT_EQ(r.dkey_u64, r.bucket_index + 1);
      ++shard_hits[r.shard_index];
      ++bucket_hits[r.bucket_index];
    }
  }
  for (uint32_t c : shard_hits) {
    EXPECT_GT(c, 100u);  // expected mean = 16384 / 64 = 256
  }
  for (uint32_t c : bucket_hits) {
    EXPECT_GT(c, 600u);  // expected mean = 16384 / 16 = 1024
  }
}

TEST(DaosSpaceEstimateTest, ComputesRedundancyAndScmWatermarkAccurately) {
  EXPECT_EQ(ParseDaosEcDataCells("EC_2P1G1"), 2u);
  EXPECT_EQ(ParseDaosEcParityCells("EC_2P1G1"), 1u);
  EXPECT_EQ(ParseDaosEcDataCells("OC_EC_16P2GX"), 16u);
  EXPECT_EQ(ParseDaosEcParityCells("OC_EC_16P2GX"), 2u);
  EXPECT_EQ(ParseDaosEcParityCells("RP_2G1"), 0u);

  EXPECT_EQ(ParseDaosRpReplicas("S1"), 1u);
  EXPECT_EQ(ParseDaosRpReplicas("OC_SX"), 1u);
  EXPECT_EQ(ParseDaosRpReplicas("RP_2G1"), 2u);
  EXPECT_EQ(ParseDaosRpReplicas("RP_3GX"), 3u);

  constexpr uint64_t kGiB = 1024ULL * 1024 * 1024;
  constexpr uint64_t kTiB = 1024ULL * kGiB;

  DaosPoolSpaceInfo space;
  space.scm_total_bytes = 64 * kGiB;
  space.scm_free_bytes = 60 * kGiB;  // plenty of SCM -> NVMe dominates
  space.nvme_total_bytes = 6 * kTiB;
  space.nvme_free_bytes = 3 * kTiB;

  // EC_2P1G1 -> 2/3 of 3 TiB = 2 TiB.
  DaosOptions ec_opts;
  ec_opts.pool = "tank";
  ec_opts.rp_oclass = "RP_2G1";
  ec_opts.ec_oclass = "EC_2P1G1";
  EXPECT_EQ(EstimateDaosLogicalFreeBytes(space, ec_opts, 4194304), 2 * kTiB);

  // S1 single-replica (no EC) -> 100% of 3 TiB = 3 TiB.
  DaosOptions s1_opts;
  s1_opts.pool = "tank";
  s1_opts.rp_oclass = "S1";
  s1_opts.ec_oclass.clear();
  s1_opts.rd_fac = 0;
  EXPECT_EQ(EstimateDaosLogicalFreeBytes(space, s1_opts, 4194304), 3 * kTiB);

  // RP_3G1 (no EC) -> 1/3 of 3 TiB = 1 TiB.
  DaosOptions rp3_opts;
  rp3_opts.pool = "tank";
  rp3_opts.rp_oclass = "RP_3G1";
  rp3_opts.ec_oclass.clear();
  EXPECT_EQ(EstimateDaosLogicalFreeBytes(space, rp3_opts, 4194304), 1 * kTiB);

  // SCM exhausted below 5% emergency reserve -> 0 available bytes even if NVMe has 3 TiB free!
  DaosPoolSpaceInfo scm_full = space;
  scm_full.scm_free_bytes = (scm_full.scm_total_bytes / 20ULL);  // exact 5%
  EXPECT_EQ(EstimateDaosLogicalFreeBytes(scm_full, ec_opts, 4194304), 0ULL);

  // Overflow safety on huge multi-exabyte values.
  DaosPoolSpaceInfo huge;
  huge.scm_total_bytes = 1024 * kTiB;
  huge.scm_free_bytes = 1000 * kTiB;
  huge.nvme_total_bytes = std::numeric_limits<uint64_t>::max() / 2;
  huge.nvme_free_bytes = std::numeric_limits<uint64_t>::max() / 2;
  DaosOptions ec16;
  ec16.pool = "tank";
  ec16.ec_oclass = "EC_16P2GX";
  EXPECT_GT(EstimateDaosLogicalFreeBytes(huge, ec16, 4194304), 1000 * kTiB);
}

TEST(DaosAccesserUnitTest, NonBlockingFastPathPredicateRespectsFlagsAndThrottles) {
  ScopedDaosSubmitFlags flag_guard;
  FLAGS_use_fake_block_access = false;
  FLAGS_daos_inline_submit = true;

  BlockAccessOptions opts;
  opts.type = AccesserType::kDaos;
  opts.daos_options.pool = "tank";
  opts.daos_options.container = "c1";

  {
    BlockAccesserImpl ba(opts);
    EXPECT_TRUE(ba.IsNonBlockingAsync());
  }

  // Disabling --daos_inline_submit disables inline submit.
  FLAGS_daos_inline_submit = false;
  {
    BlockAccesserImpl ba(opts);
    EXPECT_FALSE(ba.IsNonBlockingAsync());
  }
  FLAGS_daos_inline_submit = true;

  // Fake block accesser runs callbacks synchronously on caller stack -> must not take DAOS inline path.
  FLAGS_use_fake_block_access = true;
  {
    BlockAccesserImpl ba(opts);
    ASSERT_TRUE(ba.Init().ok());
    EXPECT_FALSE(ba.IsNonBlockingAsync());
    ASSERT_TRUE(ba.Stop().ok());
  }
  FLAGS_use_fake_block_access = false;

  // Any active rate or inflight-byte throttle disables inline submit.
  {
    BlockAccessOptions throttled = opts;
    throttled.throttle_options.iopsTotalLimit = 1000;
    BlockAccesserImpl ba(throttled);
    EXPECT_FALSE(ba.IsNonBlockingAsync());
  }
  {
    BlockAccessOptions throttled = opts;
    throttled.throttle_options.bpsWriteMB = 100;
    BlockAccesserImpl ba(throttled);
    EXPECT_FALSE(ba.IsNonBlockingAsync());
  }
  {
    BlockAccessOptions throttled = opts;
    throttled.throttle_options.maxAsyncRequestInflightBytes = 16 * 1024 * 1024;
    BlockAccesserImpl ba(throttled);
    EXPECT_FALSE(ba.IsNonBlockingAsync());
  }

  // Non-DAOS backends never report IsNonBlockingAsync().
  {
    BlockAccessOptions local_opts;
    local_opts.type = AccesserType::kLocalFile;
    local_opts.file_options.path = "/tmp/dingofs_nonblocking_check";
    BlockAccesserImpl ba(local_opts);
    EXPECT_FALSE(ba.IsNonBlockingAsync());
  }
}

TEST(DaosAccesserUnitTest, UninitializedAccesserHandlesEmptyBatchAndFailsCleanly) {
  DaosOptions opts;
  DaosAccesser accesser(opts);

  EXPECT_FALSE(accesser.ContainerExist());
  EXPECT_FALSE(accesser.BlockExist("blocks/0/0/1_0_4096"));
  EXPECT_TRUE(accesser.BatchDelete({}).ok());

  bool batch_cb_called = false;
  Status batch_st = Status::Internal("unset");
  auto empty_batch_ctx =
      std::make_shared<BatchDeleteObjectAsyncContext>(std::list<std::string>{});
  empty_batch_ctx->cb = [&](const BatchDeleteObjectAsyncContextSPtr& ctx) {
    batch_cb_called = true;
    batch_st = ctx->status;
  };
  accesser.AsyncBatchDelete({}, empty_batch_ctx);
  EXPECT_TRUE(batch_cb_called);
  EXPECT_TRUE(batch_st.ok()) << batch_st.ToString();

  // Non-empty calls on an uninitialized DaosAccesser return clean errors (never crash).
  static const char kBuf[] = "abcd";
  auto payload = PutPayload::Build({{kBuf, sizeof(kBuf) - 1}});
  EXPECT_FALSE(accesser.Put("blocks/0/0/1_0_4", payload).ok());

  std::string out;
  EXPECT_FALSE(accesser.Get("blocks/0/0/1_0_4", &out).ok());
  char rbuf[4]{};
  EXPECT_FALSE(accesser.Range("blocks/0/0/1_0_4", 0, 4, rbuf).ok());
  EXPECT_FALSE(accesser.Delete("blocks/0/0/1_0_4").ok());

  bool put_called = false;
  auto put_ctx =
      std::make_shared<PutObjectAsyncContext>("blocks/0/0/1_0_4", payload);
  put_ctx->cb = [&](const PutObjectAsyncContextSPtr& ctx) {
    put_called = true;
    EXPECT_FALSE(ctx->status.ok());
  };
  accesser.AsyncPut("blocks/0/0/1_0_4", put_ctx);
  EXPECT_TRUE(put_called);
}

TEST(DaosAccesserUnitTest,
     DefaultOptionsAreFailClosedFsLayoutAndRejectMissingFsId) {
  DaosOptions opts;
  EXPECT_TRUE(opts.use_fs_layout);
  EXPECT_TRUE(opts.verify_container_layout);
  EXPECT_EQ(opts.fs_id, 0u);

  // Even when pool and container are filled, omitting fs_id must fail closed
  // rather than silently dropping into raw benchmark gflag mode.
  opts.pool = "tank";
  opts.container = "c1";
  DaosAccesser accesser(opts);
  EXPECT_FALSE(accesser.Init());

  EXPECT_TRUE(
      ProvisionDaosContainerForCreateFs(&opts, nullptr).IsInvalidParam());
  EXPECT_TRUE(RecycleDaosFsData(opts).IsInvalidParam());
}

TEST(DaosAccesserUnitTest, DirectPassthroughRetryClassificationAndBackoff) {
  // Fatal errors must never be retried by Reactor or BlockStore direct path.
  EXPECT_FALSE(IsRetriableStorageStatus(Status::OK()));
  EXPECT_FALSE(IsRetriableStorageStatus(Status::NotFound(ENOENT, "missing")));
  EXPECT_FALSE(
      IsRetriableStorageStatus(Status::NotSupport(EOPNOTSUPP, "unsup")));
  EXPECT_FALSE(IsRetriableStorageStatus(Status::Abort("canceled")));
  EXPECT_FALSE(IsRetriableStorageStatus(Status::Stop("stopping")));
  EXPECT_FALSE(IsRetriableStorageStatus(Status::NoSpace(ENOSPC, "pool full")));
  EXPECT_FALSE(IsRetriableStorageStatus(Status::NoPermission(EACCES, "ro")));
  EXPECT_FALSE(IsRetriableStorageStatus(Status::NoPermitted(EPERM, "perm")));
  EXPECT_FALSE(IsRetriableStorageStatus(Status::InvalidParam(EINVAL, "bad")));

  // Transient/stale errors are eligible for Reactor non-blocking retry.
  EXPECT_TRUE(IsRetriableStorageStatus(Status::Stale(ESTALE, "excluded")));
  EXPECT_TRUE(IsRetriableStorageStatus(Status::Timeout(ETIMEDOUT, "cart")));
  EXPECT_TRUE(IsRetriableStorageStatus(Status::NetError(EIO, "hg")));
  EXPECT_TRUE(IsRetriableStorageStatus(Status::IoError(EIO, "transient")));
  EXPECT_TRUE(IsRetriableStorageStatus(Status::Internal("busy")));

  // Put quadratic backoff: 20ms * attempt^2 capped at 1000ms.
  EXPECT_EQ(ComputeDirectRetryBackoffNs(1, /*is_put=*/true),
            20ULL * 1000000ULL);
  EXPECT_EQ(ComputeDirectRetryBackoffNs(2, /*is_put=*/true),
            80ULL * 1000000ULL);
  EXPECT_EQ(ComputeDirectRetryBackoffNs(3, /*is_put=*/true),
            180ULL * 1000000ULL);
  EXPECT_EQ(ComputeDirectRetryBackoffNs(10, /*is_put=*/true),
            1000ULL * 1000000ULL);

  // Get/Delete linear backoff: 10ms * attempt capped at 500ms.
  EXPECT_EQ(ComputeDirectRetryBackoffNs(1, /*is_put=*/false),
            10ULL * 1000000ULL);
  EXPECT_EQ(ComputeDirectRetryBackoffNs(3, /*is_put=*/false),
            30ULL * 1000000ULL);
  EXPECT_EQ(ComputeDirectRetryBackoffNs(100, /*is_put=*/false),
            500ULL * 1000000ULL);

  // Cached-mode ObjectStorage leaves max_retries=0 so Reactor never
  // double-retries.
  static const char kByte = 'z';
  PutObjectAsyncContext put_ctx("blocks/0/0/1_0_1",
                                PutPayload::Build({{&kByte, 1}}));
  GetObjectAsyncContext get_ctx("blocks/0/0/1_0_1");
  DeleteObjectAsyncContext del_ctx("blocks/0/0/1_0_1");
  EXPECT_EQ(put_ctx.max_retries, 0u);
  EXPECT_FALSE(put_ctx.backend_retried);
  EXPECT_EQ(get_ctx.max_retries, 0u);
  EXPECT_FALSE(get_ctx.backend_retried);
  EXPECT_EQ(del_ctx.max_retries, 0u);
  EXPECT_FALSE(del_ctx.backend_retried);
  EXPECT_EQ(FLAGS_daos_max_inflight_per_eq, 512);
}

}  // namespace unit_test
}  // namespace blockaccess
}  // namespace dingofs
