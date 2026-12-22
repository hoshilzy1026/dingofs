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
#ifdef DINGOFS_WITH_LIBDAOS
#include <gflags/gflags.h>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <deque>
#include <map>
#include <mutex>
#include <thread>
#include "common/blockaccess/daos/daos_test_hooks.h"
#endif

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

  EXPECT_EQ(DaosFsLayoutAttrName(101), "dingofs.fs.layout");
  EXPECT_EQ(DaosFsLayoutAttrName(), "dingofs.fs.layout");
  EXPECT_EQ(LegacyDaosFsLayoutAttrName(101), "dingofs.fs.101.layout");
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

TEST(DaosAddressingTest, DerivesDeterministicOidHiSeedFromContainerUuid) {
  DaosOptions c1;
  c1.fs_id = 10001;
  c1.container_uuid = "3f8a9c12-4b7e-4d1a-9e2b-112233445566";

  DaosOptions c1_upper = c1;
  c1_upper.fs_id = 99999;  // fs_id does NOT affect oid.hi seed
  c1_upper.container_uuid = "3F8A9C12-4B7E-4D1A-9E2B-112233445566";

  DaosOptions c2;
  c2.fs_id = 10001;  // Same fs_id (e.g. second independent MDS cluster)
  c2.container_uuid = "7a1bc234-89ef-4012-a345-6789abcdef01";

  const uint32_t s1 = DeriveDaosContainerOidHiSeed(c1);
  const uint32_t s1_up = DeriveDaosContainerOidHiSeed(c1_upper);
  const uint32_t s2 = DeriveDaosContainerOidHiSeed(c2);

  EXPECT_NE(s1, 0u);
  EXPECT_NE(s2, 0u);
  EXPECT_EQ(s1, s1_up);
  EXPECT_NE(s1, s2);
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

  // Three-tier dkey/akey boundary verification:
  // 1) < 64 KiB -> bucketed dkey [1..M], akey = packed_id, RP table;
  // 2) [64 KiB, 256 KiB) -> independent dkey (1<<63)|packed_id, akey = 1, RP;
  // 3) >= 256 KiB -> independent dkey (1<<63)|packed_id, akey = 1, EC.
  const auto r_4k = RouteDaosBlockKey(BlockKey(5001, 0, 4096).StoreKey(), 0, opts);
  EXPECT_EQ(r_4k.dkey_u64, r_4k.bucket_index + 1);
  EXPECT_EQ(r_4k.dkey_u64 >> 63, 0u);
  EXPECT_EQ(r_4k.akey_u64, (5001ULL << 20) | 0ULL);
  EXPECT_FALSE(r_4k.use_ec);

  const auto r_64k = RouteDaosBlockKey(BlockKey(5001, 2, 65536).StoreKey(), 0, opts);
  EXPECT_EQ(r_64k.dkey_u64, (1ULL << 63) | ((5001ULL << 20) | 2ULL));
  EXPECT_EQ(r_64k.akey_u64, 1ULL);
  EXPECT_FALSE(r_64k.use_ec);

  EXPECT_EQ(put_route.dkey_u64, (1ULL << 63) | ((5002ULL << 20) | 1ULL));
  EXPECT_EQ(put_route.akey_u64, 1ULL);

  // Distribution across all 64 OID shards and 16 dkey buckets (1..16).
  std::vector<uint32_t> shard_hits(opts.obj_shards, 0);
  std::vector<uint32_t> bucket_hits(opts.dkey_buckets, 0);
  for (uint64_t sid = 1; sid <= 4096; ++sid) {
    for (uint32_t idx = 0; idx < 4; ++idx) {
      BlockKey k_small(sid, idx, 4096);
      const auto r_small = RouteDaosBlockKey(k_small.StoreKey(), 0, opts);
      ASSERT_LT(r_small.shard_index, opts.obj_shards);
      ASSERT_LT(r_small.bucket_index, opts.dkey_buckets);
      EXPECT_EQ(r_small.dkey_u64, r_small.bucket_index + 1);

      BlockKey k_large(sid, idx, 4194304);
      const auto r_large = RouteDaosBlockKey(k_large.StoreKey(), 0, opts);
      EXPECT_EQ(r_large.shard_index, r_small.shard_index);
      EXPECT_EQ(r_large.dkey_u64, (1ULL << 63) | r_small.akey_u64);
      EXPECT_EQ(r_large.akey_u64, 1ULL);

      ++shard_hits[r_small.shard_index];
      ++bucket_hits[r_small.bucket_index];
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

#ifdef DINGOFS_WITH_LIBDAOS
namespace {

// Thread-safe fake libdaos harness that enforces libdaos's real handle
// hierarchy invariants:
// - cont_close(coh) fails with -DER_BUSY if any child oh is still open;
// - pool_disconnect(poh) fails with -DER_BUSY if any child coh is still open;
// - fini() fails with -DER_BUSY if any eqh or poh is still open.
// Also supports handle eviction (-DER_NO_HDL, simulating daos_agent restart)
// and configurable reconnect latency.
struct FakeDaosCluster {
  struct PoolRec {
    std::string name;
    bool evicted{false};
    int open_cohs{0};
  };
  struct ContRec {
    uint64_t parent_poh{0};
    std::string name;
    bool evicted{false};
    int open_ohs{0};
  };
  struct ObjRec {
    uint64_t parent_coh{0};
  };
  struct EqRec {
    std::deque<daos_event_t*> ready;
  };

  std::mutex mu;
  std::condition_variable eq_cv;
  uint64_t next_cookie{0x1000};
  int init_refs{0};
  int pool_connect_calls{0};
  int cont_create_calls{0};
  int cont_destroy_calls{0};
  int cont_open_calls{0};
  int busy_violations{0};
  int reconnect_delay_ms{0};
  bool fail_reconnect{false};
  bool has_connected_once{false};
  uint32_t next_uuid_seq{1};

  std::map<uint64_t, PoolRec> pools;
  std::map<uint64_t, ContRec> conts;
  std::map<std::string, std::map<std::string, std::string>> persisted_cont_attrs;
  std::vector<uint64_t> generated_oid_his;
  std::map<uint64_t, ObjRec> objs;
  std::map<uint64_t, EqRec> eqs;
  std::map<daos_event_t*, uint64_t> ev_to_eq;
  std::string stored_payload{"hello-after-reconnect"};

  static FakeDaosCluster*& Current() {
    static FakeDaosCluster* inst = nullptr;
    return inst;
  }

  void EvictAllOpenHandles() {
    std::lock_guard<std::mutex> lock(mu);
    for (auto& [_, p] : pools) p.evicted = true;
    for (auto& [_, c] : conts) c.evicted = true;
  }

  bool IsObjEvictedLocked(uint64_t oh_cookie) const {
    auto oit = objs.find(oh_cookie);
    if (oit == objs.end()) return true;
    auto cit = conts.find(oit->second.parent_coh);
    if (cit == conts.end() || cit->second.evicted) return true;
    auto pit = pools.find(cit->second.parent_poh);
    if (pit == pools.end() || pit->second.evicted) return true;
    return false;
  }

  void CompleteEventLocked(daos_event_t* ev, int rc) {
    if (ev == nullptr) return;
    ev->ev_error = rc;
    auto it = ev_to_eq.find(ev);
    if (it != ev_to_eq.end()) {
      auto eq_it = eqs.find(it->second);
      if (eq_it != eqs.end()) {
        eq_it->second.ready.push_back(ev);
        eq_cv.notify_all();
      }
    }
  }

  static int Init() {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    ++c->init_refs;
    return 0;
  }

  static int Fini() {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    if (c->init_refs <= 0) return -DER_UNINIT;
    if (c->init_refs == 1 && (!c->eqs.empty() || !c->pools.empty())) {
      ++c->busy_violations;
      return -DER_BUSY;
    }
    --c->init_refs;
    return 0;
  }

  static int PoolConnect(const char* pool, const char*, unsigned int,
                         daos_handle_t* poh, daos_pool_info_t* info,
                         daos_event_t*) {
    auto* c = Current();
    int delay_ms = 0;
    {
      std::lock_guard<std::mutex> lock(c->mu);
      if (c->has_connected_once) {
        if (c->fail_reconnect) return -DER_NO_HDL;
        delay_ms = c->reconnect_delay_ms;
      }
      c->has_connected_once = true;
    }
    if (delay_ms > 0) {
      std::this_thread::sleep_for(std::chrono::milliseconds(delay_ms));
    }
    std::lock_guard<std::mutex> lock(c->mu);
    if (c->fail_reconnect) return -DER_NO_HDL;
    ++c->pool_connect_calls;
    const uint64_t cookie = ++c->next_cookie;
    c->pools[cookie] = PoolRec{.name = pool ? pool : ""};
    poh->cookie = cookie;
    if (info != nullptr) {
      std::memset(info->pi_uuid, 0, sizeof(uuid_t));
      const std::string pname = pool ? pool : "";
      for (size_t i = 0; i < pname.size() && i < sizeof(uuid_t); ++i) {
        info->pi_uuid[i] = static_cast<unsigned char>(pname[i]);
      }
      info->pi_uuid[15] = 0x5A;
    }
    return 0;
  }

  static int PoolDisconnect(daos_handle_t poh, daos_event_t*) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    auto it = c->pools.find(poh.cookie);
    if (it == c->pools.end()) return -DER_NO_HDL;
    if (it->second.open_cohs != 0) {
      ++c->busy_violations;
      return -DER_BUSY;
    }
    c->pools.erase(it);
    return 0;
  }

  static int PoolQuery(daos_handle_t poh, d_rank_list_t**,
                       daos_pool_info_t* info, daos_prop_t*, daos_event_t*) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    auto it = c->pools.find(poh.cookie);
    if (it == c->pools.end() || it->second.evicted) return -DER_NO_HDL;
    if (info != nullptr) {
      info->pi_ntargets = 16;
      info->pi_space.ps_space.s_total[DAOS_MEDIA_NVME] = 100ULL << 30;
      info->pi_space.ps_space.s_free[DAOS_MEDIA_NVME] = 80ULL << 30;
    }
    return 0;
  }

  static int ContCreate(daos_handle_t poh, uuid_t* cuuid, daos_prop_t* prop,
                        daos_event_t*) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    auto pit = c->pools.find(poh.cookie);
    if (pit == c->pools.end() || pit->second.evicted) return -DER_NO_HDL;
    // Verify unlabeled creation: DAOS_PROP_CO_LABEL must NOT be present.
    if (prop != nullptr) {
      for (uint32_t i = 0; i < prop->dpp_nr; ++i) {
        if (prop->dpp_entries[i].dpe_type == DAOS_PROP_CO_LABEL) {
          return -DER_INVAL;
        }
      }
    }
    ++c->cont_create_calls;
    const uint32_t seq = c->next_uuid_seq++;
    std::memset(*cuuid, 0, sizeof(uuid_t));
    (*cuuid)[0] = 0x3f;
    (*cuuid)[1] = 0x8a;
    (*cuuid)[6] = 0x40;
    (*cuuid)[8] = 0x80;
    (*cuuid)[12] = static_cast<unsigned char>((seq >> 24) & 0xff);
    (*cuuid)[13] = static_cast<unsigned char>((seq >> 16) & 0xff);
    (*cuuid)[14] = static_cast<unsigned char>((seq >> 8) & 0xff);
    (*cuuid)[15] = static_cast<unsigned char>(seq & 0xff);
    char uuid_buf[37];
    std::snprintf(
        uuid_buf, sizeof(uuid_buf),
        "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
        (*cuuid)[0], (*cuuid)[1], (*cuuid)[2], (*cuuid)[3], (*cuuid)[4],
        (*cuuid)[5], (*cuuid)[6], (*cuuid)[7], (*cuuid)[8], (*cuuid)[9],
        (*cuuid)[10], (*cuuid)[11], (*cuuid)[12], (*cuuid)[13], (*cuuid)[14],
        (*cuuid)[15]);
    c->persisted_cont_attrs[uuid_buf] = {};
    return 0;
  }

  static int ContDestroy(daos_handle_t poh, const char* cont, int,
                         daos_event_t*) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    auto pit = c->pools.find(poh.cookie);
    if (pit == c->pools.end() || pit->second.evicted) return -DER_NO_HDL;
    ++c->cont_destroy_calls;
    auto ait = c->persisted_cont_attrs.find(cont ? cont : "");
    if (ait == c->persisted_cont_attrs.end()) return -DER_NONEXIST;
    c->persisted_cont_attrs.erase(ait);
    return 0;
  }

  static int ContOpen(daos_handle_t poh, const char* cont, unsigned int,
                      daos_handle_t* coh, daos_cont_info_t* info,
                      daos_event_t*) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    auto pit = c->pools.find(poh.cookie);
    if (pit == c->pools.end() || pit->second.evicted) return -DER_NO_HDL;
    ++c->cont_open_calls;
    ++pit->second.open_cohs;
    const uint64_t cookie = ++c->next_cookie;
    c->conts[cookie] =
        ContRec{.parent_poh = poh.cookie, .name = cont ? cont : ""};
    coh->cookie = cookie;
    if (info != nullptr) {
      std::memset(info->ci_uuid, 0, sizeof(uuid_t));
      const std::string cname = cont ? cont : "";
      for (size_t i = 0; i < cname.size() && i < sizeof(uuid_t); ++i) {
        info->ci_uuid[i] = static_cast<unsigned char>(cname[i]);
      }
      info->ci_uuid[15] = 0xA5;
    }
    return 0;
  }

  static int ContClose(daos_handle_t coh, daos_event_t*) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    auto it = c->conts.find(coh.cookie);
    if (it == c->conts.end()) return -DER_NO_HDL;
    if (it->second.open_ohs != 0) {
      ++c->busy_violations;
      return -DER_BUSY;
    }
    auto pit = c->pools.find(it->second.parent_poh);
    if (pit != c->pools.end()) {
      --pit->second.open_cohs;
    }
    c->conts.erase(it);
    return 0;
  }

  static int ContQuery(daos_handle_t coh, daos_cont_info_t*, daos_prop_t*,
                       daos_event_t*) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    auto it = c->conts.find(coh.cookie);
    if (it == c->conts.end() || it->second.evicted) return -DER_NO_HDL;
    return 0;
  }

  static int ContSetAttr(daos_handle_t coh, int n, char const* const names[],
                         void const* const values[], size_t const sizes[],
                         daos_event_t*) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    auto it = c->conts.find(coh.cookie);
    if (it == c->conts.end() || it->second.evicted) return -DER_NO_HDL;
    auto& kv = c->persisted_cont_attrs[it->second.name];
    for (int i = 0; i < n; ++i) {
      kv[names[i]] =
          std::string(static_cast<const char*>(values[i]), sizes[i]);
    }
    return 0;
  }

  static int ContGetAttr(daos_handle_t coh, int n, char const* const names[],
                         void* const buffers[], size_t sizes[], daos_event_t*) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    auto it = c->conts.find(coh.cookie);
    if (it == c->conts.end() || it->second.evicted) return -DER_NO_HDL;
    auto ait = c->persisted_cont_attrs.find(it->second.name);
    if (ait == c->persisted_cont_attrs.end()) return -DER_NONEXIST;
    for (int i = 0; i < n; ++i) {
      auto vit = ait->second.find(names[i]);
      if (vit == ait->second.end()) return -DER_NONEXIST;
      if (buffers != nullptr && buffers[i] != nullptr) {
        const size_t copy_n = std::min(sizes[i], vit->second.size());
        std::memcpy(buffers[i], vit->second.data(), copy_n);
      }
      sizes[i] = vit->second.size();
    }
    return 0;
  }

  static int ContDelAttr(daos_handle_t coh, int n, char const* const names[],
                         daos_event_t*) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    auto it = c->conts.find(coh.cookie);
    if (it == c->conts.end() || it->second.evicted) return -DER_NO_HDL;
    auto ait = c->persisted_cont_attrs.find(it->second.name);
    if (ait != c->persisted_cont_attrs.end()) {
      for (int i = 0; i < n; ++i) ait->second.erase(names[i]);
    }
    return 0;
  }

  static int ObjGenerateOid(daos_handle_t coh, daos_obj_id_t* oid,
                            enum daos_otype_t, daos_oclass_id_t,
                            daos_oclass_hints_t, uint32_t) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    auto it = c->conts.find(coh.cookie);
    if (it == c->conts.end()) return -DER_NO_HDL;
    if (oid != nullptr) c->generated_oid_his.push_back(oid->hi);
    return 0;
  }

  static int ObjOpen(daos_handle_t coh, daos_obj_id_t, unsigned int,
                     daos_handle_t* oh, daos_event_t*) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    auto it = c->conts.find(coh.cookie);
    if (it == c->conts.end()) return -DER_NO_HDL;
    ++it->second.open_ohs;
    const uint64_t cookie = ++c->next_cookie;
    c->objs[cookie] = ObjRec{.parent_coh = coh.cookie};
    oh->cookie = cookie;
    return 0;
  }

  static int ObjClose(daos_handle_t oh, daos_event_t*) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    auto it = c->objs.find(oh.cookie);
    if (it == c->objs.end()) return -DER_NO_HDL;
    auto cit = c->conts.find(it->second.parent_coh);
    if (cit != c->conts.end()) {
      --cit->second.open_ohs;
    }
    c->objs.erase(it);
    return 0;
  }

  static int ObjUpdate(daos_handle_t oh, daos_handle_t, uint64_t, daos_key_t*,
                       unsigned int, daos_iod_t*, d_sg_list_t* sgls,
                       daos_event_t* ev) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    if (c->IsObjEvictedLocked(oh.cookie)) {
      if (ev != nullptr) {
        c->CompleteEventLocked(ev, -DER_NO_HDL);
        return 0;
      }
      return -DER_NO_HDL;
    }
    if (sgls != nullptr && sgls->sg_nr > 0 && sgls->sg_iovs != nullptr) {
      c->stored_payload.clear();
      for (uint32_t i = 0; i < sgls->sg_nr; ++i) {
        c->stored_payload.append(
            static_cast<const char*>(sgls->sg_iovs[i].iov_buf),
            sgls->sg_iovs[i].iov_len);
      }
    }
    if (ev != nullptr) {
      c->CompleteEventLocked(ev, 0);
      return 0;
    }
    return 0;
  }

  static int ObjFetch(daos_handle_t oh, daos_handle_t, uint64_t, daos_key_t*,
                      unsigned int, daos_iod_t* iods, d_sg_list_t* sgls,
                      daos_iom_t*, daos_event_t* ev) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    if (c->IsObjEvictedLocked(oh.cookie)) {
      if (ev != nullptr) {
        c->CompleteEventLocked(ev, -DER_NO_HDL);
        return 0;
      }
      return -DER_NO_HDL;
    }
    if (sgls != nullptr && sgls->sg_nr > 0 && sgls->sg_iovs != nullptr &&
        sgls->sg_iovs[0].iov_buf != nullptr) {
      const size_t n =
          std::min(sgls->sg_iovs[0].iov_buf_len, c->stored_payload.size());
      std::memcpy(sgls->sg_iovs[0].iov_buf, c->stored_payload.data(), n);
      sgls->sg_iovs[0].iov_len = n;
      sgls->sg_nr_out = 1;
      if (iods != nullptr) {
        iods->iod_size = 1;
      }
    }
    if (ev != nullptr) {
      c->CompleteEventLocked(ev, 0);
      return 0;
    }
    return 0;
  }

  static int ObjPunchDkeys(daos_handle_t oh, daos_handle_t, uint64_t,
                           unsigned int, daos_key_t*, daos_event_t* ev) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    const int rc = c->IsObjEvictedLocked(oh.cookie) ? -DER_NO_HDL : 0;
    if (ev != nullptr) {
      c->CompleteEventLocked(ev, rc);
      return 0;
    }
    return rc;
  }

  static int ObjPunchAkeys(daos_handle_t oh, daos_handle_t, uint64_t,
                           daos_key_t*, unsigned int, daos_key_t*,
                           daos_event_t* ev) {
    return ObjPunchDkeys(oh, DAOS_TX_NONE, 0, 1, nullptr, ev);
  }

  static int ObjQueryKey(daos_handle_t oh, daos_handle_t, uint64_t, daos_key_t*,
                         daos_key_t*, daos_recx_t* recx, daos_event_t*) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    if (c->IsObjEvictedLocked(oh.cookie)) return -DER_NO_HDL;
    if (recx != nullptr) {
      recx->rx_idx = 0;
      recx->rx_nr = c->stored_payload.size();
    }
    return 0;
  }

  static int EqCreate(daos_handle_t* eqh) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    const uint64_t cookie = ++c->next_cookie;
    c->eqs[cookie] = EqRec{};
    eqh->cookie = cookie;
    return 0;
  }

  static int EqDestroy(daos_handle_t eqh, int) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    c->eqs.erase(eqh.cookie);
    return 0;
  }

  static int EqPoll(daos_handle_t eqh, int, int64_t timeout,
                    unsigned int nevents, daos_event_t** events) {
    auto* c = Current();
    std::unique_lock<std::mutex> lock(c->mu);
    auto it = c->eqs.find(eqh.cookie);
    if (it == c->eqs.end()) return -DER_NO_HDL;
    if (it->second.ready.empty() && timeout != 0) {
      c->eq_cv.wait_for(lock, std::chrono::milliseconds(1));
      it = c->eqs.find(eqh.cookie);
      if (it == c->eqs.end()) return -DER_NO_HDL;
    }
    int n = 0;
    while (n < static_cast<int>(nevents) && !it->second.ready.empty()) {
      events[n++] = it->second.ready.front();
      it->second.ready.pop_front();
    }
    return n;
  }

  static int EventInit(daos_event_t* ev, daos_handle_t eqh, daos_event_t*) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    ev->ev_error = 0;
    c->ev_to_eq[ev] = eqh.cookie;
    return 0;
  }

  static int EventFini(daos_event_t* ev) {
    auto* c = Current();
    std::lock_guard<std::mutex> lock(c->mu);
    c->ev_to_eq.erase(ev);
    return 0;
  }

  static DaosClientOps MakeOps() {
    return DaosClientOps{
        .init = &Init,
        .fini = &Fini,
        .pool_connect = &PoolConnect,
        .pool_disconnect = &PoolDisconnect,
        .pool_query = &PoolQuery,
        .cont_create = &ContCreate,
        .cont_destroy = &ContDestroy,
        .cont_open = &ContOpen,
        .cont_close = &ContClose,
        .cont_query = &ContQuery,
        .cont_set_attr = &ContSetAttr,
        .cont_get_attr = &ContGetAttr,
        .cont_del_attr = &ContDelAttr,
        .obj_generate_oid = &ObjGenerateOid,
        .obj_open = &ObjOpen,
        .obj_close = &ObjClose,
        .obj_update = &ObjUpdate,
        .obj_fetch = &ObjFetch,
        .obj_punch_dkeys = &ObjPunchDkeys,
        .obj_punch_akeys = &ObjPunchAkeys,
        .obj_query_key = &ObjQueryKey,
        .eq_create = &EqCreate,
        .eq_destroy = &EqDestroy,
        .eq_poll = &EqPoll,
        .event_init = &EventInit,
        .event_fini = &EventFini,
    };
  }
};

DaosOptions MakeTestFsOptions(uint32_t fs_id, const std::string& pool,
                              const std::string& cont) {
  DaosOptions opts;
  opts.use_fs_layout = true;
  opts.verify_container_layout = false;
  opts.low_power_poll = true;
  opts.fs_id = fs_id;
  opts.fs_name = "ut_fs_" + std::to_string(fs_id);
  opts.pool = pool;
  opts.container = cont;
  opts.obj_shards = 8;
  opts.dkey_buckets = 4;
  opts.rp_oclass = "RP_2G1";
  opts.ec_oclass = "EC_2P1G1";
  opts.ec_cell_sz = 65536;
  opts.full_stripe_bytes = 131072;
  return opts;
}

}  // namespace

TEST(DaosHotReconnectTest,
     ClosesHandlesInStrictReverseOrderWithoutBusyOrHandleLeak) {
  FakeDaosCluster fake;
  FakeDaosCluster::Current() = &fake;
  const DaosClientOps ops = FakeDaosCluster::MakeOps();
  ScopedDaosClientOps guard(&ops);

  {
    DaosAccesser acc(MakeTestFsOptions(301, "pool_rev", "cont_rev"));
    ASSERT_TRUE(acc.Init());
    EXPECT_EQ(fake.pool_connect_calls, 1);
    EXPECT_EQ(fake.cont_open_calls, 1);
    EXPECT_EQ(fake.objs.size(), 16u);  // 8 RP + 8 EC shards

    // Simulate daos_agent restart evicting all local pool/container handles.
    fake.EvictAllOpenHandles();

    // First synchronous Range hits -DER_NO_HDL and triggers MaybeReconnectOnStale.
    char buf[32]{};
    Status first = acc.Range("1_0_4096", 0, 5, buf);
    EXPECT_TRUE(first.IsStale());
    EXPECT_EQ(fake.busy_violations, 0)
        << "Evicted coh/poh must be closed strictly AFTER child ohs!";
    EXPECT_EQ(fake.pools.size(), 1u);
    EXPECT_EQ(fake.conts.size(), 1u);
    EXPECT_EQ(fake.objs.size(), 16u);

    // Subsequent I/O succeeds on reconnected handles.
    const std::string data = "dingo-daos-ok";
    auto payload = PutPayload::Build({{data.data(), data.size()}});
    ASSERT_TRUE(acc.Put("1_0_4096", payload).ok());
    std::string got;
    ASSERT_TRUE(acc.Get("1_0_4096", &got).ok());
    EXPECT_EQ(got, data);

    ASSERT_TRUE(acc.Stop());
  }

  EXPECT_EQ(fake.busy_violations, 0);
  EXPECT_TRUE(fake.objs.empty());
  EXPECT_TRUE(fake.conts.empty());
  EXPECT_TRUE(fake.pools.empty());
  EXPECT_TRUE(fake.eqs.empty());
  EXPECT_EQ(fake.init_refs, 0);
  FakeDaosCluster::Current() = nullptr;
}

TEST(DaosHotReconnectTest,
     MultiFsSharedPoolReconnectsPoolOnceAndRetiresOldPoolAfterLastCont) {
  FakeDaosCluster fake;
  FakeDaosCluster::Current() = &fake;
  const DaosClientOps ops = FakeDaosCluster::MakeOps();
  ScopedDaosClientOps guard(&ops);

  {
    DaosAccesser fs1(MakeTestFsOptions(401, "shared_pool", "cont_fs1"));
    DaosAccesser fs2(MakeTestFsOptions(402, "shared_pool", "cont_fs2"));
    ASSERT_TRUE(fs1.Init());
    ASSERT_TRUE(fs2.Init());
    EXPECT_EQ(fake.pool_connect_calls, 1);
    EXPECT_EQ(fake.cont_open_calls, 2);

    fake.EvictAllOpenHandles();

    // FS1 reconnects first: reconnects pool + cont_fs1, but old_poh MUST stay
    // alive until FS2 also closes its old ohs and old cont_fs2!
    char buf[16]{};
    EXPECT_TRUE(fs1.Range("2_0_4096", 0, 5, buf).IsStale());
    EXPECT_EQ(fake.busy_violations, 0);
    EXPECT_EQ(fake.pool_connect_calls, 2);
    EXPECT_EQ(fake.pools.size(), 2u);  // new_poh + old_poh held by fs2 lease

    // FS2 reconnects second: must reuse FS1's new_poh (no 3rd pool_connect!)
    // and once FS2 swaps its cont lease, old_poh retires cleanly with 0 busy.
    EXPECT_TRUE(fs2.Range("3_0_4096", 0, 5, buf).IsStale());
    EXPECT_EQ(fake.busy_violations, 0);
    EXPECT_EQ(fake.pool_connect_calls, 2);
    EXPECT_EQ(fake.cont_open_calls, 4);
    EXPECT_EQ(fake.pools.size(), 1u);
    EXPECT_EQ(fake.conts.size(), 2u);

    EXPECT_TRUE(fs1.Range("2_0_4096", 0, 5, buf).ok());
    EXPECT_TRUE(fs2.Range("3_0_4096", 0, 5, buf).ok());

    ASSERT_TRUE(fs1.Stop());
    ASSERT_TRUE(fs2.Stop());
  }

  EXPECT_EQ(fake.busy_violations, 0);
  EXPECT_TRUE(fake.objs.empty());
  EXPECT_TRUE(fake.conts.empty());
  EXPECT_TRUE(fake.pools.empty());
  EXPECT_EQ(fake.init_refs, 0);
  FakeDaosCluster::Current() = nullptr;
}

TEST(DaosHotReconnectTest,
     InflightAsyncGetSurvivesSlowReconnectExceedingLinearBackoffSum) {
  gflags::FlagSaver flag_saver;
  FLAGS_daos_stale_reconnect_wait_ms = 5000;

  FakeDaosCluster fake;
  // 750ms reconnect is intentionally > 550ms (the 10-attempt linear Get backoff
  // sum that previously caused AsyncGet to abort with ESTALE mid-reconnect).
  fake.reconnect_delay_ms = 750;
  FakeDaosCluster::Current() = &fake;
  const DaosClientOps ops = FakeDaosCluster::MakeOps();
  ScopedDaosClientOps guard(&ops);

  {
    DaosAccesser acc(MakeTestFsOptions(501, "pool_slow", "cont_slow"));
    ASSERT_TRUE(acc.Init());

    fake.EvictAllOpenHandles();

    char out_buf[64]{};
    const size_t want_len = fake.stored_payload.size();
    std::mutex done_mu;
    std::condition_variable done_cv;
    bool done = false;
    Status final_st = Status::Internal("pending");

    auto get_ctx = std::make_shared<GetObjectAsyncContext>("10_0_4096");
    get_ctx->offset = 0;
    get_ctx->len = want_len;
    get_ctx->buf = out_buf;
    get_ctx->max_retries = 10;
    get_ctx->cb = [&](const GetObjectAsyncContextSPtr& c) {
      std::lock_guard<std::mutex> lk(done_mu);
      final_st = c->status;
      done = true;
      done_cv.notify_one();
    };

    acc.AsyncGet("10_0_4096", get_ctx);
    {
      std::unique_lock<std::mutex> lk(done_mu);
      ASSERT_TRUE(done_cv.wait_for(lk, std::chrono::seconds(5),
                                   [&]() { return done; }));
    }
    EXPECT_TRUE(final_st.ok()) << final_st.ToString();
    EXPECT_EQ(std::string(out_buf, want_len), fake.stored_payload);
    EXPECT_EQ(fake.busy_violations, 0);

    // Also verify bounded failure when reconnect stays permanently broken past
    // daos_stale_reconnect_wait_ms.
    FLAGS_daos_stale_reconnect_wait_ms = 120;
    fake.reconnect_delay_ms = 0;
    fake.fail_reconnect = true;
    fake.EvictAllOpenHandles();

    done = false;
    auto fail_ctx = std::make_shared<GetObjectAsyncContext>("10_0_4096");
    fail_ctx->offset = 0;
    fail_ctx->len = 5;
    fail_ctx->buf = out_buf;
    fail_ctx->max_retries = 3;
    fail_ctx->cb = [&](const GetObjectAsyncContextSPtr& c) {
      std::lock_guard<std::mutex> lk(done_mu);
      final_st = c->status;
      done = true;
      done_cv.notify_one();
    };
    acc.AsyncGet("10_0_4096", fail_ctx);
    {
      std::unique_lock<std::mutex> lk(done_mu);
      ASSERT_TRUE(done_cv.wait_for(lk, std::chrono::seconds(3),
                                   [&]() { return done; }));
    }
    EXPECT_TRUE(final_st.IsStale()) << final_st.ToString();

    ASSERT_TRUE(acc.Stop());
  }

  EXPECT_EQ(fake.busy_violations, 0);
  EXPECT_EQ(fake.init_refs, 0);
  FakeDaosCluster::Current() = nullptr;
}

TEST(DaosHotReconnectTest,
     ProvisionUnlabeledUuidContainersIsolatesSameFsIdAndUsesUuidOidHiSeed) {
  const int32_t saved_eqs = FLAGS_daos_event_queues;
  FLAGS_daos_event_queues = 1;
  struct RestoreFlags {
    int32_t eqs;
    ~RestoreFlags() { FLAGS_daos_event_queues = eqs; }
  } restore{saved_eqs};

  FakeDaosCluster fake;
  FakeDaosCluster::Current() = &fake;
  const DaosClientOps ops = FakeDaosCluster::MakeOps();
  ScopedDaosClientOps guard(&ops);

  // Two independent MDS clusters allocate the exact same fs_id=10001 on the
  // same DAOS pool: unlabeled UUID creation must never collide, and each
  // container must get its own UUID-derived oid.hi seed.
  DaosOptions mds1_opts;
  mds1_opts.fs_id = 10001;
  mds1_opts.fs_name = "train_fs";
  mds1_opts.pool = "shared_pool";
  mds1_opts.obj_shards = 4;
  mds1_opts.dkey_buckets = 4;
  mds1_opts.verify_container_layout = true;
  mds1_opts.low_power_poll = true;

  DaosOptions mds2_opts = mds1_opts;

  bool created1 = false;
  bool created2 = false;
  ASSERT_TRUE(ProvisionDaosContainerForCreateFs(&mds1_opts, &created1).ok());
  ASSERT_TRUE(ProvisionDaosContainerForCreateFs(&mds2_opts, &created2).ok());
  EXPECT_TRUE(created1);
  EXPECT_TRUE(created2);
  EXPECT_TRUE(mds1_opts.container.empty());
  EXPECT_TRUE(mds2_opts.container.empty());
  EXPECT_EQ(mds1_opts.container_uuid.size(), 36u);
  EXPECT_EQ(mds2_opts.container_uuid.size(), 36u);
  EXPECT_NE(mds1_opts.container_uuid, mds2_opts.container_uuid);
  EXPECT_EQ(fake.cont_create_calls, 2);

  // Verify fixed layout attribute key "dingofs.fs.layout" and mount verification.
  ASSERT_EQ(fake.persisted_cont_attrs[mds1_opts.container_uuid]
                .count(kDaosFsLayoutAttrName),
            1u);
  EXPECT_EQ(fake.persisted_cont_attrs[mds1_opts.container_uuid]
                [kDaosContModeAttrName],
            kDaosContModeExclusive);

  fake.generated_oid_his.clear();
  {
    DaosAccesser acc1(mds1_opts);
    ASSERT_TRUE(acc1.Init());
    const uint32_t expected_seed1 = DeriveDaosContainerOidHiSeed(mds1_opts);
    ASSERT_FALSE(fake.generated_oid_his.empty());
    for (uint64_t hi : fake.generated_oid_his) {
      EXPECT_EQ(hi, expected_seed1);
    }
    ASSERT_TRUE(acc1.Stop());
  }

  fake.generated_oid_his.clear();
  {
    DaosAccesser acc2(mds2_opts);
    ASSERT_TRUE(acc2.Init());
    const uint32_t expected_seed2 = DeriveDaosContainerOidHiSeed(mds2_opts);
    EXPECT_NE(expected_seed2, DeriveDaosContainerOidHiSeed(mds1_opts));
    ASSERT_FALSE(fake.generated_oid_his.empty());
    for (uint64_t hi : fake.generated_oid_his) {
      EXPECT_EQ(hi, expected_seed2);
    }
    ASSERT_TRUE(acc2.Stop());
  }

  // O(1) exclusive container recycle destroys both containers cleanly.
  EXPECT_TRUE(RecycleDaosFsData(mds1_opts).ok());
  EXPECT_TRUE(RecycleDaosFsData(mds2_opts).ok());
  EXPECT_EQ(fake.cont_destroy_calls, 2);
  EXPECT_TRUE(fake.persisted_cont_attrs.empty());
  EXPECT_EQ(fake.busy_violations, 0);
  EXPECT_EQ(fake.init_refs, 0);
  FakeDaosCluster::Current() = nullptr;
}
#endif  // DINGOFS_WITH_LIBDAOS

}  // namespace unit_test
}  // namespace blockaccess
}  // namespace dingofs
