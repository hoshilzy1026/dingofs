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

#include <cstdint>
#include <string>

#include "common/blockaccess/daos/daos_common.h"

namespace dingofs {
namespace client {
namespace sn {
namespace {

using blockaccess::DaosKeyRoute;
using blockaccess::DaosOptions;
using blockaccess::NormalizeAndValidateDaosLayout;
using blockaccess::RouteDaosBlock;
using blockaccess::RouteDaosBlockKey;

TEST(DaosRouteGoldenTest, ZeroAllocRouteMatchesStringRouteKey) {
  DaosOptions opts;
  opts.pool = "tank";
  opts.fs_id = 7;
  std::string err;
  ASSERT_TRUE(NormalizeAndValidateDaosLayout(&opts, &err)) << err;

  struct Case {
    uint64_t slice_id;
    uint32_t block_idx;
    uint32_t block_size;
    bool expect_ec;
    bool expect_overflow;
  };

  const Case cases[] = {
      {0ULL, 0U, 4096U, false, false},
      {1ULL, 0U, 262143U, false, false},
      {1ULL, 0U, 262144U, true, false},
      {123456789ULL, 3U, 4194304U, true, false},
      {(1ULL << 43) - 1, (1U << 20) - 1, 262144U, true, false},
      {1ULL << 43, 0U, 4194304U, true, true},
      {42ULL, 1U << 20, 4096U, false, true},
  };

  for (const auto& c : cases) {
    const std::string key = "blocks/0/0/" + std::to_string(c.slice_id) + "_" +
                            std::to_string(c.block_idx) + "_" +
                            std::to_string(c.block_size);
    const DaosKeyRoute r_str = RouteDaosBlockKey(key, 0, opts);
    const DaosKeyRoute r_fast =
        RouteDaosBlock(c.slice_id, c.block_idx, c.block_size, opts);

    EXPECT_EQ(r_fast.shard_index, r_str.shard_index);
    EXPECT_EQ(r_fast.bucket_index, r_str.bucket_index);
    EXPECT_EQ(r_fast.dkey_u64, r_str.dkey_u64);
    EXPECT_EQ(r_fast.akey_u64, r_str.akey_u64);
    EXPECT_EQ(r_fast.use_ec, r_str.use_ec);
    EXPECT_EQ(r_fast.use_ec, c.expect_ec);
    EXPECT_EQ(r_fast.block_size, c.block_size);
    EXPECT_TRUE(r_fast.has_intrinsic_size);
    EXPECT_LT(r_fast.shard_index, opts.obj_shards);
    EXPECT_LT(r_fast.bucket_index, opts.dkey_buckets);
    if (c.block_size >= 65536U) {
      // >= 64 KiB: independent dkey with high bit set (disjoint from [1..nbuckets]) + akey = 1
      EXPECT_EQ((r_fast.dkey_u64 >> 63), 1ULL);
      EXPECT_EQ(r_fast.akey_u64, 1ULL);
    } else {
      // < 64 KiB: bucketed dkey ([1..nbuckets]) + packed akey
      EXPECT_EQ((r_fast.akey_u64 >> 63) != 0, c.expect_overflow);
      EXPECT_EQ(r_fast.dkey_u64, r_fast.bucket_index + 1);
    }
  }
}

TEST(DaosRouteGoldenTest, InlinePackingAndMurmurLayoutV1Contract) {
  DaosOptions opts;
  opts.pool = "tank";
  std::string err;
  ASSERT_TRUE(NormalizeAndValidateDaosLayout(&opts, &err)) << err;

  // Inline packed id format: [0][43-bit slice_id][20-bit block_index]
  const uint64_t expected_packed = (123456789ULL << 20) | 3ULL;
  // 4 MiB (>= 64 KiB & >= 256 KiB): independent dkey + akey=1 + EC
  const DaosKeyRoute r1 = RouteDaosBlock(123456789ULL, 3U, 4194304U, opts);
  EXPECT_EQ(r1.dkey_u64, (1ULL << 63) | expected_packed);
  EXPECT_EQ(r1.akey_u64, 1ULL);
  EXPECT_TRUE(r1.use_ec);

  // 4 KiB (< 64 KiB): same shard/bucket, bucketed dkey + packed akey + RP
  const DaosKeyRoute r_rp = RouteDaosBlock(123456789ULL, 3U, 4096U, opts);
  EXPECT_EQ(r_rp.shard_index, r1.shard_index);
  EXPECT_EQ(r_rp.bucket_index, r1.bucket_index);
  EXPECT_EQ(r_rp.dkey_u64, r_rp.bucket_index + 1);
  EXPECT_EQ(r_rp.akey_u64, expected_packed);
  EXPECT_FALSE(r_rp.use_ec);

  // Repeatability across invocations.
  const DaosKeyRoute r1_again = RouteDaosBlock(123456789ULL, 3U, 4194304U, opts);
  EXPECT_EQ(r1.shard_index, r1_again.shard_index);
  EXPECT_EQ(r1.bucket_index, r1_again.bucket_index);
}

TEST(DaosRouteGoldenTest, ValidatesEcStripeAlignmentP1_4) {
  // Misaligned EC_4P1G1 with ec_cell_sz=131072 -> k*cell=524288.
  // full_stripe_bytes=262144 MUST fail (would become partial-stripe writes).
  {
    DaosOptions opts;
    opts.pool = "tank";
    opts.ec_oclass = "EC_4P1G1";
    opts.ec_cell_sz = 131072;
    opts.full_stripe_bytes = 262144;
    std::string err;
    EXPECT_FALSE(NormalizeAndValidateDaosLayout(&opts, &err));
    EXPECT_NE(err.find("full_stripe_bytes"), std::string::npos);
  }

  // Non-multiple 768 KiB fails as well.
  {
    DaosOptions opts;
    opts.pool = "tank";
    opts.ec_oclass = "EC_4P1G1";
    opts.ec_cell_sz = 131072;
    opts.full_stripe_bytes = 786432;
    std::string err;
    EXPECT_FALSE(NormalizeAndValidateDaosLayout(&opts, &err));
  }

  // Exact multiple 524288 passes.
  {
    DaosOptions opts;
    opts.pool = "tank";
    opts.ec_oclass = "EC_4P1G1";
    opts.ec_cell_sz = 131072;
    opts.full_stripe_bytes = 524288;
    std::string err;
    EXPECT_TRUE(NormalizeAndValidateDaosLayout(&opts, &err)) << err;
  }

  // full_stripe_bytes=0 auto-computes k * ec_cell_sz = 524288.
  {
    DaosOptions opts;
    opts.pool = "tank";
    opts.ec_oclass = "EC_4P1G1";
    opts.ec_cell_sz = 131072;
    opts.full_stripe_bytes = 0;
    std::string err;
    ASSERT_TRUE(NormalizeAndValidateDaosLayout(&opts, &err)) << err;
    EXPECT_EQ(opts.full_stripe_bytes, 524288u);
  }
}

}  // namespace
}  // namespace sn
}  // namespace client
}  // namespace dingofs
