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
#include <limits>

#include "client/vfs/metasystem/mds/helper.h"
#include "client/vfs/vfs_meta.h"
#include "dingofs/mds.pb.h"

namespace dingofs {
namespace client {
namespace vfs {
namespace meta {
namespace {

TEST(DaosVfsMetaHelperTest, ConvertsStoreTypeAndDaosLayoutFieldsFaithfully) {
  EXPECT_EQ(Helper::ToStoreType(pb::mds::FsType::DAOS), StoreType::kDaos);
  EXPECT_EQ(StoreType2Str(StoreType::kDaos), "Daos");

  pb::mds::DaosInfo pb_d;
  pb_d.set_sys_name("daos_server");
  pb_d.set_pool("tank");
  pb_d.set_pool_uuid("11111111-2222-3333-4444-555555555555");
  pb_d.set_container("shared_c");
  pb_d.set_container_uuid("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
  pb_d.set_exclusive_container(false);
  pb_d.set_layout_version(1);
  pb_d.set_otype("DAOS_OT_MULTI_UINT64");
  pb_d.set_obj_shards(2048);
  pb_d.set_dkey_buckets(64);
  pb_d.set_rp_oclass("S1");
  pb_d.set_ec_oclass("EC_2P1G1");
  pb_d.set_ec_cell_sz(131072);
  pb_d.set_full_stripe_bytes(262144);
  pb_d.set_rd_fac(0);  // explicit RF:0 preserved
  pb_d.set_rd_lvl(2);
  pb_d.set_csum("crc32");
  pb_d.set_csum_chunk_size(32768);
  pb_d.set_csum_server_verify(false);

  const DaosInfo info = Helper::ToDaosInfo(pb_d);
  EXPECT_EQ(info.sys_name, "daos_server");
  EXPECT_EQ(info.pool, "tank");
  EXPECT_EQ(info.pool_uuid, "11111111-2222-3333-4444-555555555555");
  EXPECT_EQ(info.container, "shared_c");
  EXPECT_EQ(info.container_uuid, "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
  EXPECT_FALSE(info.exclusive_container);
  EXPECT_EQ(info.obj_shards, 2048u);
  EXPECT_EQ(info.dkey_buckets, 64u);
  EXPECT_EQ(info.rp_oclass, "S1");
  EXPECT_EQ(info.ec_oclass, "EC_2P1G1");
  EXPECT_EQ(info.ec_cell_sz, 131072u);
  EXPECT_EQ(info.full_stripe_bytes, 262144u);
  EXPECT_EQ(info.rd_fac, 0u);
  EXPECT_FALSE(info.csum_server_verify);

  // Empty optional fields fall back to safe defaults.
  pb::mds::DaosInfo empty_d;
  empty_d.set_pool("p");
  const DaosInfo def = Helper::ToDaosInfo(empty_d);
  EXPECT_TRUE(def.exclusive_container);
  EXPECT_EQ(def.rd_fac, 1u);
  EXPECT_TRUE(def.csum_server_verify);
  EXPECT_EQ(def.obj_shards, 1024u);
  EXPECT_EQ(def.dkey_buckets, 64u);
}

TEST(DaosVfsMetaHelperTest, ApplyBackendAvailToFsStatCapsQuotaAndHandlesZero) {
  constexpr int64_t kGiB = 1024LL * 1024 * 1024;

  // Case 1: No logical quota (max_bytes = 0) -> reports used + backend_avail.
  {
    FsStat st{};
    st.max_bytes = 0;
    st.used_bytes = 10 * kGiB;
    Helper::ApplyBackendAvailToFsStat(static_cast<uint64_t>(90 * kGiB), &st);
    EXPECT_EQ(st.max_bytes, 100 * kGiB);
  }

  // Case 2: Logical quota (500 GiB) exceeds physical capacity (10 + 40 = 50 GiB)
  // -> capped to 50 GiB.
  {
    FsStat st{};
    st.max_bytes = 500 * kGiB;
    st.used_bytes = 10 * kGiB;
    Helper::ApplyBackendAvailToFsStat(static_cast<uint64_t>(40 * kGiB), &st);
    EXPECT_EQ(st.max_bytes, 50 * kGiB);
  }

  // Case 3: Logical quota (20 GiB) is tighter than physical capacity (100 GiB)
  // -> logical quota wins.
  {
    FsStat st{};
    st.max_bytes = 20 * kGiB;
    st.used_bytes = 5 * kGiB;
    Helper::ApplyBackendAvailToFsStat(static_cast<uint64_t>(95 * kGiB), &st);
    EXPECT_EQ(st.max_bytes, 20 * kGiB);
  }

  // Case 4: Empty FS (used = 0) + 100% full pool (avail = 0) -> clamped to 1
  // byte (so MDSMetaSystem::StatFs never promotes 0 to INT64_MAX = 8 EiB, and
  // integer division by block_size yields 0 free blocks in `df -h`).
  {
    FsStat st{};
    st.max_bytes = 0;
    st.used_bytes = 0;
    Helper::ApplyBackendAvailToFsStat(0ULL, &st);
    EXPECT_EQ(st.max_bytes, 1);
  }

  // Case 5: Extreme uint64 backend_avail_bytes never overflows int64_t.
  {
    FsStat st{};
    st.max_bytes = 0;
    st.used_bytes = 100 * kGiB;
    Helper::ApplyBackendAvailToFsStat(std::numeric_limits<uint64_t>::max(),
                                      &st);
    EXPECT_EQ(st.max_bytes, 1LL << 60);
  }
}

}  // namespace
}  // namespace meta
}  // namespace vfs
}  // namespace client
}  // namespace dingofs
