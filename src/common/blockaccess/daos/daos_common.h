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

#ifndef DINGOFS_COMMON_BLOCK_ACCESS_DAOS_COMMON_H_
#define DINGOFS_COMMON_BLOCK_ACCESS_DAOS_COMMON_H_

#include <cstddef>
#include <cstdint>
#include <string>
#include <string_view>

#include <gflags/gflags_declare.h>

namespace dingofs {
namespace blockaccess {

// Pool and container accept either UUID strings or labels. When pool_uuid /
// container_uuid are populated by MDS CreateFs, EffectivePool() /
// EffectiveContainer() prefer UUIDs so administrative label renames or ABA
// container re-creations never break or silently corrupt mounted clients.
struct DaosOptions {
  std::string pool;
  std::string pool_uuid;
  std::string container;
  std::string container_uuid;
  std::string sys;
  std::string oclass;  // standalone benchmark single-oclass override

  // Production DingoFS filesystem layout mode (enabled by default so every
  // caller fails closed unless raw benchmark mode explicitly opts out via
  // use_fs_layout = false in block_access_bench). When true, DaosAccesser
  // requires fs_id > 0, ignores all layout gflags, and strictly uses the
  // per-FS addressing fields below.
  bool use_fs_layout{true};
  bool verify_container_layout{true};
  bool low_power_poll{false};  // true for background GC workers

  uint32_t fs_id{0};
  std::string fs_name;
  bool exclusive_container{true};
  uint32_t layout_version{1};
  std::string otype{"DAOS_OT_MULTI_UINT64"};
  uint32_t obj_shards{1024};
  uint32_t dkey_buckets{64};
  std::string rp_oclass{"RP_2G1"};
  std::string ec_oclass{"EC_2P1G1"};
  uint32_t ec_cell_sz{65536};
  uint32_t full_stripe_bytes{262144};

  // Container properties for exclusive container creation & audit
  uint32_t rd_fac{1};
  uint32_t rd_lvl{2};
  std::string csum{"crc32"};
  uint32_t csum_chunk_size{32768};
  bool csum_server_verify{true};

  std::string EffectivePool() const {
    return !pool_uuid.empty() ? pool_uuid : pool;
  }

  std::string EffectiveContainer() const {
    return !container_uuid.empty() ? container_uuid : container;
  }
};

struct DaosPoolSpaceInfo {
  uint64_t scm_total_bytes{0};
  uint64_t scm_free_bytes{0};
  uint64_t nvme_total_bytes{0};
  uint64_t nvme_free_bytes{0};
  uint32_t total_targets{0};
  uint32_t disabled_targets{0};
  bool rebuild_busy{false};
  int32_t rebuild_status{0};
};

// Container User Attribute keys written by CreateFs and checked by MountFs/GC.
inline constexpr char kDaosContModeAttrName[] = "dingofs.container.mode";
inline constexpr char kDaosContModeExclusive[] = "exclusive";
inline constexpr char kDaosContModeShared[] = "shared";
inline constexpr char kDaosFsLayoutAttrName[] = "dingofs.fs.layout";

std::string DaosFsLayoutAttrName(uint32_t fs_id = 0);
std::string LegacyDaosFsLayoutAttrName(uint32_t fs_id);

// Deterministically derive the non-zero 32-bit user domain of oid.hi from
// container_uuid (lowercased ASCII hashed with fixed-seed MurmurHash3_128;
// falls back to EffectiveContainer() when container_uuid is unset in unit
// tests). Ensures cross-container JumpMap de-skewing without relying on fs_id.
uint32_t DeriveDaosContainerOidHiSeed(const DaosOptions& opts);

// Parse EC data cell count k and parity cell count p from "EC_<k>P<p>G..."
// (returns 0 if not EC).
uint32_t ParseDaosEcDataCells(const std::string& ec_oclass);
uint32_t ParseDaosEcParityCells(const std::string& ec_oclass);

// Parse replica count r from "RP_<r>G..." or "S*" (returns 1 for S*, r for
// RP_<r>G..., 0 if unrecognized).
uint32_t ParseDaosRpReplicas(const std::string& rp_oclass);

// Estimate logical available bytes from DAOS SCM + NVMe pool space, factoring
// EC/RP redundancy efficiency and a 5% SCM emergency watermark reserve.
uint64_t EstimateDaosLogicalFreeBytes(const DaosPoolSpaceInfo& space,
                                      const DaosOptions& opts,
                                      uint64_t fs_block_size);

// 128-bit MurmurHash3 used for deterministic shard & dkey-bucket routing.
void DaosMurmurHash3_128(const void* data, size_t len, uint64_t seed,
                         uint64_t* out_lo, uint64_t* out_hi);

// Parsed DingoFS StoreKey ("blocks/<d1>/<d2>/<id>_<idx>_<sz>" or
// "<id>_<idx>_<sz>"). Domain-separated 64-bit integer akey:
// - Bit 63 == 0: inline [0][43-bit slice_id][20-bit block_index], strictly
//   injective for slice_id < 2^43 and block_index < 2^20;
// - Bit 63 == 1: hashed key for overflow slice_id/index or non-BlockKey keys
//   (e.g. TensorKey), guaranteed disjoint from all inline BlockKeys.
struct ParsedDingoBlockKey {
  uint64_t akey_u64{0};
  uint32_t block_size{0};
  bool has_intrinsic_size{false};
};

ParsedDingoBlockKey ParseDingoBlockKey(std::string_view key,
                                       uint64_t fallback_size = 0);

struct DaosKeyRoute {
  size_t shard_index{0};
  size_t bucket_index{0};
  uint64_t dkey_u64{0};
  uint64_t akey_u64{0};
  bool use_ec{false};
  uint32_t block_size{0};
  bool has_intrinsic_size{false};
};

// Deterministic (OID shard, dkey bucket, 64-bit akey, RP/EC table) routing for
// DingoFS filesystem layout mode (opts must already be normalized).
DaosKeyRoute RouteDaosBlockKey(std::string_view key, uint64_t fallback_size,
                               const DaosOptions& opts);

// Zero-allocation routing helper for hot-path DAOS block I/O.
DaosKeyRoute RouteDaosBlock(uint64_t slice_id, uint32_t block_index,
                            uint32_t block_size, const DaosOptions& opts);

// Fill defaults and validate power-of-two shards/buckets, otype, and stripe
// parameters. Returns true if valid, false with human-readable *err otherwise.
bool NormalizeAndValidateDaosLayout(DaosOptions* opts, std::string* err);

// Serialize / verify dingofs.fs.<fs_id>.layout User Attribute JSON.
std::string SerializeDaosLayoutAttr(const DaosOptions& opts);
bool VerifyDaosLayoutAttrJson(const std::string& json,
                              const DaosOptions& expected,
                              std::string* err);

// Runtime / standalone benchmark tuning flags.
DECLARE_string(daos_mode);
DECLARE_int32(daos_event_queues);
DECLARE_uint64(daos_array_chunk_size);
DECLARE_bool(daos_put_truncate);
DECLARE_uint32(daos_obj_shards);
DECLARE_bool(daos_poll_busy);
DECLARE_bool(daos_pin_pollers);
DECLARE_bool(daos_profile);
DECLARE_string(daos_dkey_mode);
DECLARE_uint32(daos_dkey_buckets);
DECLARE_string(daos_iod_type);
DECLARE_uint64(daos_dkey_slice_bytes);
DECLARE_string(daos_otype);
DECLARE_string(daos_akey_encoding);
DECLARE_bool(daos_inline_submit);
DECLARE_int32(daos_max_inflight_per_eq);
DECLARE_uint32(daos_stale_reconnect_wait_ms);

}  // namespace blockaccess
}  // namespace dingofs

#endif  // DINGOFS_COMMON_BLOCK_ACCESS_DAOS_COMMON_H_
