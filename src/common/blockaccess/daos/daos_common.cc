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

#include "common/blockaccess/daos/daos_common.h"

#include <algorithm>
#include <cctype>
#include <charconv>
#include <cstdio>
#include <cstring>
#include <limits>
#include <sstream>
#include <string_view>

#include <gflags/gflags.h>

namespace dingofs {
namespace blockaccess {

DEFINE_string(daos_mode, "array",
              "DAOS standalone bench storage mode: 'array', 'sharded_obj', "
              "'indep_array', 'indep_single', 'bucket_array', 'bucket_single'");
DEFINE_int32(daos_event_queues, 4,
             "number of DAOS event queues (one reactor/poller thread and one "
             "CaRT context each)");
DEFINE_int32(daos_max_inflight_per_eq, 512,
             "maximum concurrent inflight DAOS events per event queue before "
             "reactor pauses MPSC dequeue");
DEFINE_uint64(daos_array_chunk_size, 1048576,
              "DAOS array chunk size in bytes; cell size is 1");
DEFINE_bool(daos_put_truncate, false,
            "after a DAOS array write, set_size so a shorter put truncates "
            "the previous object (not needed for immutable DingoFS blocks)");
DEFINE_uint32(daos_obj_shards, 256,
              "number of pre-opened sharded DAOS objects in standalone bench");
DEFINE_bool(daos_poll_busy, true,
            "use DAOS_EQ_NOWAIT polling while ops are inflight (sleeps on "
            "condvar when idle)");
DEFINE_bool(daos_pin_pollers, false,
            "pin DAOS EQ poller threads to CPUs inside the process affinity "
            "mask");
DEFINE_string(daos_dkey_mode, "independent",
              "standalone bench sharded_obj dkey layout: 'independent' or "
              "'bucket'");
DEFINE_uint32(daos_dkey_buckets, 256,
              "number of dkey buckets per shard object in standalone bench");
DEFINE_string(daos_iod_type, "array",
              "standalone bench sharded_obj IOD type: 'array' or 'single'");
DEFINE_uint64(daos_dkey_slice_bytes, 0,
              "max bytes per piece in standalone sharded_obj bench (0 disables "
              "slicing so 1 block = 1 unsplit key)");
DEFINE_bool(daos_profile, false,
            "collect per-layer nanosecond latency breakdown and print on Stop");
DEFINE_string(daos_otype, "multi_hashed",
              "standalone bench sharded_obj DAOS object type");
DEFINE_string(daos_akey_encoding, "string",
              "standalone bench bucket-mode akey encoding");
DEFINE_bool(daos_inline_submit, true,
            "submit DAOS async block requests directly to lock-free DaosAccesser "
            "queues without bouncing through ObjectStorage global threadpool");
DEFINE_uint32(daos_stale_reconnect_wait_ms, 45000,
              "maximum milliseconds an in-flight async DAOS op waits/retries "
              "across stale-handle (-DER_NO_HDL/-DER_EXCLUDED) reconnects "
              "before failing");

namespace {

std::string ToUpperAscii(std::string s) {
  for (char& c : s) {
    c = static_cast<char>(std::toupper(static_cast<unsigned char>(c)));
  }
  return s;
}

std::string ToLowerAscii(std::string s) {
  for (char& c : s) {
    c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  }
  return s;
}

bool IsPowerOfTwoU32(uint32_t v) { return v > 0 && (v & (v - 1)) == 0; }

std::string EscapeJsonString(std::string_view sv) {
  std::string out;
  out.reserve(sv.size() + 4);
  for (char c : sv) {
    if (c == '"' || c == '\\') {
      out.push_back('\\');
    }
    out.push_back(c);
  }
  return out;
}

bool ExtractJsonStringField(std::string_view json, std::string_view key,
                            std::string* out) {
  const std::string needle = "\"" + std::string(key) + "\"";
  size_t pos = json.find(needle);
  if (pos == std::string_view::npos) return false;
  pos = json.find(':', pos + needle.size());
  if (pos == std::string_view::npos) return false;
  pos = json.find('"', pos + 1);
  if (pos == std::string_view::npos) return false;
  ++pos;
  std::string val;
  while (pos < json.size()) {
    char c = json[pos++];
    if (c == '\\' && pos < json.size()) {
      val.push_back(json[pos++]);
    } else if (c == '"') {
      *out = std::move(val);
      return true;
    } else {
      val.push_back(c);
    }
  }
  return false;
}

bool ExtractJsonUintField(std::string_view json, std::string_view key,
                          uint32_t* out) {
  const std::string needle = "\"" + std::string(key) + "\"";
  size_t pos = json.find(needle);
  if (pos == std::string_view::npos) return false;
  pos = json.find(':', pos + needle.size());
  if (pos == std::string_view::npos) return false;
  ++pos;
  while (pos < json.size() &&
         std::isspace(static_cast<unsigned char>(json[pos]))) {
    ++pos;
  }
  size_t end = pos;
  while (end < json.size() &&
         std::isdigit(static_cast<unsigned char>(json[end]))) {
    ++end;
  }
  if (end == pos) return false;
  uint32_t v = 0;
  auto res = std::from_chars(json.data() + pos, json.data() + end, v);
  if (res.ec != std::errc() || res.ptr != json.data() + end) return false;
  *out = v;
  return true;
}

}  // namespace

std::string DaosFsLayoutAttrName(uint32_t /*fs_id*/) {
  return kDaosFsLayoutAttrName;
}

std::string LegacyDaosFsLayoutAttrName(uint32_t fs_id) {
  return "dingofs.fs." + std::to_string(fs_id) + ".layout";
}

uint32_t DeriveDaosContainerOidHiSeed(const DaosOptions& opts) {
  const std::string target = !opts.container_uuid.empty()
                                 ? ToLowerAscii(opts.container_uuid)
                                 : ToLowerAscii(opts.container);
  constexpr uint64_t kOidHiUuidSeed = 0x44414f5355554944ULL;  // "DAOSUUID"
  uint64_t h_lo = 0;
  uint64_t h_hi = 0;
  DaosMurmurHash3_128(target.data(), target.size(), kOidHiUuidSeed, &h_lo,
                      &h_hi);
  const uint32_t seed =
      static_cast<uint32_t>((h_lo ^ (h_lo >> 32)) & 0xFFFFFFFFu);
  return seed != 0 ? seed : 1u;
}

namespace {

inline uint64_t Rotl64(uint64_t x, int8_t r) {
  return (x << r) | (x >> (64 - r));
}

inline uint64_t Fmix64(uint64_t k) {
  k ^= k >> 33;
  k *= 0xff51afd7ed558ccdULL;
  k ^= k >> 33;
  k *= 0xc4ceb9fe1a85ec53ULL;
  k ^= k >> 33;
  return k;
}

template <typename T>
inline bool ParseUintSv(std::string_view sv, T* out) {
  if (sv.empty()) return false;
  const char* begin = sv.data();
  const char* end = begin + sv.size();
  auto [ptr, ec] = std::from_chars(begin, end, *out);
  return ec == std::errc() && ptr == end;
}

uint64_t MulDivU64(uint64_t val, uint64_t num, uint64_t den) {
  if (den == 0 || num == 0) return 0;
  const uint64_t q = val / den;
  const uint64_t r = val % den;
  return q * num + (r * num) / den;
}

}  // namespace

void DaosMurmurHash3_128(const void* data, size_t len, uint64_t seed,
                         uint64_t* out_lo, uint64_t* out_hi) {
  const auto* bytes = static_cast<const uint8_t*>(data);
  const size_t nblocks = len / 16;

  uint64_t h1 = seed;
  uint64_t h2 = seed ^ 0x9e3779b97f4a7c15ULL;

  constexpr uint64_t c1 = 0x87c37b91114253d5ULL;
  constexpr uint64_t c2 = 0x4cf5ad432745937fULL;

  for (size_t i = 0; i < nblocks; ++i) {
    uint64_t k1, k2;
    std::memcpy(&k1, bytes + i * 16, sizeof(k1));
    std::memcpy(&k2, bytes + i * 16 + 8, sizeof(k2));

    k1 *= c1;
    k1 = Rotl64(k1, 31);
    k1 *= c2;
    h1 ^= k1;
    h1 = Rotl64(h1, 27);
    h1 += h2;
    h1 = h1 * 5 + 0x52dce729ULL;

    k2 *= c2;
    k2 = Rotl64(k2, 33);
    k2 *= c1;
    h2 ^= k2;
    h2 = Rotl64(h2, 31);
    h2 += h1;
    h2 = h2 * 5 + 0x38495ab5ULL;
  }

  const uint8_t* tail = bytes + nblocks * 16;
  uint64_t k1 = 0;
  uint64_t k2 = 0;
  switch (len & 15) {
    case 15:
      k2 ^= static_cast<uint64_t>(tail[14]) << 48;
      [[fallthrough]];
    case 14:
      k2 ^= static_cast<uint64_t>(tail[13]) << 40;
      [[fallthrough]];
    case 13:
      k2 ^= static_cast<uint64_t>(tail[12]) << 32;
      [[fallthrough]];
    case 12:
      k2 ^= static_cast<uint64_t>(tail[11]) << 24;
      [[fallthrough]];
    case 11:
      k2 ^= static_cast<uint64_t>(tail[10]) << 16;
      [[fallthrough]];
    case 10:
      k2 ^= static_cast<uint64_t>(tail[9]) << 8;
      [[fallthrough]];
    case 9:
      k2 ^= static_cast<uint64_t>(tail[8]);
      k2 *= c2;
      k2 = Rotl64(k2, 33);
      k2 *= c1;
      h2 ^= k2;
      [[fallthrough]];
    case 8:
      k1 ^= static_cast<uint64_t>(tail[7]) << 56;
      [[fallthrough]];
    case 7:
      k1 ^= static_cast<uint64_t>(tail[6]) << 48;
      [[fallthrough]];
    case 6:
      k1 ^= static_cast<uint64_t>(tail[5]) << 40;
      [[fallthrough]];
    case 5:
      k1 ^= static_cast<uint64_t>(tail[4]) << 32;
      [[fallthrough]];
    case 4:
      k1 ^= static_cast<uint64_t>(tail[3]) << 24;
      [[fallthrough]];
    case 3:
      k1 ^= static_cast<uint64_t>(tail[2]) << 16;
      [[fallthrough]];
    case 2:
      k1 ^= static_cast<uint64_t>(tail[1]) << 8;
      [[fallthrough]];
    case 1:
      k1 ^= static_cast<uint64_t>(tail[0]);
      k1 *= c1;
      k1 = Rotl64(k1, 31);
      k1 *= c2;
      h1 ^= k1;
  }

  h1 ^= static_cast<uint64_t>(len);
  h2 ^= static_cast<uint64_t>(len);
  h1 += h2;
  h2 += h1;
  h1 = Fmix64(h1);
  h2 = Fmix64(h2);
  h1 += h2;
  h2 += h1;

  *out_lo = h1;
  *out_hi = h2;
}

uint32_t ParseDaosEcDataCells(const std::string& ec_oclass) {
  std::string up = ToUpperAscii(ec_oclass);
  if (up.rfind("OC_", 0) == 0) {
    up.erase(0, 3);
  }
  if (up.rfind("EC_", 0) != 0) {
    return 0;
  }
  size_t p_pos = up.find('P', 3);
  if (p_pos == std::string::npos || p_pos == 3) {
    return 0;
  }
  uint32_t k = 0;
  auto res = std::from_chars(up.data() + 3, up.data() + p_pos, k);
  if (res.ec != std::errc() || res.ptr != up.data() + p_pos) {
    return 0;
  }
  return k;
}

uint32_t ParseDaosEcParityCells(const std::string& ec_oclass) {
  std::string up = ToUpperAscii(ec_oclass);
  if (up.rfind("OC_", 0) == 0) {
    up.erase(0, 3);
  }
  if (up.rfind("EC_", 0) != 0) {
    return 0;
  }
  size_t p_pos = up.find('P', 3);
  if (p_pos == std::string::npos || p_pos + 1 >= up.size()) {
    return 0;
  }
  size_t end = p_pos + 1;
  while (end < up.size() && std::isdigit(static_cast<unsigned char>(up[end]))) {
    ++end;
  }
  if (end == p_pos + 1) return 0;
  uint32_t p = 0;
  auto res = std::from_chars(up.data() + p_pos + 1, up.data() + end, p);
  if (res.ec != std::errc() || res.ptr != up.data() + end) {
    return 0;
  }
  return p;
}

uint32_t ParseDaosRpReplicas(const std::string& rp_oclass) {
  std::string up = ToUpperAscii(rp_oclass);
  if (up.rfind("OC_", 0) == 0) {
    up.erase(0, 3);
  }
  if (!up.empty() && up[0] == 'S' &&
      (up == "S1" || up == "S2" || up == "S4" || up == "SX" ||
       std::isdigit(static_cast<unsigned char>(up[1])))) {
    return 1;
  }
  if (up.rfind("RP_", 0) == 0 && up.size() > 3) {
    if (up.rfind("RP_XSF", 0) == 0) return 2;
    size_t end = 3;
    while (end < up.size() &&
           std::isdigit(static_cast<unsigned char>(up[end]))) {
      ++end;
    }
    if (end > 3) {
      uint32_t r = 0;
      auto res = std::from_chars(up.data() + 3, up.data() + end, r);
      if (res.ec == std::errc() && res.ptr == up.data() + end) {
        return r;
      }
    }
  }
  return 0;
}

uint64_t EstimateDaosLogicalFreeBytes(const DaosPoolSpaceInfo& space,
                                      const DaosOptions& opts,
                                      uint64_t fs_block_size) {
  const uint32_t k = ParseDaosEcDataCells(opts.ec_oclass);
  const uint32_t p = ParseDaosEcParityCells(opts.ec_oclass);
  const uint32_t rp = ParseDaosRpReplicas(opts.rp_oclass);
  const uint64_t raw_free =
      space.nvme_total_bytes > 0 ? space.nvme_free_bytes : space.scm_free_bytes;

  uint64_t data_free = 0;
  if (k > 0 && p > 0) {
    data_free = MulDivU64(raw_free, k, static_cast<uint64_t>(k) + p);
  } else if (rp > 0) {
    data_free = raw_free / rp;
  } else {
    data_free = raw_free / (1ULL + std::max<uint32_t>(1U, opts.rd_fac));
  }

  // Reserve 5% SCM emergency cushion; each VOS block record uses ~600 B SCM.
  const uint64_t scm_reserve = space.scm_total_bytes / 20ULL;
  const uint64_t usable_scm = space.scm_free_bytes > scm_reserve
                                  ? (space.scm_free_bytes - scm_reserve)
                                  : 0ULL;
  const uint64_t est_blocks = usable_scm / 600ULL;
  const uint64_t eff_blk = fs_block_size > 0 ? fs_block_size : 4194304ULL;
  const uint64_t est_avg_blk =
      std::max<uint64_t>(65536ULL, std::min<uint64_t>(eff_blk, 262144ULL));
  const uint64_t scm_logical_cap =
      (est_blocks > std::numeric_limits<uint64_t>::max() / est_avg_blk)
          ? std::numeric_limits<uint64_t>::max()
          : (est_blocks * est_avg_blk);
  return std::min(data_free, scm_logical_cap);
}

ParsedDingoBlockKey ParseDingoBlockKey(std::string_view key,
                                       uint64_t fallback_size) {
  const size_t slash = key.rfind('/');
  std::string_view base =
      (slash == std::string_view::npos) ? key : key.substr(slash + 1);
  const size_t u2 = base.rfind('_');
  if (u2 != std::string_view::npos && u2 > 0) {
    std::string_view head = base.substr(0, u2);
    const size_t u1 = head.rfind('_');
    if (u1 != std::string_view::npos && u1 > 0 && head.find('_') == u1) {
      uint64_t slice_id = 0;
      uint32_t block_index = 0;
      uint32_t block_size = 0;
      if (ParseUintSv(head.substr(0, u1), &slice_id) &&
          ParseUintSv(head.substr(u1 + 1), &block_index) &&
          ParseUintSv(base.substr(u2 + 1), &block_size)) {
        constexpr uint32_t kIndexBits = 20;
        constexpr uint64_t kIndexMask = (1ULL << kIndexBits) - 1;
        constexpr uint64_t kMaxInlineSliceId = (1ULL << 43) - 1;
        uint64_t packed = 0;
        if (slice_id <= kMaxInlineSliceId && block_index <= kIndexMask) {
          packed = (slice_id << kIndexBits) |
                   (static_cast<uint64_t>(block_index) & kIndexMask);
        } else {
          uint64_t h1 = 0, h2 = 0;
          DaosMurmurHash3_128(base.data(), base.size(), 0x5536344bULL, &h1,
                              &h2);
          packed = (1ULL << 63) | h1;
        }
        return ParsedDingoBlockKey{packed, block_size, true};
      }
    }
  }

  uint64_t h1 = 0, h2 = 0;
  DaosMurmurHash3_128(key.data(), key.size(), 0x5536344bULL, &h1, &h2);
  const uint64_t packed = (1ULL << 63) | h1;
  const uint32_t sz = static_cast<uint32_t>(
      std::min<uint64_t>(fallback_size, std::numeric_limits<uint32_t>::max()));
  return ParsedDingoBlockKey{packed, sz, false};
}

namespace {

DaosKeyRoute RoutePackedAkey(uint64_t akey_u64, uint32_t block_size,
                             bool has_intrinsic_size, const DaosOptions& opts) {
  uint64_t h1 = 0, h2 = 0;
  DaosMurmurHash3_128(&akey_u64, sizeof(uint64_t), 0x53485244ULL, &h1, &h2);
  const size_t nshards = opts.obj_shards > 0 ? opts.obj_shards : 1024;
  const size_t nbuckets = opts.dkey_buckets > 0 ? opts.dkey_buckets : 64;
  const size_t s_idx = IsPowerOfTwoU32(static_cast<uint32_t>(nshards))
                           ? (static_cast<size_t>(h1) & (nshards - 1))
                           : (static_cast<size_t>(h1) % nshards);
  const size_t b_idx = IsPowerOfTwoU32(static_cast<uint32_t>(nbuckets))
                           ? (static_cast<size_t>(h2) & (nbuckets - 1))
                           : (static_cast<size_t>(h2) % nbuckets);
  const bool has_ec = !opts.ec_oclass.empty() && opts.full_stripe_bytes > 0;
  const bool use_ec =
      has_ec && has_intrinsic_size && (block_size >= opts.full_stripe_bytes);
  // < 64 KiB: bucketed dkey ([1..nbuckets]) + akey = packed block id.
  // >= 64 KiB: independent dkey ((1ULL<<63)|akey_u64, disjoint from buckets) + akey = 1.
  const bool use_indep_dkey = has_intrinsic_size && (block_size >= 65536U);
  const uint64_t dkey_u64 = use_indep_dkey
                                ? ((1ULL << 63) | akey_u64)
                                : (static_cast<uint64_t>(b_idx) + 1);
  const uint64_t final_akey_u64 = use_indep_dkey ? 1ULL : akey_u64;
  return DaosKeyRoute{
      .shard_index = s_idx,
      .bucket_index = b_idx,
      .dkey_u64 = dkey_u64,
      .akey_u64 = final_akey_u64,
      .use_ec = use_ec,
      .block_size = block_size,
      .has_intrinsic_size = has_intrinsic_size,
  };
}

}  // namespace

DaosKeyRoute RouteDaosBlockKey(std::string_view key, uint64_t fallback_size,
                               const DaosOptions& opts) {
  const ParsedDingoBlockKey parsed = ParseDingoBlockKey(key, fallback_size);
  return RoutePackedAkey(parsed.akey_u64, parsed.block_size,
                         parsed.has_intrinsic_size, opts);
}

DaosKeyRoute RouteDaosBlock(uint64_t slice_id, uint32_t block_index,
                            uint32_t block_size, const DaosOptions& opts) {
  constexpr uint32_t kIndexBits = 20;
  constexpr uint64_t kIndexMask = (1ULL << kIndexBits) - 1;
  constexpr uint64_t kMaxInlineSliceId = (1ULL << 43) - 1;
  uint64_t akey_u64 = 0;
  if (slice_id <= kMaxInlineSliceId && block_index <= kIndexMask) {
    akey_u64 = (slice_id << kIndexBits) |
               (static_cast<uint64_t>(block_index) & kIndexMask);
  } else {
    char buf[96];
    const int len = std::snprintf(buf, sizeof(buf), "%llu_%u_%u",
                                  static_cast<unsigned long long>(slice_id),
                                  static_cast<unsigned>(block_index),
                                  static_cast<unsigned>(block_size));
    uint64_t h1 = 0, h2 = 0;
    DaosMurmurHash3_128(buf, static_cast<size_t>(len), 0x5536344bULL, &h1,
                        &h2);
    akey_u64 = (1ULL << 63) | h1;
  }
  return RoutePackedAkey(akey_u64, block_size, /*has_intrinsic_size=*/true,
                         opts);
}

bool NormalizeAndValidateDaosLayout(DaosOptions* opts, std::string* err) {
  auto fail = [&](const std::string& msg) {
    if (err != nullptr) *err = msg;
    return false;
  };
  if (opts == nullptr) return fail("DaosOptions is null");
  if (!opts->exclusive_container) {
    return fail(
        "shared DAOS container mode (exclusive_container=false) is not "
        "supported; 1 FS = 1 exclusive container");
  }
  if (opts->EffectivePool().empty()) {
    return fail("DAOS pool is empty");
  }

  if (opts->layout_version == 0) {
    opts->layout_version = 1;
  }

  std::string up_otype = ToUpperAscii(opts->otype);
  if (up_otype.empty() || up_otype == "MULTI_UINT64" ||
      up_otype == "DAOS_OT_MULTI_UINT64") {
    opts->otype = "DAOS_OT_MULTI_UINT64";
  } else if (up_otype == "MULTI_HASHED" ||
             up_otype == "DAOS_OT_MULTI_HASHED") {
    opts->otype = "DAOS_OT_MULTI_HASHED";
  } else {
    return fail("unsupported DAOS otype: " + opts->otype);
  }

  if (opts->obj_shards == 0) opts->obj_shards = 1024;
  if (!IsPowerOfTwoU32(opts->obj_shards) || opts->obj_shards > 65536) {
    return fail("DAOS obj_shards must be a power of 2 in [1, 65536], got " +
                std::to_string(opts->obj_shards));
  }

  if (opts->dkey_buckets == 0) opts->dkey_buckets = 64;
  if (!IsPowerOfTwoU32(opts->dkey_buckets) || opts->dkey_buckets > 65536) {
    return fail("DAOS dkey_buckets must be a power of 2 in [1, 65536], got " +
                std::to_string(opts->dkey_buckets));
  }

  if (opts->rp_oclass.empty()) {
    opts->rp_oclass = "RP_2G1";
  } else {
    opts->rp_oclass = ToUpperAscii(opts->rp_oclass);
  }

  if (opts->ec_cell_sz == 0) {
    opts->ec_cell_sz = 65536;
  }
  if (opts->ec_cell_sz < 4096 || (opts->ec_cell_sz % 4096) != 0) {
    return fail("DAOS ec_cell_sz must be a multiple of 4096 (>= 4096), got " +
                std::to_string(opts->ec_cell_sz));
  }

  std::string up_ec = ToUpperAscii(opts->ec_oclass);
  if (up_ec == "NONE" || up_ec == "OFF") {
    opts->ec_oclass.clear();
    opts->full_stripe_bytes = 0;
  } else {
    if (up_ec.empty()) {
      up_ec = "EC_2P1G1";
    }
    opts->ec_oclass = up_ec;
    const uint32_t k = ParseDaosEcDataCells(opts->ec_oclass);
    if (k == 0) {
      return fail("invalid DAOS ec_oclass (expected EC_<k>P<p>G... or NONE): " +
                  opts->ec_oclass);
    }
    const uint64_t stripe_unit =
        static_cast<uint64_t>(k) * static_cast<uint64_t>(opts->ec_cell_sz);
    if (stripe_unit == 0 ||
        stripe_unit > std::numeric_limits<uint32_t>::max()) {
      return fail("DAOS EC stripe_unit overflow for k=" + std::to_string(k) +
                  " ec_cell_sz=" + std::to_string(opts->ec_cell_sz));
    }
    if (opts->full_stripe_bytes == 0) {
      opts->full_stripe_bytes =
          (262144ULL >= stripe_unit && (262144ULL % stripe_unit) == 0)
              ? 262144U
              : static_cast<uint32_t>(stripe_unit);
    }
    if (opts->full_stripe_bytes < stripe_unit ||
        (opts->full_stripe_bytes % stripe_unit) != 0) {
      return fail("DAOS full_stripe_bytes (" +
                  std::to_string(opts->full_stripe_bytes) +
                  ") must be a positive multiple of k * ec_cell_sz (" +
                  std::to_string(stripe_unit) + ")");
    }
  }

  if (opts->rd_lvl == 0) {
    opts->rd_lvl = 2;  // DAOS_PROP_CO_REDUN_NODE
  }
  if (opts->rd_fac > 4) {
    return fail("DAOS rd_fac must be in [0, 4], got " +
                std::to_string(opts->rd_fac));
  }

  opts->csum = opts->csum.empty() ? "crc32" : ToLowerAscii(opts->csum);
  if (opts->csum != "off" && opts->csum != "crc16" && opts->csum != "crc32" &&
      opts->csum != "crc64" && opts->csum != "adler32") {
    return fail("unsupported DAOS csum (expected crc32/crc64/crc16/adler32/off): " +
                opts->csum);
  }
  if (opts->csum == "off") {
    opts->csum_server_verify = false;
  }
  if (opts->csum_chunk_size == 0) {
    opts->csum_chunk_size = 32768;
  }
  return true;
}

std::string SerializeDaosLayoutAttr(const DaosOptions& opts) {
  std::ostringstream oss;
  oss << "{"
      << "\"fs_id\":" << opts.fs_id << ","
      << "\"fs_name\":\"" << EscapeJsonString(opts.fs_name) << "\","
      << "\"layout_version\":" << opts.layout_version << ","
      << "\"otype\":\"" << EscapeJsonString(opts.otype) << "\","
      << "\"obj_shards\":" << opts.obj_shards << ","
      << "\"dkey_buckets\":" << opts.dkey_buckets << ","
      << "\"rp_oclass\":\"" << EscapeJsonString(opts.rp_oclass) << "\","
      << "\"ec_oclass\":\"" << EscapeJsonString(opts.ec_oclass) << "\","
      << "\"ec_cell_sz\":" << opts.ec_cell_sz << ","
      << "\"full_stripe_bytes\":" << opts.full_stripe_bytes
      << "}";
  return oss.str();
}

bool VerifyDaosLayoutAttrJson(const std::string& json,
                              const DaosOptions& expected,
                              std::string* err) {
  auto fail = [&](const std::string& msg) {
    if (err != nullptr) *err = msg;
    return false;
  };
  uint32_t fs_id = 0, ver = 0, shards = 0, buckets = 0, cell_sz = 0,
           stripe = 0;
  std::string otype, rp_oc, ec_oc;
  if (!ExtractJsonUintField(json, "fs_id", &fs_id) ||
      !ExtractJsonUintField(json, "layout_version", &ver) ||
      !ExtractJsonStringField(json, "otype", &otype) ||
      !ExtractJsonUintField(json, "obj_shards", &shards) ||
      !ExtractJsonUintField(json, "dkey_buckets", &buckets) ||
      !ExtractJsonStringField(json, "rp_oclass", &rp_oc) ||
      !ExtractJsonStringField(json, "ec_oclass", &ec_oc) ||
      !ExtractJsonUintField(json, "ec_cell_sz", &cell_sz) ||
      !ExtractJsonUintField(json, "full_stripe_bytes", &stripe)) {
    return fail("corrupted container layout attribute JSON: " + json);
  }
  if (expected.fs_id != 0 && fs_id != expected.fs_id) {
    return fail("layout fs_id mismatch: attr=" + std::to_string(fs_id) +
                " vs mds=" + std::to_string(expected.fs_id));
  }
  if (ver != expected.layout_version || otype != expected.otype ||
      shards != expected.obj_shards || buckets != expected.dkey_buckets ||
      rp_oc != expected.rp_oclass || ec_oc != expected.ec_oclass ||
      cell_sz != expected.ec_cell_sz || stripe != expected.full_stripe_bytes) {
    return fail("container layout mismatch between MDS FsInfo and DAOS attr: "
                "attr=" +
                json + " vs mds=" + SerializeDaosLayoutAttr(expected));
  }
  return true;
}

}  // namespace blockaccess
}  // namespace dingofs
