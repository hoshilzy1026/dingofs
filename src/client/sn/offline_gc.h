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

#ifndef DINGOFS_CLIENT_SN_OFFLINE_GC_H_
#define DINGOFS_CLIENT_SN_OFFLINE_GC_H_

#include <cstdint>
#include <functional>
#include <unordered_set>
#include <vector>

#include "client/sn/slice_journal.h"
#include "client/sn/types.h"

namespace dingofs {
namespace client {
namespace sn {

inline constexpr uint32_t kSnMdsCodecVersion = 1;

// D6: Read-only scanner interface decoupled from MDS runtime (typically reads
// MDS backend KV MetaCodec::GetSliceRefRange + chunk slices). Bound by
// CodecVersion() to reject version skew (-EPROTO).
class IOfflineMetaScanner {
 public:
  virtual ~IOfflineMetaScanner() = default;

  virtual uint32_t CodecVersion() const = 0;
  virtual int ScanReferencedSlices(std::unordered_set<SliceId>* out_refs,
                                   SliceId* out_alloc_watermark) = 0;
};

// Layer-3 offline two-round mark-and-sweep collector (§5.5 + D6).
class OfflineGc {
 public:
  struct Config {
    uint32_t expected_codec_version{kSnMdsCodecVersion};
    SliceId safety_watermark_margin{1024};
  };

  struct Stats {
    uint64_t round1_candidates{0};
    uint64_t round2_confirmed{0};
    uint64_t punched{0};
    uint64_t skipped_live_journal{0};
    uint64_t skipped_watermark{0};
    uint64_t skipped_race_recheck{0};
  };

  using PunchFn = std::function<int(SliceId slice_id)>;

  explicit OfflineGc(Config cfg);

  int RunTwoRoundSweep(IOfflineMetaScanner* scanner, IJournalStore* journal,
                       const std::vector<SliceId>& daos_present_slices,
                       const PunchFn& punch_fn, Stats* out_stats = nullptr);

 private:
  int CollectOpenJournalRanges(IJournalStore* journal,
                               std::vector<RangeRecord>* out_open);

  Config cfg_;
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_OFFLINE_GC_H_
