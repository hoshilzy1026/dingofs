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

#include "client/sn/offline_gc.h"

#include <cerrno>
#include <unordered_set>

namespace dingofs {
namespace client {
namespace sn {

namespace {

bool IsInOpenRanges(SliceId sid, const std::vector<RangeRecord>& open_ranges) {
  for (const auto& r : open_ranges) {
    if (r.state == RangeState::kOpen && sid >= r.range_start &&
        sid < r.range_end) {
      return true;
    }
  }
  return false;
}

}  // namespace

OfflineGc::OfflineGc(Config cfg) : cfg_(cfg) {}

int OfflineGc::CollectOpenJournalRanges(IJournalStore* journal,
                                        std::vector<RangeRecord>* out_open) {
  out_open->clear();
  if (journal == nullptr) return 0;

  std::vector<std::string> clients;
  int rc = journal->ListClients(&clients);
  if (rc != 0) return rc;

  for (const auto& cid : clients) {
    std::vector<RangeRecord> ranges;
    rc = journal->ListRanges(cid, &ranges);
    if (rc != 0) return rc;
    for (const auto& r : ranges) {
      if (r.state == RangeState::kOpen) {
        out_open->push_back(r);
      }
    }
  }
  return 0;
}

int OfflineGc::RunTwoRoundSweep(
    IOfflineMetaScanner* scanner, IJournalStore* journal,
    const std::vector<SliceId>& daos_present_slices, const PunchFn& punch_fn,
    Stats* out_stats) {
  if (scanner == nullptr) return -EINVAL;
  if (scanner->CodecVersion() != cfg_.expected_codec_version) {
    // D6: Refuse to sweep on MetaCodec version skew.
    return -EPROTO;
  }

  Stats st;

  // Round 1: Collect MDS refs, slice_id watermark, and live OPEN journal ranges.
  std::unordered_set<SliceId> refs1;
  SliceId wm1 = 0;
  int rc = scanner->ScanReferencedSlices(&refs1, &wm1);
  if (rc != 0) return rc;

  std::vector<RangeRecord> open1;
  rc = CollectOpenJournalRanges(journal, &open1);
  if (rc != 0) return rc;

  const SliceId safe_hi1 =
      (wm1 > cfg_.safety_watermark_margin) ? (wm1 - cfg_.safety_watermark_margin)
                                           : 0;

  std::unordered_set<SliceId> cand1;
  for (SliceId sid : daos_present_slices) {
    if (sid == 0) continue;
    if (sid >= safe_hi1) {
      ++st.skipped_watermark;
      continue;
    }
    if (IsInOpenRanges(sid, open1)) {
      ++st.skipped_live_journal;
      continue;
    }
    if (refs1.count(sid) == 0) {
      cand1.insert(sid);
    }
  }
  st.round1_candidates = cand1.size();

  // Round 2: Re-scan to protect against concurrent CopyFileRange ref transfer
  // (ref removed from src inode then added to dst inode across scan window).
  std::unordered_set<SliceId> refs2;
  SliceId wm2 = 0;
  rc = scanner->ScanReferencedSlices(&refs2, &wm2);
  if (rc != 0) return rc;

  std::vector<RangeRecord> open2;
  rc = CollectOpenJournalRanges(journal, &open2);
  if (rc != 0) return rc;

  const SliceId safe_hi2 =
      (wm2 > cfg_.safety_watermark_margin) ? (wm2 - cfg_.safety_watermark_margin)
                                           : 0;

  std::vector<SliceId> confirmed;
  for (SliceId sid : cand1) {
    if (sid >= safe_hi2 || IsInOpenRanges(sid, open2) || refs2.count(sid) != 0) {
      ++st.skipped_race_recheck;
      continue;
    }
    confirmed.push_back(sid);
  }
  st.round2_confirmed = confirmed.size();

  for (SliceId sid : confirmed) {
    if (punch_fn) {
      const int prc = punch_fn(sid);
      if (prc < 0) return prc;
      if (prc > 0) ++st.punched;
    }
  }

  if (out_stats != nullptr) *out_stats = st;
  return 0;
}

}  // namespace sn
}  // namespace client
}  // namespace dingofs
