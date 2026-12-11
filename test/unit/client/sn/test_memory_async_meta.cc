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

#include <cerrno>
#include <cstdint>
#include <memory>
#include <vector>

#include "client/sn/memory_async_meta.h"

namespace dingofs {
namespace client {
namespace sn {
namespace {

TEST(MemoryAsyncMetaTest, WriteSliceOrderLengthMaxAndCompactedDedup) {
  MemoryAsyncMeta::Config cfg;
  cfg.chunk_size = 64ULL * 1024 * 1024;
  cfg.compacted_ttl_ms = 180000;
  MemoryAsyncMeta meta(cfg);

  int rc = -1;
  Attr attr{};
  meta.CreateFile(100, 0, [&](int r, const Attr& a) {
    rc = r;
    attr = a;
  });
  ASSERT_EQ(rc, 0);
  EXPECT_EQ(attr.length, 0u);

  // Append slice 2 [0, 4096), then slice 1 [0, 8192) in reversed slice_id order
  // to verify MDS strictly preserves arrival order.
  Slice s2{.id = 20, .pos = 0, .size = 4096, .off = 0, .len = 4096};
  Slice s1{.id = 10, .pos = 0, .size = 8192, .off = 0, .len = 8192};
  uint64_t new_len = 0;
  meta.WriteSlice(100, 0, {s2}, [&](int r, uint64_t, uint64_t len) {
    rc = r;
    new_len = len;
  });
  ASSERT_EQ(rc, 0);
  EXPECT_EQ(new_len, 4096u);

  meta.WriteSlice(100, 0, {s1}, [&](int r, uint64_t, uint64_t len) {
    rc = r;
    new_len = len;
  });
  ASSERT_EQ(rc, 0);
  EXPECT_EQ(new_len, 8192u);

  // Duplicate retry of slice 10 is idempotent.
  meta.WriteSlice(100, 0, {s1}, [&](int r, uint64_t, uint64_t len) {
    rc = r;
    new_len = len;
  });
  ASSERT_EQ(rc, 0);

  std::vector<Slice> read_slices;
  std::vector<SliceId> compacted;
  meta.ReadSlice(100, 0, 0, true,
                 [&](int r, uint64_t, const std::vector<Slice>& sl,
                     const std::vector<SliceId>& comp) {
                   rc = r;
                   read_slices = sl;
                   compacted = comp;
                 });
  ASSERT_EQ(rc, 0);
  ASSERT_EQ(read_slices.size(), 2u);
  EXPECT_EQ(read_slices[0].id, 20u);
  EXPECT_EQ(read_slices[1].id, 10u);

  // Compact slices {20, 10} into merged slice {30}.
  Slice s_merged{.id = 30, .pos = 0, .size = 8192, .off = 0, .len = 8192};
  ASSERT_EQ(meta.CompactChunk(100, 0, {s_merged}), 0);

  // Within 180 s TTL: ReadSlice reports compacted_slices={20, 10} and
  // re-sending slice 20 is deduped cleanly (never resurrects old data).
  meta.AdvanceClockMs(100000);
  meta.WriteSlice(100, 0, {s2}, [&](int r, uint64_t, uint64_t) { rc = r; });
  ASSERT_EQ(rc, 0);
  meta.ReadSlice(100, 0, 0, true,
                 [&](int r, uint64_t, const std::vector<Slice>& sl,
                     const std::vector<SliceId>& comp) {
                   rc = r;
                   read_slices = sl;
                   compacted = comp;
                 });
  ASSERT_EQ(rc, 0);
  ASSERT_EQ(read_slices.size(), 1u);
  EXPECT_EQ(read_slices[0].id, 30u);
  ASSERT_EQ(compacted.size(), 2u);

  // Past 180 s TTL: compacted_slices expires (explaining why client retry
  // deadline <= 60 s + ReadSlice arbitration in §3.4 is mandatory!).
  meta.AdvanceClockMs(80000);
  meta.ReadSlice(100, 0, 0, true,
                 [&](int r, uint64_t, const std::vector<Slice>& sl,
                     const std::vector<SliceId>& comp) {
                   rc = r;
                   read_slices = sl;
                   compacted = comp;
                 });
  EXPECT_TRUE(compacted.empty());
  meta.WriteSlice(100, 0, {s2}, [&](int r, uint64_t, uint64_t) { rc = r; });
  meta.ReadSlice(100, 0, 0, true,
                 [&](int r, uint64_t, const std::vector<Slice>& sl,
                     const std::vector<SliceId>&) {
                   rc = r;
                   read_slices = sl;
                 });
  EXPECT_EQ(read_slices.size(), 2u);
}

TEST(MemoryAsyncMetaTest, TruncateZeroSlicesFlushRollbackFallocateAndQuota) {
  MemoryAsyncMeta::Config cfg;
  cfg.chunk_size = 4096;  // Small chunks to test multi-chunk boundary easily
  cfg.quota_bytes = 20000;
  MemoryAsyncMeta meta(cfg);

  int rc = 0;
  Attr attr{};
  meta.CreateFile(200, 0, [&](int r, const Attr& a) {
    rc = r;
    attr = a;
  });
  ASSERT_EQ(rc, 0);

  // Write chunk 0 [0..4096), chunk 1 [0..4096), chunk 2 [0..2048) -> len=10240.
  meta.WriteSlice(200, 0, {{1, 0, 4096, 0, 4096, false}},
                  [&](int r, uint64_t, uint64_t) { rc = r; });
  ASSERT_EQ(rc, 0);
  meta.WriteSlice(200, 1, {{2, 0, 4096, 0, 4096, false}},
                  [&](int r, uint64_t, uint64_t) { rc = r; });
  ASSERT_EQ(rc, 0);
  meta.WriteSlice(200, 2, {{3, 0, 2048, 0, 2048, false}},
                  [&](int r, uint64_t, uint64_t) { rc = r; });
  ASSERT_EQ(rc, 0);

  // Quota check: +10000 exceeds 20000 -> -EDQUOT.
  meta.WriteSlice(200, 3, {{4, 0, 10000, 0, 10000, false}},
                  [&](int r, uint64_t, uint64_t) { rc = r; });
  EXPECT_EQ(rc, -EDQUOT);

  // FlushFile extends length (B1-3).
  meta.FlushFile(200, 12000, [&](int r, const Attr& a) {
    rc = r;
    attr = a;
  });
  ASSERT_EQ(rc, 0);
  EXPECT_EQ(attr.length, 12000u);

  // RollbackFile resets length (P0-9 / ADR-0003).
  meta.RollbackFile(200, 10240, [&](int r, const Attr& a) {
    rc = r;
    attr = a;
  });
  ASSERT_EQ(rc, 0);
  EXPECT_EQ(attr.length, 10240u);

  // SetAttrSize shrink to 6000 appends zero slices to chunk 1 [1904..4096)
  // and chunk 2 [0..2048).
  meta.SetAttrSize(200, 6000, [&](int r, const Attr& a) {
    rc = r;
    attr = a;
  });
  ASSERT_EQ(rc, 0);
  EXPECT_EQ(attr.length, 6000u);

  std::vector<Slice> c1;
  meta.ReadSlice(200, 1, 0, true,
                 [&](int, uint64_t, const std::vector<Slice>& sl,
                     const std::vector<SliceId>&) { c1 = sl; });
  ASSERT_EQ(c1.size(), 2u);
  EXPECT_TRUE(c1[1].is_zero);
  EXPECT_EQ(c1[1].pos, 1904u);
  EXPECT_EQ(c1[1].len, 2192u);

  // Fallocate kZeroRange extending length to 9000.
  meta.Fallocate(200, FallocateMode::kZeroRange, 7000, 2000,
                 [&](int r, const Attr& a) {
                   rc = r;
                   attr = a;
                 });
  ASSERT_EQ(rc, 0);
  EXPECT_EQ(attr.length, 9000u);

  // Fallocate kPunchHole keeps length 9000.
  meta.Fallocate(200, FallocateMode::kPunchHole, 1000, 500,
                 [&](int r, const Attr& a) {
                   rc = r;
                   attr = a;
                 });
  ASSERT_EQ(rc, 0);
  EXPECT_EQ(attr.length, 9000u);

  // Fallocate kCollapseRange [2048..6144) shifts post-range left by 4096.
  meta.Fallocate(200, FallocateMode::kCollapseRange, 2048, 4096,
                 [&](int r, const Attr& a) {
                   rc = r;
                   attr = a;
                 });
  ASSERT_EQ(rc, 0);
  EXPECT_EQ(attr.length, 9000u - 4096u);
}

TEST(MemoryAsyncMetaTest, FaultInjectionHoldFailUncertainAndQueueDrop) {
  MemoryAsyncMeta::Config cfg;
  cfg.queue_timeout_ms = 2000;
  MemoryAsyncMeta meta(cfg);

  int rc = 0;
  meta.CreateFile(300, 0, [&](int r, const Attr&) { rc = r; });
  ASSERT_EQ(rc, 0);

  // Hold first WriteSlice and let second WriteSlice overtake it -> arrival
  // order determines MDS slice order!
  auto hold1 = meta.HoldNextOp(MemoryAsyncMeta::OpType::kWriteSlice);
  int rc1 = -1, rc2 = -1;
  meta.WriteSlice(300, 0, {{1, 0, 4096, 0, 4096, false}},
                  [&](int r, uint64_t, uint64_t) { rc1 = r; });
  EXPECT_TRUE(hold1->HasArrived());

  meta.WriteSlice(300, 0, {{2, 0, 4096, 0, 4096, false}},
                  [&](int r, uint64_t, uint64_t) { rc2 = r; });
  EXPECT_EQ(rc2, 0);

  hold1->Release();
  EXPECT_EQ(rc1, 0);

  std::vector<Slice> sl;
  meta.ReadSlice(300, 0, 0, true,
                 [&](int, uint64_t, const std::vector<Slice>& s,
                     const std::vector<SliceId>&) { sl = s; });
  ASSERT_EQ(sl.size(), 2u);
  EXPECT_EQ(sl[0].id, 2u);
  EXPECT_EQ(sl[1].id, 1u);

  // FailNextOp does not mutate state.
  meta.FailNextOp(MemoryAsyncMeta::OpType::kSetAttrSize, -EIO);
  Attr attr{};
  meta.SetAttrSize(300, 1024, [&](int r, const Attr&) { rc = r; });
  EXPECT_EQ(rc, -EIO);
  meta.GetAttr(300, [&](int r, const Attr& a) {
    rc = r;
    attr = a;
  });
  EXPECT_EQ(attr.length, 4096u);

  // SetUncertainNextOp mutates state AND returns -ETIMEDOUT (E2 / T28).
  meta.SetUncertainNextOp(MemoryAsyncMeta::OpType::kSetAttrSize, -ETIMEDOUT);
  meta.SetAttrSize(300, 512, [&](int r, const Attr&) { rc = r; });
  EXPECT_EQ(rc, -ETIMEDOUT);
  meta.GetAttr(300, [&](int r, const Attr& a) {
    rc = r;
    attr = a;
  });
  EXPECT_EQ(attr.length, 512u);

  // Queue timeout drop (simulated_delay_ms > queue_timeout_ms): does not mutate.
  meta.SetSimulatedDelayMs(MemoryAsyncMeta::OpType::kWriteSlice, 3000);
  meta.WriteSlice(300, 0, {{99, 0, 4096, 0, 4096, false}},
                  [&](int r, uint64_t, uint64_t) { rc = r; });
  EXPECT_EQ(rc, -ETIMEDOUT);
  meta.SetSimulatedDelayMs(MemoryAsyncMeta::OpType::kWriteSlice, 0);
  meta.ReadSlice(300, 0, 0, true,
                 [&](int, uint64_t, const std::vector<Slice>& s,
                     const std::vector<SliceId>&) { sl = s; });
  for (const auto& entry : sl) {
    EXPECT_NE(entry.id, 99u);
  }
}

}  // namespace
}  // namespace sn
}  // namespace client
}  // namespace dingofs
