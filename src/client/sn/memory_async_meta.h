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

#ifndef DINGOFS_CLIENT_SN_MEMORY_ASYNC_META_H_
#define DINGOFS_CLIENT_SN_MEMORY_ASYNC_META_H_

#include <array>
#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <limits>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "client/sn/async_meta.h"

namespace dingofs {
namespace client {
namespace sn {

class MemoryAsyncMeta final : public IAsyncMeta {
 public:
  enum class OpType : uint8_t {
    kCreateFile = 0,
    kGetAttr = 1,
    kAllocSliceId = 2,
    kReadSlice = 3,
    kWriteSlice = 4,
    kFlushFile = 5,
    kRollbackFile = 6,
    kSetAttrSize = 7,
    kFallocate = 8,
    kLookup = 9,
    kMkdir = 10,
    kCreateNode = 11,
    kUnlink = 12,
    kRmdir = 13,
    kRename = 14,
    kLink = 15,
    kSymlink = 16,
    kReadlink = 17,
    kReaddir = 18,
    kSetAttr = 19,
    kSetXattr = 20,
    kGetXattr = 21,
    kRemoveXattr = 22,
    kListXattr = 23,
    kOpenSession = 24,
    kCloseSession = 25,
  };

  struct Config {
    uint64_t chunk_size{64ULL * 1024 * 1024};
    uint64_t compacted_ttl_ms{180000};
    uint64_t queue_timeout_ms{5000};
    uint64_t quota_bytes{std::numeric_limits<uint64_t>::max()};
  };

  class HeldRpc {
   public:
    bool HasArrived() const;
    bool WaitArrived(uint64_t timeout_ms = 5000) const;
    void Release();
    void FailWithoutApply(int rc);

   private:
    friend class MemoryAsyncMeta;
    mutable std::mutex mu_;
    mutable std::condition_variable cv_;
    bool arrived_{false};
    bool done_{false};
    std::function<void()> exec_fn_;
    std::function<void(int)> cancel_fn_;
  };

  MemoryAsyncMeta();
  explicit MemoryAsyncMeta(Config cfg);
  ~MemoryAsyncMeta() override = default;

  void CreateFile(Ino ino, uint64_t initial_len, MetaAttrCb cb) override;
  void GetAttr(Ino ino, MetaAttrCb cb) override;
  void AllocSliceId(uint32_t count, MetaAllocSliceCb cb) override;
  void ReadSlice(Ino ino, ChunkIdx chunk_idx, uint64_t expected_version,
                 bool bypass_version_cache, MetaReadSliceCb cb) override;
  void WriteSlice(Ino ino, ChunkIdx chunk_idx,
                  const std::vector<Slice>& delta_slices,
                  MetaWriteSliceCb cb) override;
  void FlushFile(Ino ino, uint64_t length, MetaAttrCb cb) override;
  void RollbackFile(Ino ino, uint64_t length, MetaAttrCb cb) override;
  void SetAttrSize(Ino ino, uint64_t new_size, MetaAttrCb cb) override;
  void Fallocate(Ino ino, FallocateMode mode, uint64_t off, uint64_t len,
                 MetaAttrCb cb) override;

  // Extended POSIX namespace & session metadata (Phase 2).
  void Lookup(Ino parent, const std::string& name, MetaAttrCb cb) override;
  void Mkdir(Ino parent, const std::string& name, uint32_t mode, uint32_t uid,
             uint32_t gid, MetaAttrCb cb) override;
  void CreateNode(Ino parent, const std::string& name, uint32_t mode,
                  uint32_t uid, uint32_t gid, bool excl,
                  MetaAttrCb cb) override;
  void Unlink(Ino parent, const std::string& name, MetaVoidCb cb) override;
  void Rmdir(Ino parent, const std::string& name, MetaVoidCb cb) override;
  void Rename(Ino old_parent, const std::string& old_name, Ino new_parent,
              const std::string& new_name, MetaVoidCb cb) override;
  void Link(Ino ino, Ino new_parent, const std::string& new_name,
            MetaAttrCb cb) override;
  void Symlink(Ino parent, const std::string& name, const std::string& target,
               uint32_t uid, uint32_t gid, MetaAttrCb cb) override;
  void Readlink(Ino ino, MetaReadlinkCb cb) override;
  void Readdir(Ino dir, MetaReaddirCb cb) override;
  void SetAttr(Ino ino, const SetAttrReq& req, MetaAttrCb cb) override;
  void SetXattr(Ino ino, const std::string& name, const std::string& val,
                XattrFlags flags, MetaVoidCb cb) override;
  void GetXattr(Ino ino, const std::string& name, MetaXattrGetCb cb) override;
  void RemoveXattr(Ino ino, const std::string& name, MetaVoidCb cb) override;
  void ListXattr(Ino ino, MetaXattrListCb cb) override;
  void OpenSession(Ino ino, uint64_t session_id, MetaVoidCb cb) override;
  void ReattachOpenSession(Ino ino, uint64_t session_id,
                           MetaVoidCb cb) override;
  void CloseSession(Ino ino, uint64_t session_id, MetaVoidCb cb) override;

  // Test & chaos helpers modeling server-side MDS state and faults.
  void AdvanceClockMs(uint64_t delta_ms);
  uint64_t NowMs() const;

  void SetQuotaBytes(uint64_t quota_bytes);
  uint64_t UsedBytes() const;
  bool HasInodeForTest(Ino ino) const;

  int CompactChunk(Ino ino, ChunkIdx chunk_idx,
                   std::vector<Slice> merged_slices);

  std::shared_ptr<HeldRpc> HoldNextOp(OpType op);
  void FailNextOp(OpType op, int rc);
  void SetUncertainNextOp(OpType op, int rc = -ETIMEDOUT);
  void SetSimulatedDelayMs(OpType op, uint64_t delay_ms);

 private:
  struct CompactedEntry {
    SliceId id{0};
    uint64_t expiry_ms{0};
  };

  struct ChunkState {
    uint64_t version{1};
    std::vector<Slice> slices;
    std::unordered_set<SliceId> slice_id_set;
    std::vector<CompactedEntry> compacted_slices;
  };

  struct InodeState {
    Attr attr;
    Ino parent_ino{kRootIno};
    bool auto_created_root{false};
    uint64_t file_bytes{0};
    std::map<ChunkIdx, ChunkState> chunks;
    std::map<std::string, DirEntry> children;
    std::string symlink_target;
    std::map<std::string, std::string> xattrs;
    std::unordered_set<uint64_t> open_sessions;
  };

  struct FaultRule {
    std::deque<std::shared_ptr<HeldRpc>> hold_queue;
    std::deque<int> fail_queue;
    std::deque<int> uncertain_queue;
    uint64_t simulated_delay_ms{0};
  };

  void PurgeExpiredCompactedLocked(ChunkState* chunk);
  bool HasSliceIdLocked(const ChunkState& chunk, SliceId id) const;
  void AppendZeroSlicesLocked(InodeState* inode, uint64_t start, uint64_t end);
  void CollapseRangeLocked(InodeState* inode, uint64_t off, uint64_t len);
  void DispatchOrHold(OpType op, std::function<void(int forced_rc)> run_fn,
                      std::function<void(int rc)> err_cb);

  static constexpr size_t kInodeBuckets = 64;
  struct alignas(64) InodeBucket {
    mutable std::mutex mu;
    std::unordered_map<Ino, InodeState> inodes;
  };

  InodeBucket& BucketFor(Ino ino) {
    return buckets_[ino & (kInodeBuckets - 1)];
  }
  const InodeBucket& BucketFor(Ino ino) const {
    return buckets_[ino & (kInodeBuckets - 1)];
  }
  InodeState* FindInodeLocked(Ino ino);
  void ReleaseInodeQuotaLocked(const InodeState& st);
  int TryReserveQuota(uint64_t add_bytes);

  Config cfg_;
  std::atomic<uint64_t> quota_bytes_;
  std::atomic<uint64_t> now_ms_{1000};
  std::atomic<SliceId> next_slice_id_{1};
  std::atomic<Ino> next_ino_{100000};
  std::atomic<uint64_t> used_bytes_{0};
  std::atomic<bool> has_faults_{false};
  std::array<InodeBucket, kInodeBuckets> buckets_;
  mutable std::mutex mu_;
  std::map<OpType, FaultRule> faults_;
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_MEMORY_ASYNC_META_H_
