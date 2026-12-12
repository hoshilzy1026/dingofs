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

#ifndef DINGOFS_CLIENT_SN_DINGO_MDS_ASYNC_ADAPTER_H_
#define DINGOFS_CLIENT_SN_DINGO_MDS_ASYNC_ADAPTER_H_

#include <atomic>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "brpc/channel.h"
#include "butil/endpoint.h"
#include "client/sn/async_meta.h"
#include "client/sn/mds_lease.h"
#include "client/sn/types.h"
#include "dingofs/error.pb.h"
#include "dingofs/mds.pb.h"

namespace dingofs {
namespace client {
namespace sn {

class ChunkEngine;

// Phase 3 M3.1: Real asynchronous dingo-mds adapter implementing IAsyncMeta over
// bRPC with zero server-side changes:
// - Connect-time SO_LINGER{1,0} + immediate RST on self-fence / kill -9 (E6/D2)
// - Dynamic send-timestamp lease self-fencing + file_session keepalive (E4/E5)
// - Deterministic at-least-once arbitration table (§5.4 + E2 COLLAPSE_RANGE)
class DingoMdsAsyncAdapter final : public IAsyncMeta {
 public:
  struct Config {
    std::vector<std::string> mds_addrs;
    uint32_t fs_id{0};
    std::string fs_name;
    std::string client_id{"sn-client"};
    std::string mountpoint{"/mnt/dingofs_sn"};
    std::string hostname;
    uint32_t client_port{0};

    uint32_t rpc_timeout_ms{5000};
    uint32_t max_uncertain_retries{3};
    uint64_t clock_skew_ms{5000};

    uint64_t mds_offline_period_ms{30000};
    uint64_t self_fence_ms{20000};
    uint64_t safety_margin_ms{5000};
    uint64_t heartbeat_interval_ms{5000};
    uint64_t compacted_slice_ttl_ms{180000};
    uint64_t reconcile_extra_margin_ms{30000};
    bool enable_heartbeat{true};
    bool try_realtime_heartbeat{true};
    int heartbeat_pin_cpu{-1};

    // Optional hooks for D2 3-step recovery journal integration (M3.2).
    std::function<void()> on_self_fence;
    std::function<bool()> on_recover_check_taken_over;
    std::function<void(bool taken_over)> on_recover_invalidate_uncommitted;
    std::function<int()> on_recover_alloc_fresh_range;
    std::function<void(bool taken_over)> on_recover_complete;
  };

  explicit DingoMdsAsyncAdapter(Config cfg);
  ~DingoMdsAsyncAdapter() override;

  DingoMdsAsyncAdapter(const DingoMdsAsyncAdapter&) = delete;
  DingoMdsAsyncAdapter& operator=(const DingoMdsAsyncAdapter&) = delete;

  int Init();
  void Stop();

  void AttachChunkEngine(ChunkEngine* engine);

  int GetFsInfo(pb::mds::FsInfo* out_fs_info);
  int MountFs();
  int UmountFs();
  int Echo(const std::string& msg = "ping");

  // Checks and enforces SO_LINGER{1,0} on active connected MDS socket fds.
  bool VerifySocketLingerEnabled() const;
  size_t ForceResetSockets();

  bool IsSelfFenced() const {
    return self_fenced_.load(std::memory_order_acquire);
  }
  MdsLeaseMonitor* LeaseMonitor() { return lease_monitor_.get(); }
  uint32_t FsId() const { return fs_id_.load(std::memory_order_acquire); }
  uint64_t PartitionEpoch() const {
    return partition_epoch_.load(std::memory_order_acquire);
  }

  // Test helper to inject E24/E29 fence transitions or inspect RPC counts.
  void TriggerSelfFenceForTest();
  int AllocSliceIdWithBypassForRecovery(uint32_t count, SliceId* out_base);

  // IAsyncMeta overrides:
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

  static int MapMdsErrno(pb::error::Errno err);
  static Attr FromPbInode(const pb::mds::Inode& pb_inode);

 private:
  struct EndpointState {
    butil::EndPoint ep;
    brpc::Channel channel;
    bool preinserted{false};
  };

  void FillReqMeta(pb::mds::RequestInfo* info, pb::mds::Context* ctx,
                   uint32_t retry_times);
  std::shared_ptr<EndpointState> PickEndpoint(size_t idx = 0) const;
  std::string MakeSessionIdStr(uint64_t session_id) const;

  void RefreshEpochAsync(std::function<void()> done);

  void AcquireCreateSlot(Ino parent, const std::string& name,
                         std::function<void()> run);
  void ReleaseCreateSlot(Ino parent, const std::string& name);

  void SendHeartbeatAsync(
      const std::map<Ino, std::vector<std::string>>& sessions,
      MdsLeaseMonitor::HeartbeatDoneCb done);

  void DoAllocSliceId(uint32_t count, bool bypass_fence, MetaAllocSliceCb cb);
  void DoCreateNodeAttempt(Ino parent, std::string name, uint32_t mode,
                           uint32_t uid, uint32_t gid, bool excl,
                           uint64_t t0_ns, uint32_t attempt, bool release_slot,
                           MetaAttrCb cb);
  void DoMkdirAttempt(Ino parent, std::string name, uint32_t mode,
                      uint32_t uid, uint32_t gid, uint64_t t0_ns,
                      uint32_t attempt, bool release_slot, MetaAttrCb cb);
  void DoSymlinkAttempt(Ino parent, std::string name, std::string target,
                        uint32_t uid, uint32_t gid, uint64_t t0_ns,
                        uint32_t attempt, bool release_slot, MetaAttrCb cb);
  void DoUnlinkWithTarget(Ino parent, std::string name, bool is_dir,
                          Ino orig_ino, uint32_t attempt, MetaVoidCb cb);
  void DoRenameWithSrc(Ino old_parent, std::string old_name, Ino new_parent,
                       std::string new_name, Ino src_ino, uint32_t attempt,
                       MetaVoidCb cb);
  void DoLinkAttempt(Ino ino, Ino new_parent, std::string new_name,
                     uint32_t attempt, MetaAttrCb cb);
  void DoSetXattrAttempt(Ino ino, std::string name, std::string val,
                         XattrFlags flags, uint32_t attempt, MetaVoidCb cb);
  void DoReaddirPage(Ino dir, std::string last_name,
                     std::vector<DirEntry> acc, MetaReaddirCb cb);
  void DoFlushOrRollback(Ino ino, uint64_t length, bool is_rollback,
                         uint64_t prev_write_len, uint32_t attempt,
                         MetaAttrCb cb);
  void DoSetAttrAttempt(Ino ino, SetAttrReq req, uint32_t attempt,
                        MetaAttrCb cb);
  void DoFallocateSimple(Ino ino, FallocateMode mode, uint64_t off,
                         uint64_t len, uint32_t attempt, MetaAttrCb cb);

  Config cfg_;
  std::string hostname_;
  std::atomic<uint32_t> fs_id_{0};
  std::atomic<uint64_t> partition_epoch_{0};
  std::atomic<uint64_t> seq_gen_{1};
  std::atomic<uint64_t> last_allocated_slice_id_{0};
  std::atomic<bool> initialized_{false};
  std::atomic<bool> stopping_{false};
  std::atomic<bool> self_fenced_{false};
  std::atomic<ChunkEngine*> chunk_engine_{nullptr};

  mutable std::mutex ep_mu_;
  std::vector<std::shared_ptr<EndpointState>> endpoints_;

  std::unique_ptr<MdsLeaseMonitor> lease_monitor_;

  // Local serialization for same-(parent, name) creates (P1 arbitration guard).
  struct CreateQueue {
    bool active{false};
    std::deque<std::function<void()>> waiters;
  };
  std::mutex create_mu_;
  std::map<std::pair<Ino, std::string>, CreateQueue> create_queues_;

  // Tracks last confirmed file length per inode for RollbackFile and
  // COLLAPSE_RANGE E2 arbitration fallback.
  std::mutex len_mu_;
  std::map<Ino, uint64_t> known_lengths_;
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_DINGO_MDS_ASYNC_ADAPTER_H_
