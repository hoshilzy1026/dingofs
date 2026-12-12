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

#ifndef DINGOFS_CLIENT_SN_SLICE_JOURNAL_H_
#define DINGOFS_CLIENT_SN_SLICE_JOURNAL_H_

#include <atomic>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <set>
#include <string>
#include <unordered_set>
#include <vector>

#include "client/sn/async_meta.h"
#include "client/sn/daos_transport.h"
#include "client/sn/sn_runtime.h"
#include "client/sn/types.h"
#include "common/blockaccess/daos/daos_common.h"

#ifdef DINGOFS_SN_WITH_LIBDAOS
#include <daos.h>
#endif

namespace dingofs {
namespace client {
namespace sn {

enum class RangeState : uint8_t {
  kOpen = 0,
  kClosed = 1,
};

struct OwnerLockRecord {
  std::string lock_owner;
  uint64_t lease_expire_ms{0};
  uint64_t fence_gen{0};
};

struct RangeRecord {
  SliceId range_start{0};
  SliceId range_end{0};
  RangeState state{RangeState::kOpen};
};

struct JournalStats {
  uint64_t tx_restarts{0};
  uint64_t slices_probed{0};
  uint64_t slices_punched{0};
  uint64_t ranges_closed{0};
  uint64_t skipped_referenced{0};
};

// Persistent KV interface backing oid={fs_id, client_journal}, dkey=client_id:
// - akey="owner" -> {lock_owner, lease_expire_ms, fence_gen} (via tx CAS)
// - akey="range:<start>" -> {range_start, range_end, state}
// - akey="ino:<ino>" -> 1 akey per active writable inode (N6)
class IJournalStore {
 public:
  virtual ~IJournalStore() = default;

  virtual int AcquireOwnerLock(const std::string& client_id,
                               const std::string& candidate_owner,
                               uint64_t lease_ms, uint64_t clock_skew_ms,
                               uint64_t now_ms, OwnerLockRecord* out_lock,
                               uint64_t* out_tx_restarts = nullptr) = 0;
  virtual int RenewOwnerLock(const std::string& client_id,
                             const std::string& owner_id,
                             uint64_t new_lease_expire_ms) = 0;
  virtual int ReleaseOwnerLock(const std::string& client_id,
                               const std::string& owner_id) = 0;
  virtual int ReadOwnerLock(const std::string& client_id,
                            OwnerLockRecord* out_lock) = 0;

  virtual int PutRange(const std::string& client_id,
                       const RangeRecord& rec) = 0;
  virtual int ListRanges(const std::string& client_id,
                         std::vector<RangeRecord>* out_ranges) = 0;

  virtual int PutActiveIno(const std::string& client_id, Ino ino) = 0;
  virtual int ListActiveInos(const std::string& client_id,
                             std::vector<Ino>* out_inos) = 0;
  virtual int RemoveActiveIno(const std::string& client_id, Ino ino) = 0;

  virtual int ListClients(std::vector<std::string>* out_clients) = 0;
};

// Thread-safe MVCC journal store simulating daos_tx optimistic concurrency
// (-DER_TX_RESTART retry + lease comparison with clock skew).
class MockJournalStore final : public IJournalStore {
 public:
  void InjectNextTxRestart(uint32_t count);
  void ForceSetOwnerLockForTest(const std::string& client_id,
                                const OwnerLockRecord& rec);

  int AcquireOwnerLock(const std::string& client_id,
                       const std::string& candidate_owner, uint64_t lease_ms,
                       uint64_t clock_skew_ms, uint64_t now_ms,
                       OwnerLockRecord* out_lock,
                       uint64_t* out_tx_restarts = nullptr) override;
  int RenewOwnerLock(const std::string& client_id, const std::string& owner_id,
                     uint64_t new_lease_expire_ms) override;
  int ReleaseOwnerLock(const std::string& client_id,
                       const std::string& owner_id) override;
  int ReadOwnerLock(const std::string& client_id,
                    OwnerLockRecord* out_lock) override;

  int PutRange(const std::string& client_id, const RangeRecord& rec) override;
  int ListRanges(const std::string& client_id,
                 std::vector<RangeRecord>* out_ranges) override;

  int PutActiveIno(const std::string& client_id, Ino ino) override;
  int ListActiveInos(const std::string& client_id,
                     std::vector<Ino>* out_inos) override;
  int RemoveActiveIno(const std::string& client_id, Ino ino) override;

  int ListClients(std::vector<std::string>* out_clients) override;

 private:
  struct ClientEntry {
    bool has_owner{false};
    OwnerLockRecord owner;
    uint64_t owner_ver{0};
    std::map<SliceId, RangeRecord> ranges;
    std::set<Ino> active_inos;
  };

  mutable std::mutex mu_;
  std::map<std::string, ClientEntry> clients_;
  uint32_t injected_tx_restarts_{0};
};

#ifdef DINGOFS_SN_WITH_LIBDAOS
// Real DAOS-backed persistent journal store using daos_tx_open / daos_tx_commit
// on dedicated KV object oid = {fs_id, (2ULL << 32) | 1ULL}.
class LibdaosJournalStore final : public IJournalStore {
 public:
  struct Config {
    daos_handle_t coh{DAOS_HDL_INVAL};
    uint32_t fs_id{1};
    std::string rp_oclass{"RP_2G1"};
    std::string otype{"DAOS_OT_MULTI_HASHED"};
    uint32_t max_tx_retries{16};
  };

  explicit LibdaosJournalStore(Config cfg);
  ~LibdaosJournalStore() override;

  int Init();
  void Close();

  int AcquireOwnerLock(const std::string& client_id,
                       const std::string& candidate_owner, uint64_t lease_ms,
                       uint64_t clock_skew_ms, uint64_t now_ms,
                       OwnerLockRecord* out_lock,
                       uint64_t* out_tx_restarts = nullptr) override;
  int RenewOwnerLock(const std::string& client_id, const std::string& owner_id,
                     uint64_t new_lease_expire_ms) override;
  int ReleaseOwnerLock(const std::string& client_id,
                       const std::string& owner_id) override;
  int ReadOwnerLock(const std::string& client_id,
                    OwnerLockRecord* out_lock) override;

  int PutRange(const std::string& client_id, const RangeRecord& rec) override;
  int ListRanges(const std::string& client_id,
                 std::vector<RangeRecord>* out_ranges) override;

  int PutActiveIno(const std::string& client_id, Ino ino) override;
  int ListActiveInos(const std::string& client_id,
                     std::vector<Ino>* out_inos) override;
  int RemoveActiveIno(const std::string& client_id, Ino ino) override;

  int ListClients(std::vector<std::string>* out_clients) override;

 private:
  int RegisterClient(const std::string& client_id);
  int UpdateSingleValue(daos_handle_t th, const std::string& dkey,
                        const std::string& akey, const std::string& val);
  int FetchSingleValue(daos_handle_t th, const std::string& dkey,
                       const std::string& akey, std::string* out_val);
  int PunchAkey(daos_handle_t th, const std::string& dkey,
                const std::string& akey);
  int ListAkeys(const std::string& dkey, std::vector<std::string>* out_akeys);

  Config cfg_;
  daos_handle_t oh_{DAOS_HDL_INVAL};
  std::mutex clients_mu_;
  std::unordered_set<std::string> registered_clients_;
};
#endif

// Manages active writable inodes and slice-id range rollovers (N6).
class SliceJournalManager {
 public:
  SliceJournalManager(std::string client_id, IJournalStore* store);

  int RecordWritableIno(Ino ino);
  int UnrecordWritableIno(Ino ino);

  // N6: Persists the new OPEN range AND writes all currently active inodes
  // into the journal before returning so long-lived files are never orphaned.
  int OpenNewRange(SliceId start, SliceId end);
  int CloseRange(SliceId start, SliceId end);

  bool WasTakenOverByPeer(const std::string& self_owner_id) const;

 private:
  std::string client_id_;
  IJournalStore* store_;
  mutable std::mutex mu_;
  std::map<Ino, uint32_t> active_ino_refs_;
  std::vector<RangeRecord> open_ranges_;
};

// Layer-2 reconciler implementing D3 quiet-period self-reconcile and E5/D4/E7
// preemptible dead-peer takeover.
class JournalReconciler {
 public:
  struct Config {
    uint64_t chunk_size{64ULL * 1024 * 1024};
    uint32_t block_size{1024U * 1024U};
    uint64_t lock_lease_ms{10000};
    uint64_t lock_clock_skew_ms{2000};
    uint64_t quiet_period_ms{2000};
  };

  // Returns >= 0 number of blocks punched for `slice_id`, or < 0 on error.
  using PunchSliceFn = std::function<int(SliceId slice_id)>;

  JournalReconciler(Config cfg, IJournalStore* store, IAsyncMeta* meta,
                    PunchSliceFn punch_slice);

  int CollectReferencedSlices(const std::vector<Ino>& inos,
                              std::unordered_set<SliceId>* out_refs);

  // D3: Self-reconciliation after daemon restart — waits quiet_period_ms
  // between two reference-collection passes, only punching slices absent in
  // BOTH passes.
  int ReconcileSelfRestart(const std::string& client_id,
                           const std::string& self_owner_id, uint64_t now_ms,
                           JournalStats* out_stats = nullptr);

  // E5 + D4 + E7: Takeover of a dead peer after dynamic reconcile_wait_ms
  // (mds_offline_period_ms + compacted_slice_ttl_ms + extra_margin_ms).
  int ReconcileDeadPeer(const std::string& dead_client_id,
                        const std::string& self_owner_id,
                        uint64_t peer_dead_since_ms, uint64_t now_ms,
                        uint64_t reconcile_wait_ms,
                        JournalStats* out_stats = nullptr);

 private:
  int PunchAndCloseOpenRanges(const std::string& client_id,
                              const std::unordered_set<SliceId>& protected_refs,
                              JournalStats* stats);

  Config cfg_;
  IJournalStore* store_;
  IAsyncMeta* meta_;
  PunchSliceFn punch_slice_;
};

// Helper that probes/punches blocks of `slice_id` in both RP and EC tables
// through SnRuntime shard 0 (valid on both MockDaosTransport & LibdaosTransport).
JournalReconciler::PunchSliceFn MakeTransportPunchSliceFn(
    SnRuntime* runtime, IDaosTransport* transport,
    const blockaccess::DaosOptions& daos_opts, uint64_t chunk_size,
    uint32_t block_size);

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_SLICE_JOURNAL_H_
