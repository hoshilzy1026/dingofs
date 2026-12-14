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

#ifndef DINGOFS_CLIENT_SN_MOCK_DAOS_TRANSPORT_H_
#define DINGOFS_CLIENT_SN_MOCK_DAOS_TRANSPORT_H_

#include <atomic>
#include <cstdint>
#include <deque>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <tuple>
#include <vector>

#include "blockcache/core/reactor/poller.h"
#include "client/sn/daos_transport.h"

namespace dingofs {
namespace client {
namespace sn {

class MockDaosTransport final : public IDaosTransport {
 public:
  explicit MockDaosTransport(std::string persist_dir = "");
  ~MockDaosTransport() override = default;

  MockDaosTransport(const MockDaosTransport&) = delete;
  MockDaosTransport& operator=(const MockDaosTransport&) = delete;

  int AttachShard(unsigned shard_id, blockcache::Reactor* reactor,
                  PollMode mode) override;
  void DetachShard(unsigned shard_id) override;
  int PrewarmShard(unsigned shard_id) override;

  int SubmitPut(unsigned shard_id, const blockaccess::DaosKeyRoute& route,
                const void* data, uint32_t len, DaosDoneFn cb,
                void* ctx) override;
  int SubmitGetRange(unsigned shard_id, const blockaccess::DaosKeyRoute& route,
                     uint32_t offset, void* buf, uint32_t len, DaosDoneFn cb,
                     void* ctx) override;
  int SubmitPunch(unsigned shard_id, const blockaccess::DaosKeyRoute& route,
                  DaosDoneFn cb, void* ctx) override;

  uint32_t Inflight(unsigned shard_id) const override;

  // Fault and latency injection controls for unit & chaos tests.
  void SetNextDelayUs(uint64_t delay_us);
  void SetKeyDelayUs(const blockaccess::DaosKeyRoute& route, uint64_t delay_us);
  void SetNextError(int rc);
  void SetPrewarmError(int rc);

  size_t BlockCount() const;
  bool Exists(const blockaccess::DaosKeyRoute& route) const;
  uint64_t PollBlockSleeps(unsigned shard_id) const;

 private:
  struct BlockKeyTuple {
    bool use_ec{false};
    size_t shard_index{0};
    uint64_t dkey_u64{0};
    uint64_t akey_u64{0};

    bool operator<(const BlockKeyTuple& o) const {
      return std::tie(use_ec, shard_index, dkey_u64, akey_u64) <
             std::tie(o.use_ec, o.shard_index, o.dkey_u64, o.akey_u64);
    }
  };

  enum class OpKind : uint8_t { kPut, kGet, kPunch };

  struct PendingOp {
    OpKind kind{OpKind::kGet};
    BlockKeyTuple key;
    std::vector<uint8_t> write_data;
    void* read_buf{nullptr};
    uint32_t offset{0};
    uint32_t len{0};
    int injected_rc{0};
    uint64_t ready_ns{0};
    DaosDoneFn cb{nullptr};
    void* ctx{nullptr};
  };

  class MockPoller final : public blockcache::Poller {
   public:
    MockPoller(MockDaosTransport* owner, unsigned shard_id,
               blockcache::Reactor* reactor, PollMode mode);
    ~MockPoller() override;

    bool Poll() override;
    bool PurePoll() override;
    bool TryEnterInterruptMode() override;

    void Enqueue(PendingOp op);
    uint32_t inflight() const {
      return inflight_.load(std::memory_order_acquire);
    }
    uint64_t sleep_count() const {
      return sleep_count_.load(std::memory_order_relaxed);
    }

   private:
    MockDaosTransport* owner_;
    unsigned shard_id_;
    PollMode mode_;
    std::deque<PendingOp> pending_;
    std::atomic<uint32_t> inflight_{0};
    std::atomic<uint64_t> sleep_count_{0};
    blockcache::PollerRegistration reg_;
  };

  static BlockKeyTuple ToTuple(const blockaccess::DaosKeyRoute& route) {
    return BlockKeyTuple{route.use_ec, route.shard_index, route.dkey_u64,
                         route.akey_u64};
  }

  std::string BlockFilePath(const BlockKeyTuple& key) const;
  void ExecuteOp(PendingOp& op, int* out_rc, uint32_t* out_bytes);
  void ConsumeFaults(const BlockKeyTuple& key, uint64_t* delay_us, int* err_rc);
  MockPoller* PollerFor(unsigned shard_id) const;

  std::string persist_dir_;
  mutable std::mutex kv_mu_;
  std::map<BlockKeyTuple, std::vector<uint8_t>> kv_;

  mutable std::mutex ctl_mu_;
  std::vector<std::unique_ptr<MockPoller>> shards_;
  uint64_t next_delay_us_{0};
  int next_error_{0};
  int prewarm_error_{0};
  std::map<BlockKeyTuple, uint64_t> key_delays_us_;
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_MOCK_DAOS_TRANSPORT_H_
