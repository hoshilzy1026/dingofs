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

#include "client/sn/libdaos_transport.h"

#include <daos.h>
#include <glog/logging.h>

#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstring>
#include <mutex>
#include <vector>

#include "blockcache/core/reactor/poller.h"

namespace dingofs {
namespace client {
namespace sn {

static_assert(kDerNoHdl == DER_NO_HDL, "DER_NO_HDL constant mismatch");
static_assert(kDerNonexist == DER_NONEXIST, "DER_NONEXIST constant mismatch");
static_assert(kDerUnreach == DER_UNREACH, "DER_UNREACH constant mismatch");
static_assert(kDerTimedout == DER_TIMEDOUT, "DER_TIMEDOUT constant mismatch");
static_assert(kDerExcluded == DER_EXCLUDED, "DER_EXCLUDED constant mismatch");
static_assert(kDerStale == DER_STALE, "DER_STALE constant mismatch");
static_assert(kDerCsum == DER_CSUM, "DER_CSUM constant mismatch");

namespace {

std::mutex g_daos_init_mu;
int g_daos_init_refs = 0;

int AcquireDaosEnv() {
  std::lock_guard<std::mutex> lock(g_daos_init_mu);
  if (g_daos_init_refs == 0) {
    const int rc = daos_init();
    if (rc != 0) {
      return rc;
    }
  }
  ++g_daos_init_refs;
  return 0;
}

void ReleaseDaosEnv() {
  std::lock_guard<std::mutex> lock(g_daos_init_mu);
  if (g_daos_init_refs > 0 && --g_daos_init_refs == 0) {
    const int rc = daos_fini();
    if (rc != 0) {
      LOG(WARNING) << "daos_fini failed: " << d_errdesc(rc);
    }
  }
}

}  // namespace

struct LibdaosTransport::Impl {
  bool daos_acquired{false};
  daos_handle_t poh{DAOS_HDL_INVAL};
  daos_handle_t coh{DAOS_HDL_INVAL};
  std::vector<daos_handle_t> rp_ohs;
  std::vector<daos_handle_t> ec_ohs;
  bool has_ec{false};
  std::atomic<uint64_t> handle_rebuilds{0};
};

class LibdaosTransport::DaosEqPoller final : public blockcache::Poller {
 public:
  enum class OpKind : uint8_t { kPut, kGet, kPunch };

  struct OpSlot {
    daos_event_t ev{};
    uint64_t dkey_val{0};
    uint64_t akey_val{0};
    daos_key_t dkey{};
    daos_key_t akey{};
    daos_recx_t recx{};
    daos_iod_t iod{};
    d_sg_list_t sgl{};
    d_iov_t iov{};
    daos_handle_t oh{DAOS_HDL_INVAL};
    OpKind kind{OpKind::kGet};
    uint8_t retries{0};
    uint32_t req_len{0};
    DaosDoneFn cb{nullptr};
    void* ctx{nullptr};
    OpSlot* next_free{nullptr};
  };
  static_assert(offsetof(OpSlot, ev) == 0,
                "daos_event_t must be first member of OpSlot");

  DaosEqPoller(LibdaosTransport* owner, unsigned shard_id,
               blockcache::Reactor* reactor, PollMode mode,
               uint32_t max_inflight)
      : owner_(owner),
        shard_id_(shard_id),
        mode_(mode),
        slots_(max_inflight),
        reg_(*reactor, this) {
    for (uint32_t i = max_inflight; i > 0; --i) {
      slots_[i - 1].next_free = free_head_;
      free_head_ = &slots_[i - 1];
    }
  }

  ~DaosEqPoller() override {
    if (!daos_handle_is_inval(eq_)) {
      // Drain remaining events if closed abruptly.
      while (inflight_.load(std::memory_order_acquire) > 0) {
        daos_event_t* evs[32];
        int n = daos_eq_poll(eq_, 1, 1000, 32, evs);
        if (n < 0) {
          break;
        }
        for (int i = 0; i < n; ++i) {
          CompleteEvent(evs[i], true);
        }
      }
      const int rc = daos_eq_destroy(eq_, DAOS_EQ_DESTROY_FORCE);
      if (rc != 0) {
        LOG(WARNING) << "daos_eq_destroy shard=" << shard_id_
                     << " failed: " << d_errdesc(rc);
      }
      eq_ = DAOS_HDL_INVAL;
    }
  }

  int Init() { return daos_eq_create(&eq_); }

  int Prewarm() {
    if (daos_handle_is_inval(eq_)) {
      return -DER_NO_HDL;
    }
    constexpr int kBatch = 32;
    struct WarmSlot {
      daos_event_t ev{};
      uint64_t dkey_v{1};
      uint64_t akey_v{0};
      daos_key_t dkey{};
      daos_key_t akey{};
      daos_recx_t recx{0, 1};
      daos_iod_t iod{};
      WarmSlot* next_free{nullptr};
    };
    std::vector<WarmSlot> pool(kBatch);
    WarmSlot* free_head = nullptr;
    for (int i = kBatch - 1; i >= 0; --i) {
      pool[i].next_free = free_head;
      free_head = &pool[i];
    }

    int inflight = 0;
    auto drain_one = [&](bool drain_all) -> int {
      while (inflight > (drain_all ? 0 : kBatch - 1)) {
        daos_event_t* done[kBatch];
        int n = daos_eq_poll(eq_, 1, 1000, kBatch, done);
        if (n < 0) return n;
        for (int i = 0; i < n; ++i) {
          auto* ws = reinterpret_cast<WarmSlot*>(done[i]);
          daos_event_fini(&ws->ev);
          ws->next_free = free_head;
          free_head = ws;
          --inflight;
        }
      }
      return 0;
    };

    auto warm_ohs = [&](const std::vector<daos_handle_t>& ohs) -> int {
      for (daos_handle_t oh : ohs) {
        if (daos_handle_is_inval(oh)) continue;
        int drc = drain_one(false);
        if (drc != 0) return drc;
        WarmSlot* ws = free_head;
        free_head = ws->next_free;
        std::memset(&ws->ev, 0, sizeof(ws->ev));
        int rc = daos_event_init(&ws->ev, eq_, nullptr);
        if (rc != 0) {
          ws->next_free = free_head;
          free_head = ws;
          return rc;
        }
        ws->dkey_v = 1;
        ws->akey_v = 0;
        d_iov_set(&ws->dkey, &ws->dkey_v, sizeof(ws->dkey_v));
        d_iov_set(&ws->akey, &ws->akey_v, sizeof(ws->akey_v));
        ws->recx.rx_idx = 0;
        ws->recx.rx_nr = 1;
        ws->iod.iod_name = ws->akey;
        ws->iod.iod_type = DAOS_IOD_ARRAY;
        ws->iod.iod_size = DAOS_REC_ANY;
        ws->iod.iod_flags = 0;
        ws->iod.iod_nr = 1;
        ws->iod.iod_recxs = &ws->recx;
        rc = daos_obj_fetch(oh, DAOS_TX_NONE, 0, &ws->dkey, 1, &ws->iod,
                            nullptr, nullptr, &ws->ev);
        if (rc != 0) {
          daos_event_fini(&ws->ev);
          ws->next_free = free_head;
          free_head = ws;
          return rc;
        }
        ++inflight;
      }
      return 0;
    };

    int rc = warm_ohs(owner_->impl_->rp_ohs);
    if (rc == 0) rc = warm_ohs(owner_->impl_->ec_ohs);
    int drc = drain_one(true);
    return rc != 0 ? rc : drc;
  }

  int SubmitPut(const blockaccess::DaosKeyRoute& route, const void* data,
                uint32_t len, DaosDoneFn cb, void* ctx) {
    OpSlot* slot = AcquireSlot();
    if (slot == nullptr) {
      return -EAGAIN;
    }
    daos_handle_t oh = ResolveOh(route);
    if (daos_handle_is_inval(oh)) {
      ReleaseSlot(slot);
      return -DER_NO_HDL;
    }
    int rc = PrepareCommon(slot, route, OpKind::kPut, 0, len, cb, ctx);
    if (rc != 0) {
      ReleaseSlot(slot);
      return rc;
    }
    d_iov_set(&slot->iov, const_cast<void*>(data), len);
    slot->sgl.sg_nr = 1;
    slot->sgl.sg_nr_out = 0;
    slot->sgl.sg_iovs = &slot->iov;

    slot->oh = oh;
    slot->retries = 0;
    inflight_.fetch_add(1, std::memory_order_release);
    rc = daos_obj_update(oh, DAOS_TX_NONE, 0, &slot->dkey, 1, &slot->iod,
                         &slot->sgl, &slot->ev);
    if (rc != 0) {
      inflight_.fetch_sub(1, std::memory_order_release);
      daos_event_fini(&slot->ev);
      ReleaseSlot(slot);
      return rc;
    }
    return 0;
  }

  int SubmitGetRange(const blockaccess::DaosKeyRoute& route, uint32_t offset,
                     void* buf, uint32_t len, DaosDoneFn cb, void* ctx) {
    OpSlot* slot = AcquireSlot();
    if (slot == nullptr) {
      return -EAGAIN;
    }
    daos_handle_t oh = ResolveOh(route);
    if (daos_handle_is_inval(oh)) {
      ReleaseSlot(slot);
      return -DER_NO_HDL;
    }
    int rc = PrepareCommon(slot, route, OpKind::kGet, offset, len, cb, ctx);
    if (rc != 0) {
      ReleaseSlot(slot);
      return rc;
    }
    d_iov_set(&slot->iov, buf, len);
    slot->sgl.sg_nr = 1;
    slot->sgl.sg_nr_out = 0;
    slot->sgl.sg_iovs = &slot->iov;

    slot->oh = oh;
    slot->retries = 0;
    inflight_.fetch_add(1, std::memory_order_release);
    rc = daos_obj_fetch(oh, DAOS_TX_NONE, 0, &slot->dkey, 1, &slot->iod,
                        &slot->sgl, nullptr, &slot->ev);
    if (rc != 0) {
      inflight_.fetch_sub(1, std::memory_order_release);
      daos_event_fini(&slot->ev);
      ReleaseSlot(slot);
      return rc;
    }
    return 0;
  }

  int SubmitPunch(const blockaccess::DaosKeyRoute& route, DaosDoneFn cb,
                  void* ctx) {
    OpSlot* slot = AcquireSlot();
    if (slot == nullptr) {
      return -EAGAIN;
    }
    daos_handle_t oh = ResolveOh(route);
    if (daos_handle_is_inval(oh)) {
      ReleaseSlot(slot);
      return -DER_NO_HDL;
    }
    int rc = PrepareCommon(slot, route, OpKind::kPunch, 0, 0, cb, ctx);
    if (rc != 0) {
      ReleaseSlot(slot);
      return rc;
    }
    slot->oh = oh;
    slot->retries = 0;
    inflight_.fetch_add(1, std::memory_order_release);
    const bool is_indep_dkey = (slot->dkey_val >> 63) != 0;
    rc = is_indep_dkey
             ? daos_obj_punch_dkeys(oh, DAOS_TX_NONE, 0, 1, &slot->dkey,
                                    &slot->ev)
             : daos_obj_punch_akeys(oh, DAOS_TX_NONE, 0, &slot->dkey, 1,
                                    &slot->akey, &slot->ev);
    if (rc != 0) {
      inflight_.fetch_sub(1, std::memory_order_release);
      daos_event_fini(&slot->ev);
      ReleaseSlot(slot);
      return rc;
    }
    return 0;
  }

  bool Poll() override {
    if (inflight_.load(std::memory_order_acquire) == 0) {
      return false;
    }
    constexpr int kBatch = 32;
    daos_event_t* evs[kBatch];
    int n = daos_eq_poll(eq_, 0, DAOS_EQ_NOWAIT, kBatch, evs);
    if (n == 0 && mode_ == PollMode::kPowerSave &&
        inflight_.load(std::memory_order_acquire) > 0) {
      // B2: Only use >= 1000 us blocking poll; sub-ms truncates to 0 in Mercury.
      n = daos_eq_poll(eq_, 1, 1000, kBatch, evs);
    }
    if (n <= 0) {
      if (n < 0) {
        LOG(ERROR) << "daos_eq_poll shard=" << shard_id_
                   << " failed: " << d_errdesc(n);
      }
      return false;
    }
    for (int i = 0; i < n; ++i) {
      CompleteEvent(evs[i], false);
    }
    return true;
  }

  bool PurePoll() override {
    if (inflight_.load(std::memory_order_acquire) == 0) {
      return false;
    }
    return daos_eq_query(eq_, DAOS_EQR_COMPLETED, 0, nullptr) > 0;
  }

  bool TryEnterInterruptMode() override {
    // N8: Never park on eventfd while DAOS ops are in-flight.
    return inflight_.load(std::memory_order_acquire) == 0;
  }

  uint32_t inflight() const {
    return inflight_.load(std::memory_order_acquire);
  }

 private:
  OpSlot* AcquireSlot() {
    if (free_head_ == nullptr) return nullptr;
    OpSlot* s = free_head_;
    free_head_ = s->next_free;
    s->next_free = nullptr;
    return s;
  }

  void ReleaseSlot(OpSlot* s) {
    s->next_free = free_head_;
    free_head_ = s;
  }

  daos_handle_t ResolveOh(const blockaccess::DaosKeyRoute& route) const {
    const auto& vec = (route.use_ec && owner_->impl_->has_ec)
                          ? owner_->impl_->ec_ohs
                          : owner_->impl_->rp_ohs;
    if (route.shard_index >= vec.size()) {
      return DAOS_HDL_INVAL;
    }
    return vec[route.shard_index];
  }

  int PrepareCommon(OpSlot* slot, const blockaccess::DaosKeyRoute& route,
                    OpKind kind, uint32_t offset, uint32_t len, DaosDoneFn cb,
                    void* ctx) {
    std::memset(&slot->ev, 0, sizeof(slot->ev));
    const int rc = daos_event_init(&slot->ev, eq_, nullptr);
    if (rc != 0) {
      return rc;
    }
    slot->dkey_val = route.dkey_u64;
    slot->akey_val = route.akey_u64;
    d_iov_set(&slot->dkey, &slot->dkey_val, sizeof(slot->dkey_val));
    d_iov_set(&slot->akey, &slot->akey_val, sizeof(slot->akey_val));
    slot->recx.rx_idx = offset;
    slot->recx.rx_nr = len;
    slot->iod.iod_name = slot->akey;
    slot->iod.iod_type = DAOS_IOD_ARRAY;
    slot->iod.iod_size = 1;
    slot->iod.iod_flags = 0;
    slot->iod.iod_nr = 1;
    slot->iod.iod_recxs = &slot->recx;
    slot->kind = kind;
    slot->req_len = len;
    slot->cb = cb;
    slot->ctx = ctx;
    return 0;
  }

  void CompleteEvent(daos_event_t* ev, bool canceled) {
    auto* slot = reinterpret_cast<OpSlot*>(ev);
    int rc = canceled ? -ECANCELED : ev->ev_error;
    static constexpr uint8_t kMaxTransientRetries = 3;
    auto is_transient_daos_err = [](int err) -> bool {
      return err == -DER_TIMEDOUT || err == -DER_UNREACH ||
             err == -DER_EXCLUDED || err == -DER_AGAIN || err == -DER_BUSY ||
             err == -DER_CSUM;
    };
    if (!canceled && is_transient_daos_err(rc) &&
        slot->retries < kMaxTransientRetries &&
        !daos_handle_is_inval(slot->oh)) {
      daos_event_fini(&slot->ev);
      std::memset(&slot->ev, 0, sizeof(slot->ev));
      if (daos_event_init(&slot->ev, eq_, nullptr) == 0) {
        ++slot->retries;
        int rrc = -DER_INVAL;
        if (slot->kind == OpKind::kPut) {
          slot->iod.iod_size = 1;
          rrc = daos_obj_update(slot->oh, DAOS_TX_NONE, 0, &slot->dkey, 1,
                                &slot->iod, &slot->sgl, &slot->ev);
        } else if (slot->kind == OpKind::kGet) {
          slot->iod.iod_size = 1;
          slot->sgl.sg_nr_out = 0;
          rrc = daos_obj_fetch(slot->oh, DAOS_TX_NONE, 0, &slot->dkey, 1,
                               &slot->iod, &slot->sgl, nullptr, &slot->ev);
        } else if (slot->kind == OpKind::kPunch) {
          const bool is_indep_dkey = (slot->dkey_val >> 63) != 0;
          rrc = is_indep_dkey
                    ? daos_obj_punch_dkeys(slot->oh, DAOS_TX_NONE, 0, 1,
                                           &slot->dkey, &slot->ev)
                    : daos_obj_punch_akeys(slot->oh, DAOS_TX_NONE, 0,
                                           &slot->dkey, 1, &slot->akey,
                                           &slot->ev);
        }
        if (rrc == 0) {
          return;
        }
        rc = rrc;
      }
    }
    const daos_size_t actual_sz = slot->iod.iod_size;
    const OpKind kind = slot->kind;
    const uint32_t req_len = slot->req_len;
    const DaosDoneFn cb = slot->cb;
    void* ctx = slot->ctx;

    daos_event_fini(&slot->ev);
    ReleaseSlot(slot);
    inflight_.fetch_sub(1, std::memory_order_release);

    uint32_t bytes = req_len;
    if (kind == OpKind::kGet) {
      if (!canceled && (rc == -DER_NONEXIST ||
                        (rc == 0 && actual_sz == 0 && req_len > 0))) {
        // P0-8: Never zero-fill missing blocks when DAOS returns iod_size == 0.
        rc = kErrBlockMissing;
        bytes = 0;
      } else if (rc != 0) {
        bytes = 0;
      }
    } else if (kind == OpKind::kPunch) {
      if (rc == -DER_NONEXIST) rc = 0;
      bytes = 0;
    } else if (rc != 0) {
      bytes = 0;
    }
    if (cb != nullptr) {
      cb(ctx, rc, bytes);
    }
  }

  LibdaosTransport* owner_;
  unsigned shard_id_;
  PollMode mode_;
  daos_handle_t eq_{DAOS_HDL_INVAL};
  std::vector<OpSlot> slots_;
  OpSlot* free_head_{nullptr};
  std::atomic<uint32_t> inflight_{0};
  blockcache::PollerRegistration reg_;
};

LibdaosTransport::LibdaosTransport(Config cfg)
    : cfg_(std::move(cfg)), impl_(std::make_unique<Impl>()) {}

LibdaosTransport::~LibdaosTransport() { Close(); }

int LibdaosTransport::Init() {
  std::string err;
  if (!blockaccess::NormalizeAndValidateDaosLayout(&cfg_.options, &err)) {
    LOG(ERROR) << "Invalid LibdaosTransport options: " << err;
    return -EINVAL;
  }
  int rc = AcquireDaosEnv();
  if (rc != 0) {
    LOG(ERROR) << "daos_init failed: " << d_errdesc(rc);
    return rc;
  }
  impl_->daos_acquired = true;

  const std::string pool = cfg_.options.EffectivePool();
  const char* sys_c = cfg_.options.sys.empty() ? nullptr : cfg_.options.sys.c_str();
  rc = daos_pool_connect(pool.c_str(), sys_c, DAOS_PC_RW, &impl_->poh, nullptr,
                         nullptr);
  if (rc != 0) {
    LOG(ERROR) << "daos_pool_connect(" << pool << ") failed: " << d_errdesc(rc);
    Close();
    return rc;
  }

  const std::string cont = cfg_.options.EffectiveContainer();
  rc = daos_cont_open(impl_->poh, cont.c_str(), DAOS_COO_RW, &impl_->coh,
                      nullptr, nullptr);
  if (rc != 0) {
    LOG(ERROR) << "daos_cont_open(" << cont << ") failed: " << d_errdesc(rc);
    Close();
    return rc;
  }

  const int rp_cid = daos_oclass_name2id(cfg_.options.rp_oclass.c_str());
  if (rp_cid == OC_UNKNOWN) {
    LOG(ERROR) << "Unknown RP oclass: " << cfg_.options.rp_oclass;
    Close();
    return -EINVAL;
  }
  enum daos_otype_t otype =
      (cfg_.options.otype == "DAOS_OT_MULTI_HASHED") ? DAOS_OT_MULTI_HASHED
                                                     : DAOS_OT_MULTI_UINT64;

  const uint32_t nshards = cfg_.options.obj_shards;
  impl_->rp_ohs.assign(nshards, DAOS_HDL_INVAL);
  for (uint32_t s = 0; s < nshards; ++s) {
    daos_obj_id_t oid{};
    oid.hi = cfg_.options.fs_id;
    oid.lo = static_cast<uint64_t>(s) + 1;
    rc = daos_obj_generate_oid(impl_->coh, &oid, otype,
                               static_cast<daos_oclass_id_t>(rp_cid), 0, 0);
    if (rc != 0) {
      Close();
      return rc;
    }
    rc = daos_obj_open(impl_->coh, oid, DAOS_OO_RW, &impl_->rp_ohs[s], nullptr);
    if (rc != 0) {
      Close();
      return rc;
    }
  }

  if (!cfg_.options.ec_oclass.empty() && cfg_.options.full_stripe_bytes > 0) {
    const int ec_cid = daos_oclass_name2id(cfg_.options.ec_oclass.c_str());
    if (ec_cid == OC_UNKNOWN) {
      LOG(ERROR) << "Unknown EC oclass: " << cfg_.options.ec_oclass;
      Close();
      return -EINVAL;
    }
    impl_->has_ec = true;
    impl_->ec_ohs.assign(nshards, DAOS_HDL_INVAL);
    for (uint32_t s = 0; s < nshards; ++s) {
      daos_obj_id_t oid{};
      oid.hi = cfg_.options.fs_id;
      oid.lo = (1ULL << 32) | (static_cast<uint64_t>(s) + 1);
      rc = daos_obj_generate_oid(impl_->coh, &oid, otype,
                                 static_cast<daos_oclass_id_t>(ec_cid), 0, 0);
      if (rc != 0) {
        Close();
        return rc;
      }
      rc = daos_obj_open(impl_->coh, oid, DAOS_OO_RW, &impl_->ec_ohs[s],
                         nullptr);
      if (rc != 0) {
        Close();
        return rc;
      }
    }
  }
  return 0;
}

void LibdaosTransport::Close() {
  {
    std::lock_guard<std::mutex> lock(shards_mu_);
    shards_.clear();
  }
  for (daos_handle_t& oh : impl_->rp_ohs) {
    if (!daos_handle_is_inval(oh)) {
      daos_obj_close(oh, nullptr);
      oh = DAOS_HDL_INVAL;
    }
  }
  impl_->rp_ohs.clear();
  for (daos_handle_t& oh : impl_->ec_ohs) {
    if (!daos_handle_is_inval(oh)) {
      daos_obj_close(oh, nullptr);
      oh = DAOS_HDL_INVAL;
    }
  }
  impl_->ec_ohs.clear();
  if (!daos_handle_is_inval(impl_->coh)) {
    daos_cont_close(impl_->coh, nullptr);
    impl_->coh = DAOS_HDL_INVAL;
  }
  if (!daos_handle_is_inval(impl_->poh)) {
    daos_pool_disconnect(impl_->poh, nullptr);
    impl_->poh = DAOS_HDL_INVAL;
  }
  if (impl_->daos_acquired) {
    impl_->daos_acquired = false;
    ReleaseDaosEnv();
  }
}

int LibdaosTransport::AttachShard(unsigned shard_id,
                                  blockcache::Reactor* reactor, PollMode mode) {
  auto poller = std::make_unique<DaosEqPoller>(
      this, shard_id, reactor, mode, cfg_.max_inflight_per_shard);
  const int rc = poller->Init();
  if (rc != 0) {
    return rc;
  }
  std::lock_guard<std::mutex> lock(shards_mu_);
  if (shard_id >= shards_.size()) {
    shards_.resize(shard_id + 1);
  }
  shards_[shard_id] = std::move(poller);
  return 0;
}

void LibdaosTransport::DetachShard(unsigned shard_id) {
  std::unique_ptr<DaosEqPoller> victim;
  {
    std::lock_guard<std::mutex> lock(shards_mu_);
    if (shard_id < shards_.size()) {
      victim = std::move(shards_[shard_id]);
    }
  }
  victim.reset();
}

LibdaosTransport::DaosEqPoller* LibdaosTransport::PollerFor(
    unsigned shard_id) const {
  std::lock_guard<std::mutex> lock(shards_mu_);
  if (shard_id >= shards_.size()) {
    return nullptr;
  }
  return shards_[shard_id].get();
}

int LibdaosTransport::PrewarmShard(unsigned shard_id) {
  DaosEqPoller* poller = PollerFor(shard_id);
  if (poller == nullptr) {
    return -ENODEV;
  }
  return poller->Prewarm();
}

int LibdaosTransport::SubmitPut(unsigned shard_id,
                                const blockaccess::DaosKeyRoute& route,
                                const void* data, uint32_t len, DaosDoneFn cb,
                                void* ctx) {
  DaosEqPoller* poller = PollerFor(shard_id);
  return poller != nullptr ? poller->SubmitPut(route, data, len, cb, ctx)
                           : -ENODEV;
}

int LibdaosTransport::SubmitGetRange(unsigned shard_id,
                                     const blockaccess::DaosKeyRoute& route,
                                     uint32_t offset, void* buf, uint32_t len,
                                     DaosDoneFn cb, void* ctx) {
  DaosEqPoller* poller = PollerFor(shard_id);
  return poller != nullptr
             ? poller->SubmitGetRange(route, offset, buf, len, cb, ctx)
             : -ENODEV;
}

int LibdaosTransport::SubmitPunch(unsigned shard_id,
                                  const blockaccess::DaosKeyRoute& route,
                                  DaosDoneFn cb, void* ctx) {
  DaosEqPoller* poller = PollerFor(shard_id);
  return poller != nullptr ? poller->SubmitPunch(route, cb, ctx) : -ENODEV;
}

uint32_t LibdaosTransport::Inflight(unsigned shard_id) const {
  DaosEqPoller* poller = PollerFor(shard_id);
  return poller != nullptr ? poller->inflight() : 0;
}

daos_handle_t LibdaosTransport::ContainerHandle() const {
  return impl_ ? impl_->coh : DAOS_HDL_INVAL;
}

uint64_t LibdaosTransport::HandleRebuildCount() const {
  return impl_ ? impl_->handle_rebuilds.load(std::memory_order_relaxed) : 0;
}

}  // namespace sn
}  // namespace client
}  // namespace dingofs
