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

#include "client/sn/slice_journal.h"

#include <glog/logging.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <latch>
#include <sstream>
#include <thread>

#include "blockcache/core/runtime/smp.h"

namespace dingofs {
namespace client {
namespace sn {

namespace {

std::string EncodeOwnerLock(const OwnerLockRecord& rec) {
  std::ostringstream oss;
  oss << rec.lease_expire_ms << "|" << rec.fence_gen << "|" << rec.lock_owner;
  return oss.str();
}

bool DecodeOwnerLock(const std::string& val, OwnerLockRecord* out) {
  const size_t p1 = val.find('|');
  if (p1 == std::string::npos) return false;
  const size_t p2 = val.find('|', p1 + 1);
  if (p2 == std::string::npos) return false;
  out->lease_expire_ms = std::strtoull(val.substr(0, p1).c_str(), nullptr, 10);
  out->fence_gen =
      std::strtoull(val.substr(p1 + 1, p2 - p1 - 1).c_str(), nullptr, 10);
  out->lock_owner = val.substr(p2 + 1);
  return true;
}

std::string EncodeRangeRecord(const RangeRecord& rec) {
  std::ostringstream oss;
  oss << rec.range_start << "|" << rec.range_end << "|"
      << static_cast<unsigned>(rec.state);
  return oss.str();
}

bool DecodeRangeRecord(const std::string& val, RangeRecord* out) {
  const size_t p1 = val.find('|');
  if (p1 == std::string::npos) return false;
  const size_t p2 = val.find('|', p1 + 1);
  if (p2 == std::string::npos) return false;
  out->range_start = std::strtoull(val.substr(0, p1).c_str(), nullptr, 10);
  out->range_end =
      std::strtoull(val.substr(p1 + 1, p2 - p1 - 1).c_str(), nullptr, 10);
  const unsigned st =
      static_cast<unsigned>(std::strtoul(val.substr(p2 + 1).c_str(), nullptr, 10));
  out->state = (st == 1) ? RangeState::kClosed : RangeState::kOpen;
  return true;
}

#ifdef DINGOFS_SN_WITH_LIBDAOS
constexpr const char* kClientsDirDkey = "__clients__";
constexpr const char* kOwnerAkey = "owner";
constexpr const char* kRangePrefix = "range:";
constexpr const char* kInoPrefix = "ino:";

std::string RangeAkey(SliceId start) {
  return std::string(kRangePrefix) + std::to_string(start);
}

std::string InoAkey(Ino ino) {
  return std::string(kInoPrefix) + std::to_string(ino);
}
#endif

int RunTransportGet1Byte(SnRuntime* runtime, IDaosTransport* tr,
                         const blockaccess::DaosKeyRoute& route) {
  std::latch done(1);
  int out_rc = -EIO;
  uint8_t byte_buf = 0;
  auto submit_fn = [&]() {
    struct Ctx {
      std::latch* l;
      int* rc;
    };
    auto* c = new Ctx{&done, &out_rc};
    const int src = tr->SubmitGet(
        0, route, &byte_buf, 1,
        +[](void* p, int rc, uint32_t) {
          auto* ctx = static_cast<Ctx*>(p);
          *ctx->rc = rc;
          ctx->l->count_down();
          delete ctx;
        },
        c);
    if (src != 0) {
      out_rc = src;
      done.count_down();
      delete c;
    }
  };
  (void)runtime;
  if (!blockcache::HasReactor()) {
    blockcache::RunOnAndWait(0, [&]() -> blockcache::Future<> {
      submit_fn();
      return blockcache::MakeReadyFuture<>();
    });
  } else {
    (void)blockcache::SubmitTo(0, [&]() -> blockcache::Future<> {
      submit_fn();
      return blockcache::MakeReadyFuture<>();
    });
  }
  done.wait();
  return out_rc;
}

int RunTransportPunch(SnRuntime* runtime, IDaosTransport* tr,
                      const blockaccess::DaosKeyRoute& route) {
  std::latch done(1);
  int out_rc = -EIO;
  auto submit_fn = [&]() {
    struct Ctx {
      std::latch* l;
      int* rc;
    };
    auto* c = new Ctx{&done, &out_rc};
    const int src = tr->SubmitPunch(
        0, route,
        +[](void* p, int rc, uint32_t) {
          auto* ctx = static_cast<Ctx*>(p);
          *ctx->rc = rc;
          ctx->l->count_down();
          delete ctx;
        },
        c);
    if (src != 0) {
      out_rc = src;
      done.count_down();
      delete c;
    }
  };
  (void)runtime;
  if (!blockcache::HasReactor()) {
    blockcache::RunOnAndWait(0, [&]() -> blockcache::Future<> {
      submit_fn();
      return blockcache::MakeReadyFuture<>();
    });
  } else {
    (void)blockcache::SubmitTo(0, [&]() -> blockcache::Future<> {
      submit_fn();
      return blockcache::MakeReadyFuture<>();
    });
  }
  done.wait();
  return out_rc;
}

}  // namespace

// ---------------- MockJournalStore ----------------

void MockJournalStore::InjectNextTxRestart(uint32_t count) {
  std::lock_guard<std::mutex> lock(mu_);
  injected_tx_restarts_ += count;
}

void MockJournalStore::ForceSetOwnerLockForTest(const std::string& client_id,
                                                const OwnerLockRecord& rec) {
  std::lock_guard<std::mutex> lock(mu_);
  auto& ce = clients_[client_id];
  ce.has_owner = true;
  ce.owner = rec;
  ++ce.owner_ver;
}

int MockJournalStore::AcquireOwnerLock(const std::string& client_id,
                                       const std::string& candidate_owner,
                                       uint64_t lease_ms,
                                       uint64_t clock_skew_ms, uint64_t now_ms,
                                       OwnerLockRecord* out_lock,
                                       uint64_t* out_tx_restarts) {
  uint64_t restarts = 0;
  for (int attempt = 0; attempt < 32; ++attempt) {
    OwnerLockRecord snap;
    bool snap_present = false;
    uint64_t snap_ver = 0;
    {
      std::lock_guard<std::mutex> lock(mu_);
      auto& ce = clients_[client_id];
      snap_present = ce.has_owner;
      snap = ce.owner;
      snap_ver = ce.owner_ver;
    }

    if (snap_present && snap.lock_owner != candidate_owner &&
        now_ms <= snap.lease_expire_ms + clock_skew_ms) {
      if (out_tx_restarts != nullptr) *out_tx_restarts += restarts;
      return -EBUSY;
    }

    OwnerLockRecord next;
    next.lock_owner = candidate_owner;
    next.lease_expire_ms = now_ms + lease_ms;
    next.fence_gen = snap_present ? (snap.fence_gen + 1) : 1;

    std::lock_guard<std::mutex> lock(mu_);
    if (injected_tx_restarts_ > 0) {
      --injected_tx_restarts_;
      ++restarts;
      continue;
    }
    auto& ce = clients_[client_id];
    if (ce.owner_ver != snap_ver) {
      ++restarts;
      continue;
    }
    ce.has_owner = true;
    ce.owner = next;
    ++ce.owner_ver;
    if (out_lock != nullptr) *out_lock = next;
    if (out_tx_restarts != nullptr) *out_tx_restarts += restarts;
    return 0;
  }
  if (out_tx_restarts != nullptr) *out_tx_restarts += restarts;
  return -EAGAIN;
}

int MockJournalStore::RenewOwnerLock(const std::string& client_id,
                                     const std::string& owner_id,
                                     uint64_t new_lease_expire_ms) {
  std::lock_guard<std::mutex> lock(mu_);
  auto it = clients_.find(client_id);
  if (it == clients_.end() || !it->second.has_owner) return -ENOENT;
  if (it->second.owner.lock_owner != owner_id) return -EPERM;
  it->second.owner.lease_expire_ms = new_lease_expire_ms;
  ++it->second.owner_ver;
  return 0;
}

int MockJournalStore::ReleaseOwnerLock(const std::string& client_id,
                                       const std::string& owner_id) {
  std::lock_guard<std::mutex> lock(mu_);
  auto it = clients_.find(client_id);
  if (it == clients_.end() || !it->second.has_owner) return 0;
  if (it->second.owner.lock_owner != owner_id) return -EPERM;
  it->second.has_owner = false;
  it->second.owner = OwnerLockRecord{};
  ++it->second.owner_ver;
  return 0;
}

int MockJournalStore::ReadOwnerLock(const std::string& client_id,
                                    OwnerLockRecord* out_lock) {
  std::lock_guard<std::mutex> lock(mu_);
  auto it = clients_.find(client_id);
  if (it == clients_.end() || !it->second.has_owner) return -ENOENT;
  if (out_lock != nullptr) *out_lock = it->second.owner;
  return 0;
}

int MockJournalStore::PutRange(const std::string& client_id,
                               const RangeRecord& rec) {
  std::lock_guard<std::mutex> lock(mu_);
  clients_[client_id].ranges[rec.range_start] = rec;
  return 0;
}

int MockJournalStore::ListRanges(const std::string& client_id,
                                 std::vector<RangeRecord>* out_ranges) {
  std::lock_guard<std::mutex> lock(mu_);
  out_ranges->clear();
  auto it = clients_.find(client_id);
  if (it == clients_.end()) return 0;
  for (const auto& [start, rec] : it->second.ranges) {
    (void)start;
    out_ranges->push_back(rec);
  }
  return 0;
}

int MockJournalStore::PutActiveIno(const std::string& client_id, Ino ino) {
  std::lock_guard<std::mutex> lock(mu_);
  clients_[client_id].active_inos.insert(ino);
  return 0;
}

int MockJournalStore::ListActiveInos(const std::string& client_id,
                                     std::vector<Ino>* out_inos) {
  std::lock_guard<std::mutex> lock(mu_);
  out_inos->clear();
  auto it = clients_.find(client_id);
  if (it == clients_.end()) return 0;
  out_inos->assign(it->second.active_inos.begin(),
                   it->second.active_inos.end());
  return 0;
}

int MockJournalStore::RemoveActiveIno(const std::string& client_id, Ino ino) {
  std::lock_guard<std::mutex> lock(mu_);
  auto it = clients_.find(client_id);
  if (it != clients_.end()) {
    it->second.active_inos.erase(ino);
  }
  return 0;
}

int MockJournalStore::ListClients(std::vector<std::string>* out_clients) {
  std::lock_guard<std::mutex> lock(mu_);
  out_clients->clear();
  for (const auto& [cid, _] : clients_) {
    (void)_;
    out_clients->push_back(cid);
  }
  return 0;
}

// ---------------- LibdaosJournalStore ----------------

#ifdef DINGOFS_SN_WITH_LIBDAOS

LibdaosJournalStore::LibdaosJournalStore(Config cfg) : cfg_(std::move(cfg)) {}

LibdaosJournalStore::~LibdaosJournalStore() { Close(); }

int LibdaosJournalStore::Init() {
  if (daos_handle_is_inval(cfg_.coh)) {
    return -EINVAL;
  }
  if (!daos_handle_is_inval(oh_)) {
    return 0;
  }
  const int cid = daos_oclass_name2id(cfg_.rp_oclass.c_str());
  if (cid == OC_UNKNOWN) {
    return -EINVAL;
  }
  enum daos_otype_t otype = (cfg_.otype == "DAOS_OT_MULTI_HASHED")
                                ? DAOS_OT_MULTI_HASHED
                                : DAOS_OT_MULTI_UINT64;
  daos_obj_id_t oid{};
  oid.hi = cfg_.fs_id;
  oid.lo = (2ULL << 32) | 1ULL;
  int rc = daos_obj_generate_oid(cfg_.coh, &oid, otype,
                                 static_cast<daos_oclass_id_t>(cid), 0, 0);
  if (rc != 0) {
    return rc;
  }
  return daos_obj_open(cfg_.coh, oid, DAOS_OO_RW, &oh_, nullptr);
}

void LibdaosJournalStore::Close() {
  if (!daos_handle_is_inval(oh_)) {
    (void)daos_obj_close(oh_, nullptr);
    oh_ = DAOS_HDL_INVAL;
  }
}

int LibdaosJournalStore::UpdateSingleValue(daos_handle_t th,
                                           const std::string& dkey,
                                           const std::string& akey,
                                           const std::string& val) {
  daos_key_t dk;
  d_iov_set(&dk, const_cast<char*>(dkey.data()), dkey.size());
  daos_iod_t iod{};
  d_iov_set(&iod.iod_name, const_cast<char*>(akey.data()), akey.size());
  iod.iod_type = DAOS_IOD_SINGLE;
  iod.iod_size = val.size();
  iod.iod_nr = 1;
  iod.iod_recxs = nullptr;
  d_iov_t iov;
  d_iov_set(&iov, const_cast<char*>(val.data()), val.size());
  d_sg_list_t sgl{1, 0, &iov};
  return daos_obj_update(oh_, th, 0, &dk, 1, &iod, &sgl, nullptr);
}

int LibdaosJournalStore::FetchSingleValue(daos_handle_t th,
                                          const std::string& dkey,
                                          const std::string& akey,
                                          std::string* out_val) {
  out_val->clear();
  std::string buf(512, '\0');
  for (int pass = 0; pass < 2; ++pass) {
    daos_key_t dk;
    d_iov_set(&dk, const_cast<char*>(dkey.data()), dkey.size());
    daos_iod_t iod{};
    d_iov_set(&iod.iod_name, const_cast<char*>(akey.data()), akey.size());
    iod.iod_type = DAOS_IOD_SINGLE;
    iod.iod_size = DAOS_REC_ANY;
    iod.iod_nr = 1;
    iod.iod_recxs = nullptr;
    d_iov_t iov;
    d_iov_set(&iov, buf.data(), buf.size());
    d_sg_list_t sgl{1, 0, &iov};
    const int rc = daos_obj_fetch(oh_, th, 0, &dk, 1, &iod, &sgl, nullptr,
                                  nullptr);
    if (rc == -DER_REC2BIG && iod.iod_size > buf.size()) {
      buf.resize(iod.iod_size);
      continue;
    }
    if (rc == -DER_NONEXIST) {
      return -ENOENT;
    }
    if (rc != 0) {
      return rc;
    }
    if (iod.iod_size == 0) {
      return -ENOENT;
    }
    out_val->assign(buf.data(), iod.iod_size);
    return 0;
  }
  return -EIO;
}

int LibdaosJournalStore::PunchAkey(daos_handle_t th, const std::string& dkey,
                                   const std::string& akey) {
  daos_key_t dk;
  d_iov_set(&dk, const_cast<char*>(dkey.data()), dkey.size());
  daos_key_t ak;
  d_iov_set(&ak, const_cast<char*>(akey.data()), akey.size());
  const int rc = daos_obj_punch_akeys(oh_, th, 0, &dk, 1, &ak, nullptr);
  return (rc == -DER_NONEXIST) ? 0 : rc;
}

int LibdaosJournalStore::ListAkeys(const std::string& dkey,
                                   std::vector<std::string>* out_akeys) {
  out_akeys->clear();
  daos_key_t dk;
  d_iov_set(&dk, const_cast<char*>(dkey.data()), dkey.size());
  daos_anchor_t anchor{};
  std::vector<char> buf(64 * 1024);
  constexpr uint32_t kMaxNr = 128;
  std::vector<daos_key_desc_t> kds(kMaxNr);

  while (!daos_anchor_is_eof(&anchor)) {
    uint32_t nr = kMaxNr;
    d_iov_t iov;
    d_iov_set(&iov, buf.data(), buf.size());
    d_sg_list_t sgl{1, 0, &iov};
    const int rc = daos_obj_list_akey(oh_, DAOS_TX_NONE, &dk, &nr, kds.data(),
                                      &sgl, &anchor, nullptr);
    if (rc == -DER_KEY2BIG && kds[0].kd_key_len > buf.size()) {
      buf.resize(kds[0].kd_key_len * 2);
      continue;
    }
    if (rc == -DER_NONEXIST) {
      break;
    }
    if (rc != 0) {
      return rc;
    }
    size_t off = 0;
    for (uint32_t i = 0; i < nr; ++i) {
      if (off + kds[i].kd_key_len > buf.size()) break;
      out_akeys->emplace_back(buf.data() + off, kds[i].kd_key_len);
      off += kds[i].kd_key_len;
    }
  }
  return 0;
}

int LibdaosJournalStore::RegisterClient(const std::string& client_id) {
  {
    std::lock_guard<std::mutex> lock(clients_mu_);
    if (registered_clients_.count(client_id) != 0) {
      return 0;
    }
  }
  const int rc = UpdateSingleValue(DAOS_TX_NONE, kClientsDirDkey, client_id, "1");
  if (rc == 0) {
    std::lock_guard<std::mutex> lock(clients_mu_);
    registered_clients_.insert(client_id);
  }
  return rc;
}

int LibdaosJournalStore::AcquireOwnerLock(const std::string& client_id,
                                          const std::string& candidate_owner,
                                          uint64_t lease_ms,
                                          uint64_t clock_skew_ms,
                                          uint64_t now_ms,
                                          OwnerLockRecord* out_lock,
                                          uint64_t* out_tx_restarts) {
  if (daos_handle_is_inval(oh_)) return -ENODEV;
  uint64_t restarts = 0;
  for (uint32_t i = 0; i < cfg_.max_tx_retries; ++i) {
    daos_handle_t th = DAOS_HDL_INVAL;
    int rc = daos_tx_open(cfg_.coh, &th, 0, nullptr);
    if (rc != 0) return rc;

    std::string raw;
    rc = FetchSingleValue(th, client_id, kOwnerAkey, &raw);
    if (rc == -DER_TX_RESTART) {
      (void)daos_tx_close(th, nullptr);
      ++restarts;
      std::this_thread::sleep_for(
          std::chrono::microseconds(250U * (1U + (i & 7U))));
      continue;
    }
    OwnerLockRecord cur;
    bool present = false;
    if (rc == 0) {
      present = DecodeOwnerLock(raw, &cur);
    } else if (rc != -ENOENT) {
      (void)daos_tx_close(th, nullptr);
      if (out_tx_restarts != nullptr) *out_tx_restarts += restarts;
      return rc;
    }

    if (present && cur.lock_owner != candidate_owner &&
        now_ms <= cur.lease_expire_ms + clock_skew_ms) {
      (void)daos_tx_close(th, nullptr);
      if (out_tx_restarts != nullptr) *out_tx_restarts += restarts;
      return -EBUSY;
    }

    OwnerLockRecord next;
    next.lock_owner = candidate_owner;
    next.lease_expire_ms = now_ms + lease_ms;
    next.fence_gen = present ? (cur.fence_gen + 1) : 1;

    rc = UpdateSingleValue(th, client_id, kOwnerAkey, EncodeOwnerLock(next));
    if (rc == 0) {
      rc = daos_tx_commit(th, nullptr);
    }
    (void)daos_tx_close(th, nullptr);

    if (rc == -DER_TX_RESTART) {
      ++restarts;
      std::this_thread::sleep_for(
          std::chrono::microseconds(250U * (1U + (i & 7U))));
      continue;
    }
    if (rc != 0) {
      if (out_tx_restarts != nullptr) *out_tx_restarts += restarts;
      return rc;
    }
    (void)RegisterClient(client_id);
    if (out_lock != nullptr) *out_lock = next;
    if (out_tx_restarts != nullptr) *out_tx_restarts += restarts;
    return 0;
  }
  if (out_tx_restarts != nullptr) *out_tx_restarts += restarts;
  return -EAGAIN;
}

int LibdaosJournalStore::RenewOwnerLock(const std::string& client_id,
                                        const std::string& owner_id,
                                        uint64_t new_lease_expire_ms) {
  if (daos_handle_is_inval(oh_)) return -ENODEV;
  for (uint32_t i = 0; i < cfg_.max_tx_retries; ++i) {
    daos_handle_t th = DAOS_HDL_INVAL;
    int rc = daos_tx_open(cfg_.coh, &th, 0, nullptr);
    if (rc != 0) return rc;
    std::string raw;
    rc = FetchSingleValue(th, client_id, kOwnerAkey, &raw);
    if (rc == -DER_TX_RESTART) {
      (void)daos_tx_close(th, nullptr);
      std::this_thread::sleep_for(
          std::chrono::microseconds(250U * (1U + (i & 7U))));
      continue;
    }
    OwnerLockRecord cur;
    if (rc != 0 || !DecodeOwnerLock(raw, &cur)) {
      (void)daos_tx_close(th, nullptr);
      return rc == 0 ? -EIO : rc;
    }
    if (cur.lock_owner != owner_id) {
      (void)daos_tx_close(th, nullptr);
      return -EPERM;
    }
    cur.lease_expire_ms = new_lease_expire_ms;
    ++cur.fence_gen;
    rc = UpdateSingleValue(th, client_id, kOwnerAkey, EncodeOwnerLock(cur));
    if (rc == 0) rc = daos_tx_commit(th, nullptr);
    (void)daos_tx_close(th, nullptr);
    if (rc == -DER_TX_RESTART) {
      std::this_thread::sleep_for(
          std::chrono::microseconds(250U * (1U + (i & 7U))));
      continue;
    }
    return rc;
  }
  return -EAGAIN;
}

int LibdaosJournalStore::ReleaseOwnerLock(const std::string& client_id,
                                          const std::string& owner_id) {
  if (daos_handle_is_inval(oh_)) return -ENODEV;
  for (uint32_t i = 0; i < cfg_.max_tx_retries; ++i) {
    daos_handle_t th = DAOS_HDL_INVAL;
    int rc = daos_tx_open(cfg_.coh, &th, 0, nullptr);
    if (rc != 0) return rc;
    std::string raw;
    rc = FetchSingleValue(th, client_id, kOwnerAkey, &raw);
    if (rc == -DER_TX_RESTART) {
      (void)daos_tx_close(th, nullptr);
      std::this_thread::sleep_for(
          std::chrono::microseconds(250U * (1U + (i & 7U))));
      continue;
    }
    if (rc == -ENOENT) {
      (void)daos_tx_close(th, nullptr);
      return 0;
    }
    OwnerLockRecord cur;
    if (rc != 0 || !DecodeOwnerLock(raw, &cur)) {
      (void)daos_tx_close(th, nullptr);
      return rc == 0 ? -EIO : rc;
    }
    if (cur.lock_owner != owner_id) {
      (void)daos_tx_close(th, nullptr);
      return -EPERM;
    }
    rc = PunchAkey(th, client_id, kOwnerAkey);
    if (rc == 0) rc = daos_tx_commit(th, nullptr);
    (void)daos_tx_close(th, nullptr);
    if (rc == -DER_TX_RESTART) {
      std::this_thread::sleep_for(
          std::chrono::microseconds(250U * (1U + (i & 7U))));
      continue;
    }
    return rc;
  }
  return -EAGAIN;
}

int LibdaosJournalStore::ReadOwnerLock(const std::string& client_id,
                                       OwnerLockRecord* out_lock) {
  if (daos_handle_is_inval(oh_)) return -ENODEV;
  std::string raw;
  const int rc = FetchSingleValue(DAOS_TX_NONE, client_id, kOwnerAkey, &raw);
  if (rc != 0) return rc;
  OwnerLockRecord cur;
  if (!DecodeOwnerLock(raw, &cur)) return -EIO;
  if (out_lock != nullptr) *out_lock = cur;
  return 0;
}

int LibdaosJournalStore::PutRange(const std::string& client_id,
                                  const RangeRecord& rec) {
  if (daos_handle_is_inval(oh_)) return -ENODEV;
  const int rrc = RegisterClient(client_id);
  if (rrc != 0) return rrc;
  return UpdateSingleValue(DAOS_TX_NONE, client_id, RangeAkey(rec.range_start),
                           EncodeRangeRecord(rec));
}

int LibdaosJournalStore::ListRanges(const std::string& client_id,
                                    std::vector<RangeRecord>* out_ranges) {
  out_ranges->clear();
  if (daos_handle_is_inval(oh_)) return -ENODEV;
  std::vector<std::string> akeys;
  int rc = ListAkeys(client_id, &akeys);
  if (rc != 0) return rc;
  for (const auto& ak : akeys) {
    if (ak.rfind(kRangePrefix, 0) != 0) continue;
    std::string raw;
    rc = FetchSingleValue(DAOS_TX_NONE, client_id, ak, &raw);
    if (rc == -ENOENT) continue;
    if (rc != 0) return rc;
    RangeRecord rec;
    if (DecodeRangeRecord(raw, &rec)) {
      out_ranges->push_back(rec);
    }
  }
  std::sort(out_ranges->begin(), out_ranges->end(),
            [](const RangeRecord& a, const RangeRecord& b) {
              return a.range_start < b.range_start;
            });
  return 0;
}

int LibdaosJournalStore::PutActiveIno(const std::string& client_id, Ino ino) {
  if (daos_handle_is_inval(oh_)) return -ENODEV;
  const int rrc = RegisterClient(client_id);
  if (rrc != 0) return rrc;
  return UpdateSingleValue(DAOS_TX_NONE, client_id, InoAkey(ino), "1");
}

int LibdaosJournalStore::ListActiveInos(const std::string& client_id,
                                        std::vector<Ino>* out_inos) {
  out_inos->clear();
  if (daos_handle_is_inval(oh_)) return -ENODEV;
  std::vector<std::string> akeys;
  const int rc = ListAkeys(client_id, &akeys);
  if (rc != 0) return rc;
  const size_t plen = std::strlen(kInoPrefix);
  for (const auto& ak : akeys) {
    if (ak.rfind(kInoPrefix, 0) != 0) continue;
    out_inos->push_back(std::strtoull(ak.c_str() + plen, nullptr, 10));
  }
  std::sort(out_inos->begin(), out_inos->end());
  return 0;
}

int LibdaosJournalStore::RemoveActiveIno(const std::string& client_id, Ino ino) {
  if (daos_handle_is_inval(oh_)) return -ENODEV;
  return PunchAkey(DAOS_TX_NONE, client_id, InoAkey(ino));
}

int LibdaosJournalStore::ListClients(std::vector<std::string>* out_clients) {
  out_clients->clear();
  if (daos_handle_is_inval(oh_)) return -ENODEV;
  return ListAkeys(kClientsDirDkey, out_clients);
}

#endif  // DINGOFS_SN_WITH_LIBDAOS

// ---------------- SliceJournalManager ----------------

SliceJournalManager::SliceJournalManager(std::string client_id,
                                         IJournalStore* store)
    : client_id_(std::move(client_id)), store_(store) {}

int SliceJournalManager::RecordWritableIno(Ino ino) {
  bool first = false;
  {
    std::lock_guard<std::mutex> lock(mu_);
    auto& cnt = active_ino_refs_[ino];
    if (cnt == 0) first = true;
    ++cnt;
  }
  if (first && store_ != nullptr) {
    return store_->PutActiveIno(client_id_, ino);
  }
  return 0;
}

int SliceJournalManager::UnrecordWritableIno(Ino ino) {
  bool last = false;
  {
    std::lock_guard<std::mutex> lock(mu_);
    auto it = active_ino_refs_.find(ino);
    if (it == active_ino_refs_.end()) return 0;
    if (--it->second == 0) {
      active_ino_refs_.erase(it);
      last = true;
    }
  }
  if (last && store_ != nullptr) {
    return store_->RemoveActiveIno(client_id_, ino);
  }
  return 0;
}

int SliceJournalManager::OpenNewRange(SliceId start, SliceId end) {
  if (store_ == nullptr) return -EINVAL;
  RangeRecord rec{start, end, RangeState::kOpen};
  const int prc = store_->PutRange(client_id_, rec);
  if (prc != 0) return prc;

  std::vector<Ino> snapshot;
  {
    std::lock_guard<std::mutex> lock(mu_);
    open_ranges_.push_back(rec);
    snapshot.reserve(active_ino_refs_.size());
    for (const auto& [ino, cnt] : active_ino_refs_) {
      if (cnt > 0) snapshot.push_back(ino);
    }
  }
  // N6: Persist EVERY currently open writable inode on range rollover before
  // allocating from the new range.
  for (Ino ino : snapshot) {
    const int irc = store_->PutActiveIno(client_id_, ino);
    if (irc != 0) return irc;
  }
  return 0;
}

int SliceJournalManager::CloseRange(SliceId start, SliceId end) {
  if (store_ == nullptr) return -EINVAL;
  RangeRecord rec{start, end, RangeState::kClosed};
  const int rc = store_->PutRange(client_id_, rec);
  if (rc == 0) {
    std::lock_guard<std::mutex> lock(mu_);
    for (auto it = open_ranges_.begin(); it != open_ranges_.end(); ++it) {
      if (it->range_start == start) {
        open_ranges_.erase(it);
        break;
      }
    }
  }
  return rc;
}

bool SliceJournalManager::WasTakenOverByPeer(
    const std::string& self_owner_id) const {
  if (store_ == nullptr) return false;
  OwnerLockRecord lock;
  const int rc = store_->ReadOwnerLock(client_id_, &lock);
  if (rc == 0 && !lock.lock_owner.empty() &&
      lock.lock_owner != self_owner_id) {
    return true;
  }
  // Even after a peer finishes reconciling and releases akey="owner", any
  // locally-open range that is now kClosed in the persistent journal proves a
  // peer completed takeover.
  std::vector<RangeRecord> remote_ranges;
  if (store_->ListRanges(client_id_, &remote_ranges) == 0) {
    std::lock_guard<std::mutex> lock_guard(mu_);
    for (const auto& local_open : open_ranges_) {
      for (const auto& rem : remote_ranges) {
        if (rem.range_start == local_open.range_start &&
            rem.state == RangeState::kClosed) {
          return true;
        }
      }
    }
  }
  return false;
}

// ---------------- JournalReconciler ----------------

JournalReconciler::JournalReconciler(Config cfg, IJournalStore* store,
                                     IAsyncMeta* meta, PunchSliceFn punch_slice)
    : cfg_(std::move(cfg)),
      store_(store),
      meta_(meta),
      punch_slice_(std::move(punch_slice)) {}

int JournalReconciler::CollectReferencedSlices(
    const std::vector<Ino>& inos, std::unordered_set<SliceId>* out_refs) {
  out_refs->clear();
  if (meta_ == nullptr) return -EINVAL;

  for (Ino ino : inos) {
    Attr attr{};
    int arc = 0;
    {
      std::latch l(1);
      meta_->GetAttr(ino, [&](int rc, const Attr& a) {
        arc = rc;
        attr = a;
        l.count_down();
      });
      l.wait();
    }
    if (arc == -ENOENT) {
      continue;
    }
    if (arc != 0) {
      return arc;
    }

    const uint64_t nchunks =
        std::max<uint64_t>(1ULL, (attr.length + cfg_.chunk_size - 1) /
                                     cfg_.chunk_size);
    for (ChunkIdx c = 0; c < nchunks; ++c) {
      int rrc = 0;
      std::vector<Slice> slices;
      std::vector<SliceId> compacted;
      {
        std::latch l(1);
        meta_->ReadSlice(ino, c, 0, /*bypass_version_cache=*/true,
                         [&](int rc, uint64_t, const std::vector<Slice>& sl,
                             const std::vector<SliceId>& comp) {
                           rrc = rc;
                           slices = sl;
                           compacted = comp;
                           l.count_down();
                         });
        l.wait();
      }
      if (rrc == -ENOENT) {
        continue;
      }
      if (rrc != 0) {
        return rrc;
      }
      for (const auto& s : slices) {
        if (!s.is_zero && s.id != 0) {
          out_refs->insert(s.id);
        }
      }
      for (SliceId cid : compacted) {
        if (cid != 0) {
          out_refs->insert(cid);
        }
      }
    }
  }
  return 0;
}

int JournalReconciler::PunchAndCloseOpenRanges(
    const std::string& client_id,
    const std::unordered_set<SliceId>& protected_refs, JournalStats* stats) {
  std::vector<RangeRecord> ranges;
  int rc = store_->ListRanges(client_id, &ranges);
  if (rc != 0) return rc;

  for (const auto& r : ranges) {
    if (r.state != RangeState::kOpen) continue;
    for (SliceId sid = r.range_start; sid < r.range_end; ++sid) {
      if (protected_refs.count(sid) != 0) {
        if (stats) ++stats->skipped_referenced;
        continue;
      }
      if (stats) ++stats->slices_probed;
      if (punch_slice_) {
        const int prc = punch_slice_(sid);
        if (prc < 0) {
          return prc;
        }
        if (prc > 0 && stats) {
          ++stats->slices_punched;
        }
      }
    }
    RangeRecord closed = r;
    closed.state = RangeState::kClosed;
    rc = store_->PutRange(client_id, closed);
    if (rc != 0) return rc;
    if (stats) ++stats->ranges_closed;
  }
  return 0;
}

int JournalReconciler::ReconcileSelfRestart(const std::string& client_id,
                                            const std::string& self_owner_id,
                                            uint64_t now_ms,
                                            JournalStats* out_stats) {
  if (store_ == nullptr || meta_ == nullptr) return -EINVAL;
  JournalStats local_stats;
  OwnerLockRecord lock;
  int rc = store_->AcquireOwnerLock(client_id, self_owner_id,
                                    cfg_.lock_lease_ms, cfg_.lock_clock_skew_ms,
                                    now_ms, &lock, &local_stats.tx_restarts);
  if (rc != 0) {
    if (out_stats) *out_stats = local_stats;
    return rc;
  }

  std::vector<Ino> inos;
  rc = store_->ListActiveInos(client_id, &inos);
  if (rc != 0) {
    (void)store_->ReleaseOwnerLock(client_id, self_owner_id);
    if (out_stats) *out_stats = local_stats;
    return rc;
  }

  // D3: Two reference passes bracketing a quiet period so any in-flight
  // WriteSlice finishing via old process TCP FIN is observed before punching.
  std::unordered_set<SliceId> refs1;
  rc = CollectReferencedSlices(inos, &refs1);
  if (rc != 0) {
    (void)store_->ReleaseOwnerLock(client_id, self_owner_id);
    if (out_stats) *out_stats = local_stats;
    return rc;
  }

  if (cfg_.quiet_period_ms > 0) {
    std::this_thread::sleep_for(
        std::chrono::milliseconds(cfg_.quiet_period_ms));
  }

  std::unordered_set<SliceId> refs2;
  rc = CollectReferencedSlices(inos, &refs2);
  if (rc != 0) {
    (void)store_->ReleaseOwnerLock(client_id, self_owner_id);
    if (out_stats) *out_stats = local_stats;
    return rc;
  }

  std::unordered_set<SliceId> combined = std::move(refs1);
  combined.insert(refs2.begin(), refs2.end());

  rc = PunchAndCloseOpenRanges(client_id, combined, &local_stats);
  (void)store_->ReleaseOwnerLock(client_id, self_owner_id);
  if (out_stats) *out_stats = local_stats;
  return rc;
}

int JournalReconciler::ReconcileDeadPeer(const std::string& dead_client_id,
                                         const std::string& self_owner_id,
                                         uint64_t peer_dead_since_ms,
                                         uint64_t now_ms,
                                         uint64_t reconcile_wait_ms,
                                         JournalStats* out_stats) {
  if (store_ == nullptr || meta_ == nullptr) return -EINVAL;
  if (now_ms < peer_dead_since_ms + reconcile_wait_ms) {
    return -EAGAIN;
  }

  JournalStats local_stats;
  OwnerLockRecord lock;
  int rc = store_->AcquireOwnerLock(
      dead_client_id, self_owner_id, cfg_.lock_lease_ms,
      cfg_.lock_clock_skew_ms, now_ms, &lock, &local_stats.tx_restarts);
  if (rc != 0) {
    if (out_stats) *out_stats = local_stats;
    return rc;
  }

  std::vector<Ino> inos;
  rc = store_->ListActiveInos(dead_client_id, &inos);
  if (rc != 0) {
    (void)store_->ReleaseOwnerLock(dead_client_id, self_owner_id);
    if (out_stats) *out_stats = local_stats;
    return rc;
  }

  std::unordered_set<SliceId> refs;
  rc = CollectReferencedSlices(inos, &refs);
  if (rc != 0) {
    (void)store_->ReleaseOwnerLock(dead_client_id, self_owner_id);
    if (out_stats) *out_stats = local_stats;
    return rc;
  }

  rc = PunchAndCloseOpenRanges(dead_client_id, refs, &local_stats);
  (void)store_->ReleaseOwnerLock(dead_client_id, self_owner_id);
  if (out_stats) *out_stats = local_stats;
  return rc;
}

JournalReconciler::PunchSliceFn MakeTransportPunchSliceFn(
    SnRuntime* runtime, IDaosTransport* transport,
    const blockaccess::DaosOptions& daos_opts, uint64_t chunk_size,
    uint32_t block_size) {
  return [runtime, transport, daos_opts, chunk_size,
          block_size](SliceId slice_id) -> int {
    if (transport == nullptr || block_size == 0) return -EINVAL;
    const uint32_t nblocks =
        static_cast<uint32_t>(std::max<uint64_t>(1, chunk_size / block_size));
    int punched_blocks = 0;
    for (uint32_t b = 0; b < nblocks; ++b) {
      for (uint32_t table_idx = 0; table_idx < 2; ++table_idx) {
        const uint32_t probe_len =
            (table_idx == 0) ? 1U : daos_opts.full_stripe_bytes;
        const auto route =
            blockaccess::RouteDaosBlock(slice_id, b, probe_len, daos_opts);
        if (table_idx == 1 && !route.use_ec) {
          continue;
        }
        const int grc = RunTransportGet1Byte(runtime, transport, route);
        if (grc == kErrBlockMissing) {
          continue;
        }
        if (grc != 0) {
          return grc;
        }
        const int prc = RunTransportPunch(runtime, transport, route);
        if (prc != 0) {
          return prc;
        }
        ++punched_blocks;
      }
    }
    return punched_blocks;
  };
}

}  // namespace sn
}  // namespace client
}  // namespace dingofs
