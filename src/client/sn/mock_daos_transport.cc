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

#include "client/sn/mock_daos_transport.h"

#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <thread>
#include <utility>

namespace dingofs {
namespace client {
namespace sn {

namespace {

uint64_t NowNs() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

}  // namespace

MockDaosTransport::MockDaosTransport(std::string persist_dir)
    : persist_dir_(std::move(persist_dir)) {
  if (!persist_dir_.empty()) {
    ::mkdir(persist_dir_.c_str(), 0755);
  }
}

std::string MockDaosTransport::BlockFilePath(const BlockKeyTuple& key) const {
  return persist_dir_ + "/" + (key.use_ec ? "1_" : "0_") +
         std::to_string(key.shard_index) + "_" + std::to_string(key.dkey_u64) +
         "_" + std::to_string(key.akey_u64) + ".blk";
}

MockDaosTransport::MockPoller::MockPoller(MockDaosTransport* owner,
                                          unsigned shard_id,
                                          blockcache::Reactor* reactor,
                                          PollMode mode)
    : owner_(owner),
      shard_id_(shard_id),
      mode_(mode),
      reg_(*reactor, this) {}

MockDaosTransport::MockPoller::~MockPoller() {
  while (!pending_.empty()) {
    PendingOp op = std::move(pending_.front());
    pending_.pop_front();
    inflight_.fetch_sub(1, std::memory_order_release);
    if (op.cb != nullptr) {
      op.cb(op.ctx, -ECANCELED, 0);
    }
  }
}

void MockDaosTransport::MockPoller::Enqueue(PendingOp op) {
  pending_.push_back(std::move(op));
  inflight_.fetch_add(1, std::memory_order_release);
}

bool MockDaosTransport::MockPoller::PurePoll() {
  if (pending_.empty()) {
    return false;
  }
  const uint64_t now = NowNs();
  for (const auto& op : pending_) {
    if (op.ready_ns <= now) {
      return true;
    }
  }
  return false;
}

bool MockDaosTransport::MockPoller::TryEnterInterruptMode() {
  // N8: Never park on eventfd while DAOS ops are in-flight.
  return inflight_.load(std::memory_order_acquire) == 0;
}

bool MockDaosTransport::MockPoller::Poll() {
  if (pending_.empty()) {
    return false;
  }
  std::vector<PendingOp> ready;
  const uint64_t now = NowNs();
  for (auto it = pending_.begin(); it != pending_.end();) {
    if (it->ready_ns <= now) {
      ready.push_back(std::move(*it));
      it = pending_.erase(it);
    } else {
      ++it;
    }
  }
  const bool did_work = !ready.empty();
  for (auto& op : ready) {
    inflight_.fetch_sub(1, std::memory_order_release);
    int rc = 0;
    uint32_t bytes = 0;
    owner_->ExecuteOp(op, &rc, &bytes);
    if (op.cb != nullptr) {
      op.cb(op.ctx, rc, bytes);
    }
  }
  if (!did_work && !pending_.empty() && mode_ == PollMode::kPowerSave) {
    // B2: Simulate 1000 us blocking daos_eq_poll in power-save mode.
    sleep_count_.fetch_add(1, std::memory_order_relaxed);
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return did_work;
}

int MockDaosTransport::AttachShard(unsigned shard_id,
                                   blockcache::Reactor* reactor,
                                   PollMode mode) {
  std::lock_guard<std::mutex> lock(ctl_mu_);
  if (shard_id >= shards_.size()) {
    shards_.resize(shard_id + 1);
  }
  shards_[shard_id] =
      std::make_unique<MockPoller>(this, shard_id, reactor, mode);
  return 0;
}

void MockDaosTransport::DetachShard(unsigned shard_id) {
  std::unique_ptr<MockPoller> victim;
  {
    std::lock_guard<std::mutex> lock(ctl_mu_);
    if (shard_id < shards_.size()) {
      victim = std::move(shards_[shard_id]);
    }
  }
  // Destroy outside ctl_mu_ so destructor runs on owning shard thread cleanly.
  victim.reset();
}

int MockDaosTransport::PrewarmShard(unsigned shard_id) {
  (void)shard_id;
  std::lock_guard<std::mutex> lock(ctl_mu_);
  const int rc = prewarm_error_;
  prewarm_error_ = 0;
  return rc;
}

MockDaosTransport::MockPoller* MockDaosTransport::PollerFor(
    unsigned shard_id) const {
  std::lock_guard<std::mutex> lock(ctl_mu_);
  if (shard_id >= shards_.size()) {
    return nullptr;
  }
  return shards_[shard_id].get();
}

void MockDaosTransport::ConsumeFaults(const BlockKeyTuple& key,
                                      uint64_t* delay_us, int* err_rc) {
  std::lock_guard<std::mutex> lock(ctl_mu_);
  *delay_us = next_delay_us_;
  next_delay_us_ = 0;
  auto dit = key_delays_us_.find(key);
  if (dit != key_delays_us_.end()) {
    *delay_us = dit->second;
    key_delays_us_.erase(dit);
  }
  *err_rc = next_error_;
  next_error_ = 0;
}

int MockDaosTransport::SubmitPut(unsigned shard_id,
                                 const blockaccess::DaosKeyRoute& route,
                                 const void* data, uint32_t len, DaosDoneFn cb,
                                 void* ctx) {
  MockPoller* poller = PollerFor(shard_id);
  if (poller == nullptr) {
    return -ENODEV;
  }
  const BlockKeyTuple key = ToTuple(route);
  uint64_t delay_us = 0;
  int err_rc = 0;
  ConsumeFaults(key, &delay_us, &err_rc);

  PendingOp op;
  op.kind = OpKind::kPut;
  op.key = key;
  if (len > 0 && data != nullptr) {
    const auto* bytes = static_cast<const uint8_t*>(data);
    op.write_data.assign(bytes, bytes + len);
  }
  op.len = len;
  op.injected_rc = err_rc;
  op.ready_ns = NowNs() + delay_us * 1000ULL;
  op.cb = cb;
  op.ctx = ctx;
  poller->Enqueue(std::move(op));
  return 0;
}

int MockDaosTransport::SubmitGetRange(unsigned shard_id,
                                      const blockaccess::DaosKeyRoute& route,
                                      uint32_t offset, void* buf, uint32_t len,
                                      DaosDoneFn cb, void* ctx) {
  MockPoller* poller = PollerFor(shard_id);
  if (poller == nullptr) {
    return -ENODEV;
  }
  const BlockKeyTuple key = ToTuple(route);
  uint64_t delay_us = 0;
  int err_rc = 0;
  ConsumeFaults(key, &delay_us, &err_rc);

  PendingOp op;
  op.kind = OpKind::kGet;
  op.key = key;
  op.read_buf = buf;
  op.offset = offset;
  op.len = len;
  op.injected_rc = err_rc;
  op.ready_ns = NowNs() + delay_us * 1000ULL;
  op.cb = cb;
  op.ctx = ctx;
  poller->Enqueue(std::move(op));
  return 0;
}

int MockDaosTransport::SubmitPunch(unsigned shard_id,
                                   const blockaccess::DaosKeyRoute& route,
                                   DaosDoneFn cb, void* ctx) {
  MockPoller* poller = PollerFor(shard_id);
  if (poller == nullptr) {
    return -ENODEV;
  }
  const BlockKeyTuple key = ToTuple(route);
  uint64_t delay_us = 0;
  int err_rc = 0;
  ConsumeFaults(key, &delay_us, &err_rc);

  PendingOp op;
  op.kind = OpKind::kPunch;
  op.key = key;
  op.injected_rc = err_rc;
  op.ready_ns = NowNs() + delay_us * 1000ULL;
  op.cb = cb;
  op.ctx = ctx;
  poller->Enqueue(std::move(op));
  return 0;
}

uint32_t MockDaosTransport::Inflight(unsigned shard_id) const {
  MockPoller* poller = PollerFor(shard_id);
  return poller != nullptr ? poller->inflight() : 0;
}

void MockDaosTransport::ExecuteOp(PendingOp& op, int* out_rc,
                                  uint32_t* out_bytes) {
  if (op.injected_rc != 0) {
    *out_rc = op.injected_rc;
    *out_bytes = 0;
    return;
  }

  std::lock_guard<std::mutex> lock(kv_mu_);
  switch (op.kind) {
    case OpKind::kPut: {
      const auto& stored = (kv_[op.key] = std::move(op.write_data));
      if (!persist_dir_.empty()) {
        const std::string path = BlockFilePath(op.key);
        const std::string tmp = path + ".tmp";
        const int fd = ::open(tmp.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
        if (fd < 0) {
          *out_rc = -EIO;
          *out_bytes = 0;
          return;
        }
        size_t off = 0;
        bool write_ok = true;
        while (off < stored.size()) {
          const ssize_t w = ::write(fd, stored.data() + off, stored.size() - off);
          if (w <= 0) {
            if (w < 0 && errno == EINTR) continue;
            write_ok = false;
            break;
          }
          off += static_cast<size_t>(w);
        }
        ::close(fd);
        if (!write_ok || ::rename(tmp.c_str(), path.c_str()) != 0) {
          ::unlink(tmp.c_str());
          *out_rc = -EIO;
          *out_bytes = 0;
          return;
        }
      }
      *out_rc = 0;
      *out_bytes = op.len;
      return;
    }
    case OpKind::kGet: {
      auto it = kv_.find(op.key);
      if (it == kv_.end() && !persist_dir_.empty()) {
        const std::string path = BlockFilePath(op.key);
        const int fd = ::open(path.c_str(), O_RDONLY);
        if (fd >= 0) {
          struct stat st {};
          std::vector<uint8_t> disk_val;
          if (::fstat(fd, &st) == 0 && st.st_size >= 0) {
            disk_val.resize(static_cast<size_t>(st.st_size));
            size_t off = 0;
            bool read_ok = true;
            while (off < disk_val.size()) {
              const ssize_t r =
                  ::read(fd, disk_val.data() + off, disk_val.size() - off);
              if (r < 0) {
                if (errno == EINTR) continue;
                read_ok = false;
                break;
              }
              if (r == 0) break;
              off += static_cast<size_t>(r);
            }
            if (read_ok && off == disk_val.size()) {
              it = kv_.emplace(op.key, std::move(disk_val)).first;
            }
          }
          ::close(fd);
        }
      }
      if (it == kv_.end()) {
        // P0-8: Missing block must never be zero-filled silently.
        *out_rc = kErrBlockMissing;
        *out_bytes = 0;
        return;
      }
      const auto& val = it->second;
      if (op.offset > val.size() || op.len > val.size() - op.offset) {
        *out_rc = kErrBlockMissing;
        *out_bytes = 0;
        return;
      }
      if (op.len > 0 && op.read_buf != nullptr) {
        std::memcpy(op.read_buf, val.data() + op.offset, op.len);
      }
      *out_rc = 0;
      *out_bytes = op.len;
      return;
    }
    case OpKind::kPunch: {
      kv_.erase(op.key);
      if (!persist_dir_.empty()) {
        ::unlink(BlockFilePath(op.key).c_str());
      }
      *out_rc = 0;
      *out_bytes = 0;
      return;
    }
  }
}

void MockDaosTransport::SetNextDelayUs(uint64_t delay_us) {
  std::lock_guard<std::mutex> lock(ctl_mu_);
  next_delay_us_ = delay_us;
}

void MockDaosTransport::SetKeyDelayUs(const blockaccess::DaosKeyRoute& route,
                                      uint64_t delay_us) {
  std::lock_guard<std::mutex> lock(ctl_mu_);
  key_delays_us_[ToTuple(route)] = delay_us;
}

void MockDaosTransport::SetNextError(int rc) {
  std::lock_guard<std::mutex> lock(ctl_mu_);
  next_error_ = rc;
}

void MockDaosTransport::SetPrewarmError(int rc) {
  std::lock_guard<std::mutex> lock(ctl_mu_);
  prewarm_error_ = rc;
}

size_t MockDaosTransport::BlockCount() const {
  std::lock_guard<std::mutex> lock(kv_mu_);
  return kv_.size();
}

bool MockDaosTransport::Exists(const blockaccess::DaosKeyRoute& route) const {
  const auto key = ToTuple(route);
  std::lock_guard<std::mutex> lock(kv_mu_);
  if (kv_.find(key) != kv_.end()) return true;
  if (!persist_dir_.empty()) {
    return ::access(BlockFilePath(key).c_str(), F_OK) == 0;
  }
  return false;
}

uint64_t MockDaosTransport::PollBlockSleeps(unsigned shard_id) const {
  MockPoller* poller = PollerFor(shard_id);
  return poller != nullptr ? poller->sleep_count() : 0;
}

}  // namespace sn
}  // namespace client
}  // namespace dingofs
