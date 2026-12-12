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

#include "client/sn/fuse_notify.h"

#include <algorithm>
#include <cerrno>

namespace dingofs {
namespace client {
namespace sn {

InodeLookupTracker::InodeLookupTracker() {
  // Root inode (1) is implicitly referenced once mounted.
  Bucket& b = BucketFor(kRootIno);
  std::lock_guard<std::mutex> lk(b.mu);
  b.map[kRootIno].nlookup = 1;
}

void InodeLookupTracker::AddLookup(Ino ino, uint64_t delta) {
  if (ino == 0 || delta == 0) return;
  Bucket& b = BucketFor(ino);
  std::lock_guard<std::mutex> lk(b.mu);
  b.map[ino].nlookup += delta;
}

void InodeLookupTracker::Forget(Ino ino, uint64_t nlookup) {
  if (ino == 0 || nlookup == 0) return;
  Bucket& b = BucketFor(ino);
  std::lock_guard<std::mutex> lk(b.mu);
  auto it = b.map.find(ino);
  if (it == b.map.end()) return;
  if (it->second.nlookup <= nlookup) {
    it->second.nlookup = 0;
    if (it->second.append_opens == 0 && ino != kRootIno) {
      b.map.erase(it);
    }
  } else {
    it->second.nlookup -= nlookup;
  }
}

uint64_t InodeLookupTracker::LookupCount(Ino ino) const {
  if (ino == 0) return 0;
  const Bucket& b = BucketFor(ino);
  std::lock_guard<std::mutex> lk(b.mu);
  auto it = b.map.find(ino);
  return it == b.map.end() ? 0 : it->second.nlookup;
}

bool InodeLookupTracker::IsKernelCached(Ino ino) const {
  return LookupCount(ino) > 0;
}

void InodeLookupTracker::AddAppendOpen(Ino ino) {
  if (ino == 0) return;
  Bucket& b = BucketFor(ino);
  std::lock_guard<std::mutex> lk(b.mu);
  b.map[ino].append_opens += 1;
}

void InodeLookupTracker::RemoveAppendOpen(Ino ino) {
  if (ino == 0) return;
  Bucket& b = BucketFor(ino);
  std::lock_guard<std::mutex> lk(b.mu);
  auto it = b.map.find(ino);
  if (it == b.map.end()) return;
  if (it->second.append_opens > 0) {
    --it->second.append_opens;
  }
  if (it->second.nlookup == 0 && it->second.append_opens == 0 &&
      ino != kRootIno) {
    b.map.erase(it);
  }
}

bool InodeLookupTracker::HasAppendOpen(Ino ino) const {
  if (ino == 0) return false;
  const Bucket& b = BucketFor(ino);
  std::lock_guard<std::mutex> lk(b.mu);
  auto it = b.map.find(ino);
  return it != b.map.end() && it->second.append_opens > 0;
}

FuseNotifyWorker::FuseNotifyWorker(Config cfg, InodeLookupTracker* tracker,
                                   IFuseNotifyBackend* backend)
    : cfg_(cfg), tracker_(tracker), backend_(backend) {
  if (cfg_.worker_threads == 0) cfg_.worker_threads = 1;
  if (cfg_.retry_backoff_ms == 0) cfg_.retry_backoff_ms = 1;
  if (cfg_.max_retry_backoff_ms < cfg_.retry_backoff_ms) {
    cfg_.max_retry_backoff_ms = cfg_.retry_backoff_ms;
  }
}

FuseNotifyWorker::~FuseNotifyWorker() { Stop(); }

int FuseNotifyWorker::Start() {
  if (running_.exchange(true, std::memory_order_acq_rel)) {
    return -EALREADY;
  }
  stopping_.store(false, std::memory_order_release);
  shards_.clear();
  shards_.reserve(cfg_.worker_threads);
  for (uint32_t i = 0; i < cfg_.worker_threads; ++i) {
    auto s = std::make_unique<Shard>();
    s->thread = std::thread([this, i]() { WorkerLoop(i); });
    shards_.push_back(std::move(s));
  }
  timeout_thread_ = std::thread([this]() { TimeoutLoop(); });
  return 0;
}

void FuseNotifyWorker::Stop() {
  if (!running_.exchange(false, std::memory_order_acq_rel)) {
    return;
  }
  stopping_.store(true, std::memory_order_release);
  {
    std::lock_guard<std::mutex> lk(stop_mu_);
    stop_cv_.notify_all();
  }
  {
    std::lock_guard<std::mutex> lk(timeout_mu_);
    timeout_cv_.notify_all();
  }
  for (auto& s : shards_) {
    {
      std::lock_guard<std::mutex> lk(s->mu);
      s->cv.notify_all();
    }
    if (s->thread.joinable()) s->thread.join();
    // Drain any unreleased CQE callbacks cleanly on shutdown.
    for (auto& t : s->queue) {
      ReleaseCqe(t, /*from_timeout=*/false);
    }
    s->queue.clear();
  }
  shards_.clear();
  if (timeout_thread_.joinable()) {
    timeout_thread_.join();
  }
  std::lock_guard<std::mutex> lk(timeout_mu_);
  deadlines_.clear();
}

void FuseNotifyWorker::EnqueueInvalInodeAsync(
    Ino ino, int64_t off, int64_t len, std::function<void()> on_cqe_ready) {
  if (!running_.load(std::memory_order_acquire) || backend_ == nullptr ||
      (tracker_ != nullptr && !tracker_->IsKernelCached(ino))) {
    fast_skipped_.fetch_add(1, std::memory_order_relaxed);
    if (on_cqe_ready) on_cqe_ready();
    return;
  }
  auto t = std::make_shared<Task>();
  t->kind = Task::Kind::kInode;
  t->ino = ino;
  t->off = off;
  t->len = len;
  t->deadline = std::chrono::steady_clock::now() +
                std::chrono::milliseconds(cfg_.cqe_wait_timeout_ms);
  t->on_cqe_ready = std::move(on_cqe_ready);
  EnqueueTask(std::move(t), ino);
}

void FuseNotifyWorker::EnqueueInvalEntryAsync(
    Ino parent, const std::string& name, Ino child_ino, bool is_delete,
    std::function<void()> on_cqe_ready) {
  if (!running_.load(std::memory_order_acquire) || backend_ == nullptr ||
      (tracker_ != nullptr && !tracker_->IsKernelCached(parent) &&
       (child_ino == 0 || !tracker_->IsKernelCached(child_ino)))) {
    fast_skipped_.fetch_add(1, std::memory_order_relaxed);
    if (on_cqe_ready) on_cqe_ready();
    return;
  }
  auto t = std::make_shared<Task>();
  t->kind = (is_delete && child_ino != 0) ? Task::Kind::kDelete
                                          : Task::Kind::kEntry;
  t->ino = parent;
  t->child_ino = child_ino;
  t->name = name;
  t->deadline = std::chrono::steady_clock::now() +
                std::chrono::milliseconds(cfg_.cqe_wait_timeout_ms);
  t->on_cqe_ready = std::move(on_cqe_ready);
  EnqueueTask(std::move(t), parent);
}

void FuseNotifyWorker::EnqueueTask(TaskPtr task, uint64_t shard_key) {
  pending_.fetch_add(1, std::memory_order_relaxed);
  {
    std::lock_guard<std::mutex> lk(timeout_mu_);
    deadlines_.emplace(task->deadline, task);
    timeout_cv_.notify_one();
  }
  const size_t idx = static_cast<size_t>(shard_key % shards_.size());
  auto& s = shards_[idx];
  std::lock_guard<std::mutex> lk(s->mu);
  s->queue.push_back(std::move(task));
  s->cv.notify_one();
}

void FuseNotifyWorker::ReleaseCqe(const TaskPtr& task, bool from_timeout) {
  if (!task->cqe_released.exchange(true, std::memory_order_acq_rel)) {
    if (from_timeout) {
      timeout_cqe_released_.fetch_add(1, std::memory_order_relaxed);
    }
    std::function<void()> cb;
    {
      std::lock_guard<std::mutex> lk(task->cb_mu);
      cb = std::move(task->on_cqe_ready);
    }
    if (cb) cb();
  }
}

int FuseNotifyWorker::ExecuteTaskOnce(const TaskPtr& task) {
  switch (task->kind) {
    case Task::Kind::kInode:
      return backend_->InvalInode(task->ino, task->off, task->len);
    case Task::Kind::kEntry:
      return backend_->InvalEntry(task->ino, task->name);
    case Task::Kind::kDelete:
      return backend_->NotifyDelete(task->ino, task->child_ino, task->name);
  }
  return -EINVAL;
}

void FuseNotifyWorker::WorkerLoop(size_t shard_idx) {
  Shard& s = *shards_[shard_idx];
  for (;;) {
    TaskPtr task;
    {
      std::unique_lock<std::mutex> lk(s.mu);
      s.cv.wait(lk, [&]() {
        return stopping_.load(std::memory_order_acquire) || !s.queue.empty();
      });
      if (stopping_.load(std::memory_order_acquire) && s.queue.empty()) {
        return;
      }
      task = std::move(s.queue.front());
      s.queue.pop_front();
    }

    uint32_t backoff = cfg_.retry_backoff_ms;
    while (!stopping_.load(std::memory_order_acquire)) {
      const int rc = ExecuteTaskOnce(task);
      if (rc == 0 || rc == -ENOENT) {
        task->completed.store(true, std::memory_order_release);
        completed_.fetch_add(1, std::memory_order_relaxed);
        pending_.fetch_sub(1, std::memory_order_relaxed);
        ReleaseCqe(task, /*from_timeout=*/false);
        break;
      }

      // D1: If CQE wait budget expired, unblock SDK immediately while retrying
      // invalidation in background until success or shutdown.
      if (std::chrono::steady_clock::now() >= task->deadline) {
        ReleaseCqe(task, /*from_timeout=*/true);
      }
      retries_.fetch_add(1, std::memory_order_relaxed);
      std::unique_lock<std::mutex> lk(stop_mu_);
      stop_cv_.wait_for(lk, std::chrono::milliseconds(backoff), [&]() {
        return stopping_.load(std::memory_order_acquire);
      });
      backoff = std::min(backoff * 2, cfg_.max_retry_backoff_ms);
    }

    if (stopping_.load(std::memory_order_acquire) &&
        !task->completed.load(std::memory_order_acquire)) {
      pending_.fetch_sub(1, std::memory_order_relaxed);
      ReleaseCqe(task, /*from_timeout=*/false);
    }
  }
}

void FuseNotifyWorker::TimeoutLoop() {
  for (;;) {
    TaskPtr expired;
    {
      std::unique_lock<std::mutex> lk(timeout_mu_);
      for (;;) {
        if (stopping_.load(std::memory_order_acquire)) return;
        if (deadlines_.empty()) {
          timeout_cv_.wait(lk);
          continue;
        }
        auto it = deadlines_.begin();
        const auto now = std::chrono::steady_clock::now();
        if (it->first <= now) {
          expired = std::move(it->second);
          deadlines_.erase(it);
          break;
        }
        timeout_cv_.wait_until(lk, it->first);
      }
    }
    if (expired && !expired->completed.load(std::memory_order_acquire)) {
      ReleaseCqe(expired, /*from_timeout=*/true);
    }
  }
}

}  // namespace sn
}  // namespace client
}  // namespace dingofs
