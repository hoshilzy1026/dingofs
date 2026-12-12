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

#ifndef DINGOFS_CLIENT_SN_FUSE_NOTIFY_H_
#define DINGOFS_CLIENT_SN_FUSE_NOTIFY_H_

#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <vector>

#include "client/sn/types.h"

namespace dingofs {
namespace client {
namespace sn {

// N4: Tracks kernel FUSE dentry/inode reference counts (`nlookup`) and open
// O_APPEND handles. Inval calls skip inodes with nlookup == 0 and fire once
// nlookup > 0 (even after close while keep_cache pages remain).
class InodeLookupTracker {
 public:
  InodeLookupTracker();

  void AddLookup(Ino ino, uint64_t delta = 1);
  void Forget(Ino ino, uint64_t nlookup);
  uint64_t LookupCount(Ino ino) const;
  bool IsKernelCached(Ino ino) const;

  void AddAppendOpen(Ino ino);
  void RemoveAppendOpen(Ino ino);
  bool HasAppendOpen(Ino ino) const;

 private:
  struct Entry {
    uint64_t nlookup{0};
    uint32_t append_opens{0};
  };
  struct Bucket {
    mutable std::mutex mu;
    std::unordered_map<Ino, Entry> map;
  };
  static constexpr size_t kBuckets = 64;
  std::array<Bucket, kBuckets> buckets_;

  Bucket& BucketFor(Ino ino) { return buckets_[ino & (kBuckets - 1)]; }
  const Bucket& BucketFor(Ino ino) const {
    return buckets_[ino & (kBuckets - 1)];
  }
};

// Abstract backend so real libfuse3 notify and unit/chaos mocks share the exact
// FuseNotifyWorker state machine.
class IFuseNotifyBackend {
 public:
  virtual ~IFuseNotifyBackend() = default;

  // Return 0 or -ENOENT on completion; other negative errnos trigger retry.
  virtual int InvalInode(Ino ino, int64_t off, int64_t len) = 0;
  virtual int InvalEntry(Ino parent, const std::string& name) = 0;
  virtual int NotifyDelete(Ino parent, Ino child, const std::string& name) = 0;
};

// Dedicated non-blocking FUSE invalidation dispatcher (N4 + D1):
//  - CoreReactor / FUSE threads never wait on notify completion.
//  - SDK CQE waits up to `cqe_wait_timeout_ms` when nlookup > 0.
//  - On timeout or transient failure, CQE is released cleanly while background
//    workers continue retrying until success or Stop() (never cancelled).
class FuseNotifyWorker {
 public:
  struct Config {
    uint32_t worker_threads{2};
    uint32_t cqe_wait_timeout_ms{50};
    uint32_t retry_backoff_ms{5};
    uint32_t max_retry_backoff_ms{100};
  };

  FuseNotifyWorker(Config cfg, InodeLookupTracker* tracker,
                   IFuseNotifyBackend* backend);
  ~FuseNotifyWorker();

  FuseNotifyWorker(const FuseNotifyWorker&) = delete;
  FuseNotifyWorker& operator=(const FuseNotifyWorker&) = delete;

  int Start();
  void Stop();

  void EnqueueInvalInodeAsync(Ino ino, int64_t off, int64_t len,
                              std::function<void()> on_cqe_ready);
  void EnqueueInvalEntryAsync(Ino parent, const std::string& name,
                              Ino child_ino, bool is_delete,
                              std::function<void()> on_cqe_ready);

  uint64_t FastSkippedCount() const noexcept {
    return fast_skipped_.load(std::memory_order_relaxed);
  }
  uint64_t CompletedCount() const noexcept {
    return completed_.load(std::memory_order_relaxed);
  }
  uint64_t TimeoutCqeReleasedCount() const noexcept {
    return timeout_cqe_released_.load(std::memory_order_relaxed);
  }
  uint64_t RetryCount() const noexcept {
    return retries_.load(std::memory_order_relaxed);
  }
  uint64_t PendingCount() const noexcept {
    return pending_.load(std::memory_order_relaxed);
  }

 private:
  struct Task {
    enum class Kind : uint8_t { kInode, kEntry, kDelete };
    Kind kind{Kind::kInode};
    Ino ino{0};
    Ino child_ino{0};
    int64_t off{0};
    int64_t len{0};
    std::string name;
    std::chrono::steady_clock::time_point deadline;
    std::atomic<bool> completed{false};
    std::atomic<bool> cqe_released{false};
    std::mutex cb_mu;
    std::function<void()> on_cqe_ready;
  };
  using TaskPtr = std::shared_ptr<Task>;

  struct Shard {
    std::mutex mu;
    std::condition_variable cv;
    std::deque<TaskPtr> queue;
    std::thread thread;
  };

  void EnqueueTask(TaskPtr task, uint64_t shard_key);
  void WorkerLoop(size_t shard_idx);
  void TimeoutLoop();
  void ReleaseCqe(const TaskPtr& task, bool from_timeout);
  int ExecuteTaskOnce(const TaskPtr& task);

  Config cfg_;
  InodeLookupTracker* tracker_{nullptr};
  IFuseNotifyBackend* backend_{nullptr};

  std::atomic<bool> running_{false};
  std::atomic<bool> stopping_{false};
  std::vector<std::unique_ptr<Shard>> shards_;

  std::mutex timeout_mu_;
  std::condition_variable timeout_cv_;
  std::multimap<std::chrono::steady_clock::time_point, TaskPtr> deadlines_;
  std::thread timeout_thread_;

  std::mutex stop_mu_;
  std::condition_variable stop_cv_;

  std::atomic<uint64_t> fast_skipped_{0};
  std::atomic<uint64_t> completed_{0};
  std::atomic<uint64_t> timeout_cqe_released_{0};
  std::atomic<uint64_t> retries_{0};
  std::atomic<uint64_t> pending_{0};
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_FUSE_NOTIFY_H_
