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

#include "client/vfs/blockstore/block_store_impl.h"

#include <bthread/bthread.h>
#include <butil/time.h>
#include <bvar/bvar.h>
#include <fmt/format.h>
#include <glog/logging.h>

#include <algorithm>
#include <atomic>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>
#include <vector>

#include "blockcache/api/cache.h"
#include "blockcache/common/block_handle.h"
#include "blockcache/common/mds_client.h"
#include "blockcache/core/memory/buffer_view.h"
#include "blockcache/object/client.h"
#include "blockcache/object/object.h"
#include "client/vfs/blockstore/block_store_access_log.h"
#include "client/vfs/hub/vfs_hub.h"
#include "common/blockaccess/accesser_common.h"
#include "common/blockaccess/block_accesser.h"
#include "common/options/cache.h"
#include "common/options/client.h"

namespace dingofs {
namespace client {
namespace vfs {

class HubStorageClient final : public blockcache::StorageClient {
 public:
  HubStorageClient(uint32_t fs_id, blockaccess::BlockAccesser* accesser)
      : StorageClient(/*mds_client=*/nullptr),
        fs_id_(fs_id),
        accesser_(CHECK_NOTNULL(accesser)) {}

  Status GetOrCreate(uint64_t fs_id,
                     blockaccess::BlockAccesser** accesser) override {
    if (fs_id != fs_id_) {
      return Status::InvalidParam(
          fmt::format("fs_id {} is not the mounted fs {}", fs_id, fs_id_));
    }
    *accesser = accesser_;
    return Status::OK();
  }

 private:
  const uint32_t fs_id_;
  blockaccess::BlockAccesser* const accesser_;
};

class BlockStoreImpl final : public BlockStore {
 public:
  BlockStoreImpl(VFSHub* hub, std::string uuid, uint32_t fs_id,
                 uint64_t block_size)
      : hub_(hub),
        uuid_(std::move(uuid)),
        fs_id_(fs_id),
        block_size_(block_size) {}

  ~BlockStoreImpl() override { Shutdown(); }

  Status Start() override;

  void Shutdown() override;

  void RangeAsync(ContextSPtr ctx, RangeReq req,
                  StatusCallback callback) override;

  void PutAsync(ContextSPtr ctx, PutReq req, StatusCallback callback) override;

  void PrefetchAsync(ContextSPtr ctx, PrefetchReq req,
                     StatusCallback callback) override;

  void DeleteAsync(ContextSPtr ctx, DeleteReq req,
                   StatusCallback callback) override;

  bool EnableCache() const override;

 private:
  static constexpr int64_t kSubmitRetryDelayUs = 100;
  static constexpr int64_t kSubmitRetryTimeoutUs = 60LL * 1000 * 1000;
  static constexpr uint64_t kDirectRetrySliceUs = 10 * 1000;

  struct DirectPutRetryArg {
    BlockStoreImpl* self;
    blockaccess::PutObjectAsyncContextSPtr ctx;
  };

  struct DirectGetRetryArg {
    BlockStoreImpl* self;
    blockaccess::GetObjectAsyncContextSPtr ctx;
  };

  static void ValidateBlockHandle(const BlockHandle& handle);
  static blockcache::BlockHandle ToCacheHandle(const BlockHandle& handle);
  static Status BuildBufferViews(const IOBuffer& data,
                                 std::vector<blockcache::BufferView>* views);
  static Status BuildPayloadSegments(
      const IOBuffer& data, std::vector<blockaccess::PayloadSegment>* segments);

  void LeaveDirect() {
    inflight_direct_.fetch_sub(1, std::memory_order_acq_rel);
  }
  bool ScheduleDirectPutRetry(blockaccess::PutObjectAsyncContextSPtr ctx);
  static void* RunDirectPutRetry(void* raw);
  bool ScheduleDirectGetRetry(blockaccess::GetObjectAsyncContextSPtr ctx);
  static void* RunDirectGetRetry(void* raw);

  template <typename TrySubmit>
  void SubmitWithRetry(const blockcache::AsyncCallback& callback,
                       const TrySubmit& try_submit);

  VFSHub* hub_;
  const std::string uuid_;
  const uint32_t fs_id_;
  const uint64_t block_size_;
  std::atomic<bool> started_{false};
  std::atomic<bool> stopping_{false};
  std::atomic<int64_t> pending_{0};
  bool direct_passthrough_{false};
  blockaccess::BlockAccesser* direct_accesser_{nullptr};
  std::atomic<int64_t> inflight_direct_{0};
  blockcache::MDSClientUPtr mds_client_;  // null without a cache group
  blockcache::StorageClientUPtr storage_client_;
  std::unique_ptr<blockcache::BlockCacheImpl> cache_;

  bvar::Adder<int64_t> num_async_put_{"dingofs_blockstore_num_async_put"};
};

Status BlockStoreImpl::Start() {
  if (started_) {
    return Status::OK();
  }

  uint64_t page_size = FLAGS_vfs_write_buffer_page_size;
  if (page_size == 0 ||
      (block_size_ + page_size - 1) / page_size > blockcache::kMaxBufferViews) {
    return Status::InvalidParam(fmt::format(
        "block size {} needs more than {} buffer segments with page size {}, "
        "raise vfs_write_buffer_page_size",
        block_size_, blockcache::kMaxBufferViews, page_size));
  }

  blockaccess::BlockAccesser* accesser =
      hub_ != nullptr ? hub_->GetBlockAccesser() : nullptr;
  if (!EnableCache() && FLAGS_vfs_direct_passthrough && accesser != nullptr &&
      accesser->IsNonBlockingAsync()) {
    direct_accesser_ = accesser;
    direct_passthrough_ = true;
    stopping_.store(false, std::memory_order_release);
    started_.store(true, std::memory_order_release);
    LOG(INFO) << fmt::format(
        "[vfs.blockstore] start in direct passthrough mode (fs_id={}, "
        "max_retries={}), bypassing BlockCacheImpl",
        fs_id_, FLAGS_vfs_direct_io_max_retries);
    return Status::OK();
  }

  blockcache::FLAGS_cache_dir_uuid = uuid_;

  blockcache::MDSClientUPtr mds_client;
  if (!blockcache::FLAGS_cache_group.empty()) {
    mds_client = std::make_unique<blockcache::MDSClientImpl>();
    Status status = mds_client->Start();
    if (!status.ok()) {
      return status;
    }
  }

  auto storage_client =
      std::make_unique<HubStorageClient>(fs_id_, accesser);
  storage_client->Start();

  auto block_cache = std::make_unique<blockcache::BlockCacheImpl>(
      mds_client.get(),
      std::make_unique<blockcache::ObjectStorage>(storage_client.get()));
  Status status = block_cache->Start();
  if (!status.ok()) {
    storage_client->Shutdown();
    if (mds_client != nullptr) {
      mds_client->Shutdown();
    }
    return status;
  }

  mds_client_ = std::move(mds_client);
  storage_client_ = std::move(storage_client);
  cache_ = std::move(block_cache);

  stopping_.store(false, std::memory_order_release);
  started_.store(true, std::memory_order_release);
  return Status::OK();
}

void BlockStoreImpl::Shutdown() {
  if (!started_.exchange(false)) {
    return;
  }

  stopping_.store(true, std::memory_order_seq_cst);
  while (pending_.load(std::memory_order_acquire) > 0) {
    bthread_usleep(1000);
  }

  if (direct_passthrough_) {
    while (inflight_direct_.load(std::memory_order_acquire) > 0) {
      bthread_usleep(1000);
    }
    direct_accesser_ = nullptr;
    direct_passthrough_ = false;
    return;
  }

  cache_->Shutdown();
  storage_client_->Shutdown();
  if (mds_client_ != nullptr) {
    mds_client_->Shutdown();
  }

  cache_.reset();
  storage_client_.reset();
  mds_client_.reset();
}

void BlockStoreImpl::RangeAsync(ContextSPtr ctx, RangeReq req,
                                StatusCallback callback) {
  auto span = hub_->GetTraceManager()->StartChildSpan(
      "BlockStoreImpl::RangeAsync",
      ctx != nullptr ? ctx->GetTraceSpan() : nullptr);

  int64_t start_us = butil::cpuwide_time_us();

  blockcache::AsyncCallback wrapper = [start_us, req, cb = std::move(callback),
                                       span](Status s) {
    BlockStoreAccessLogGuard log(start_us, [&]() {
      return fmt::format("range_async ({}, {}, [{}-{})) : {}",
                         req.handle.Filename(), req.length, req.offset,
                         (req.offset + req.length), s.ToString());
    });
    SpanScope::End(span);
    cb(s);
  };

  if (direct_passthrough_) {
    ValidateBlockHandle(req.handle);
    if (req.offset < 0 || (req.dst.len > 0 && req.dst.data() == nullptr)) {
      wrapper(Status::InvalidParam("invalid range offset or buffer"));
      return;
    }

    inflight_direct_.fetch_add(1, std::memory_order_seq_cst);
    if (stopping_.load(std::memory_order_seq_cst)) {
      {
        auto done = std::move(wrapper);
        done(Status::Stop("block store shutting down"));
      }
      LeaveDirect();
      return;
    }

    auto get_ctx = std::make_shared<blockaccess::GetObjectAsyncContext>(
        req.handle.StoreKey());
    get_ctx->start_time = static_cast<uint64_t>(start_us);
    get_ctx->offset = static_cast<off_t>(req.offset);
    get_ctx->len = req.dst.len;
    get_ctx->buf = reinterpret_cast<char*>(req.dst.data());
    get_ctx->max_retries = FLAGS_vfs_direct_io_max_retries;
    get_ctx->cb =
        [this, wrapper = std::move(wrapper)](
            const blockaccess::GetObjectAsyncContextSPtr& c) mutable {
          if (!c->status.ok() && !c->backend_retried &&
              blockaccess::IsRetriableStorageStatus(c->status) &&
              c->retry < c->max_retries &&
              !stopping_.load(std::memory_order_acquire)) {
            ++c->retry;
            if (ScheduleDirectGetRetry(c)) {
              return;
            }
          }
          {
            auto done = std::move(wrapper);
            done(c->status);
          }
          LeaveDirect();
        };

    direct_accesser_->AsyncGet(get_ctx->origin_key, get_ctx);
    return;
  }

  blockcache::BlockHandle handle = ToCacheHandle(req.handle);
  SubmitWithRetry(wrapper, [this, handle, &req, &wrapper]() {
    return cache_->AsyncGet(handle, static_cast<uint64_t>(req.offset),
                            static_cast<uint32_t>(req.dst.len),
                            reinterpret_cast<char*>(req.dst.data()), wrapper);
  });
}

void BlockStoreImpl::PutAsync(ContextSPtr ctx, PutReq req,
                              StatusCallback callback) {
  auto span = hub_->GetTraceManager()->StartChildSpan(
      "BlockStoreImpl::PutAsync",
      ctx != nullptr ? ctx->GetTraceSpan() : nullptr);

  int64_t start_us = butil::cpuwide_time_us();

  num_async_put_ << 1;

  blockcache::AsyncCallback wrapper =
      [this, start_us, req, cb = std::move(callback), span](Status s) {
        BlockStoreAccessLogGuard log(start_us, [&]() {
          return fmt::format("put_async ({}, {}) : {}", req.handle.Filename(),
                             req.data.Size(), s.ToString());
        });
        SpanScope::End(span);
        cb(s);

        num_async_put_ << -1;
      };

  if (direct_passthrough_) {
    ValidateBlockHandle(req.handle);
    std::vector<blockaccess::PayloadSegment> segments;
    Status status = BuildPayloadSegments(req.data, &segments);
    if (!status.ok()) {
      wrapper(status);
      return;
    }

    inflight_direct_.fetch_add(1, std::memory_order_seq_cst);
    if (stopping_.load(std::memory_order_seq_cst)) {
      {
        auto done = std::move(wrapper);
        done(Status::Stop("block store shutting down"));
      }
      LeaveDirect();
      return;
    }

    auto put_ctx = std::make_shared<blockaccess::PutObjectAsyncContext>(
        req.handle.StoreKey(),
        blockaccess::PutPayload::Build(std::move(segments)));
    put_ctx->start_time = static_cast<uint64_t>(start_us);
    put_ctx->max_retries = FLAGS_vfs_direct_io_max_retries;
    put_ctx->cb =
        [this, wrapper = std::move(wrapper)](
            const blockaccess::PutObjectAsyncContextSPtr& c) mutable {
          if (!c->status.ok() && !c->backend_retried &&
              blockaccess::IsRetriableStorageStatus(c->status) &&
              c->retry < c->max_retries &&
              !stopping_.load(std::memory_order_acquire)) {
            ++c->retry;
            if (ScheduleDirectPutRetry(c)) {
              return;
            }
          }
          {
            auto done = std::move(wrapper);
            done(c->status);
          }
          LeaveDirect();
        };

    direct_accesser_->AsyncPut(put_ctx->origin_key, put_ctx);
    return;
  }

  std::vector<blockcache::BufferView> views;
  auto status = BuildBufferViews(req.data, &views);
  if (!status.ok()) {
    wrapper(status);
    return;
  }

  blockcache::BlockHandle handle = ToCacheHandle(req.handle);
  blockcache::PutOption option{.stage = req.write_back};
  SubmitWithRetry(wrapper, [this, handle, &views, &wrapper, option]() {
    return cache_->AsyncPut(handle,
                            blockcache::BufferViews(views.data(), views.size()),
                            wrapper, option);
  });
}

void BlockStoreImpl::PrefetchAsync(ContextSPtr ctx, PrefetchReq req,
                                   StatusCallback callback) {
  auto span = hub_->GetTraceManager()->StartChildSpan(
      "BlockStoreImpl::PrefetchAsync",
      ctx != nullptr ? ctx->GetTraceSpan() : nullptr);

  int64_t start_us = butil::cpuwide_time_us();

  blockcache::AsyncCallback wrapper = [start_us, req, cb = std::move(callback),
                                       span](Status s) {
    BlockStoreAccessLogGuard log(start_us, [&]() {
      return fmt::format("prefetch_async ({}, {}) : {}", req.handle.Filename(),
                         req.handle.StoreSize(), s.ToString());
    });
    SpanScope::End(span);
    cb(s);
  };

  if (direct_passthrough_) {
    ValidateBlockHandle(req.handle);
    wrapper(Status::NotSupport("there is no cache tier to prefetch into"));
    return;
  }

  blockcache::BlockHandle handle = ToCacheHandle(req.handle);
  SubmitWithRetry(wrapper, [this, handle, &wrapper]() {
    return cache_->AsyncPrefetch(handle, wrapper);
  });
}

void BlockStoreImpl::DeleteAsync(ContextSPtr ctx, DeleteReq req,
                                 StatusCallback callback) {
  auto span = hub_->GetTraceManager()->StartChildSpan(
      "BlockStoreImpl::DeleteAsync",
      ctx != nullptr ? ctx->GetTraceSpan() : nullptr);

  int64_t start_us = butil::cpuwide_time_us();

  blockcache::AsyncCallback wrapper = [start_us, req, cb = std::move(callback),
                                       span](Status s) {
    BlockStoreAccessLogGuard log(start_us, [&]() {
      return fmt::format("delete_async ({}) : {}", req.handle.Filename(),
                         s.ToString());
    });
    SpanScope::End(span);
    cb(s);
  };

  if (direct_passthrough_) {
    // BlockStore::DeleteAsync invalidates local/group cache entries only;
    // backend object deletion is owned by MDS GC. With cache disabled, this
    // matches TierCache::Delete and completes immediately with OK.
    ValidateBlockHandle(req.handle);
    wrapper(Status::OK());
    return;
  }

  blockcache::BlockHandle handle = ToCacheHandle(req.handle);
  SubmitWithRetry(wrapper, [this, handle, &wrapper]() {
    return cache_->AsyncDelete(handle, wrapper);
  });
}

bool BlockStoreImpl::EnableCache() const {
  return blockcache::FLAGS_cache_store == "disk" ||
         !blockcache::FLAGS_cache_group.empty();
}

bool BlockStoreImpl::ScheduleDirectPutRetry(
    blockaccess::PutObjectAsyncContextSPtr ctx) {
  auto* arg = new DirectPutRetryArg{this, std::move(ctx)};
  bthread_t tid;
  if (bthread_start_background(&tid, nullptr,
                               &BlockStoreImpl::RunDirectPutRetry, arg) != 0) {
    delete arg;
    return false;
  }
  return true;
}

void* BlockStoreImpl::RunDirectPutRetry(void* raw) {
  std::unique_ptr<DirectPutRetryArg> arg(static_cast<DirectPutRetryArg*>(raw));
  BlockStoreImpl* self = arg->self;
  auto& ctx = arg->ctx;
  const uint64_t total_us =
      blockaccess::ComputeDirectRetryBackoffNs(ctx->retry, /*is_put=*/true) /
      1000ULL;
  uint64_t slept_us = 0;
  while (slept_us < total_us) {
    if (self->stopping_.load(std::memory_order_acquire)) {
      ctx->status = Status::Stop("block store shutting down");
      ctx->max_retries = 0;
      auto cb = ctx->cb;
      cb(ctx);
      return nullptr;
    }
    const uint64_t slice_us =
        std::min<uint64_t>(kDirectRetrySliceUs, total_us - slept_us);
    bthread_usleep(slice_us);
    slept_us += slice_us;
  }
  if (self->stopping_.load(std::memory_order_acquire)) {
    ctx->status = Status::Stop("block store shutting down");
    ctx->max_retries = 0;
    auto cb = ctx->cb;
    cb(ctx);
    return nullptr;
  }
  self->direct_accesser_->AsyncPut(ctx->origin_key, ctx);
  return nullptr;
}

bool BlockStoreImpl::ScheduleDirectGetRetry(
    blockaccess::GetObjectAsyncContextSPtr ctx) {
  auto* arg = new DirectGetRetryArg{this, std::move(ctx)};
  bthread_t tid;
  if (bthread_start_background(&tid, nullptr,
                               &BlockStoreImpl::RunDirectGetRetry, arg) != 0) {
    delete arg;
    return false;
  }
  return true;
}

void* BlockStoreImpl::RunDirectGetRetry(void* raw) {
  std::unique_ptr<DirectGetRetryArg> arg(static_cast<DirectGetRetryArg*>(raw));
  BlockStoreImpl* self = arg->self;
  auto& ctx = arg->ctx;
  const uint64_t total_us =
      blockaccess::ComputeDirectRetryBackoffNs(ctx->retry, /*is_put=*/false) /
      1000ULL;
  uint64_t slept_us = 0;
  while (slept_us < total_us) {
    if (self->stopping_.load(std::memory_order_acquire)) {
      ctx->status = Status::Stop("block store shutting down");
      ctx->max_retries = 0;
      auto cb = ctx->cb;
      cb(ctx);
      return nullptr;
    }
    const uint64_t slice_us =
        std::min<uint64_t>(kDirectRetrySliceUs, total_us - slept_us);
    bthread_usleep(slice_us);
    slept_us += slice_us;
  }
  if (self->stopping_.load(std::memory_order_acquire)) {
    ctx->status = Status::Stop("block store shutting down");
    ctx->max_retries = 0;
    auto cb = ctx->cb;
    cb(ctx);
    return nullptr;
  }
  self->direct_accesser_->AsyncGet(ctx->origin_key, ctx);
  return nullptr;
}

template <typename TrySubmit>
void BlockStoreImpl::SubmitWithRetry(const blockcache::AsyncCallback& callback,
                                     const TrySubmit& try_submit) {
  pending_.fetch_add(1, std::memory_order_acq_rel);

  int64_t start_us = butil::cpuwide_time_us();
  for (;;) {
    if (try_submit()) {
      break;
    }
    if (stopping_.load(std::memory_order_acquire)) {
      callback(Status::Stop("block store shutting down"));
      break;
    }
    if (butil::cpuwide_time_us() - start_us > kSubmitRetryTimeoutUs) {
      callback(Status::Internal("blockcache submit queue full"));
      break;
    }
    bthread_usleep(kSubmitRetryDelayUs);
  }

  pending_.fetch_sub(1, std::memory_order_acq_rel);
}

void BlockStoreImpl::ValidateBlockHandle(const BlockHandle& in) {
  in.Visit([&](const auto& key) {
    if constexpr (!std::is_same_v<std::decay_t<decltype(key)>, BlockKey>) {
      CHECK(false) << "tensor block is not supported by blockstore: "
                   << key.Filename();
    }
  });
}

blockcache::BlockHandle BlockStoreImpl::ToCacheHandle(const BlockHandle& in) {
  return in.Visit([&](const auto& key) -> blockcache::BlockHandle {
    if constexpr (std::is_same_v<std::decay_t<decltype(key)>, BlockKey>) {
      return blockcache::BlockHandle{.fs_id = in.FsId(),
                                     .id = key.id,
                                     .index = key.index,
                                     .size = key.size};
    } else {
      CHECK(false) << "tensor block is not supported by blockcache: "
                   << key.Filename();
      return blockcache::BlockHandle{};
    }
  });
}

Status BlockStoreImpl::BuildBufferViews(
    const IOBuffer& data, std::vector<blockcache::BufferView>* views) {
  views->clear();
  for (const auto& iov : data.Fetch()) {
    char* base = static_cast<char*>(iov.iov_base);
    size_t len = iov.iov_len;
    if (len == 0) {
      continue;
    }

    if (!views->empty()) {
      auto& last = views->back();
      char* last_end = static_cast<char*>(last.data) + last.size;
      if (last_end == base && last.size + len <= UINT32_MAX) {
        last.size += len;
        continue;
      }
    }

    if (views->size() == blockcache::kMaxBufferViews) {
      return Status::InvalidParam("block has too many buffer segments");
    }
    views->emplace_back(base, static_cast<uint32_t>(len));
  }

  return Status::OK();
}

Status BlockStoreImpl::BuildPayloadSegments(
    const IOBuffer& data, std::vector<blockaccess::PayloadSegment>* segments) {
  segments->clear();
  for (const auto& iov : data.Fetch()) {
    const char* base = static_cast<const char*>(iov.iov_base);
    const size_t len = iov.iov_len;
    if (len == 0) {
      continue;
    }

    if (!segments->empty()) {
      auto& last = segments->back();
      if (last.data + last.size == base) {
        last.size += len;
        continue;
      }
    }

    if (segments->size() == blockcache::kMaxBufferViews) {
      return Status::InvalidParam("block has too many buffer segments");
    }
    segments->push_back({base, len});
  }

  if (segments->empty()) {
    return Status::InvalidParam("block payload is empty");
  }
  return Status::OK();
}

std::unique_ptr<BlockStore> NewBlockStore(VFSHub* hub, std::string uuid,
                                          uint32_t fs_id, uint64_t block_size) {
  return std::make_unique<BlockStoreImpl>(hub, std::move(uuid), fs_id,
                                          block_size);
}

}  // namespace vfs
}  // namespace client
}  // namespace dingofs
