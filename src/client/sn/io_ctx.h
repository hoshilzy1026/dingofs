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

#ifndef DINGOFS_CLIENT_SN_IO_CTX_H_
#define DINGOFS_CLIENT_SN_IO_CTX_H_

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <vector>

#include "blockcache/core/runtime/shard_inbox.h"
#include "client/sn/types.h"

namespace dingofs {
namespace client {
namespace sn {

enum class IoOp : uint8_t {
  kNone = 0,
  kRead,
  kWrite,
  kFsync,
  kTruncate,
  kFallocate,
  kMarkDirty,
  kFence,
  kUnfence,
  kRollbackFence,
  kCustom,
};

// Pre-allocated, intrusive state-machine context used on hot data paths with
// zero heap allocation. Inherits InboxWork so it can be posted directly across
// cores via blockcache::PostTo (linearized MPSC ShardInbox).
struct IoCtx : public blockcache::InboxWork {
  IoOp op{IoOp::kNone};
  uint16_t owner_shard{0};
  Ino ino{0};
  ChunkIdx chunk_idx{0};
  uint64_t offset{0};
  uint32_t len{0};
  uint64_t req_epoch{0};
  SeqNo write_seq{0};
  void* buf{nullptr};
  int32_t status{0};
  uint32_t bytes_done{0};
  void (*on_complete)(IoCtx*) = nullptr;
  void* user_ctx{nullptr};
  IoCtx* pool_next{nullptr};

  void Reset() {
    next = nullptr;
    run = nullptr;
    op = IoOp::kNone;
    owner_shard = 0;
    ino = 0;
    chunk_idx = 0;
    offset = 0;
    len = 0;
    req_epoch = 0;
    write_seq = 0;
    buf = nullptr;
    status = 0;
    bytes_done = 0;
    on_complete = nullptr;
    user_ctx = nullptr;
  }
};

// Fixed-capacity per-core pool of IoCtx structs (shard-thread confined).
class IoCtxPool {
 public:
  explicit IoCtxPool(size_t capacity = 1024) : storage_(capacity) {
    for (size_t i = capacity; i > 0; --i) {
      IoCtx* ctx = &storage_[i - 1];
      ctx->pool_next = free_head_;
      free_head_ = ctx;
    }
  }

  IoCtxPool(const IoCtxPool&) = delete;
  IoCtxPool& operator=(const IoCtxPool&) = delete;

  IoCtx* Acquire() noexcept {
    if (free_head_ == nullptr) {
      return nullptr;
    }
    IoCtx* ctx = free_head_;
    free_head_ = ctx->pool_next;
    ctx->pool_next = nullptr;
    ctx->Reset();
    ++in_use_;
    return ctx;
  }

  void Release(IoCtx* ctx) noexcept {
    assert(ctx != nullptr);
    assert(in_use_ > 0);
    ctx->Reset();
    ctx->pool_next = free_head_;
    free_head_ = ctx;
    --in_use_;
  }

  size_t capacity() const noexcept { return storage_.size(); }
  size_t in_use() const noexcept { return in_use_; }

 private:
  std::vector<IoCtx> storage_;
  IoCtx* free_head_{nullptr};
  size_t in_use_{0};
};

// Fixed-capacity per-core pool of 4096-aligned fixed-size buffers.
class BufPool {
 public:
  BufPool(size_t count, size_t block_bytes)
      : block_bytes_(block_bytes), count_(count) {
    assert(block_bytes_ > 0);
    if (count_ > 0) {
      const size_t stride = ((block_bytes_ + 4095) / 4096) * 4096;
      stride_ = stride;
      const size_t total = count_ * stride_;
      backing_ = static_cast<uint8_t*>(std::aligned_alloc(4096, total));
      assert(backing_ != nullptr);
      free_indices_.reserve(count_);
      for (size_t i = count_; i > 0; --i) {
        free_indices_.push_back(i - 1);
      }
    }
  }

  ~BufPool() {
    if (backing_ != nullptr) {
      std::free(backing_);
      backing_ = nullptr;
    }
  }

  BufPool(const BufPool&) = delete;
  BufPool& operator=(const BufPool&) = delete;

  uint8_t* Acquire() noexcept {
    if (free_indices_.empty()) {
      return nullptr;
    }
    const size_t idx = free_indices_.back();
    free_indices_.pop_back();
    return backing_ + idx * stride_;
  }

  void Release(uint8_t* ptr) noexcept {
    assert(ptr >= backing_);
    const size_t off = static_cast<size_t>(ptr - backing_);
    assert(off % stride_ == 0);
    const size_t idx = off / stride_;
    assert(idx < count_);
    free_indices_.push_back(idx);
  }

  size_t capacity() const noexcept { return count_; }
  size_t in_use() const noexcept { return count_ - free_indices_.size(); }
  size_t block_bytes() const noexcept { return block_bytes_; }

 private:
  size_t block_bytes_{0};
  size_t stride_{0};
  size_t count_{0};
  uint8_t* backing_{nullptr};
  std::vector<size_t> free_indices_;
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_IO_CTX_H_
