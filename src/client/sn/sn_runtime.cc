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

#include "client/sn/sn_runtime.h"

#include <glog/logging.h>

#include <utility>

#include "blockcache/core/reactor/coroutine.h"
#include "blockcache/core/runtime/smp.h"

namespace dingofs {
namespace client {
namespace sn {

SnRuntime::SnRuntime(Options opts, IDaosTransport* transport)
    : opts_(std::move(opts)), transport_(transport) {}

SnRuntime::~SnRuntime() { Stop(); }

int SnRuntime::Start() {
  if (started_) {
    return 0;
  }

  blockcache::ShardLayout layout =
      opts_.cpu_of_shard.empty()
          ? blockcache::ShardLayout::Unpinned(opts_.shards)
          : blockcache::ShardLayout::FromCpus(opts_.cpu_of_shard);
  shard_count_ = layout.shard_count();

  io_pools_.resize(shard_count_);
  buf_pools_.resize(shard_count_);

  blockcache::RuntimeOptions rt_opts;
  rt_opts.enable_io_ring = false;
  runtime_ = std::make_unique<blockcache::Runtime>(std::move(layout), rt_opts);
  runtime_->Start();

  std::vector<int> rcs(shard_count_, 0);
  blockcache::RunOnAllAndWait([this, &rcs](unsigned s) -> blockcache::Future<> {
    io_pools_[s] = std::make_unique<IoCtxPool>(opts_.io_ctx_pool_cap);
    buf_pools_[s] = std::make_unique<BufPool>(opts_.buf_pool_count,
                                              opts_.buf_block_bytes);
    if (transport_ != nullptr) {
      int rc = transport_->AttachShard(s, &blockcache::ThisReactor(),
                                       opts_.poll_mode);
      if (rc == 0 && opts_.prewarm) {
        rc = transport_->PrewarmShard(s);
      }
      rcs[s] = rc;
    }
    return blockcache::MakeReadyFuture<>();
  });

  for (unsigned s = 0; s < shard_count_; ++s) {
    if (rcs[s] != 0) {
      started_ = true;
      Stop();
      return rcs[s];
    }
  }
  started_ = true;
  return 0;
}

void SnRuntime::Stop() {
  if (!runtime_) {
    return;
  }
  if (started_) {
    blockcache::RunOnAllAndWait([this](unsigned s) -> blockcache::Future<> {
      if (transport_ != nullptr) {
        transport_->DetachShard(s);
      }
      io_pools_[s].reset();
      buf_pools_[s].reset();
      return blockcache::MakeReadyFuture<>();
    });
    started_ = false;
  }
  runtime_->Shutdown();
  runtime_->Join();
  runtime_.reset();
  io_pools_.clear();
  buf_pools_.clear();
}

bool SnRuntime::PostWork(unsigned shard_id, IoCtx* ctx) {
  return blockcache::PostTo(shard_id, ctx);
}

IoCtxPool* SnRuntime::PoolForShard(unsigned shard_id) const {
  return shard_id < io_pools_.size() ? io_pools_[shard_id].get() : nullptr;
}

BufPool* SnRuntime::BufPoolForShard(unsigned shard_id) const {
  return shard_id < buf_pools_.size() ? buf_pools_[shard_id].get() : nullptr;
}

}  // namespace sn
}  // namespace client
}  // namespace dingofs
