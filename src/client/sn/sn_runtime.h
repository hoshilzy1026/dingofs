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

#ifndef DINGOFS_CLIENT_SN_SN_RUNTIME_H_
#define DINGOFS_CLIENT_SN_SN_RUNTIME_H_

#include <cstddef>
#include <memory>
#include <vector>

#include "blockcache/core/runtime/runtime.h"
#include "client/sn/daos_transport.h"
#include "client/sn/io_ctx.h"
#include "client/sn/types.h"

namespace dingofs {
namespace client {
namespace sn {

class SnRuntime {
 public:
  struct Options {
    std::vector<int> cpu_of_shard;  // empty -> unpinned `shards` count
    unsigned shards{4};
    PollMode poll_mode{PollMode::kLowLatency};
    bool prewarm{true};
    size_t io_ctx_pool_cap{2048};
    size_t buf_pool_count{128};
    size_t buf_block_bytes{4096};
  };

  SnRuntime(Options opts, IDaosTransport* transport);
  ~SnRuntime();

  SnRuntime(const SnRuntime&) = delete;
  SnRuntime& operator=(const SnRuntime&) = delete;

  int Start();
  void Stop();

  unsigned ShardCount() const noexcept { return shard_count_; }
  IDaosTransport* Transport() const noexcept { return transport_; }

  // P0-3: Single linearized Vyukov-equivalent MPSC inbox via blockcache::PostTo.
  bool PostWork(unsigned shard_id, IoCtx* ctx);

  IoCtxPool* PoolForShard(unsigned shard_id) const;
  BufPool* BufPoolForShard(unsigned shard_id) const;

 private:
  Options opts_;
  IDaosTransport* transport_;
  unsigned shard_count_{0};
  std::unique_ptr<blockcache::Runtime> runtime_;
  std::vector<std::unique_ptr<IoCtxPool>> io_pools_;
  std::vector<std::unique_ptr<BufPool>> buf_pools_;
  bool started_{false};
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_SN_RUNTIME_H_
