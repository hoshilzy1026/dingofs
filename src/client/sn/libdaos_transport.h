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

#ifndef DINGOFS_CLIENT_SN_LIBDAOS_TRANSPORT_H_
#define DINGOFS_CLIENT_SN_LIBDAOS_TRANSPORT_H_

#ifdef DINGOFS_SN_WITH_LIBDAOS

#include <daos.h>
#include <cstdint>
#include <memory>
#include <mutex>
#include <vector>

#include "client/sn/daos_transport.h"
#include "common/blockaccess/daos/daos_common.h"

namespace dingofs {
namespace client {
namespace sn {

class LibdaosTransport final : public IDaosTransport {
 public:
  struct Config {
    blockaccess::DaosOptions options;
    uint32_t max_inflight_per_shard{512};
  };

  explicit LibdaosTransport(Config cfg);
  ~LibdaosTransport() override;

  LibdaosTransport(const LibdaosTransport&) = delete;
  LibdaosTransport& operator=(const LibdaosTransport&) = delete;

  int Init();
  void Close();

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

  daos_handle_t ContainerHandle() const;
  const blockaccess::DaosOptions& DaosOpts() const { return cfg_.options; }
  uint64_t HandleRebuildCount() const;

 private:
  struct Impl;
  class DaosEqPoller;

  DaosEqPoller* PollerFor(unsigned shard_id) const;

  Config cfg_;
  std::unique_ptr<Impl> impl_;
  mutable std::mutex shards_mu_;
  std::vector<std::unique_ptr<DaosEqPoller>> shards_;
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_SN_WITH_LIBDAOS
#endif  // DINGOFS_CLIENT_SN_LIBDAOS_TRANSPORT_H_
