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

#ifndef DINGOFS_CLIENT_SN_DAOS_TRANSPORT_H_
#define DINGOFS_CLIENT_SN_DAOS_TRANSPORT_H_

#include <cstdint>

#include "blockcache/core/reactor/reactor.h"
#include "client/sn/types.h"
#include "common/blockaccess/daos/daos_common.h"

namespace dingofs {
namespace client {
namespace sn {

using DaosDoneFn = void (*)(void* ctx, int rc, uint32_t bytes);

class IDaosTransport {
 public:
  virtual ~IDaosTransport() = default;

  virtual int AttachShard(unsigned shard_id, blockcache::Reactor* reactor,
                          PollMode mode) = 0;
  virtual void DetachShard(unsigned shard_id) = 0;
  virtual int PrewarmShard(unsigned shard_id) = 0;

  virtual int SubmitPut(unsigned shard_id,
                        const blockaccess::DaosKeyRoute& route,
                        const void* data, uint32_t len, DaosDoneFn cb,
                        void* ctx) = 0;
  virtual int SubmitGetRange(unsigned shard_id,
                             const blockaccess::DaosKeyRoute& route,
                             uint32_t offset, void* buf, uint32_t len,
                             DaosDoneFn cb, void* ctx) = 0;
  int SubmitGet(unsigned shard_id, const blockaccess::DaosKeyRoute& route,
                void* buf, uint32_t len, DaosDoneFn cb, void* ctx) {
    return SubmitGetRange(shard_id, route, 0, buf, len, cb, ctx);
  }
  virtual int SubmitPunch(unsigned shard_id,
                          const blockaccess::DaosKeyRoute& route, DaosDoneFn cb,
                          void* ctx) = 0;

  virtual uint32_t Inflight(unsigned shard_id) const = 0;
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_DAOS_TRANSPORT_H_
