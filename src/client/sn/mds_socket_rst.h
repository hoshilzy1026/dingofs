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

#ifndef DINGOFS_CLIENT_SN_MDS_SOCKET_RST_H_
#define DINGOFS_CLIENT_SN_MDS_SOCKET_RST_H_

#include <cstddef>
#include <memory>
#include <vector>

#include "brpc/channel.h"
#include "brpc/socket.h"
#include "brpc/socket_id.h"
#include "butil/endpoint.h"

namespace dingofs {
namespace client {
namespace sn {

// E6 + D2: bRPC AppConnect hook that applies SO_LINGER{l_onoff=1, l_linger=0}
// on the underlying TCP fd upon connect so process crash (kill -9) or
// explicit SetFailed() aborts via TCP RST instead of FIN retransmits.
class LingerAppConnect final : public brpc::AppConnect {
 public:
  void StartConnect(const brpc::Socket* socket,
                    void (*done)(int err, void* data), void* data) override;
  void StopConnect(brpc::Socket* socket) override;
};

std::shared_ptr<brpc::AppConnect> SharedLingerAppConnect();

// Sets SO_LINGER{1, 0} directly on a socket fd. Returns 0 or -errno.
int SetSocketLingerZero(int fd);

// Queries SO_LINGER on fd; sets *out_enabled = (l_onoff != 0 && l_linger == 0).
int VerifySocketLingerZero(int fd, bool* out_enabled);

// Initializes a single-connection bRPC channel to `ep` and binds a
// LingerAppConnect socket in brpc's SocketMap when signature matches.
int InitRstBrpcChannel(brpc::Channel* channel, const butil::EndPoint& ep,
                       const brpc::ChannelOptions& base_opts,
                       bool* out_preinserted = nullptr);

// Removes any pre-inserted SocketMap entry created by InitRstBrpcChannel.
void CleanupRstBrpcSocketMapEntry(const butil::EndPoint& ep);

// Scans connected brpc sockets for `ep`, enforces SO_LINGER{1, 0} on every
// open fd, and verifies at least one connected fd if `out_verified` is set.
int EnsureLingerOnEndpoint(const butil::EndPoint& ep,
                           bool* out_verified = nullptr);

// D2: Forces immediate TCP RST on all open sockets matching `endpoints`.
size_t ForceResetMdsSockets(const std::vector<butil::EndPoint>& endpoints);

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_MDS_SOCKET_RST_H_
