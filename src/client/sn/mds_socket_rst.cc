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

#include "client/sn/mds_socket_rst.h"

#include <glog/logging.h>
#include <sys/socket.h>

#include <cerrno>

#include "brpc/socket_map.h"

namespace dingofs {
namespace client {
namespace sn {

void LingerAppConnect::StartConnect(const brpc::Socket* socket,
                                    void (*done)(int err, void* data),
                                    void* data) {
  if (socket != nullptr) {
    const int fd = socket->fd();
    if (fd >= 0) {
      const int rc = SetSocketLingerZero(fd);
      if (rc != 0) {
        LOG(WARNING) << "LingerAppConnect failed to set SO_LINGER on fd=" << fd
                     << " err=" << -rc;
      }
    }
  }
  done(0, data);
}

void LingerAppConnect::StopConnect(brpc::Socket*) {}

std::shared_ptr<brpc::AppConnect> SharedLingerAppConnect() {
  static auto instance = std::make_shared<LingerAppConnect>();
  return instance;
}

int SetSocketLingerZero(int fd) {
  if (fd < 0) return -EBADF;
  struct linger sl {};
  sl.l_onoff = 1;
  sl.l_linger = 0;
  if (::setsockopt(fd, SOL_SOCKET, SO_LINGER, &sl, sizeof(sl)) != 0) {
    return -errno;
  }
  return 0;
}

int VerifySocketLingerZero(int fd, bool* out_enabled) {
  if (out_enabled != nullptr) *out_enabled = false;
  if (fd < 0) return -EBADF;
  struct linger sl {};
  socklen_t len = sizeof(sl);
  if (::getsockopt(fd, SOL_SOCKET, SO_LINGER, &sl, &len) != 0) {
    return -errno;
  }
  if (out_enabled != nullptr) {
    *out_enabled = (sl.l_onoff != 0 && sl.l_linger == 0);
  }
  return 0;
}

int InitRstBrpcChannel(brpc::Channel* channel, const butil::EndPoint& ep,
                       const brpc::ChannelOptions& base_opts,
                       bool* out_preinserted) {
  if (out_preinserted != nullptr) *out_preinserted = false;
  if (channel == nullptr) return -EINVAL;

  brpc::ChannelOptions opts = base_opts;
  opts.connection_type = brpc::CONNECTION_TYPE_SINGLE;
  opts.protocol = brpc::PROTOCOL_BAIDU_STD;
  opts.connection_group.clear();

  brpc::SocketOptions sopt;
  sopt.remote_side = ep;
  sopt.app_connect = SharedLingerAppConnect();
  brpc::SocketId pre_sid = brpc::INVALID_SOCKET_ID;
  if (brpc::SocketMapInsert(brpc::SocketMapKey(ep), &pre_sid, sopt) == 0 &&
      out_preinserted != nullptr) {
    *out_preinserted = true;
  }

  return channel->Init(ep, &opts);
}

void CleanupRstBrpcSocketMapEntry(const butil::EndPoint& ep) {
  brpc::SocketMapRemove(brpc::SocketMapKey(ep));
}

int EnsureLingerOnEndpoint(const butil::EndPoint& ep, bool* out_verified) {
  if (out_verified != nullptr) *out_verified = false;
  std::vector<brpc::SocketId> ids;
  brpc::SocketMapList(&ids);

  int last_err = 0;
  bool verified_any = false;
  for (brpc::SocketId sid : ids) {
    brpc::SocketUniquePtr ptr;
    if (brpc::Socket::Address(sid, &ptr) != 0 || !ptr) continue;
    if (ptr->remote_side() != ep) continue;
    const int fd = ptr->fd();
    if (fd < 0) continue;
    const int s_rc = SetSocketLingerZero(fd);
    if (s_rc != 0) {
      last_err = s_rc;
      continue;
    }
    bool enabled = false;
    if (VerifySocketLingerZero(fd, &enabled) == 0 && enabled) {
      verified_any = true;
    }
  }
  if (out_verified != nullptr) {
    *out_verified = verified_any;
  }
  return last_err;
}

size_t ForceResetMdsSockets(const std::vector<butil::EndPoint>& endpoints) {
  std::vector<brpc::SocketId> ids;
  brpc::SocketMapList(&ids);

  size_t reset_count = 0;
  for (brpc::SocketId sid : ids) {
    brpc::SocketUniquePtr ptr;
    if (brpc::Socket::Address(sid, &ptr) != 0 || !ptr) continue;
    bool match = false;
    for (const auto& ep : endpoints) {
      if (ptr->remote_side() == ep) {
        match = true;
        break;
      }
    }
    if (!match) continue;
    const int fd = ptr->fd();
    if (fd >= 0) {
      SetSocketLingerZero(fd);
    }
    ptr->SetFailed(ECONNRESET, "sn self-fenced RST");
    ++reset_count;
  }
  return reset_count;
}

}  // namespace sn
}  // namespace client
}  // namespace dingofs
