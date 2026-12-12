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

#ifndef DINGOFS_CLIENT_SN_ASYNC_META_H_
#define DINGOFS_CLIENT_SN_ASYNC_META_H_

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <functional>
#include <string>
#include <vector>

#include "client/sn/types.h"

namespace dingofs {
namespace client {
namespace sn {

using MetaAttrCb = std::function<void(int rc, const Attr& attr)>;
using MetaAllocSliceCb =
    std::function<void(int rc, SliceId base_id, uint32_t count)>;
using MetaReadSliceCb = std::function<void(
    int rc, uint64_t version, const std::vector<Slice>& slices,
    const std::vector<SliceId>& compacted_slices)>;
using MetaWriteSliceCb =
    std::function<void(int rc, uint64_t chunk_version, uint64_t new_length)>;
using MetaVoidCb = std::function<void(int rc)>;
using MetaReadlinkCb = std::function<void(int rc, const std::string& target)>;
using MetaReaddirCb =
    std::function<void(int rc, const std::vector<DirEntry>& entries)>;
using MetaXattrGetCb = std::function<void(int rc, const std::string& value)>;
using MetaXattrListCb =
    std::function<void(int rc, const std::vector<std::string>& names)>;

// P1-7: Enforce POSIX permission checks using kernel-authenticated peer
// credentials (uid, gid, supplementary groups) rather than client-claimed IDs.
inline bool CheckPosixAccess(const Attr& attr, const PeerCred& cred,
                             int access_mask) {
  if (access_mask == 0 || cred.uid == 0) {
    return true;
  }
  uint32_t perms = 0;
  if (cred.uid == attr.uid) {
    perms = (attr.mode >> 6) & 7U;
  } else if (cred.gid == attr.gid ||
             std::find(cred.groups.begin(), cred.groups.end(), attr.gid) !=
                 cred.groups.end()) {
    perms = (attr.mode >> 3) & 7U;
  } else {
    perms = attr.mode & 7U;
  }
  const uint32_t need = static_cast<uint32_t>(access_mask) & 7U;
  return (perms & need) == need;
}

class IAsyncMeta {
 public:
  virtual ~IAsyncMeta() = default;

  virtual void CreateFile(Ino ino, uint64_t initial_len, MetaAttrCb cb) = 0;
  virtual void GetAttr(Ino ino, MetaAttrCb cb) = 0;

  virtual void AllocSliceId(uint32_t count, MetaAllocSliceCb cb) = 0;
  virtual void ReadSlice(Ino ino, ChunkIdx chunk_idx, uint64_t expected_version,
                         bool bypass_version_cache, MetaReadSliceCb cb) = 0;
  virtual void WriteSlice(Ino ino, ChunkIdx chunk_idx,
                          const std::vector<Slice>& delta_slices,
                          MetaWriteSliceCb cb) = 0;

  virtual void FlushFile(Ino ino, uint64_t length, MetaAttrCb cb) = 0;
  virtual void RollbackFile(Ino ino, uint64_t length, MetaAttrCb cb) = 0;
  virtual void SetAttrSize(Ino ino, uint64_t new_size, MetaAttrCb cb) = 0;
  virtual void Fallocate(Ino ino, FallocateMode mode, uint64_t off,
                         uint64_t len, MetaAttrCb cb) = 0;

  // Extended POSIX namespace & session metadata (Phase 2).
  virtual void Lookup(Ino parent, const std::string& name, MetaAttrCb cb) {
    (void)parent;
    (void)name;
    cb(-ENOTSUP, Attr{});
  }
  virtual void Mkdir(Ino parent, const std::string& name, uint32_t mode,
                     uint32_t uid, uint32_t gid, MetaAttrCb cb) {
    (void)parent;
    (void)name;
    (void)mode;
    (void)uid;
    (void)gid;
    cb(-ENOTSUP, Attr{});
  }
  virtual void CreateNode(Ino parent, const std::string& name, uint32_t mode,
                          uint32_t uid, uint32_t gid, bool excl,
                          MetaAttrCb cb) {
    (void)parent;
    (void)name;
    (void)mode;
    (void)uid;
    (void)gid;
    (void)excl;
    cb(-ENOTSUP, Attr{});
  }
  virtual void Unlink(Ino parent, const std::string& name, MetaVoidCb cb) {
    (void)parent;
    (void)name;
    cb(-ENOTSUP);
  }
  virtual void Rmdir(Ino parent, const std::string& name, MetaVoidCb cb) {
    (void)parent;
    (void)name;
    cb(-ENOTSUP);
  }
  virtual void Rename(Ino old_parent, const std::string& old_name,
                      Ino new_parent, const std::string& new_name,
                      MetaVoidCb cb) {
    (void)old_parent;
    (void)old_name;
    (void)new_parent;
    (void)new_name;
    cb(-ENOTSUP);
  }
  virtual void Link(Ino ino, Ino new_parent, const std::string& new_name,
                    MetaAttrCb cb) {
    (void)ino;
    (void)new_parent;
    (void)new_name;
    cb(-ENOTSUP, Attr{});
  }
  virtual void Symlink(Ino parent, const std::string& name,
                       const std::string& target, uint32_t uid, uint32_t gid,
                       MetaAttrCb cb) {
    (void)parent;
    (void)name;
    (void)target;
    (void)uid;
    (void)gid;
    cb(-ENOTSUP, Attr{});
  }
  virtual void Readlink(Ino ino, MetaReadlinkCb cb) {
    (void)ino;
    cb(-ENOTSUP, "");
  }
  virtual void Readdir(Ino dir, MetaReaddirCb cb) {
    (void)dir;
    cb(-ENOTSUP, {});
  }
  virtual void SetAttr(Ino ino, const SetAttrReq& req, MetaAttrCb cb) {
    (void)ino;
    (void)req;
    cb(-ENOTSUP, Attr{});
  }
  virtual void SetXattr(Ino ino, const std::string& name,
                        const std::string& val, XattrFlags flags,
                        MetaVoidCb cb) {
    (void)ino;
    (void)name;
    (void)val;
    (void)flags;
    cb(-ENOTSUP);
  }
  virtual void GetXattr(Ino ino, const std::string& name, MetaXattrGetCb cb) {
    (void)ino;
    (void)name;
    cb(-ENOTSUP, "");
  }
  virtual void RemoveXattr(Ino ino, const std::string& name, MetaVoidCb cb) {
    (void)ino;
    (void)name;
    cb(-ENOTSUP);
  }
  virtual void ListXattr(Ino ino, MetaXattrListCb cb) {
    (void)ino;
    cb(-ENOTSUP, {});
  }
  virtual void OpenSession(Ino ino, uint64_t session_id, MetaVoidCb cb) {
    (void)ino;
    (void)session_id;
    cb(0);
  }
  virtual void ReattachOpenSession(Ino ino, uint64_t session_id,
                                   MetaVoidCb cb) {
    OpenSession(ino, session_id, std::move(cb));
  }
  virtual void CloseSession(Ino ino, uint64_t session_id, MetaVoidCb cb) {
    (void)ino;
    (void)session_id;
    cb(0);
  }
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_ASYNC_META_H_
