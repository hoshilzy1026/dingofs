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

#ifndef DINGOFS_CLIENT_VFS_HUB_SN_DATA_BRIDGE_H_
#define DINGOFS_CLIENT_VFS_HUB_SN_DATA_BRIDGE_H_

#include <cstdint>
#include <memory>

#include "client/vfs/vfs_meta.h"
#include "common/blockaccess/accesser_common.h"
#include "common/meta.h"
#include "common/status.h"
#include "common/types.h"

namespace dingofs {
namespace client {
namespace vfs {

class MetaWrapper;

// Bridges legacy synchronous VFS/FUSE data-plane entrypoints onto the
// Shared-Nothing ChunkEngine + LibdaosTransport stack without modifying FUSE.
class SnDataBridge {
 public:
  SnDataBridge();
  ~SnDataBridge();

  SnDataBridge(const SnDataBridge&) = delete;
  SnDataBridge& operator=(const SnDataBridge&) = delete;

  Status Start(const FsInfo& fs_info, const blockaccess::DaosOptions& daos_opts,
               MetaWrapper* meta, MetaSystemType meta_type);

  void Stop();

  Status OnOpen(Ino ino, uint64_t fh);
  Status OnRelease(Ino ino, uint64_t fh, bool writable);

  Status ReadSync(Ino ino, uint64_t offset, uint64_t size, char* buf,
                  uint64_t* out_rsize);

  Status WriteSync(Ino ino, uint64_t offset, const char* buf, uint64_t size,
                   int open_flags, uint64_t* out_wsize);

  Status FsyncSync(Ino ino, uint64_t fh);
  Status FsyncSync(Ino ino);

  Status TruncateSync(Ino ino, uint64_t new_size, Attr* out_attr);
  Status FallocateSync(Ino ino, int mode, uint64_t offset, uint64_t length);

  void MergeAttrFromInodePub(Ino ino, Attr* attr) const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace vfs
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_VFS_HUB_SN_DATA_BRIDGE_H_
