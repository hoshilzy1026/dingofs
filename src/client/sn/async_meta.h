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

#include <cstdint>
#include <functional>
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
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_ASYNC_META_H_
