/*
 * Copyright (c) 2025 dingodb.com, Inc. All Rights Reserved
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

#ifndef DINGOFS_CLIENT_VFS_META_H_
#define DINGOFS_CLIENT_VFS_META_H_

#include <cstdint>
#include <functional>
#include <string>

#include "common/meta.h"
#include "common/status.h"
#include "fmt/format.h"

namespace dingofs {
namespace client {
namespace vfs {

using Ino = dingofs::Ino;
using FileType = dingofs::FileType;
using Attr = dingofs::Attr;
using DirEntry = dingofs::DirEntry;
using FsStat = dingofs::FsStat;
using ReadDirHandler = dingofs::ReadDirHandler;

enum FsStatus : uint8_t {
  kInit = 1,
  kNormal = 2,
  kDeleted = 3,
  kRecycling = 4,
};

inline std::string FsStatus2Str(const FsStatus& fs_status) {
  switch (fs_status) {
    case kInit:
      return "Init";
    case kNormal:
      return "Normal";
    case kDeleted:
      return "Deleted";
    case kRecycling:
      return "Recycling";
    default:
      return "Unknown";
  }
}

inline std::string FileType2Str(const FileType& file_type) {
  switch (file_type) {
    case dingofs::kDirectory:
      return "Directory";
    case dingofs::kSymlink:
      return "Symlink";
    case dingofs::kFile:
      return "File";
    default:
      return "Unknown";
  }
}

// Slice describes a contiguous range of physical data within a chunk.
// Fields align with proto/dingofs/mds.proto::Slice (uint32 in proto).
// Use signed int32_t internally so that subtraction bugs surface as
// negative values instead of silent wrap-around.
// Actual values are bounded by chunk_size (typically 64 MB), well within
// int32_t range (2 GB).
struct Slice {
  uint64_t id{0};   // slice ID (globally unique, no arithmetic)
  int32_t size{0};  // total physical data size of the slice
  int32_t off{0};   // read offset within the slice (for CopyFileRange/Clone)
  int32_t len{0};   // logical length of this mapping
  int32_t pos{0};   // start byte position within the owning chunk

  int32_t End() const { return pos + len; }
  std::string ToString() const {
    return fmt::format("slice({} [{},{}))", id, pos, pos + len);
  }
};

enum StoreType : uint8_t {
  kS3 = 1,
  kRados = 2,
  kLocalFile = 3,
  kDaos = 4,
};

inline std::string StoreType2Str(const StoreType& store_type) {
  switch (store_type) {
    case kS3:
      return "S3";
    case kRados:
      return "Rados";
    case kLocalFile:
      return "LocalFile";
    case kDaos:
      return "Daos";
    default:
      return "Unknown";
  }
}

struct S3Info {
  std::string ak;
  std::string sk;
  std::string endpoint;
  std::string bucket_name;
};

struct RadosInfo {
  std::string user_name;
  std::string key;
  std::string mon_host;
  std::string pool_name;
  std::string cluster_name;
};

struct LocalFileInfo {
  std::string path;
};

struct DaosInfo {
  std::string sys_name;
  std::string pool;
  std::string pool_uuid;
  std::string container;
  std::string container_uuid;
  bool exclusive_container{true};

  uint32_t layout_version{1};
  std::string otype{"DAOS_OT_MULTI_UINT64"};
  uint32_t obj_shards{1024};
  uint32_t dkey_buckets{64};
  std::string rp_oclass{"RP_2G1"};
  std::string ec_oclass{"EC_2P1G1"};
  uint32_t ec_cell_sz{131072};
  uint32_t full_stripe_bytes{262144};

  uint32_t rd_fac{1};
  uint32_t rd_lvl{2};
  std::string csum{"crc32"};
  uint32_t csum_chunk_size{32768};
  bool csum_server_verify{true};
};

struct StorageInfo {
  StoreType store_type;
  S3Info s3_info;
  RadosInfo rados_info;
  LocalFileInfo file_info;
  DaosInfo daos_info;
};

struct FsInfo {
  std::string name;
  uint32_t id;
  int32_t chunk_size;
  int32_t block_size;
  std::string uuid;
  StorageInfo storage_info;
  FsStatus status;
  // Filesystem creation time (unix seconds). 0 for filesystems created before
  // this field existed. Used to pin synthesized attrs (e.g. .trash) to a
  // stable timestamp so kernel attr/dentry caches stay valid across calls.
  uint64_t create_time_s{0};
  // Trash retention days; 0 means trash is disabled. Pinned at mount time;
  // runtime `updatefs --trash_days=...` requires remount to take effect.
  uint32_t trash_days{0};
  // 是否对本 fs 启用 uid/gid 自动映射（runtime-mutable，可经心跳热切换）。
  bool enable_uid_gid_map{false};
};

using DoneClosure = std::function<void(const Status& status)>;

}  // namespace vfs
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_VFS_META_H_