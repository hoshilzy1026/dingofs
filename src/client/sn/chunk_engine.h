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

#ifndef DINGOFS_CLIENT_SN_CHUNK_ENGINE_H_
#define DINGOFS_CLIENT_SN_CHUNK_ENGINE_H_

#include <atomic>
#include <cstdint>
#include <functional>
#include <limits>
#include <memory>
#include <vector>

#include "client/sn/async_meta.h"
#include "client/sn/inode_pub.h"
#include "client/sn/sn_runtime.h"
#include "client/sn/types.h"
#include "common/blockaccess/daos/daos_common.h"

namespace dingofs {
namespace client {
namespace sn {

struct ChunkWriteFlags {
  bool o_direct{false};
  bool o_sync{false};
  bool is_zero_copy{false};
};

class ChunkEngine {
 public:
  using WriteFlags = ChunkWriteFlags;

  struct Config {
    blockaccess::DaosOptions daos_opts;
    uint64_t chunk_size{64ULL * 1024 * 1024};
    uint32_t block_size{1024U * 1024U};
    uint32_t direct_write_threshold{256U * 1024U};
    uint32_t max_buffered_slice_bytes{1024U * 1024U};
    uint64_t buffered_flush_delay_ms{0};
    size_t max_inflight_writes_per_chunk{64};
    uint32_t writeslice_batch_max_slices{64};
    uint32_t writeslice_batch_delay_us{0};
    bool enable_daos_range_get{true};
    uint64_t writeslice_retry_deadline_ms{60000};
    uint64_t writeslice_arbitration_deadline_ms{120000};
    uint32_t max_uncertain_meta_retries{8};
  };

  ChunkEngine(Config cfg, SnRuntime* runtime, IAsyncMeta* meta);
  ~ChunkEngine();

  ChunkEngine(const ChunkEngine&) = delete;
  ChunkEngine& operator=(const ChunkEngine&) = delete;

  int Init();
  void Stop();

  unsigned InoCoreOf(Ino ino) const noexcept;
  unsigned ChunkCoreOf(Ino ino, ChunkIdx idx) const noexcept;

  // Synchronous external/test entrypoints (non-blocking across cores internally).
  int CreateFile(Ino ino, uint64_t initial_len = 0);
  int Open(Ino ino, uint64_t* out_wb_err_seq = nullptr);
  int Stat(Ino ino, Attr* out_attr);
  int Write(Ino ino, uint64_t off, const void* data, uint32_t len,
            WriteFlags flags = WriteFlags{});
  int Read(Ino ino, uint64_t off, void* buf, uint32_t len, uint32_t* out_bytes);
  int Fsync(Ino ino, uint64_t* seen_wb_err_seq = nullptr);
  int Truncate(Ino ino, uint64_t new_len);
  int Fallocate(Ino ino, FallocateMode mode, uint64_t off, uint64_t len);
  int Close(Ino ino, uint64_t* seen_wb_err_seq = nullptr);

  // Async variants for concurrent chaos drivers.
  using StatusCb = std::function<void(int rc)>;
  using ReadCb = std::function<void(int rc, uint32_t bytes)>;
  using OpenCb = std::function<void(int rc, uint64_t wb_err_seq)>;
  using StatCb = std::function<void(int rc, const Attr& attr)>;
  using AppendWriteCb = std::function<void(int rc, uint64_t write_off)>;
  using RawStatusCb = void (*)(void* ctx, int rc);
  using RawReadCb = void (*)(void* ctx, int rc, uint32_t bytes);
  void OpenAsync(Ino ino, OpenCb cb);
  void StatAsync(Ino ino, StatCb cb);
  bool TryGetCachedStat(Ino ino, Attr* out_attr) const;
  void CloseAsync(Ino ino, uint64_t seen_wb_err_seq, OpenCb cb);
  void AppendWriteAsync(Ino ino, const void* data, uint32_t len,
                        WriteFlags flags, AppendWriteCb cb,
                        IoTrace* trace = nullptr);
  void WriteAsync(Ino ino, uint64_t off, const void* data, uint32_t len,
                  WriteFlags flags, StatusCb cb, IoTrace* trace = nullptr);
  void ReadAsync(Ino ino, uint64_t off, void* buf, uint32_t len, ReadCb cb,
                 IoTrace* trace = nullptr);
  void WriteAsyncRaw(Ino ino, uint64_t off, const void* data, uint32_t len,
                     WriteFlags flags, RawStatusCb cb, void* ctx,
                     IoTrace* trace = nullptr);
  void ReadAsyncRaw(Ino ino, uint64_t off, void* buf, uint32_t len,
                    RawReadCb cb, void* ctx, IoTrace* trace = nullptr);
  void FsyncAsync(Ino ino, uint64_t* seen_wb_err_seq, StatusCb cb);
  void TruncateAsync(Ino ino, uint64_t new_len, StatusCb cb);
  void FallocateAsync(Ino ino, FallocateMode mode, uint64_t off, uint64_t len,
                      StatusCb cb);

  // Test helpers for simulating remount / cache reset and inspecting clock.
  void InvalidateLocalCachesForTest(Ino ino);
  // N5 / D2: Lease self-fencing & uncommitted slice invalidation on recovery.
  void SetSelfFenced(bool fenced);
  bool IsSelfFenced() const;
  void MarkAllUncommittedLostEio();

  struct ShardOpStats {
    unsigned shard_id{0};
    uint64_t read_ops{0};
    uint64_t write_ops{0};
    uint64_t writeslice_rpcs{0};
    uint64_t writeslice_slices{0};
  };
  std::vector<ShardOpStats> GetAndResetShardStats(bool reset = false);

  void SetNowMsForTest(uint64_t now_ms);
  void AdvanceNowMsForTest(uint64_t delta_ms);
  uint64_t NowMs() const;

 private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

}  // namespace sn
}  // namespace client
}  // namespace dingofs

#endif  // DINGOFS_CLIENT_SN_CHUNK_ENGINE_H_
