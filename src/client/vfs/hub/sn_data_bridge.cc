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

#include "client/vfs/hub/sn_data_bridge.h"

#include <bthread/bthread.h>
#include <fcntl.h>
#include <glog/logging.h>
#include <linux/falloc.h>

#include <algorithm>
#include <atomic>
#include <cerrno>
#include <cstdint>
#include <cstring>
#include <latch>
#include <limits>
#include <memory>
#include <mutex>
#include <unordered_map>
#include <utility>
#include <vector>

#include "client/sn/async_meta.h"
#include "client/sn/chunk_engine.h"
#include "client/sn/sn_runtime.h"
#ifdef DINGOFS_SN_WITH_LIBDAOS
#include "client/sn/libdaos_transport.h"
#endif
#include "client/vfs/metasystem/meta_wrapper.h"
#include "common/options/client.h"
#include "common/trace/context.h"

namespace dingofs {
namespace client {
namespace vfs {

namespace {

int StatusToNegErrno(const Status& s) {
  if (s.ok()) return 0;
  const int e = s.ToSysErrNo();
  return e > 0 ? -e : -EIO;
}

Status ErrnoToStatus(int rc, const char* op) {
  if (rc == 0) return Status::OK();
  const int e = (rc < 0) ? -rc : rc;
  switch (e) {
    case ENOENT:
      return Status::NotExist(op);
    case EEXIST:
      return Status::Exist(op);
    case EINVAL:
      return Status::InvalidParam(op);
    case ENOSPC:
      return Status::NoSpace(op);
    case EACCES:
    case EPERM:
      return Status::NoPermission(op);
    case EBADF:
      return Status::BadFd(op);
    case EOPNOTSUPP:
#if defined(ENOTSUP) && ENOTSUP != EOPNOTSUPP
    case ENOTSUP:
#endif
      return Status::NotSupport(op);
    case ENODATA:
      return Status::NoData(op);
    case ERANGE:
      return Status::OutOfRange(op);
    case EFBIG:
      return Status::FileTooLarge(op);
    default:
      return Status::IoError(e, op);
  }
}

sn::FileType ToSnFileType(FileType t) {
  switch (t) {
    case FileType::kDirectory:
      return sn::FileType::kDir;
    case FileType::kSymlink:
      return sn::FileType::kSymlink;
    case FileType::kFile:
    default:
      return sn::FileType::kFile;
  }
}

sn::Attr ToSnAttr(const Attr& a) {
  sn::Attr out;
  out.ino = a.ino;
  out.type = ToSnFileType(a.type);
  out.length = a.length;
  out.version = a.version;
  out.atime_ns = a.atime;
  out.mtime_ns = a.mtime;
  out.ctime_ns = a.ctime;
  out.mode = a.mode;
  out.uid = a.uid;
  out.gid = a.gid;
  out.nlink = a.nlink;
  return out;
}

void MergeSnAttrIntoVfs(const sn::Attr& src, Attr* dst) {
  if (dst == nullptr) return;
  dst->length = src.length;
  if (src.mtime_ns > dst->mtime) {
    dst->mtime = src.mtime_ns;
  }
  if (dst->mtime > dst->ctime) {
    dst->ctime = dst->mtime;
  }
}

int ToLinuxFallocateMode(sn::FallocateMode mode) {
  switch (mode) {
    case sn::FallocateMode::kPunchHole:
      return FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE;
    case sn::FallocateMode::kZeroRange:
      return FALLOC_FL_ZERO_RANGE;
    case sn::FallocateMode::kZeroRangeKeepSize:
      return FALLOC_FL_ZERO_RANGE | FALLOC_FL_KEEP_SIZE;
    case sn::FallocateMode::kCollapseRange:
      return FALLOC_FL_COLLAPSE_RANGE;
  }
  return 0;
}

ContextSPtr MakeBridgeCtx() { return std::make_shared<Context>(""); }

struct ChunkKeyPair {
  Ino ino;
  sn::ChunkIdx idx;
  bool operator==(const ChunkKeyPair& o) const {
    return ino == o.ino && idx == o.idx;
  }
};

struct ChunkKeyPairHash {
  size_t operator()(const ChunkKeyPair& k) const noexcept {
    uint64_t x = static_cast<uint64_t>(k.ino) * 0x9e3779b97f4a7c15ULL;
    x ^= static_cast<uint64_t>(k.idx) + 0x9e3779b97f4a7c15ULL + (x << 6) +
         (x >> 2);
    return static_cast<size_t>(x);
  }
};

template <typename Fn>
void* RunBthreadFn(void* arg) {
  std::unique_ptr<Fn> fn(static_cast<Fn*>(arg));
  (*fn)();
  return nullptr;
}

class VfsMetaAsyncAdapter final : public sn::IAsyncMeta {
 public:
  VfsMetaAsyncAdapter(MetaWrapper* meta, MetaSystemType meta_type,
                      uint64_t chunk_size)
      : meta_(meta), meta_type_(meta_type), chunk_size_(chunk_size) {}

  void RegisterOpenFh(Ino ino, uint64_t fh) {
    std::lock_guard<std::mutex> lock(fh_mu_);
    open_fhs_[ino].push_back(fh);
  }

  void UnregisterOpenFh(Ino ino, uint64_t fh) {
    std::lock_guard<std::mutex> lock(fh_mu_);
    auto it = open_fhs_.find(ino);
    if (it == open_fhs_.end()) return;
    auto& vec = it->second;
    for (size_t i = 0; i < vec.size(); ++i) {
      if (vec[i] == fh) {
        vec[i] = vec.back();
        vec.pop_back();
        break;
      }
    }
    if (vec.empty()) {
      open_fhs_.erase(it);
    }
  }

  void CreateFile(Ino ino, uint64_t initial_len, sn::MetaAttrCb cb) override {
    (void)initial_len;
    GetAttr(ino, std::move(cb));
  }

  void GetAttr(Ino ino, sn::MetaAttrCb cb) override {
    RunTask([this, ino, cb = std::move(cb)]() {
      Attr attr;
      Status s = meta_->GetAttr(MakeBridgeCtx(), ino, &attr);
      if (!s.ok()) {
        cb(StatusToNegErrno(s), sn::Attr{});
        return;
      }
      cb(0, ToSnAttr(attr));
    });
  }

  void AllocSliceId(uint32_t count, sn::MetaAllocSliceCb cb) override {
    RunTask([this, count, cb = std::move(cb)]() {
      if (count == 0) {
        cb(0, 0, 0);
        return;
      }
      auto ctx = MakeBridgeCtx();
      uint64_t base = 0;
      Status s = meta_->NewSliceId(ctx, 1, &base);
      if (!s.ok()) {
        cb(StatusToNegErrno(s), 0, 0);
        return;
      }
      uint32_t allocated = 1;
      for (uint32_t i = 1; i < count; ++i) {
        uint64_t next_id = 0;
        Status ns = meta_->NewSliceId(ctx, 1, &next_id);
        if (!ns.ok() || next_id != base + allocated) {
          break;
        }
        ++allocated;
      }
      cb(0, base, allocated);
    });
  }

  void ReadSlice(Ino ino, sn::ChunkIdx chunk_idx, uint64_t expected_version,
                 bool bypass_version_cache, sn::MetaReadSliceCb cb) override {
    (void)expected_version;
    (void)bypass_version_cache;
    RunTask([this, ino, chunk_idx, cb = std::move(cb)]() {
      std::vector<Slice> vslices;
      uint64_t ver = 0;
      Status s = meta_->ReadSlice(MakeBridgeCtx(), ino, chunk_idx,
                                  LookupFh(ino), &vslices, ver);
      if (!s.ok()) {
        cb(StatusToNegErrno(s), 0, {}, {});
        return;
      }
      const uint64_t tracked = GetChunkVersion(ino, chunk_idx);
      const uint64_t out_ver = std::max<uint64_t>({ver, tracked, 1ULL});
      std::vector<sn::Slice> out;
      out.reserve(vslices.size());
      for (const auto& vs : vslices) {
        sn::Slice ss;
        ss.id = vs.id;
        ss.pos = static_cast<uint32_t>(vs.pos);
        ss.size = static_cast<uint32_t>(vs.size);
        ss.off = static_cast<uint32_t>(vs.off);
        ss.len = static_cast<uint32_t>(vs.len);
        ss.is_zero = (vs.id == 0);
        out.push_back(ss);
      }
      cb(0, out_ver, out, {});
    });
  }

  void WriteSlice(Ino ino, sn::ChunkIdx chunk_idx,
                  const std::vector<sn::Slice>& delta_slices,
                  sn::MetaWriteSliceCb cb) override {
    RunTask([this, ino, chunk_idx, delta_slices, cb = std::move(cb)]() {
      std::vector<Slice> vslices;
      vslices.reserve(delta_slices.size());
      uint64_t max_chunk_end = 0;
      for (const auto& ds : delta_slices) {
        Slice vs;
        vs.id = ds.is_zero ? 0 : ds.id;
        vs.pos = static_cast<int32_t>(ds.pos);
        vs.size = static_cast<int32_t>(ds.size);
        vs.off = static_cast<int32_t>(ds.off);
        vs.len = static_cast<int32_t>(ds.len);
        vslices.push_back(vs);
        max_chunk_end = std::max<uint64_t>(
            max_chunk_end,
            static_cast<uint64_t>(ds.pos) + static_cast<uint64_t>(ds.len));
      }
      Status s = meta_->WriteSlice(MakeBridgeCtx(), ino, chunk_idx,
                                   LookupFh(ino), vslices);
      if (!s.ok()) {
        cb(StatusToNegErrno(s), 0, 0);
        return;
      }
      const uint64_t new_ver = BumpChunkVersion(ino, chunk_idx);
      const uint64_t new_len =
          static_cast<uint64_t>(chunk_idx) * chunk_size_ + max_chunk_end;
      cb(0, new_ver, new_len);
    });
  }

  void FlushFile(Ino ino, uint64_t length, sn::MetaAttrCb cb) override {
    RunTask([this, ino, length, cb = std::move(cb)]() {
      auto ctx = MakeBridgeCtx();
      Status s = meta_->Flush(ctx, ino, LookupFh(ino));
      if (!s.ok()) {
        cb(StatusToNegErrno(s), sn::Attr{});
        return;
      }
      if (meta_type_ == MetaSystemType::MEMORY) {
        sn::Attr out;
        out.ino = ino;
        out.length = length;
        cb(0, out);
        return;
      }
      Attr attr;
      Status gs = meta_->GetAttr(ctx, ino, &attr);
      if (!gs.ok()) {
        cb(StatusToNegErrno(gs), sn::Attr{});
        return;
      }
      cb(0, ToSnAttr(attr));
    });
  }

  void RollbackFile(Ino ino, uint64_t length, sn::MetaAttrCb cb) override {
    (void)length;
    RunTask([this, ino, cb = std::move(cb)]() {
      auto ctx = MakeBridgeCtx();
      Status s = meta_->RollbackFile(ctx, ino, LookupFh(ino));
      if (!s.ok()) {
        cb(StatusToNegErrno(s), sn::Attr{});
        return;
      }
      Attr attr;
      Status gs = meta_->GetAttr(ctx, ino, &attr);
      if (!gs.ok()) {
        cb(StatusToNegErrno(gs), sn::Attr{});
        return;
      }
      cb(0, ToSnAttr(attr));
    });
  }

  void SetAttrSize(Ino ino, uint64_t new_size, sn::MetaAttrCb cb) override {
    RunTask([this, ino, new_size, cb = std::move(cb)]() {
      Attr in{};
      in.length = new_size;
      Attr out{};
      Status s = meta_->SetAttr(MakeBridgeCtx(), ino, kSetAttrSize, in, &out);
      if (!s.ok()) {
        cb(StatusToNegErrno(s), sn::Attr{});
        return;
      }
      BumpInoVersions(ino);
      cb(0, ToSnAttr(out));
    });
  }

  void Fallocate(Ino ino, sn::FallocateMode mode, uint64_t off, uint64_t len,
                 sn::MetaAttrCb cb) override {
    RunTask([this, ino, mode, off, len, cb = std::move(cb)]() {
      auto ctx = MakeBridgeCtx();
      Status s =
          meta_->Fallocate(ctx, ino, ToLinuxFallocateMode(mode), off, len);
      if (!s.ok()) {
        cb(StatusToNegErrno(s), sn::Attr{});
        return;
      }
      BumpInoVersions(ino);
      Attr attr;
      Status gs = meta_->GetAttr(ctx, ino, &attr);
      if (!gs.ok()) {
        cb(StatusToNegErrno(gs), sn::Attr{});
        return;
      }
      cb(0, ToSnAttr(attr));
    });
  }

 private:
  template <typename Fn>
  void RunTask(Fn&& fn) {
    if (meta_type_ == MetaSystemType::MEMORY) {
      fn();
      return;
    }
    using DecayFn = std::decay_t<Fn>;
    auto* heap_fn = new DecayFn(std::forward<Fn>(fn));
    bthread_t tid = 0;
    if (bthread_start_background(&tid, nullptr, &RunBthreadFn<DecayFn>,
                                 heap_fn) != 0) {
      std::unique_ptr<DecayFn> guard(heap_fn);
      (*guard)();
    }
  }

  uint64_t LookupFh(Ino ino) const {
    std::lock_guard<std::mutex> lock(fh_mu_);
    auto it = open_fhs_.find(ino);
    if (it == open_fhs_.end() || it->second.empty()) return 0;
    return it->second.back();
  }

  uint64_t GetChunkVersion(Ino ino, sn::ChunkIdx idx) const {
    std::lock_guard<std::mutex> lock(ver_mu_);
    auto it = chunk_versions_.find(ChunkKeyPair{ino, idx});
    return (it == chunk_versions_.end()) ? 0 : it->second;
  }

  uint64_t BumpChunkVersion(Ino ino, sn::ChunkIdx idx) {
    std::lock_guard<std::mutex> lock(ver_mu_);
    uint64_t& v = chunk_versions_[ChunkKeyPair{ino, idx}];
    v = (v == 0) ? 2 : (v + 1);
    return v;
  }

  void BumpInoVersions(Ino ino) {
    std::lock_guard<std::mutex> lock(ver_mu_);
    for (auto& [k, v] : chunk_versions_) {
      if (k.ino == ino) {
        v = (v == 0) ? 2 : (v + 1);
      }
    }
  }

  MetaWrapper* meta_{nullptr};
  MetaSystemType meta_type_{MetaSystemType::MEMORY};
  uint64_t chunk_size_{64ULL * 1024 * 1024};

  mutable std::mutex fh_mu_;
  std::unordered_map<Ino, std::vector<uint64_t>> open_fhs_;

  mutable std::mutex ver_mu_;
  std::unordered_map<ChunkKeyPair, uint64_t, ChunkKeyPairHash> chunk_versions_;
};

}  // namespace

struct SnDataBridge::Impl {
  MetaWrapper* meta{nullptr};
  std::unique_ptr<VfsMetaAsyncAdapter> meta_adapter;
#ifdef DINGOFS_SN_WITH_LIBDAOS
  std::unique_ptr<sn::LibdaosTransport> transport;
  std::unique_ptr<sn::SnRuntime> runtime;
  std::unique_ptr<sn::ChunkEngine> engine;
#endif

  std::mutex fh_seq_mu;
  std::unordered_map<uint64_t, uint64_t> fh_err_seq;
  std::atomic<bool> started{false};
  std::atomic<bool> stopped{false};
};

SnDataBridge::SnDataBridge() : impl_(std::make_unique<Impl>()) {}
SnDataBridge::~SnDataBridge() { Stop(); }

Status SnDataBridge::Start(const FsInfo& fs_info,
                           const blockaccess::DaosOptions& daos_opts,
                           MetaWrapper* meta, MetaSystemType meta_type) {
#ifndef DINGOFS_SN_WITH_LIBDAOS
  (void)fs_info;
  (void)daos_opts;
  (void)meta;
  (void)meta_type;
  return Status::NotSupport("libdaos support is not compiled in");
#else
  if (meta == nullptr) {
    return Status::InvalidParam("MetaWrapper is null");
  }
  const uint64_t chunk_size =
      fs_info.chunk_size > 0 ? static_cast<uint64_t>(fs_info.chunk_size)
                             : (64ULL * 1024 * 1024);
  const uint32_t block_size =
      fs_info.block_size > 0 ? static_cast<uint32_t>(fs_info.block_size)
                             : (4U * 1024U * 1024U);

  impl_->meta = meta;
  impl_->meta_adapter =
      std::make_unique<VfsMetaAsyncAdapter>(meta, meta_type, chunk_size);

  sn::LibdaosTransport::Config tcfg;
  tcfg.options = daos_opts;
  tcfg.max_inflight_per_shard = 512;
  impl_->transport = std::make_unique<sn::LibdaosTransport>(tcfg);
  int rc = impl_->transport->Init();
  if (rc != 0) {
    Stop();
    return ErrnoToStatus(rc, "LibdaosTransport::Init");
  }

  const unsigned shards = std::max(1U, FLAGS_vfs_sn_cores);
  sn::SnRuntime::Options rcfg;
  rcfg.shards = shards;
  rcfg.prewarm = true;
  rcfg.poll_mode = FLAGS_vfs_sn_power_save ? sn::PollMode::kPowerSave
                                           : sn::PollMode::kLowLatency;
  if (FLAGS_vfs_sn_base_cpu >= 0) {
    rcfg.cpu_of_shard.reserve(shards);
    for (unsigned i = 0; i < shards; ++i) {
      rcfg.cpu_of_shard.push_back(FLAGS_vfs_sn_base_cpu + static_cast<int>(i));
    }
  }

  impl_->runtime =
      std::make_unique<sn::SnRuntime>(rcfg, impl_->transport.get());
  rc = impl_->runtime->Start();
  if (rc != 0) {
    Stop();
    return ErrnoToStatus(rc, "SnRuntime::Start");
  }

  sn::ChunkEngine::Config ecfg;
  ecfg.daos_opts = daos_opts;
  ecfg.chunk_size = chunk_size;
  ecfg.block_size = block_size;
  ecfg.direct_write_threshold = FLAGS_vfs_sn_direct_write_threshold;
  ecfg.max_buffered_slice_bytes = FLAGS_vfs_sn_max_buffered_slice_bytes;
  ecfg.max_inflight_writes_per_chunk = 512;

  impl_->engine = std::make_unique<sn::ChunkEngine>(ecfg, impl_->runtime.get(),
                                                    impl_->meta_adapter.get());
  rc = impl_->engine->Init();
  if (rc != 0) {
    Stop();
    return ErrnoToStatus(rc, "ChunkEngine::Init");
  }

  impl_->stopped.store(false, std::memory_order_release);
  impl_->started.store(true, std::memory_order_release);
  LOG(INFO) << "[vfs.sn_bridge] started Shared-Nothing data engine: shards="
            << shards << " base_cpu=" << FLAGS_vfs_sn_base_cpu
            << " ec_cell_sz=" << daos_opts.ec_cell_sz
            << " full_stripe_bytes=" << daos_opts.full_stripe_bytes
            << " direct_threshold=" << ecfg.direct_write_threshold
            << " block_size=" << ecfg.block_size
            << " chunk_size=" << ecfg.chunk_size;
  return Status::OK();
#endif
}

void SnDataBridge::Stop() {
#ifdef DINGOFS_SN_WITH_LIBDAOS
  if (impl_->stopped.exchange(true, std::memory_order_acq_rel)) {
    return;
  }
  impl_->started.store(false, std::memory_order_release);
  if (impl_->engine) {
    impl_->engine.reset();
  }
  if (impl_->runtime) {
    impl_->runtime->Stop();
    impl_->runtime.reset();
  }
  if (impl_->transport) {
    impl_->transport->Close();
    impl_->transport.reset();
  }
  impl_->meta_adapter.reset();
#endif
}

Status SnDataBridge::OnOpen(Ino ino, uint64_t fh) {
#ifndef DINGOFS_SN_WITH_LIBDAOS
  (void)ino;
  (void)fh;
  return Status::NotSupport("libdaos support is not compiled in");
#else
  impl_->meta_adapter->RegisterOpenFh(ino, fh);
  uint64_t seq = 0;
  const int rc = impl_->engine->Open(ino, &seq);
  if (rc == 0) {
    std::lock_guard<std::mutex> lock(impl_->fh_seq_mu);
    impl_->fh_err_seq[fh] = seq;
  }
  return ErrnoToStatus(rc, "ChunkEngine::Open");
#endif
}

Status SnDataBridge::OnRelease(Ino ino, uint64_t fh, bool writable) {
#ifndef DINGOFS_SN_WITH_LIBDAOS
  (void)ino;
  (void)fh;
  (void)writable;
  return Status::OK();
#else
  uint64_t seq = 0;
  {
    std::lock_guard<std::mutex> lock(impl_->fh_seq_mu);
    auto it = impl_->fh_err_seq.find(fh);
    if (it != impl_->fh_err_seq.end()) {
      seq = it->second;
      impl_->fh_err_seq.erase(it);
    }
  }
  int rc = 0;
  if (writable && impl_->engine) {
    rc = impl_->engine->Close(ino, &seq);
  }
  if (impl_->meta_adapter) {
    impl_->meta_adapter->UnregisterOpenFh(ino, fh);
  }
  return ErrnoToStatus(rc, "ChunkEngine::Close");
#endif
}

Status SnDataBridge::ReadSync(Ino ino, uint64_t offset, uint64_t size,
                              char* buf, uint64_t* out_rsize) {
#ifndef DINGOFS_SN_WITH_LIBDAOS
  (void)ino;
  (void)offset;
  (void)size;
  (void)buf;
  (void)out_rsize;
  return Status::NotSupport("libdaos support is not compiled in");
#else
  *out_rsize = 0;
  if (size == 0) return Status::OK();

  uint64_t done_total = 0;
  while (done_total < size) {
    const uint32_t step = static_cast<uint32_t>(
        std::min<uint64_t>(size - done_total, std::numeric_limits<uint32_t>::max()));
    struct WaitState {
      std::latch done{1};
      int rc{0};
      uint32_t bytes{0};
    } ws;

    impl_->engine->ReadAsyncRaw(
        ino, offset + done_total, buf + done_total, step,
        [](void* ctx, int rc, uint32_t bytes) {
          auto* s = static_cast<WaitState*>(ctx);
          s->rc = rc;
          s->bytes = bytes;
          s->done.count_down();
        },
        &ws, nullptr);
    ws.done.wait();

    if (ws.rc != 0) {
      *out_rsize = done_total;
      return ErrnoToStatus(ws.rc, "ChunkEngine::Read");
    }
    done_total += ws.bytes;
    if (ws.bytes < step) {
      break;  // EOF
    }
  }
  *out_rsize = done_total;
  return Status::OK();
#endif
}

Status SnDataBridge::WriteSync(Ino ino, uint64_t offset, const char* buf,
                               uint64_t size, int open_flags,
                               uint64_t* out_wsize) {
#ifndef DINGOFS_SN_WITH_LIBDAOS
  (void)ino;
  (void)offset;
  (void)buf;
  (void)size;
  (void)open_flags;
  (void)out_wsize;
  return Status::NotSupport("libdaos support is not compiled in");
#else
  *out_wsize = 0;
  if (size == 0) return Status::OK();

  sn::ChunkEngine::WriteFlags wf;
  wf.o_direct = (open_flags & O_DIRECT) != 0;
  wf.o_sync = (open_flags & (O_SYNC | O_DSYNC)) != 0;
  wf.is_zero_copy = false;

  uint64_t done_total = 0;
  while (done_total < size) {
    const uint32_t step = static_cast<uint32_t>(
        std::min<uint64_t>(size - done_total, std::numeric_limits<uint32_t>::max()));
    struct WaitState {
      std::latch done{1};
      int rc{0};
    } ws;

    impl_->engine->WriteAsyncRaw(
        ino, offset + done_total, buf + done_total, step, wf,
        [](void* ctx, int rc) {
          auto* s = static_cast<WaitState*>(ctx);
          s->rc = rc;
          s->done.count_down();
        },
        &ws, nullptr);
    ws.done.wait();

    if (ws.rc != 0) {
      *out_wsize = done_total;
      return ErrnoToStatus(ws.rc, "ChunkEngine::Write");
    }
    done_total += step;
  }
  *out_wsize = done_total;
  return Status::OK();
#endif
}

Status SnDataBridge::FsyncSync(Ino ino, uint64_t fh) {
#ifndef DINGOFS_SN_WITH_LIBDAOS
  (void)ino;
  (void)fh;
  return Status::OK();
#else
  uint64_t seq = 0;
  {
    std::lock_guard<std::mutex> lock(impl_->fh_seq_mu);
    auto it = impl_->fh_err_seq.find(fh);
    if (it != impl_->fh_err_seq.end()) seq = it->second;
  }
  std::latch done(1);
  int out_rc = 0;
  impl_->engine->FsyncAsync(ino, &seq, [&](int rc) {
    out_rc = rc;
    done.count_down();
  });
  done.wait();
  {
    std::lock_guard<std::mutex> lock(impl_->fh_seq_mu);
    auto it = impl_->fh_err_seq.find(fh);
    if (it != impl_->fh_err_seq.end()) it->second = seq;
  }
  return ErrnoToStatus(out_rc, "ChunkEngine::Fsync");
#endif
}

Status SnDataBridge::FsyncSync(Ino ino) {
#ifndef DINGOFS_SN_WITH_LIBDAOS
  (void)ino;
  return Status::OK();
#else
  std::latch done(1);
  int out_rc = 0;
  impl_->engine->FsyncAsync(ino, nullptr, [&](int rc) {
    out_rc = rc;
    done.count_down();
  });
  done.wait();
  return ErrnoToStatus(out_rc, "ChunkEngine::Fsync");
#endif
}

Status SnDataBridge::TruncateSync(Ino ino, uint64_t new_size, Attr* out_attr) {
#ifndef DINGOFS_SN_WITH_LIBDAOS
  (void)ino;
  (void)new_size;
  (void)out_attr;
  return Status::NotSupport("libdaos support is not compiled in");
#else
  std::latch done(1);
  int out_rc = 0;
  impl_->engine->TruncateAsync(ino, new_size, [&](int rc) {
    out_rc = rc;
    done.count_down();
  });
  done.wait();
  if (out_rc != 0) {
    return ErrnoToStatus(out_rc, "ChunkEngine::Truncate");
  }
  if (out_attr != nullptr && impl_->meta != nullptr) {
    Status gs = impl_->meta->GetAttr(MakeBridgeCtx(), ino, out_attr);
    if (!gs.ok()) return gs;
    MergeAttrFromInodePub(ino, out_attr);
  }
  return Status::OK();
#endif
}

Status SnDataBridge::FallocateSync(Ino ino, int mode, uint64_t offset,
                                   uint64_t length) {
#ifndef DINGOFS_SN_WITH_LIBDAOS
  (void)ino;
  (void)mode;
  (void)offset;
  (void)length;
  return Status::NotSupport("libdaos support is not compiled in");
#else
  sn::FallocateMode sm = sn::FallocateMode::kZeroRange;
  if (mode & FALLOC_FL_COLLAPSE_RANGE) {
    sm = sn::FallocateMode::kCollapseRange;
  } else if (mode & FALLOC_FL_PUNCH_HOLE) {
    sm = sn::FallocateMode::kPunchHole;
  } else if (mode & FALLOC_FL_ZERO_RANGE) {
    sm = (mode & FALLOC_FL_KEEP_SIZE)
             ? sn::FallocateMode::kZeroRangeKeepSize
             : sn::FallocateMode::kZeroRange;
  } else {
    return Status::NotSupport("unsupported fallocate mode for SN bridge");
  }
  std::latch done(1);
  int out_rc = 0;
  impl_->engine->FallocateAsync(ino, sm, offset, length, [&](int rc) {
    out_rc = rc;
    done.count_down();
  });
  done.wait();
  return ErrnoToStatus(out_rc, "ChunkEngine::Fallocate");
#endif
}

void SnDataBridge::MergeAttrFromInodePub(Ino ino, Attr* attr) const {
#ifndef DINGOFS_SN_WITH_LIBDAOS
  (void)ino;
  (void)attr;
#else
  if (attr == nullptr || !impl_->engine) return;
  sn::Attr cached{};
  if (impl_->engine->TryGetCachedStat(ino, &cached)) {
    MergeSnAttrIntoVfs(cached, attr);
  }
#endif
}

}  // namespace vfs
}  // namespace client
}  // namespace dingofs
