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

#include <gflags/gflags.h>
#include <glog/logging.h>
#include <signal.h>
#include <unistd.h>

#include <atomic>
#include <cctype>
#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <latch>
#include <memory>
#include <sstream>
#include <string>
#include <thread>
#include <vector>

#include "client/sn/chunk_engine.h"
#include "client/sn/daemon_lock.h"
#include "client/sn/dingo_mds_async_adapter.h"
#include "client/sn/mds_lease.h"
#include "client/sn/memory_async_meta.h"
#include "client/sn/mock_daos_transport.h"
#include "client/sn/slice_journal.h"
#include "client/sn/sn_daemon.h"
#include "client/sn/sn_fuse.h"
#include "client/sn/sn_runtime.h"
#include "common/blockaccess/daos/daos_common.h"

#ifdef DINGOFS_SN_WITH_LIBDAOS
#include "client/sn/libdaos_transport.h"
#endif

DEFINE_string(backend, "mock", "Storage backend: mock | daos");
DEFINE_string(mock_data_dir, "",
              "Optional directory to persist MockDaosTransport blocks across restarts");
DEFINE_string(meta, "mock", "Metadata backend: mock | mds");
DEFINE_string(mds_addrs, "", "Comma-separated MDS host:port list (--meta=mds)");
DEFINE_string(fs_name, "", "Filesystem name (--meta=mds)");
DEFINE_uint32(fs_id, 0, "Optional filesystem ID (0 = auto-resolve via MDS)");
DEFINE_uint64(mds_offline_period_ms, 30000,
              "MDS mds_heartbeat_client_offline_period_ms");
DEFINE_uint64(self_fence_ms, 20000, "E4/E5 client self-fence lease threshold");
DEFINE_uint64(lease_safety_margin_ms, 5000,
              "E5 minimum margin below MDS offline period");
DEFINE_uint64(heartbeat_interval_ms, 5000, "Client heartbeat interval in ms");
DEFINE_bool(enable_journal, false,
            "Enable persistent Layer-2 slice journal and startup reconcile");
DEFINE_bool(reconcile_on_start, true,
            "Run D3 self-restart quiet-period reconcile at startup");
DEFINE_uint64(reconcile_quiet_period_ms, 2000,
              "D3 quiet period between self-reconcile passes in ms");

DEFINE_string(pool, "tank", "DAOS pool label or UUID");
DEFINE_string(cont, "", "DAOS container label or UUID (required when backend=daos)");
DEFINE_uint32(obj_shards, 1024, "DAOS object shard count");
DEFINE_uint32(ec_cell_sz, 131072, "DAOS EC cell size");
DEFINE_uint32(full_stripe_bytes, 262144, "DAOS full stripe threshold");
DEFINE_uint32(cores, 4, "Number of CoreReactor shards");
DEFINE_int32(base_cpu, -1, "Starting NUMA physical CPU (-1 for unpinned)");
DEFINE_string(sn_poll_mode, "low_latency", "Poll mode: low_latency | power_save");
DEFINE_uint64(chunk_size_mb, 64, "Chunk size in MiB");
DEFINE_uint32(block_size_kb, 1024, "Block size in KiB");
DEFINE_string(uds_path, "/tmp/dingofs_sn.sock", "SDK Unix domain socket path");
DEFINE_string(lock_path, "/tmp/dingofs_sn.lock", "Daemon flock path");
DEFINE_string(client_id, "sn-daemon", "Client identifier");
DEFINE_string(mountpoint, "", "Optional FUSE3 mountpoint (empty disables FUSE)");
DEFINE_bool(allow_other, false, "Enable FUSE allow_other option");
DEFINE_uint32(fuse_threads, 16, "Max libfuse3 worker threads");
DEFINE_double(attr_timeout_s, 1.0, "FUSE attribute cache timeout in seconds");
DEFINE_double(entry_timeout_s, 1.0, "FUSE entry cache timeout in seconds");
DEFINE_bool(keep_cache, true, "Enable FUSE keep_cache on non-direct handles");
DEFINE_bool(direct_io, false, "Force FUSE direct_io on all opens");
DEFINE_uint32(busy_spin_us, 200,
              "Microsecond busy-spin window in SnDaemon dispatch loop before epoll sleep");
DEFINE_uint32(max_sqes_per_poll, 32,
              "Max SQEs drained per session per dispatch round");
DEFINE_uint32(writeslice_batch_max_slices, 64,
              "Max contiguous uploaded slices packed per WriteSlice RPC");
DEFINE_uint32(writeslice_batch_delay_us, 2000,
              "Microsecond coalescing window for non-sync WriteSlice batching (0 disables)");
DEFINE_bool(enable_daos_range_get, true,
            "Use DAOS_IOD_ARRAY rx_idx range fetch for sub-block reads");
DEFINE_int32(dispatch_cpu, -1,
             "CPU core to pin sn_dispatch thread (-1 for unpinned)");
DEFINE_bool(trace_latency, false,
            "Enable 5-stage QD=1 SDK latency breakdown tracing");
DEFINE_uint32(notify_timeout_ms, 50, "SDK CQE wait cap for FUSE inval notify");
DEFINE_string(root_mode, "0777", "Initial root inode POSIX permission bits");
DEFINE_string(ready_file, "", "Optional path written atomically once ready");

namespace {

volatile sig_atomic_t g_stop_requested = 0;

void HandleSignal(int /*sig*/) { g_stop_requested = 1; }

bool WriteReadyFile(const std::string& path) {
  if (path.empty()) return true;
  const std::string tmp = path + ".tmp";
  FILE* f = std::fopen(tmp.c_str(), "w");
  if (!f) return false;
  std::fprintf(f, "%ld\n", static_cast<long>(::getpid()));
  std::fclose(f);
  return ::rename(tmp.c_str(), path.c_str()) == 0;
}

std::string TrimWhitespace(const std::string& in) {
  size_t b = 0;
  while (b < in.size() && std::isspace(static_cast<unsigned char>(in[b]))) ++b;
  size_t e = in.size();
  while (e > b && std::isspace(static_cast<unsigned char>(in[e - 1]))) --e;
  return in.substr(b, e - b);
}

std::vector<std::string> SplitAddrs(const std::string& raw) {
  std::vector<std::string> out;
  std::stringstream ss(raw);
  std::string item;
  while (std::getline(ss, item, ',')) {
    std::string trimmed = TrimWhitespace(item);
    if (!trimmed.empty()) out.push_back(std::move(trimmed));
  }
  return out;
}

uint64_t WallNowMs() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::milliseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
}

std::string DeterministicUuid36(const std::string& seed) {
  auto fnv = [&](uint64_t h) {
    for (unsigned char ch : seed) {
      h ^= ch;
      h *= 0x100000001b3ULL;
    }
    return h;
  };
  const uint64_t a = fnv(0xcbf29ce484222325ULL);
  const uint64_t b = fnv(0x84222325cbf29ce4ULL ^ a);
  char buf[40];
  std::snprintf(buf, sizeof(buf),
                "%08x-%04x-4%03x-8%03x-%012llx",
                static_cast<unsigned>((a >> 32) & 0xffffffffU),
                static_cast<unsigned>((a >> 16) & 0xffffU),
                static_cast<unsigned>(a & 0x0fffU),
                static_cast<unsigned>((b >> 48) & 0x0fffU),
                static_cast<unsigned long long>(b & 0xffffffffffffULL));
  return std::string(buf, 36);
}

std::string EffectiveMdsClientId(const std::string& cid) {
  return (cid.size() == 36) ? cid : DeterministicUuid36(cid);
}

}  // namespace

int main(int argc, char** argv) {
  google::InitGoogleLogging(argv[0]);
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  FLAGS_stderrthreshold = google::WARNING;

  struct sigaction sa {};
  sa.sa_handler = &HandleSignal;
  sigemptyset(&sa.sa_mask);
  ::sigaction(SIGINT, &sa, nullptr);
  ::sigaction(SIGTERM, &sa, nullptr);
  ::signal(SIGPIPE, SIG_IGN);

  using namespace dingofs::client::sn;

  if (FLAGS_meta != "mock" && FLAGS_meta != "mds") {
    std::fprintf(stderr, "Unsupported --meta=%s (expected mock | mds)\n",
                 FLAGS_meta.c_str());
    return 1;
  }

  // D5: Acquire persistent client_id flock before connecting to MDS or DAOS.
  DaemonLock daemon_lock;
  if (!FLAGS_lock_path.empty()) {
    const int lrc = daemon_lock.Acquire(FLAGS_lock_path);
    if (lrc != 0) {
      std::fprintf(stderr, "Failed to acquire daemon lock %s (rc=%d)\n",
                   FLAGS_lock_path.c_str(), lrc);
      return 1;
    }
  }

  const std::string effective_client_id =
      (FLAGS_meta == "mds") ? EffectiveMdsClientId(FLAGS_client_id)
                            : FLAGS_client_id;
  const std::string self_owner_id =
      effective_client_id + ":pid-" + std::to_string(::getpid());

  dingofs::blockaccess::DaosOptions dopt;
  dopt.pool = FLAGS_pool;
  dopt.container = FLAGS_cont;
  dopt.fs_id = (FLAGS_fs_id != 0) ? FLAGS_fs_id : 1;
  dopt.obj_shards = FLAGS_obj_shards;
  dopt.dkey_buckets = 64;
  dopt.rp_oclass = "RP_2G1";
  dopt.ec_oclass = "EC_2P1G1";
  dopt.ec_cell_sz = FLAGS_ec_cell_sz;
  dopt.full_stripe_bytes = FLAGS_full_stripe_bytes;

  uint64_t chunk_size_bytes = FLAGS_chunk_size_mb * 1024ULL * 1024ULL;
  uint32_t block_size_bytes = FLAGS_block_size_kb * 1024U;

  std::unique_ptr<MemoryAsyncMeta> mock_meta;
  std::unique_ptr<DingoMdsAsyncAdapter> mds_meta;
  IAsyncMeta* meta = nullptr;
  std::atomic<SliceJournalManager*> journal_mgr_ptr{nullptr};
  std::atomic<DingoMdsAsyncAdapter*> mds_self_ptr{nullptr};

  if (FLAGS_meta == "mds") {
    const auto addrs = SplitAddrs(FLAGS_mds_addrs);
    if (addrs.empty() || FLAGS_fs_name.empty()) {
      std::fprintf(stderr,
                   "--mds_addrs and --fs_name are required when --meta=mds\n");
      return 1;
    }

    MdsLeaseMonitor::Config lcfg;
    lcfg.mds_offline_period_ms = FLAGS_mds_offline_period_ms;
    lcfg.self_fence_ms = FLAGS_self_fence_ms;
    lcfg.safety_margin_ms = FLAGS_lease_safety_margin_ms;
    lcfg.heartbeat_interval_ms = FLAGS_heartbeat_interval_ms;
    if (!lcfg.Validate()) {
      std::fprintf(stderr,
                   "E5 lease self-check failed: mds_offline_period_ms=%llu "
                   "self_fence_ms=%llu safety_margin_ms=%llu "
                   "heartbeat_interval_ms=%llu\n",
                   static_cast<unsigned long long>(lcfg.mds_offline_period_ms),
                   static_cast<unsigned long long>(lcfg.self_fence_ms),
                   static_cast<unsigned long long>(lcfg.safety_margin_ms),
                   static_cast<unsigned long long>(lcfg.heartbeat_interval_ms));
      return 1;
    }

    DingoMdsAsyncAdapter::Config mcfg;
    mcfg.mds_addrs = addrs;
    mcfg.fs_id = FLAGS_fs_id;
    mcfg.fs_name = FLAGS_fs_name;
    mcfg.client_id = effective_client_id;
    mcfg.mountpoint = FLAGS_mountpoint.empty() ? "/sn" : FLAGS_mountpoint;
    mcfg.mds_offline_period_ms = FLAGS_mds_offline_period_ms;
    mcfg.self_fence_ms = FLAGS_self_fence_ms;
    mcfg.safety_margin_ms = FLAGS_lease_safety_margin_ms;
    mcfg.heartbeat_interval_ms = FLAGS_heartbeat_interval_ms;
    mcfg.on_recover_check_taken_over = [&journal_mgr_ptr,
                                        &self_owner_id]() -> bool {
      auto* jm = journal_mgr_ptr.load(std::memory_order_acquire);
      return jm != nullptr && jm->WasTakenOverByPeer(self_owner_id);
    };
    mcfg.on_recover_alloc_fresh_range = [&journal_mgr_ptr,
                                         &mds_self_ptr]() -> int {
      auto* jm = journal_mgr_ptr.load(std::memory_order_acquire);
      auto* m = mds_self_ptr.load(std::memory_order_acquire);
      if (jm == nullptr || m == nullptr) return 0;
      SliceId base = 0;
      int rc = m->AllocSliceIdWithBypassForRecovery(1024, &base);
      if (rc == 0) {
        rc = jm->OpenNewRange(base, base + 1024);
      }
      return rc;
    };

    mds_meta = std::make_unique<DingoMdsAsyncAdapter>(mcfg);
    mds_self_ptr.store(mds_meta.get(), std::memory_order_release);
    if (mds_meta->Init() != 0) {
      std::fprintf(stderr, "DingoMdsAsyncAdapter::Init failed\n");
      return 1;
    }
    dingofs::pb::mds::FsInfo fs_info;
    if (mds_meta->GetFsInfo(&fs_info) == 0) {
      if (fs_info.fs_id() != 0) dopt.fs_id = fs_info.fs_id();
      if (fs_info.chunk_size() > 0) chunk_size_bytes = fs_info.chunk_size();
      if (fs_info.block_size() > 0) {
        block_size_bytes = static_cast<uint32_t>(fs_info.block_size());
      }
    }
    const int mrc = mds_meta->MountFs();
    if (mrc != 0 && mrc != -EEXIST) {
      std::fprintf(stderr, "DingoMdsAsyncAdapter::MountFs failed: %d\n", mrc);
      mds_meta->Stop();
      return 1;
    }
    if (mrc == -EEXIST) {
      LOG(WARNING) << "MountFs returned -EEXIST; reusing existing client_id "
                      "mountpoint="
                   << effective_client_id;
    }
    meta = mds_meta.get();
  }

  std::string layout_err;
  if (!dingofs::blockaccess::NormalizeAndValidateDaosLayout(&dopt,
                                                            &layout_err)) {
    std::fprintf(stderr, "Invalid DAOS layout: %s\n", layout_err.c_str());
    if (mds_meta) {
      mds_meta->UmountFs();
      mds_meta->Stop();
    }
    return 1;
  }

  std::unique_ptr<MockDaosTransport> mock_tr;
#ifdef DINGOFS_SN_WITH_LIBDAOS
  std::unique_ptr<LibdaosTransport> daos_tr;
#endif
  IDaosTransport* transport = nullptr;

  if (FLAGS_backend == "daos") {
#ifndef DINGOFS_SN_WITH_LIBDAOS
    std::fprintf(stderr, "Binary built without WITH_LIBDAOS\n");
    if (mds_meta) {
      mds_meta->UmountFs();
      mds_meta->Stop();
    }
    return 1;
#else
    if (FLAGS_cont.empty()) {
      std::fprintf(stderr, "--cont is required when --backend=daos\n");
      if (mds_meta) {
        mds_meta->UmountFs();
        mds_meta->Stop();
      }
      return 1;
    }
    LibdaosTransport::Config tcfg;
    tcfg.options = dopt;
    tcfg.max_inflight_per_shard = 512;
    daos_tr = std::make_unique<LibdaosTransport>(tcfg);
    if (daos_tr->Init() != 0) {
      std::fprintf(stderr, "LibdaosTransport::Init failed\n");
      if (mds_meta) {
        mds_meta->UmountFs();
        mds_meta->Stop();
      }
      return 1;
    }
    transport = daos_tr.get();
#endif
  } else {
    mock_tr = std::make_unique<MockDaosTransport>(FLAGS_mock_data_dir);
    transport = mock_tr.get();
  }

  SnRuntime::Options rcfg;
  rcfg.shards = FLAGS_cores;
  if (FLAGS_base_cpu >= 0) {
    for (uint32_t i = 0; i < FLAGS_cores; ++i) {
      rcfg.cpu_of_shard.push_back(FLAGS_base_cpu + static_cast<int>(i));
    }
  }
  rcfg.poll_mode = (FLAGS_sn_poll_mode == "power_save") ? PollMode::kPowerSave
                                                        : PollMode::kLowLatency;
  rcfg.prewarm = (FLAGS_backend == "daos");

  SnRuntime runtime(rcfg, transport);
  if (runtime.Start() != 0) {
    std::fprintf(stderr, "SnRuntime::Start failed\n");
    if (mds_meta) {
      mds_meta->UmountFs();
      mds_meta->Stop();
    }
#ifdef DINGOFS_SN_WITH_LIBDAOS
    if (daos_tr) daos_tr->Close();
#endif
    return 1;
  }

  if (FLAGS_meta == "mock") {
    MemoryAsyncMeta::Config mcfg;
    mcfg.chunk_size = chunk_size_bytes;
    mcfg.compacted_ttl_ms = 180000;
    mock_meta = std::make_unique<MemoryAsyncMeta>(mcfg);
    const uint32_t rmode =
        static_cast<uint32_t>(std::strtoul(FLAGS_root_mode.c_str(), nullptr, 0)) &
        07777U;
    SetAttrReq root_req;
    root_req.has_mode = true;
    root_req.mode = rmode;
    std::latch l(1);
    mock_meta->SetAttr(kRootIno, root_req,
                       [&](int, const Attr&) { l.count_down(); });
    l.wait();
    meta = mock_meta.get();
  }

  ChunkEngine::Config ecfg;
  ecfg.daos_opts = dopt;
  ecfg.chunk_size = chunk_size_bytes;
  ecfg.block_size = block_size_bytes;
  ecfg.direct_write_threshold = 256U * 1024U;
  ecfg.max_inflight_writes_per_chunk = 512;
  ecfg.writeslice_batch_max_slices = FLAGS_writeslice_batch_max_slices;
  ecfg.writeslice_batch_delay_us = FLAGS_writeslice_batch_delay_us;
  ecfg.enable_daos_range_get = FLAGS_enable_daos_range_get;

  ChunkEngine engine(ecfg, &runtime, meta);
  if (engine.Init() != 0) {
    std::fprintf(stderr, "ChunkEngine::Init failed\n");
    runtime.Stop();
    if (mds_meta) {
      mds_meta->UmountFs();
      mds_meta->Stop();
    }
#ifdef DINGOFS_SN_WITH_LIBDAOS
    if (daos_tr) daos_tr->Close();
#endif
    return 1;
  }
  if (mds_meta) {
    mds_meta->AttachChunkEngine(&engine);
  }

  std::unique_ptr<MockJournalStore> mock_journal;
#ifdef DINGOFS_SN_WITH_LIBDAOS
  std::unique_ptr<LibdaosJournalStore> daos_journal;
#endif
  IJournalStore* journal_store = nullptr;
  std::unique_ptr<SliceJournalManager> journal_mgr;

  if (FLAGS_enable_journal) {
#ifdef DINGOFS_SN_WITH_LIBDAOS
    if (FLAGS_backend == "daos") {
      LibdaosJournalStore::Config jcfg;
      jcfg.coh = daos_tr->ContainerHandle();
      jcfg.fs_id = dopt.fs_id;
      jcfg.rp_oclass = dopt.rp_oclass;
      jcfg.otype = "DAOS_OT_MULTI_HASHED";
      daos_journal = std::make_unique<LibdaosJournalStore>(jcfg);
      if (daos_journal->Init() != 0) {
        std::fprintf(stderr, "LibdaosJournalStore::Init failed\n");
        engine.Stop();
        runtime.Stop();
        if (mds_meta) {
          mds_meta->UmountFs();
          mds_meta->Stop();
        }
        daos_tr->Close();
        return 1;
      }
      journal_store = daos_journal.get();
    } else
#endif
    {
      mock_journal = std::make_unique<MockJournalStore>();
      journal_store = mock_journal.get();
    }

    journal_mgr = std::make_unique<SliceJournalManager>(effective_client_id,
                                                        journal_store);
    journal_mgr_ptr.store(journal_mgr.get(), std::memory_order_release);

    if (FLAGS_reconcile_on_start) {
      JournalReconciler::Config jrcfg;
      jrcfg.chunk_size = ecfg.chunk_size;
      jrcfg.block_size = ecfg.block_size;
      jrcfg.quiet_period_ms = FLAGS_reconcile_quiet_period_ms;
      JournalReconciler reconciler(
          jrcfg, journal_store, meta,
          MakeTransportPunchSliceFn(&runtime, transport, dopt, ecfg.chunk_size,
                                    ecfg.block_size));
      JournalStats jstats;
      const int rrc = reconciler.ReconcileSelfRestart(
          effective_client_id, self_owner_id, WallNowMs(), &jstats);
      if (rrc != 0) {
        LOG(WARNING) << "Startup ReconcileSelfRestart returned rc=" << rrc;
      } else {
        LOG(INFO) << "Startup ReconcileSelfRestart complete punched="
                  << jstats.slices_punched
                  << " closed_ranges=" << jstats.ranges_closed;
      }
    }
  }

  std::unique_ptr<SnFuseServer> fuse;
  SnDaemon::Config dcfg;
  dcfg.uds_path = FLAGS_uds_path;
  dcfg.lock_path.clear();  // DaemonLock already held by main()
  dcfg.client_id = effective_client_id;
  dcfg.busy_spin_us = FLAGS_busy_spin_us;
  dcfg.max_sqes_per_poll = FLAGS_max_sqes_per_poll;
  dcfg.dispatch_cpu = FLAGS_dispatch_cpu;
  dcfg.trace_latency = FLAGS_trace_latency;

  if (!FLAGS_mountpoint.empty()) {
    SnFuseServer::Config fcfg;
    fcfg.mountpoint = FLAGS_mountpoint;
    fcfg.allow_other = FLAGS_allow_other;
    fcfg.max_threads = FLAGS_fuse_threads;
    fcfg.attr_timeout_s = FLAGS_attr_timeout_s;
    fcfg.entry_timeout_s = FLAGS_entry_timeout_s;
    fcfg.enable_keep_cache = FLAGS_keep_cache;
    fcfg.enable_direct_io = FLAGS_direct_io;
    fcfg.notify_cqe_timeout_ms = FLAGS_notify_timeout_ms;
    fcfg.trace_latency = FLAGS_trace_latency;
    fuse = std::make_unique<SnFuseServer>(fcfg, &engine, meta);
    const int frc = fuse->Start();
    if (frc != 0) {
      std::fprintf(stderr, "SnFuseServer::Start failed: %d\n", frc);
      engine.Stop();
      journal_mgr_ptr.store(nullptr, std::memory_order_release);
      if (mds_meta) {
        mds_meta->UmountFs();
        mds_meta->Stop();
      }
#ifdef DINGOFS_SN_WITH_LIBDAOS
      if (daos_journal) daos_journal->Close();
#endif
      runtime.Stop();
#ifdef DINGOFS_SN_WITH_LIBDAOS
      if (daos_tr) daos_tr->Close();
#endif
      return 1;
    }
    dcfg.on_inode_mutated_async = fuse->MakeDaemonInodeMutateHook();
    dcfg.on_entry_mutated_async = fuse->MakeDaemonEntryMutateHook();
  }

  SnDaemon daemon(dcfg, &engine, meta);
  if (daemon.Start() != 0) {
    std::fprintf(stderr, "SnDaemon::Start failed\n");
    if (fuse) fuse->Stop();
    engine.Stop();
    journal_mgr_ptr.store(nullptr, std::memory_order_release);
    if (mds_meta) {
      mds_meta->UmountFs();
      mds_meta->Stop();
    }
#ifdef DINGOFS_SN_WITH_LIBDAOS
    if (daos_journal) daos_journal->Close();
#endif
    runtime.Stop();
#ifdef DINGOFS_SN_WITH_LIBDAOS
    if (daos_tr) daos_tr->Close();
#endif
    return 1;
  }

  WriteReadyFile(FLAGS_ready_file);
  while (g_stop_requested == 0) {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }

  if (!FLAGS_ready_file.empty()) {
    ::unlink(FLAGS_ready_file.c_str());
  }
  daemon.Stop();
  if (fuse) fuse->Stop();
  engine.Stop();
  journal_mgr_ptr.store(nullptr, std::memory_order_release);
  if (mds_meta) {
    mds_meta->UmountFs();
    mds_meta->Stop();
  }
#ifdef DINGOFS_SN_WITH_LIBDAOS
  if (daos_journal) daos_journal->Close();
#endif
  runtime.Stop();
#ifdef DINGOFS_SN_WITH_LIBDAOS
  if (daos_tr) daos_tr->Close();
#endif
  daemon_lock.Release();
  return 0;
}
