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

#include <chrono>
#include <csignal>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <latch>
#include <memory>
#include <string>
#include <thread>

#include "client/sn/chunk_engine.h"
#include "client/sn/daemon_lock.h"
#include "client/sn/memory_async_meta.h"
#include "client/sn/mock_daos_transport.h"
#include "client/sn/sn_daemon.h"
#include "client/sn/sn_fuse.h"
#include "client/sn/sn_runtime.h"
#include "common/blockaccess/daos/daos_common.h"

#ifdef DINGOFS_SN_WITH_LIBDAOS
#include "client/sn/libdaos_transport.h"
#endif

DEFINE_string(backend, "mock", "Storage backend: mock | daos");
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

  std::unique_ptr<MockDaosTransport> mock_tr;
#ifdef DINGOFS_SN_WITH_LIBDAOS
  std::unique_ptr<LibdaosTransport> daos_tr;
#endif
  IDaosTransport* transport = nullptr;

  dingofs::blockaccess::DaosOptions dopt;
  dopt.pool = FLAGS_pool;
  dopt.container = FLAGS_cont;
  dopt.fs_id = 1;
  dopt.obj_shards = FLAGS_obj_shards;
  dopt.dkey_buckets = 64;
  dopt.rp_oclass = "RP_2G1";
  dopt.ec_oclass = "EC_2P1G1";
  dopt.ec_cell_sz = FLAGS_ec_cell_sz;
  dopt.full_stripe_bytes = FLAGS_full_stripe_bytes;

  std::string layout_err;
  if (!dingofs::blockaccess::NormalizeAndValidateDaosLayout(&dopt,
                                                            &layout_err)) {
    std::fprintf(stderr, "Invalid DAOS layout: %s\n", layout_err.c_str());
    return 1;
  }

  if (FLAGS_backend == "daos") {
#ifndef DINGOFS_SN_WITH_LIBDAOS
    std::fprintf(stderr, "Binary built without WITH_LIBDAOS\n");
    return 1;
#else
    if (FLAGS_cont.empty()) {
      std::fprintf(stderr, "--cont is required when --backend=daos\n");
      return 1;
    }
    LibdaosTransport::Config tcfg;
    tcfg.options = dopt;
    tcfg.max_inflight_per_shard = 512;
    daos_tr = std::make_unique<LibdaosTransport>(tcfg);
    if (daos_tr->Init() != 0) {
      std::fprintf(stderr, "LibdaosTransport::Init failed\n");
      return 1;
    }
    transport = daos_tr.get();
#endif
  } else {
    mock_tr = std::make_unique<MockDaosTransport>();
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
    return 1;
  }

  MemoryAsyncMeta::Config mcfg;
  mcfg.chunk_size = FLAGS_chunk_size_mb * 1024ULL * 1024ULL;
  mcfg.compacted_ttl_ms = 180000;
  MemoryAsyncMeta meta(mcfg);
  {
    const uint32_t rmode =
        static_cast<uint32_t>(std::strtoul(FLAGS_root_mode.c_str(), nullptr, 0)) &
        07777U;
    SetAttrReq root_req;
    root_req.has_mode = true;
    root_req.mode = rmode;
    std::latch l(1);
    meta.SetAttr(kRootIno, root_req, [&](int, const Attr&) { l.count_down(); });
    l.wait();
  }

  ChunkEngine::Config ecfg;
  ecfg.daos_opts = dopt;
  ecfg.chunk_size = FLAGS_chunk_size_mb * 1024ULL * 1024ULL;
  ecfg.block_size = FLAGS_block_size_kb * 1024U;
  ecfg.direct_write_threshold = 256U * 1024U;
  ecfg.max_inflight_writes_per_chunk = 512;

  ChunkEngine engine(ecfg, &runtime, &meta);
  if (engine.Init() != 0) {
    std::fprintf(stderr, "ChunkEngine::Init failed\n");
    runtime.Stop();
    return 1;
  }

  std::unique_ptr<SnFuseServer> fuse;
  SnDaemon::Config dcfg;
  dcfg.uds_path = FLAGS_uds_path;
  dcfg.lock_path = FLAGS_lock_path;
  dcfg.client_id = FLAGS_client_id;
  dcfg.busy_spin_us = 100;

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
    fuse = std::make_unique<SnFuseServer>(fcfg, &engine, &meta);
    const int frc = fuse->Start();
    if (frc != 0) {
      std::fprintf(stderr, "SnFuseServer::Start failed: %d\n", frc);
      engine.Stop();
      runtime.Stop();
      return 1;
    }
    dcfg.on_inode_mutated_async = fuse->MakeDaemonInodeMutateHook();
    dcfg.on_entry_mutated_async = fuse->MakeDaemonEntryMutateHook();
  }

  SnDaemon daemon(dcfg, &engine, &meta);
  if (daemon.Start() != 0) {
    std::fprintf(stderr, "SnDaemon::Start failed\n");
    if (fuse) fuse->Stop();
    engine.Stop();
    runtime.Stop();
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
  runtime.Stop();
#ifdef DINGOFS_SN_WITH_LIBDAOS
  if (daos_tr) daos_tr->Close();
#endif
  return 0;
}
