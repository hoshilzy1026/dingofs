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

#include <dirent.h>
#include <fcntl.h>
#include <gtest/gtest.h>
#include <linux/falloc.h>
#include <sys/stat.h>
#include <sys/xattr.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <latch>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "client/sn/chunk_engine.h"
#include "client/sn/fuse_notify.h"
#include "client/sn/memory_async_meta.h"
#include "client/sn/mock_daos_transport.h"
#include "client/sn/sn_daemon.h"
#include "client/sn/sn_fuse.h"
#include "client/sn/sn_runtime.h"
#include "client/sn/sn_sdk.h"
#include "common/blockaccess/daos/daos_common.h"

namespace dingofs {
namespace client {
namespace sn {
namespace {

struct ScopedTempDir {
  std::string path;

  explicit ScopedTempDir(const std::string& tag) {
    static std::atomic<uint64_t> seq{0};
    path = "/tmp/dingofs_sn_fuse_" + tag + "_" +
           std::to_string(static_cast<long>(::getpid())) + "_" +
           std::to_string(seq.fetch_add(1, std::memory_order_relaxed));
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
    std::filesystem::create_directories(path, ec);
  }

  ~ScopedTempDir() {
    std::error_code ec;
    std::filesystem::remove_all(path, ec);
  }
};

struct EngineFixture {
  MockDaosTransport transport;
  std::unique_ptr<MemoryAsyncMeta> meta;
  std::unique_ptr<SnRuntime> runtime;
  std::unique_ptr<ChunkEngine> engine;

  EngineFixture() {
    MemoryAsyncMeta::Config mcfg;
    mcfg.chunk_size = 1024ULL * 1024ULL;
    mcfg.compacted_ttl_ms = 180000;
    meta = std::make_unique<MemoryAsyncMeta>(mcfg);

    SetAttrReq root_rw;
    root_rw.has_mode = true;
    root_rw.mode = 0777;
    std::latch l(1);
    meta->SetAttr(kRootIno, root_rw, [&](int, const Attr&) { l.count_down(); });
    l.wait();

    SnRuntime::Options rcfg;
    rcfg.shards = 4;  // Matches process-wide GlobalInit shard count.
    rcfg.poll_mode = PollMode::kLowLatency;
    runtime = std::make_unique<SnRuntime>(rcfg, &transport);
    EXPECT_EQ(runtime->Start(), 0);

    ChunkEngine::Config ecfg;
    ecfg.daos_opts.pool = "tank";
    ecfg.daos_opts.fs_id = 1;
    ecfg.daos_opts.ec_oclass = "EC_2P1G1";
    ecfg.daos_opts.ec_cell_sz = 65536;
    ecfg.daos_opts.full_stripe_bytes = 262144;
    std::string err;
    EXPECT_TRUE(blockaccess::NormalizeAndValidateDaosLayout(&ecfg.daos_opts,
                                                            &err))
        << err;
    ecfg.chunk_size = 1024ULL * 1024ULL;
    ecfg.block_size = 64U * 1024U;
    ecfg.direct_write_threshold = 256U * 1024U;
    ecfg.max_buffered_slice_bytes = 512U * 1024U;
    ecfg.max_inflight_writes_per_chunk = 64;

    engine = std::make_unique<ChunkEngine>(ecfg, runtime.get(), meta.get());
    EXPECT_EQ(engine->Init(), 0);
  }

  ~EngineFixture() {
    if (engine) engine->Stop();
    if (runtime) runtime->Stop();
  }
};

class MockNotifyBackend final : public IFuseNotifyBackend {
 public:
  std::atomic<uint32_t> delay_ms{0};
  std::atomic<int> fail_remaining{0};
  std::atomic<int> fail_rc{-EAGAIN};
  std::atomic<uint64_t> inode_calls{0};
  std::atomic<uint64_t> entry_calls{0};
  std::atomic<uint64_t> delete_calls{0};

  // Optional gate for T16 page-lock deadlock simulation.
  std::mutex gate_mu;
  std::condition_variable gate_cv;
  bool block_on_page_lock{false};

  int InvalInode(Ino ino, int64_t off, int64_t len) override {
    (void)ino;
    (void)off;
    (void)len;
    inode_calls.fetch_add(1, std::memory_order_relaxed);
    {
      std::unique_lock<std::mutex> lk(gate_mu);
      gate_cv.wait(lk, [&]() { return !block_on_page_lock; });
    }
    const uint32_t d = delay_ms.load(std::memory_order_relaxed);
    if (d > 0) std::this_thread::sleep_for(std::chrono::milliseconds(d));
    int rem = fail_remaining.load(std::memory_order_acquire);
    while (rem > 0) {
      if (fail_remaining.compare_exchange_weak(rem, rem - 1)) {
        return fail_rc.load(std::memory_order_relaxed);
      }
    }
    return 0;
  }

  int InvalEntry(Ino parent, const std::string& name) override {
    (void)parent;
    (void)name;
    entry_calls.fetch_add(1, std::memory_order_relaxed);
    return 0;
  }

  int NotifyDelete(Ino parent, Ino child, const std::string& name) override {
    (void)parent;
    (void)child;
    (void)name;
    delete_calls.fetch_add(1, std::memory_order_relaxed);
    return 0;
  }
};

struct RealMountHarness {
  ScopedTempDir dir;
  std::string mnt;
  EngineFixture eng;
  std::unique_ptr<SnFuseServer> fuse;
  std::unique_ptr<SnDaemon> daemon;
  std::unique_ptr<SnSdkClient> sdk;

  explicit RealMountHarness(const std::string& tag,
                            double attr_timeout_s = 5.0,
                            uint32_t notify_timeout_ms = 100)
      : dir(tag), mnt(dir.path + "/mnt") {
    std::error_code ec;
    std::filesystem::create_directories(mnt, ec);

    SnFuseServer::Config fcfg;
    fcfg.mountpoint = mnt;
    fcfg.attr_timeout_s = attr_timeout_s;
    fcfg.entry_timeout_s = attr_timeout_s;
    fcfg.enable_keep_cache = true;
    fcfg.notify_workers = 2;
    fcfg.notify_cqe_timeout_ms = notify_timeout_ms;
    fuse = std::make_unique<SnFuseServer>(fcfg, eng.engine.get(),
                                          eng.meta.get());
    EXPECT_EQ(fuse->Start(), 0);

    SnDaemon::Config dcfg;
    dcfg.uds_path = dir.path + "/daemon.sock";
    dcfg.lock_path = dir.path + "/daemon.lock";
    dcfg.client_id = "sn-fuse-" + tag;
    dcfg.busy_spin_us = 50;
    dcfg.on_inode_mutated_async = fuse->MakeDaemonInodeMutateHook();
    dcfg.on_entry_mutated_async = fuse->MakeDaemonEntryMutateHook();
    daemon =
        std::make_unique<SnDaemon>(dcfg, eng.engine.get(), eng.meta.get());
    EXPECT_EQ(daemon->Start(), 0);

    SnSdkClient::Config scfg;
    scfg.uds_path = dcfg.uds_path;
    scfg.prefer_hugepages = false;
    scfg.initial_segment_bytes = 256ULL * 1024ULL;
    scfg.expand_segment_bytes = 256ULL * 1024ULL;
    scfg.cq_spin_us = 50;
    scfg.rpc_timeout_ms = 5000;
    sdk = std::make_unique<SnSdkClient>(scfg);
    EXPECT_EQ(sdk->Connect(), 0);
  }

  ~RealMountHarness() {
    if (sdk) sdk->Close();
    if (daemon) daemon->Stop();
    if (fuse) fuse->Stop();
  }
};

bool ReadAll(int fd, void* dst, size_t len, off_t off) {
  auto* p = static_cast<uint8_t*>(dst);
  size_t done = 0;
  while (done < len) {
    ssize_t r = ::pread(fd, p + done, len - done, off + static_cast<off_t>(done));
    if (r < 0 && errno == EINTR) continue;
    if (r <= 0) return false;
    done += static_cast<size_t>(r);
  }
  return true;
}

bool WriteAll(int fd, const void* src, size_t len, off_t off) {
  const auto* p = static_cast<const uint8_t*>(src);
  size_t done = 0;
  while (done < len) {
    ssize_t w = ::pwrite(fd, p + done, len - done, off + static_cast<off_t>(done));
    if (w < 0 && errno == EINTR) continue;
    if (w <= 0) return false;
    done += static_cast<size_t>(w);
  }
  return true;
}

TEST(SnFuseTest, N4_FastPathSkipsNotifyWhenNlookupZeroAndFiresWhenClosedWithNlookupPositive) {
  InodeLookupTracker tracker;
  MockNotifyBackend backend;
  FuseNotifyWorker::Config cfg;
  cfg.worker_threads = 2;
  cfg.cqe_wait_timeout_ms = 50;
  FuseNotifyWorker worker(cfg, &tracker, &backend);
  ASSERT_EQ(worker.Start(), 0);

  // Root starts mounted with nlookup == 1; arbitrary ino 100 starts at 0.
  EXPECT_TRUE(tracker.IsKernelCached(kRootIno));
  EXPECT_FALSE(tracker.IsKernelCached(100));

  bool inline_cb = false;
  worker.EnqueueInvalInodeAsync(100, 0, 4096, [&]() { inline_cb = true; });
  EXPECT_TRUE(inline_cb);
  EXPECT_EQ(worker.FastSkippedCount(), 1U);
  EXPECT_EQ(backend.inode_calls.load(), 0U);

  // N4: Even after open/close, kernel keeps nlookup > 0 with keep_cache.
  tracker.AddLookup(100, 1);
  EXPECT_TRUE(tracker.IsKernelCached(100));
  std::latch done(1);
  worker.EnqueueInvalInodeAsync(100, 0, 4096, [&]() { done.count_down(); });
  done.wait();
  EXPECT_EQ(backend.inode_calls.load(), 1U);
  EXPECT_EQ(worker.CompletedCount(), 1U);

  // After kernel FORGET brings nlookup -> 0, fast skip resumes.
  tracker.Forget(100, 1);
  EXPECT_FALSE(tracker.IsKernelCached(100));
  bool skipped_again = false;
  worker.EnqueueInvalInodeAsync(100, 0, 4096,
                                [&]() { skipped_again = true; });
  EXPECT_TRUE(skipped_again);
  EXPECT_EQ(worker.FastSkippedCount(), 2U);
  EXPECT_EQ(backend.inode_calls.load(), 1U);
}

TEST(SnFuseTest, D1_NotifyTimeoutReleasesSdkCqeAndRetriesInBackgroundUntilSuccess) {
  InodeLookupTracker tracker;
  tracker.AddLookup(200, 1);
  tracker.AddLookup(201, 1);

  MockNotifyBackend backend;
  FuseNotifyWorker::Config cfg;
  cfg.worker_threads = 2;
  cfg.cqe_wait_timeout_ms = 25;
  cfg.retry_backoff_ms = 8;
  cfg.max_retry_backoff_ms = 16;
  FuseNotifyWorker worker(cfg, &tracker, &backend);
  ASSERT_EQ(worker.Start(), 0);

  // Case A: Slow kernel notify (85ms) exceeds 25ms CQE timeout -> Core thread
  // is never blocked, CQE unblocks near 25ms, background completes at ~85ms.
  backend.delay_ms.store(85, std::memory_order_relaxed);
  const auto t0 = std::chrono::steady_clock::now();
  std::latch cqe_a(1);
  worker.EnqueueInvalInodeAsync(200, 0, 4096, [&]() { cqe_a.count_down(); });
  const auto enqueue_us = std::chrono::duration_cast<std::chrono::microseconds>(
                              std::chrono::steady_clock::now() - t0)
                              .count();
  EXPECT_LT(enqueue_us, 5000);
  cqe_a.wait();
  const auto cqe_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::steady_clock::now() - t0)
                          .count();
  EXPECT_LT(cqe_ms, 70);
  EXPECT_EQ(worker.TimeoutCqeReleasedCount(), 1U);

  for (int i = 0; i < 100 && worker.CompletedCount() < 1; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  EXPECT_EQ(worker.CompletedCount(), 1U);

  // Case B: Transient -EAGAIN retries after CQE release MUST NOT cancel notify.
  backend.delay_ms.store(0, std::memory_order_relaxed);
  backend.fail_remaining.store(5, std::memory_order_release);
  std::latch cqe_b(1);
  worker.EnqueueInvalInodeAsync(201, 0, 4096, [&]() { cqe_b.count_down(); });
  cqe_b.wait();
  EXPECT_GE(worker.TimeoutCqeReleasedCount(), 2U);

  for (int i = 0; i < 100 && worker.CompletedCount() < 2; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  EXPECT_EQ(worker.CompletedCount(), 2U);
  EXPECT_GE(worker.RetryCount(), 5U);
}

TEST(SnFuseTest, T16_ConcurrentBlockedNotifyAndFuseReadpageZeroDeadlock) {
  ScopedTempDir dir("t16_unit");
  EngineFixture eng;

  InodeLookupTracker tracker;
  MockNotifyBackend backend;
  FuseNotifyWorker::Config ncfg;
  ncfg.worker_threads = 2;
  ncfg.cqe_wait_timeout_ms = 20;
  FuseNotifyWorker notify(ncfg, &tracker, &backend);
  ASSERT_EQ(notify.Start(), 0);

  SnDaemon::Config dcfg;
  dcfg.uds_path = dir.path + "/d.sock";
  dcfg.lock_path = dir.path + "/d.lock";
  dcfg.client_id = "t16-unit";
  dcfg.on_inode_mutated_async = [&](Ino ino, int64_t off, int64_t len,
                                    std::function<void()> cb) {
    notify.EnqueueInvalInodeAsync(ino, off, len, std::move(cb));
  };
  SnDaemon daemon(dcfg, eng.engine.get(), eng.meta.get());
  ASSERT_EQ(daemon.Start(), 0);

  SnSdkClient::Config scfg;
  scfg.uds_path = dcfg.uds_path;
  scfg.prefer_hugepages = false;
  scfg.initial_segment_bytes = 128ULL * 1024ULL;
  SnSdkClient sdk(scfg);
  ASSERT_EQ(sdk.Connect(), 0);

  uint32_t fd = 0;
  Attr fattr{};
  ASSERT_EQ(sdk.Create(kRootIno, "lock_test", 0644, O_RDWR, &fd, &fattr), 0);
  tracker.AddLookup(fattr.ino, 1);

  std::vector<uint8_t> seed(4096, 0xAB);
  ASSERT_EQ(sdk.Pwrite(fd, 0, seed.data(), seed.size()), 0);
  ASSERT_EQ(sdk.Fsync(fd), 0);

  for (int iter = 0; iter < 15; ++iter) {
    // Simulate FUSE readpage acquiring kernel page lock BEFORE reading from
    // ChunkEngine while concurrent SDK write triggers InvalInode that blocks on
    // the exact same page lock. CoreReactor MUST finish ReadAsync without
    // deadlocking on FuseNotifyWorker.
    {
      std::lock_guard<std::mutex> lk(backend.gate_mu);
      backend.block_on_page_lock = true;
    }

    std::atomic<int> read_rc{-1};
    std::latch read_done(1);
    std::vector<uint8_t> rbuf(4096, 0);
    std::thread fuse_readpage([&]() {
      std::latch eng_done(1);
      eng.engine->ReadAsync(fattr.ino, 0, rbuf.data(), rbuf.size(),
                            [&](int rc, uint32_t) {
                              read_rc.store(rc, std::memory_order_relaxed);
                              eng_done.count_down();
                            });
      eng_done.wait();
      // Release simulated kernel page lock only AFTER readpage completes.
      {
        std::lock_guard<std::mutex> lk(backend.gate_mu);
        backend.block_on_page_lock = false;
      }
      backend.gate_cv.notify_all();
      read_done.count_down();
    });

    std::vector<uint8_t> wbuf(4096, static_cast<uint8_t>(0x10 + iter));
    EXPECT_EQ(sdk.Pwrite(fd, 0, wbuf.data(), wbuf.size()), 0);

    read_done.wait();
    fuse_readpage.join();
    EXPECT_EQ(read_rc.load(), 0);
  }

  for (int i = 0; i < 100 && notify.PendingCount() > 0; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  EXPECT_EQ(notify.PendingCount(), 0U);
  sdk.CloseFd(fd);
  sdk.Close();
  daemon.Stop();
  notify.Stop();
}

TEST(SnFuseTest, T7_RealFuseMountSdkWriteImmediatelyVisibleViaReadStatAndOAppend) {
  RealMountHarness h("t7", /*attr_timeout_s=*/5.0, /*notify_timeout_ms=*/100);
  const std::string fpath = h.mnt + "/t7.bin";

  // 1. Create and populate 4K via FUSE, then read & stat to warm keep_cache and
  // 5s attr cache while handle remains open.
  int ffd = ::open(fpath.c_str(), O_CREAT | O_RDWR, 0644);
  ASSERT_GE(ffd, 0) << std::strerror(errno);
  std::vector<uint8_t> p1(4096, 0x11);
  ASSERT_TRUE(WriteAll(ffd, p1.data(), p1.size(), 0));
  ASSERT_EQ(::fsync(ffd), 0);

  std::vector<uint8_t> rbuf(8192, 0);
  ASSERT_TRUE(ReadAll(ffd, rbuf.data(), 4096, 0));
  EXPECT_EQ(std::memcmp(rbuf.data(), p1.data(), 4096), 0);
  struct stat st {};
  ASSERT_EQ(::fstat(ffd, &st), 0);
  EXPECT_EQ(st.st_size, 4096);

  // 2. SDK overwrites [0, 4096) and extends file to 8192 bytes.
  Attr fattr{};
  ASSERT_EQ(h.sdk->Lookup(kRootIno, "t7.bin", &fattr), 0);
  EXPECT_TRUE(h.fuse->LookupTracker()->IsKernelCached(fattr.ino));
  uint32_t sfd = 0;
  ASSERT_EQ(h.sdk->Open(fattr.ino, O_RDWR, &sfd), 0);
  std::vector<uint8_t> p2(8192, 0x22);
  ASSERT_EQ(h.sdk->Pwrite(sfd, 0, p2.data(), p2.size()), 0);
  ASSERT_EQ(h.sdk->Fsync(sfd), 0);

  // 3. Despite 5s attr_timeout and keep_cache, FUSE stat & read MUST see 0x22
  // and st_size == 8192 immediately (inval_inode completed before SDK CQE).
  ASSERT_EQ(::fstat(ffd, &st), 0);
  EXPECT_EQ(st.st_size, 8192);
  std::fill(rbuf.begin(), rbuf.end(), 0);
  ASSERT_TRUE(ReadAll(ffd, rbuf.data(), 8192, 0));
  EXPECT_EQ(rbuf, p2);
  EXPECT_GE(h.fuse->NotifyWorker()->CompletedCount(), 1U);

  // 4. FUSE O_APPEND appends at authoritative EOF (8192), visible to SDK.
  int afd = ::open(fpath.c_str(), O_WRONLY | O_APPEND);
  ASSERT_GE(afd, 0) << std::strerror(errno);
  const std::string tail = "FUSE_APPEND_TAIL";
  ASSERT_EQ(::write(afd, tail.data(), tail.size()),
            static_cast<ssize_t>(tail.size()));
  ::close(afd);

  ASSERT_EQ(::fstat(ffd, &st), 0);
  EXPECT_EQ(st.st_size, static_cast<off_t>(8192 + tail.size()));
  char sdk_tail[32] = {};
  uint32_t rb = 0;
  ASSERT_EQ(h.sdk->Pread(sfd, 8192, sdk_tail, tail.size(), &rb), 0);
  EXPECT_EQ(rb, tail.size());
  EXPECT_EQ(std::string(sdk_tail, rb), tail);

  // Second SDK write at end -> another FUSE O_APPEND appends after SDK's EOF.
  const std::string sdk_mid = "_SDK_MID_";
  ASSERT_EQ(h.sdk->Pwrite(sfd, 8192 + tail.size(), sdk_mid.data(),
                          sdk_mid.size()),
            0);
  afd = ::open(fpath.c_str(), O_WRONLY | O_APPEND);
  ASSERT_GE(afd, 0);
  const std::string end2 = "END2";
  ASSERT_EQ(::write(afd, end2.data(), end2.size()),
            static_cast<ssize_t>(end2.size()));
  ::close(afd);

  std::string full_tail(tail.size() + sdk_mid.size() + end2.size(), '\0');
  ASSERT_TRUE(ReadAll(ffd, full_tail.data(), full_tail.size(), 8192));
  EXPECT_EQ(full_tail, tail + sdk_mid + end2);

  ::close(ffd);
  EXPECT_EQ(h.sdk->CloseFd(sfd), 0);
}

TEST(SnFuseTest, T16_RealFuseMountClosedKeepCacheAndConcurrentReadpageStress) {
  RealMountHarness h("t16_real", /*attr_timeout_s=*/5.0,
                     /*notify_timeout_ms=*/25);
  const std::string fpath = h.mnt + "/keep.bin";

  // 1. Open, write 8K 0x33, read via FUSE to populate keep_cache, then CLOSE!
  int fd = ::open(fpath.c_str(), O_CREAT | O_RDWR, 0644);
  ASSERT_GE(fd, 0);
  std::vector<uint8_t> v1(8192, 0x33);
  ASSERT_TRUE(WriteAll(fd, v1.data(), v1.size(), 0));
  ASSERT_EQ(::fsync(fd), 0);
  std::vector<uint8_t> rbuf(8192, 0);
  ASSERT_TRUE(ReadAll(fd, rbuf.data(), 8192, 0));
  EXPECT_EQ(rbuf, v1);
  ::close(fd);

  // 2. While NO FUSE fd is open (only nlookup > 0), SDK overwrites with 0x44.
  Attr a{};
  ASSERT_EQ(h.sdk->Lookup(kRootIno, "keep.bin", &a), 0);
  EXPECT_TRUE(h.fuse->LookupTracker()->IsKernelCached(a.ino));
  uint32_t sfd = 0;
  ASSERT_EQ(h.sdk->Open(a.ino, O_RDWR, &sfd), 0);
  std::vector<uint8_t> v2(8192, 0x44);
  ASSERT_EQ(h.sdk->Pwrite(sfd, 0, v2.data(), v2.size()), 0);
  ASSERT_EQ(h.sdk->Fsync(sfd), 0);

  // 3. Re-open via FUSE with keep_cache=1; kernel MUST NOT serve stale 0x33.
  fd = ::open(fpath.c_str(), O_RDONLY);
  ASSERT_GE(fd, 0);
  std::fill(rbuf.begin(), rbuf.end(), 0);
  ASSERT_TRUE(ReadAll(fd, rbuf.data(), 8192, 0));
  EXPECT_EQ(rbuf, v2);
  ::close(fd);
  EXPECT_EQ(h.sdk->CloseFd(sfd), 0);

  // 4. Concurrent FUSE readpage (slowed 200us) vs SDK Pwrite + notify stress.
  const std::string spath = h.mnt + "/stress.bin";
  int crfd = ::open(spath.c_str(), O_CREAT | O_RDWR, 0644);
  ASSERT_GE(crfd, 0);
  std::vector<uint8_t> init64(65536, 0x55);
  ASSERT_TRUE(WriteAll(crfd, init64.data(), init64.size(), 0));
  ::close(crfd);

  Attr sa{};
  ASSERT_EQ(h.sdk->Lookup(kRootIno, "stress.bin", &sa), 0);
  h.fuse->SetReadpageTestDelayUs(200);

  std::atomic<bool> stop{false};
  std::atomic<int> err_cnt{0};
  std::vector<std::thread> workers;

  for (int r = 0; r < 4; ++r) {
    workers.emplace_back([&]() {
      int rfd = ::open(spath.c_str(), O_RDONLY);
      if (rfd < 0) {
        err_cnt.fetch_add(1);
        return;
      }
      std::vector<uint8_t> buf(4096);
      uint64_t iter = 0;
      while (!stop.load(std::memory_order_acquire)) {
        const off_t off = static_cast<off_t>((iter % 16) * 4096);
        if (!ReadAll(rfd, buf.data(), buf.size(), off)) {
          err_cnt.fetch_add(1);
          break;
        }
        ::posix_fadvise(rfd, off, 4096, POSIX_FADV_DONTNEED);
        ++iter;
      }
      ::close(rfd);
    });
  }

  for (int w = 0; w < 2; ++w) {
    workers.emplace_back([&, w]() {
      uint32_t wfd = 0;
      if (h.sdk->Open(sa.ino, O_RDWR, &wfd) != 0) {
        err_cnt.fetch_add(1);
        return;
      }
      std::vector<uint8_t> buf(4096, static_cast<uint8_t>(0x60 + w));
      uint64_t iter = 0;
      while (!stop.load(std::memory_order_acquire)) {
        const uint64_t off = (iter % 16) * 4096ULL;
        if (h.sdk->Pwrite(wfd, off, buf.data(), buf.size()) != 0) {
          err_cnt.fetch_add(1);
          break;
        }
        ++iter;
      }
      h.sdk->CloseFd(wfd);
    });
  }

  std::this_thread::sleep_for(std::chrono::milliseconds(350));
  stop.store(true, std::memory_order_release);
  for (auto& t : workers) t.join();
  h.fuse->SetReadpageTestDelayUs(0);
  EXPECT_EQ(err_cnt.load(), 0);
}

TEST(SnFuseTest, RealFuseMountPosixTreeXattrFallocateAndOpenUnlinked) {
  RealMountHarness h("posix_fuse", /*attr_timeout_s=*/1.0,
                     /*notify_timeout_ms=*/100);
  const std::string d1 = h.mnt + "/dir1";
  const std::string d2 = d1 + "/dir2";
  ASSERT_EQ(::mkdir(d1.c_str(), 0755), 0);
  ASSERT_EQ(::mkdir(d2.c_str(), 0755), 0);

  const std::string f1 = d2 + "/file.dat";
  int fd = ::open(f1.c_str(), O_CREAT | O_EXCL | O_RDWR, 0644);
  ASSERT_GE(fd, 0);
  EXPECT_EQ(::open(f1.c_str(), O_CREAT | O_EXCL | O_RDWR, 0644), -1);
  EXPECT_EQ(errno, EEXIST);

  std::vector<uint8_t> data(8192, 0x7A);
  ASSERT_TRUE(WriteAll(fd, data.data(), data.size(), 0));
  ASSERT_EQ(::fsync(fd), 0);

  // Punch hole [1024, 3072)
  ASSERT_EQ(::fallocate(fd, FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE, 1024,
                        2048),
            0);
  std::vector<uint8_t> check(8192, 0xFF);
  ASSERT_TRUE(ReadAll(fd, check.data(), 8192, 0));
  for (size_t i = 0; i < 8192; ++i) {
    const uint8_t exp = (i >= 1024 && i < 3072) ? 0x00 : 0x7A;
    ASSERT_EQ(check[i], exp) << "mismatch at " << i;
  }

  // Hardlink, symlink, readlink, rename, readdir
  const std::string f_link = d1 + "/hard.dat";
  ASSERT_EQ(::link(f1.c_str(), f_link.c_str()), 0);
  struct stat st {};
  ASSERT_EQ(::stat(f_link.c_str(), &st), 0);
  EXPECT_EQ(st.st_nlink, 2U);
  const Ino file_ino = st.st_ino;

  const std::string f_sym = d1 + "/sym";
  ASSERT_EQ(::symlink("dir2/file.dat", f_sym.c_str()), 0);
  char lbuf[128] = {};
  ssize_t nlink_len = ::readlink(f_sym.c_str(), lbuf, sizeof(lbuf) - 1);
  ASSERT_GT(nlink_len, 0);
  EXPECT_EQ(std::string(lbuf, static_cast<size_t>(nlink_len)), "dir2/file.dat");

  const std::string f_ren = d2 + "/renamed.dat";
  ASSERT_EQ(::rename(f_link.c_str(), f_ren.c_str()), 0);

  DIR* dp = ::opendir(d2.c_str());
  ASSERT_NE(dp, nullptr);
  bool saw_file = false, saw_ren = false;
  while (struct dirent* de = ::readdir(dp)) {
    if (std::strcmp(de->d_name, "file.dat") == 0) saw_file = true;
    if (std::strcmp(de->d_name, "renamed.dat") == 0) saw_ren = true;
  }
  ::closedir(dp);
  EXPECT_TRUE(saw_file);
  EXPECT_TRUE(saw_ren);

  // Xattr via POSIX syscalls + visible from SDK
  ASSERT_EQ(::setxattr(f1.c_str(), "user.sn", "fuse_val", 8, XATTR_CREATE), 0);
  char xbuf[64] = {};
  ssize_t xlen = ::getxattr(f1.c_str(), "user.sn", xbuf, sizeof(xbuf));
  EXPECT_EQ(xlen, 8);
  EXPECT_EQ(std::string(xbuf, 8), "fuse_val");

  std::string sdk_xval;
  ASSERT_EQ(h.sdk->GetXattr(file_ino, "user.sn", &sdk_xval), 0);
  EXPECT_EQ(sdk_xval, "fuse_val");

  // open-unlinked over FUSE keeps inode accessible until final close(fd)
  ASSERT_EQ(::unlink(f1.c_str()), 0);
  ASSERT_EQ(::unlink(f_ren.c_str()), 0);
  EXPECT_EQ(::stat(f1.c_str(), &st), -1);
  EXPECT_EQ(errno, ENOENT);

  ASSERT_TRUE(ReadAll(fd, check.data(), 1024, 0));
  EXPECT_EQ(check[0], 0x7A);
  ASSERT_EQ(::close(fd), 0);

  Attr after{};
  int stat_rc = 0;
  for (int i = 0; i < 200; ++i) {
    stat_rc = h.sdk->Stat(file_ino, &after);
    if (stat_rc == -ENOENT) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(2));
  }
  EXPECT_EQ(stat_rc, -ENOENT);
}

TEST(SnFuseTest, ConcurrentMultiThread2MBMd5NameMaxAndTruncateMtime) {
  RealMountHarness h("posix_regr", /*attr_timeout_s=*/1.0,
                     /*notify_timeout_ms=*/50);

  // 1. 8 concurrent threads writing 2 MiB each over FUSE (regression for
  //    libfuse worker receive buffer reuse across CoreReactor Inbox).
  constexpr int kThreads = 8;
  constexpr size_t kSize = 2ULL * 1024 * 1024;
  std::vector<std::vector<uint8_t>> datasets(kThreads,
                                             std::vector<uint8_t>(kSize));
  for (int i = 0; i < kThreads; ++i) {
    for (size_t j = 0; j < kSize; ++j) {
      datasets[i][j] = static_cast<uint8_t>((i * 37 + j * 13 + (j >> 9)) & 0xFF);
    }
  }
  std::vector<std::thread> writers;
  std::atomic<int> werr{0};
  for (int i = 0; i < kThreads; ++i) {
    writers.emplace_back([&, i]() {
      const std::string p = h.mnt + "/cf_" + std::to_string(i);
      int wfd = ::open(p.c_str(), O_CREAT | O_WRONLY | O_TRUNC, 0644);
      if (wfd < 0 || !WriteAll(wfd, datasets[i].data(), kSize, 0) ||
          ::close(wfd) != 0) {
        werr.fetch_add(1);
      }
    });
  }
  for (auto& t : writers) t.join();
  EXPECT_EQ(werr.load(), 0);
  std::vector<uint8_t> rbuf(kSize);
  for (int i = 0; i < kThreads; ++i) {
    const std::string p = h.mnt + "/cf_" + std::to_string(i);
    int rfd = ::open(p.c_str(), O_RDONLY);
    ASSERT_GE(rfd, 0);
    ASSERT_TRUE(ReadAll(rfd, rbuf.data(), kSize, 0));
    ::close(rfd);
    ASSERT_EQ(rbuf, datasets[i]) << "cross-file corruption on cf_" << i;
  }

  // 2. NAME_MAX (255 ok, 256 -> ENAMETOOLONG).
  const std::string bad_file = h.mnt + "/" + std::string(256, 'x');
  EXPECT_EQ(::open(bad_file.c_str(), O_CREAT | O_WRONLY, 0644), -1);
  EXPECT_EQ(errno, ENAMETOOLONG);
  EXPECT_EQ(::mkdir(bad_file.c_str(), 0755), -1);
  EXPECT_EQ(errno, ENAMETOOLONG);
  const std::string ok_file = h.mnt + "/" + std::string(255, 'y');
  int ofd = ::open(ok_file.c_str(), O_CREAT | O_WRONLY, 0644);
  ASSERT_GE(ofd, 0);
  ::close(ofd);

  // 3. truncate updates st_mtime (wall-clock).
  const std::string mpath = h.mnt + "/mtime_file";
  int mfd = ::open(mpath.c_str(), O_CREAT | O_WRONLY, 0644);
  ASSERT_GE(mfd, 0);
  ASSERT_TRUE(WriteAll(mfd, datasets[0].data(), 4096, 0));
  ::close(mfd);
  struct stat st0 {};
  ASSERT_EQ(::stat(mpath.c_str(), &st0), 0);
  std::this_thread::sleep_for(std::chrono::milliseconds(15));
  ASSERT_EQ(::truncate(mpath.c_str(), 1024), 0);
  struct stat st1 {};
  ASSERT_EQ(::stat(mpath.c_str(), &st1), 0);
  const uint64_t t0_ns =
      static_cast<uint64_t>(st0.st_mtim.tv_sec) * 1000000000ULL +
      static_cast<uint64_t>(st0.st_mtim.tv_nsec);
  const uint64_t t1_ns =
      static_cast<uint64_t>(st1.st_mtim.tv_sec) * 1000000000ULL +
      static_cast<uint64_t>(st1.st_mtim.tv_nsec);
  EXPECT_GT(t1_ns, t0_ns);
}

}  // namespace
}  // namespace sn
}  // namespace client
}  // namespace dingofs
