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

#include <fcntl.h>
#include <gtest/gtest.h>
#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <set>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstring>
#include <filesystem>
#include <latch>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "client/sn/chunk_engine.h"
#include "client/sn/daemon_lock.h"
#include "client/sn/memory_async_meta.h"
#include "client/sn/mock_daos_transport.h"
#include "client/sn/shm_channel.h"
#include "client/sn/sn_daemon.h"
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
    path = "/tmp/dingofs_sn_daemon_" + tag + "_" +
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

struct DaemonHarness {
  ScopedTempDir dir;
  MockDaosTransport transport;
  std::unique_ptr<MemoryAsyncMeta> meta;
  std::unique_ptr<SnRuntime> runtime;
  std::unique_ptr<ChunkEngine> engine;
  std::unique_ptr<SnDaemon> daemon;

  explicit DaemonHarness(const std::string& tag,
                         const std::string& client_id = "sn-daemon-test")
      : dir(tag) {
    MemoryAsyncMeta::Config mcfg;
    mcfg.chunk_size = 1024ULL * 1024ULL;
    mcfg.compacted_ttl_ms = 180000;
    meta = std::make_unique<MemoryAsyncMeta>(mcfg);

    // Allow non-root test UIDs to operate directly under kRootIno.
    SetAttrReq root_rw;
    root_rw.has_mode = true;
    root_rw.mode = 0777;
    std::latch lk(1);
    int rrc = 0;
    meta->SetAttr(kRootIno, root_rw, [&](int rc, const Attr&) {
      rrc = rc;
      lk.count_down();
    });
    lk.wait();
    EXPECT_EQ(rrc, 0);

    SnRuntime::Options rcfg;
    rcfg.shards = 4;  // Must match process-wide GlobalInit shard count.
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

    SnDaemon::Config dcfg;
    dcfg.uds_path = dir.path + "/daemon.sock";
    dcfg.lock_path = dir.path + "/daemon.lock";
    dcfg.client_id = client_id;
    dcfg.busy_spin_us = 50;
    daemon = std::make_unique<SnDaemon>(dcfg, engine.get(), meta.get());
    EXPECT_EQ(daemon->Start(), 0);
  }

  std::string UdsPath() const { return dir.path + "/daemon.sock"; }
  std::string LockPath() const { return dir.path + "/daemon.lock"; }

  SnSdkClient::Config MakeSdkConfig(bool prefer_hugepages = false,
                                    size_t seg_bytes = 256ULL * 1024ULL) const {
    SnSdkClient::Config cfg;
    cfg.uds_path = UdsPath();
    cfg.initial_segment_bytes = seg_bytes;
    cfg.expand_segment_bytes = seg_bytes;
    cfg.prefer_hugepages = prefer_hugepages;
    cfg.cq_spin_us = 50;
    cfg.rpc_timeout_ms = 5000;
    return cfg;
  }

  ~DaemonHarness() {
    if (daemon) daemon->Stop();
    if (engine) engine->Stop();
    if (runtime) runtime->Stop();
  }
};

TEST(SnDaemonSdkTest, D5_FlockRejectsSecondDaemonSameClientId) {
  DaemonHarness h("d5", "same-client-id");

  SnDaemon::Config d2_cfg;
  d2_cfg.uds_path = h.dir.path + "/daemon2.sock";
  d2_cfg.lock_path = h.LockPath();
  d2_cfg.client_id = "same-client-id";
  auto d2 = std::make_unique<SnDaemon>(d2_cfg, h.engine.get(), h.meta.get());
  EXPECT_LT(d2->Start(), 0);
  EXPECT_FALSE(d2->IsRunning());

  // Releasing first daemon's lock allows second daemon to take over.
  h.daemon->Stop();
  h.daemon.reset();
  EXPECT_EQ(d2->Start(), 0);
  EXPECT_TRUE(d2->IsRunning());
  d2->Stop();
}

TEST(SnDaemonSdkTest, P1_7_PeerCredAndGroupsPermissionCheck) {
  DaemonHarness h("p17_perm");
  SnSdkClient sdk(h.MakeSdkConfig());
  ASSERT_EQ(sdk.Connect(), 0);
  ASSERT_EQ(sdk.Ping(), 0);

  const uid_t me_uid = ::geteuid();
  const gid_t me_gid = ::getegid();
  const uid_t other_uid = me_uid + 10000;
  const gid_t other_gid = me_gid + 10000;

  // Create root-bypassing meta nodes owned by another user.
  Attr secret_attr{};
  {
    std::latch l(1);
    int rc = 0;
    h.meta->CreateNode(kRootIno, "secret_0600", 0600, other_uid, other_gid, true,
                       [&](int r, const Attr& a) {
                         rc = r;
                         secret_attr = a;
                         l.count_down();
                       });
    l.wait();
    ASSERT_EQ(rc, 0);
  }

  Attr group_ro_attr{};
  {
    std::latch l(1);
    int rc = 0;
    h.meta->CreateNode(kRootIno, "group_0640", 0640, other_uid, me_gid, true,
                       [&](int r, const Attr& a) {
                         rc = r;
                         group_ro_attr = a;
                         l.count_down();
                       });
    l.wait();
    ASSERT_EQ(rc, 0);
  }

  // Test owner file with 0444 (blocks O_RDWR even for owner unless uid == 0).
  uint32_t own_fd = 0;
  Attr own_attr{};
  ASSERT_EQ(sdk.Create(kRootIno, "own_ro", 0444, O_RDWR, &own_fd, &own_attr),
            0);
  const char kMsg[] = "seed";
  EXPECT_EQ(sdk.Pwrite(own_fd, 0, kMsg, 4), 0);
  EXPECT_EQ(sdk.CloseFd(own_fd), 0);

  uint32_t fd_tmp = 0;
  if (me_uid != 0) {
    // Non-owner secret file (0600) must be denied.
    EXPECT_EQ(sdk.Open(secret_attr.ino, O_RDONLY, &fd_tmp), -EACCES);
    // Group-readable file (0640, group=me_gid): O_RDONLY allowed, O_RDWR
    // denied.
    EXPECT_EQ(sdk.Open(group_ro_attr.ino, O_RDWR, &fd_tmp), -EACCES);
    // Non-owner SetAttr chmod must return -EPERM.
    SetAttrReq chmod_req;
    chmod_req.has_mode = true;
    chmod_req.mode = 0777;
    EXPECT_EQ(sdk.SetAttr(secret_attr.ino, chmod_req), -EPERM);
    // Non-owner Truncate must return -EACCES.
    EXPECT_EQ(sdk.Truncate(secret_attr.ino, 0), -EACCES);
    // Own read-only file cannot be opened O_RDWR.
    EXPECT_EQ(sdk.Open(own_attr.ino, O_RDWR, &fd_tmp), -EACCES);
  }

  // Group-readable file CAN be opened O_RDONLY, and raw write on that fd
  // MUST fail with -EBADF inside Daemon.
  ASSERT_EQ(sdk.Open(group_ro_attr.ino, O_RDONLY, &fd_tmp), 0);
  EXPECT_EQ(sdk.Pwrite(fd_tmp, 0, kMsg, 4), -EBADF);
  EXPECT_EQ(sdk.CloseFd(fd_tmp), 0);
}

TEST(SnDaemonSdkTest, P1_7_DoubleFetchAndOutOfBoundsSqeRejected) {
  DaemonHarness h("p17_df");
  SnSdkClient sdk(h.MakeSdkConfig());
  ASSERT_EQ(sdk.Connect(), 0);

  // 1. Corrupted / out-of-bounds pool_id, overflow seg_offset, huge length.
  {
    Sqe bad{};
    bad.req_id = 1001;
    bad.op = static_cast<uint16_t>(ShmOp::kLookup);
    bad.ino = kRootIno;
    bad.pool_id = 9999;
    bad.seg_offset = 0;
    bad.len = 4;
    bad.aux32_b = sizeof(ShmAttrWire);
    Cqe cqe{};
    ASSERT_EQ(sdk.SubmitRawSqeForTest(bad, &cqe), 0);
    EXPECT_EQ(cqe.status, -EINVAL);

    bad.pool_id = 0;
    bad.seg_offset = UINT64_MAX - 8;
    bad.len = 64;
    bad.req_id = 1002;
    ASSERT_EQ(sdk.SubmitRawSqeForTest(bad, &cqe), 0);
    EXPECT_EQ(cqe.status, -EINVAL);

    bad.seg_offset = 0;
    bad.len = 16U * 1024U * 1024U;
    bad.req_id = 1003;
    ASSERT_EQ(sdk.SubmitRawSqeForTest(bad, &cqe), 0);
    EXPECT_EQ(cqe.status, -EINVAL);

    EXPECT_GE(h.daemon->RejectedSqeCount(), 3U);
    EXPECT_EQ(sdk.Ping(), 0);
  }

  // 2. Double-fetch test: mutate SHM SQ slot after Daemon pops local Sqe.
  uint32_t fd = 0;
  Attr fattr{};
  ASSERT_EQ(sdk.Create(kRootIno, "df_file", 0644, O_RDWR, &fd, &fattr), 0);
  ShmBuf sbuf;
  ASSERT_EQ(sdk.AllocShm(64, &sbuf), 0);
  const std::string kGood = "GOOD_PAYLOAD_016";
  ASSERT_EQ(kGood.size(), 16U);
  std::memcpy(sbuf.ptr, kGood.data(), 16);

  ControlRingMem* ring = sdk.RawRingForTest();
  ASSERT_NE(ring, nullptr);
  const uint32_t old_tail = ring->sq_tail.load(std::memory_order_acquire);
  const uint32_t slot = old_tail & (ring->sq_cap - 1);

  h.daemon->SetTestAfterPopDelayUs(20000);
  const uint32_t daemon_fd = sdk.ResolveDaemonFdForTest(fd);
  ASSERT_NE(daemon_fd, 0U);
  Sqe orig{};
  orig.req_id = 2001;
  orig.op = static_cast<uint16_t>(ShmOp::kWrite);
  orig.fd = daemon_fd;
  orig.offset = 0;
  orig.len = 16;
  orig.pool_id = sbuf.pool_id;
  orig.seg_offset = sbuf.offset;

  Cqe write_cqe{};
  int submit_rc = -1;
  std::thread submitter([&]() {
    submit_rc = sdk.SubmitRawSqeForTest(orig, &write_cqe);
  });

  // Wait until sq_tail advances and Daemon enters its 20ms post-pop sleep,
  // then overwrite the shared SQE slot with malicious fd/offset/pool_id.
  while (ring->sq_tail.load(std::memory_order_acquire) == old_tail) {
    std::this_thread::yield();
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(5));
  ring->sq[slot].offset = 4096;
  ring->sq[slot].fd = 99999;
  ring->sq[slot].pool_id = 777;

  submitter.join();
  h.daemon->SetTestAfterPopDelayUs(0);
  sdk.FreeShm(sbuf);

  EXPECT_EQ(submit_rc, 0);
  EXPECT_EQ(write_cqe.status, 0);
  EXPECT_EQ(write_cqe.bytes_done, 16U);

  Attr st{};
  ASSERT_EQ(sdk.Stat(fattr.ino, &st), 0);
  EXPECT_EQ(st.length, 16U);
  char rbuf[16] = {};
  uint32_t rb = 0;
  ASSERT_EQ(sdk.Pread(fd, 0, rbuf, 16, &rb), 0);
  EXPECT_EQ(rb, 16U);
  EXPECT_EQ(std::string(rbuf, 16), kGood);
  EXPECT_EQ(sdk.CloseFd(fd), 0);
}

TEST(SnDaemonSdkTest, P1_5_MultiSegmentExpansionNoMremapAndFallback) {
  DaemonHarness h("p15_seg");
  // Initial 128 KiB segment -> allocations > 128 KiB expand via ADD_SEGMENT.
  SnSdkClient sdk(h.MakeSdkConfig(/*prefer_hugepages=*/false, 128ULL * 1024ULL));
  ASSERT_EQ(sdk.Connect(), 0);
  EXPECT_EQ(sdk.SegmentCount(), 1U);

  ShmBuf b0{};
  ASSERT_EQ(sdk.AllocShm(96ULL * 1024ULL, &b0), 0);
  void* const saved_ptr = b0.ptr;
  EXPECT_EQ(b0.pool_id, 0U);
  std::memset(b0.ptr, 0xA5, 96ULL * 1024ULL);

  ShmBuf b1{};
  ASSERT_EQ(sdk.AllocShm(64ULL * 1024ULL, &b1), 0);
  EXPECT_EQ(sdk.SegmentCount(), 2U);
  EXPECT_EQ(b1.pool_id, 1U);
  // Existing segment VA MUST remain identical (no mremap).
  EXPECT_EQ(b0.ptr, saved_ptr);
  const auto* p0 = static_cast<const uint8_t*>(saved_ptr);
  for (size_t i = 0; i < 96ULL * 1024ULL; ++i) {
    ASSERT_EQ(p0[i], 0xA5);
  }

  uint32_t fd = 0;
  ASSERT_EQ(sdk.Create(kRootIno, "seg_io", 0644, O_RDWR, &fd), 0);
  std::memset(b1.ptr, 0x5A, 64ULL * 1024ULL);
  uint32_t wb = 0;
  ASSERT_EQ(sdk.PwriteShm(fd, 0, b1, 64ULL * 1024ULL, false, false, false, &wb),
            0);
  EXPECT_EQ(wb, 64ULL * 1024ULL);
  std::memset(b1.ptr, 0, 64ULL * 1024ULL);
  uint32_t rb = 0;
  ASSERT_EQ(sdk.PreadShm(fd, 0, b1, 64ULL * 1024ULL, &rb), 0);
  EXPECT_EQ(rb, 64ULL * 1024ULL);
  const auto* p1 = static_cast<const uint8_t*>(b1.ptr);
  for (size_t i = 0; i < 64ULL * 1024ULL; ++i) {
    ASSERT_EQ(p1[i], 0x5A);
  }
  sdk.FreeShm(b0);
  sdk.FreeShm(b1);
  EXPECT_EQ(sdk.CloseFd(fd), 0);

  // HugePages high-reserve fallback MUST gracefully downgrade to 4K memfd.
  auto fb_cfg = h.MakeSdkConfig(/*prefer_hugepages=*/true, 128ULL * 1024ULL);
  fb_cfg.hugepage_reserve_pages = UINT64_MAX / 2;
  SnSdkClient sdk_fb(fb_cfg);
  ASSERT_EQ(sdk_fb.Connect(), 0);
  EXPECT_FALSE(sdk_fb.LastSegmentUsedHugePages());
  EXPECT_EQ(sdk_fb.Ping(), 0);
}

TEST(SnDaemonSdkTest, PosixDirTreeSymlinkHardlinkXattrOpenUnlinkedAndFlock) {
  DaemonHarness h("posix");
  SnSdkClient sdk1(h.MakeSdkConfig());
  SnSdkClient sdk2(h.MakeSdkConfig());
  ASSERT_EQ(sdk1.Connect(), 0);
  ASSERT_EQ(sdk2.Connect(), 0);

  Attr d1{}, d2{};
  ASSERT_EQ(sdk1.Mkdir(kRootIno, "d1", 0755, &d1), 0);
  ASSERT_EQ(sdk1.Mkdir(d1.ino, "d2", 0755, &d2), 0);

  uint32_t fd1 = 0;
  Attr f1{};
  ASSERT_EQ(sdk1.Create(d2.ino, "f1", 0644, O_RDWR, &fd1, &f1), 0);
  const std::string payload = "hello-posix-world";
  ASSERT_EQ(sdk1.Pwrite(fd1, 0, payload.data(), payload.size()), 0);
  ASSERT_EQ(sdk1.Fsync(fd1), 0);

  Attr lk{};
  ASSERT_EQ(sdk1.Lookup(d2.ino, "f1", &lk), 0);
  EXPECT_EQ(lk.ino, f1.ino);

  std::vector<DirEntry> entries;
  ASSERT_EQ(sdk1.Readdir(d2.ino, &entries), 0);
  bool found_f1 = false;
  for (const auto& e : entries) {
    if (e.name == "f1" && e.ino == f1.ino) found_f1 = true;
  }
  EXPECT_TRUE(found_f1);

  // Hardlink & Symlink & Readlink & Rename
  Attr h_attr{};
  ASSERT_EQ(sdk1.Link(f1.ino, d1.ino, "f1_hard", &h_attr), 0);
  EXPECT_EQ(h_attr.nlink, 2U);
  Attr sym_attr{};
  ASSERT_EQ(sdk1.Symlink(d1.ino, "sym", "/d1/d2/f1", &sym_attr), 0);
  std::string link_target;
  ASSERT_EQ(sdk1.Readlink(sym_attr.ino, &link_target), 0);
  EXPECT_EQ(link_target, "/d1/d2/f1");

  ASSERT_EQ(sdk1.Rename(d1.ino, "f1_hard", d2.ino, "f1_renamed"), 0);
  ASSERT_EQ(sdk1.Lookup(d1.ino, "f1_hard", &lk), -ENOENT);
  ASSERT_EQ(sdk1.Lookup(d2.ino, "f1_renamed", &lk), 0);
  EXPECT_EQ(lk.ino, f1.ino);

  // Xattr lifecycle
  ASSERT_EQ(sdk1.SetXattr(f1.ino, "user.k1", "v1", XattrFlags::kCreate), 0);
  EXPECT_EQ(sdk1.SetXattr(f1.ino, "user.k1", "v_dup", XattrFlags::kCreate),
            -EEXIST);
  ASSERT_EQ(sdk1.SetXattr(f1.ino, "user.k1", "v2", XattrFlags::kReplace), 0);
  std::string xval;
  ASSERT_EQ(sdk1.GetXattr(f1.ino, "user.k1", &xval), 0);
  EXPECT_EQ(xval, "v2");
  std::vector<std::string> xnames;
  ASSERT_EQ(sdk1.ListXattr(f1.ino, &xnames), 0);
  ASSERT_EQ(xnames.size(), 1U);
  EXPECT_EQ(xnames[0], "user.k1");
  ASSERT_EQ(sdk1.RemoveXattr(f1.ino, "user.k1"), 0);
  EXPECT_EQ(sdk1.GetXattr(f1.ino, "user.k1", &xval), -ENODATA);

  // Flock conflict & session disconnect release
  uint32_t fd2 = 0;
  ASSERT_EQ(sdk2.Open(f1.ino, O_RDWR, &fd2), 0);
  ASSERT_EQ(sdk1.Flock(fd1, FlockOp::kExclusive, /*nonblock=*/true), 0);
  EXPECT_LT(sdk2.Flock(fd2, FlockOp::kExclusive, /*nonblock=*/true), 0);
  ASSERT_EQ(sdk1.Flock(fd1, FlockOp::kUnlock, false), 0);
  ASSERT_EQ(sdk2.Flock(fd2, FlockOp::kShared, true), 0);
  EXPECT_LT(sdk1.Flock(fd1, FlockOp::kExclusive, true), 0);
  sdk2.Close();  // Closing sdk2 releases its shared lock
  // Wait briefly for daemon epoll to drain sdk2 session & release flock.
  for (int i = 0; i < 200; ++i) {
    if (sdk1.Flock(fd1, FlockOp::kExclusive, true) == 0) break;
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  EXPECT_EQ(sdk1.Flock(fd1, FlockOp::kUnlock, false), 0);

  // open-unlinked keeps data readable/writable until CloseFd(fd1)
  ASSERT_EQ(sdk1.Unlink(d2.ino, "f1"), 0);
  ASSERT_EQ(sdk1.Unlink(d2.ino, "f1_renamed"), 0);
  EXPECT_EQ(sdk1.Lookup(d2.ino, "f1_renamed", &lk), -ENOENT);

  char rbuf[64] = {};
  uint32_t rb = 0;
  ASSERT_EQ(sdk1.Pread(fd1, 0, rbuf, payload.size(), &rb), 0);
  EXPECT_EQ(std::string(rbuf, rb), payload);
  ASSERT_EQ(sdk1.Pwrite(fd1, payload.size(), "-tail", 5), 0);
  ASSERT_EQ(sdk1.Pread(fd1, 0, rbuf, payload.size() + 5, &rb), 0);
  EXPECT_EQ(std::string(rbuf, rb), payload + "-tail");

  ASSERT_EQ(sdk1.CloseFd(fd1), 0);
  EXPECT_EQ(sdk1.Stat(f1.ino, &lk), -ENOENT);
}

TEST(SnDaemonSdkTest, T8_ForkChildrenConcurrentIoZeroRingCorruption) {
  DaemonHarness h("t8_fork");
  SnSdkClient sdk(h.MakeSdkConfig());
  ASSERT_EQ(sdk.Connect(), 0);
  ASSERT_EQ(sdk.Ping(), 0);
  const uint64_t parent_sid = sdk.SessionId();
  ASSERT_NE(parent_sid, 0U);

  uint32_t parent_fd = 0;
  Attr parent_attr{};
  ASSERT_EQ(sdk.Create(kRootIno, "parent_f", 0644, O_RDWR, &parent_fd,
                       &parent_attr),
            0);

  std::vector<Ino> child_inos(4);
  for (int i = 0; i < 4; ++i) {
    uint32_t cfd = 0;
    Attr ca{};
    ASSERT_EQ(sdk.Create(kRootIno, "child_" + std::to_string(i), 0644, O_RDWR,
                         &cfd, &ca),
              0);
    child_inos[i] = ca.ino;
    ASSERT_EQ(sdk.CloseFd(cfd), 0);
  }

  std::fflush(nullptr);
  std::vector<pid_t> pids;
  for (int idx = 0; idx < 4; ++idx) {
    pid_t pid = ::fork();
    ASSERT_GE(pid, 0);
    if (pid == 0) {
      // Child inherits `sdk`, pthread_atfork detaches parent ring & reconnects.
      if (sdk.SessionId() == parent_sid && sdk.IsConnected()) {
        // Must have been marked detached by atfork.
        _exit(11);
      }
      uint32_t fd = 0;
      if (sdk.Open(child_inos[idx], O_RDWR, &fd) != 0) _exit(12);
      if (sdk.SessionId() == parent_sid) _exit(13);

      std::vector<uint8_t> wbuf(4096);
      std::vector<uint8_t> rbuf(4096);
      for (int iter = 0; iter < 60; ++iter) {
        std::fill(wbuf.begin(), wbuf.end(),
                  static_cast<uint8_t>(0x30 + idx * 17 + iter));
        const uint64_t off = static_cast<uint64_t>(iter % 8) * 4096ULL;
        if (sdk.Pwrite(fd, off, wbuf.data(), wbuf.size()) != 0) _exit(14);
        uint32_t rb = 0;
        if (sdk.Pread(fd, off, rbuf.data(), rbuf.size(), &rb) != 0 ||
            rb != wbuf.size() || rbuf != wbuf) {
          _exit(15);
        }
      }
      sdk.CloseFd(fd);
      sdk.Close();
      _exit(0);
    }
    pids.push_back(pid);
  }

  // Concurrently run heavy parent I/O while all 4 children execute.
  std::vector<uint8_t> pw(4096, 0xEE), pr(4096, 0);
  for (int iter = 0; iter < 60; ++iter) {
    ASSERT_EQ(sdk.Pwrite(parent_fd, (iter % 8) * 4096ULL, pw.data(), pw.size()),
              0);
    uint32_t rb = 0;
    ASSERT_EQ(
        sdk.Pread(parent_fd, (iter % 8) * 4096ULL, pr.data(), pr.size(), &rb),
        0);
    ASSERT_EQ(rb, 4096U);
    ASSERT_EQ(pr, pw);
  }
  ASSERT_EQ(sdk.Fsync(parent_fd), 0);

  for (pid_t p : pids) {
    int st = 0;
    ASSERT_EQ(::waitpid(p, &st, 0), p);
    EXPECT_TRUE(WIFEXITED(st)) << "child killed by sig " << WTERMSIG(st);
    EXPECT_EQ(WEXITSTATUS(st), 0);
  }
  EXPECT_EQ(sdk.SessionId(), parent_sid);
  EXPECT_EQ(sdk.CloseFd(parent_fd), 0);
}

TEST(SnDaemonSdkTest, T9_Kill9ClientStressDrainsSessionsZeroLeakZeroCrossTalk) {
  DaemonHarness h("t9_kill9");
  SnSdkClient parent_sdk(h.MakeSdkConfig());
  ASSERT_EQ(parent_sdk.Connect(), 0);

  uint32_t canary_fd = 0;
  ASSERT_EQ(parent_sdk.Create(kRootIno, "canary", 0644, O_RDWR, &canary_fd), 0);
  const std::vector<uint8_t> kCanary(4096, 0xCC);
  ASSERT_EQ(parent_sdk.Pwrite(canary_fd, 0, kCanary.data(), kCanary.size()), 0);
  ASSERT_EQ(parent_sdk.Fsync(canary_fd), 0);

  // Pre-create lock target file so children acquire flocks and get kill -9'd.
  uint32_t lock_fd_p = 0;
  Attr lock_attr{};
  ASSERT_EQ(parent_sdk.Create(kRootIno, "lock_target", 0644, O_RDWR, &lock_fd_p,
                              &lock_attr),
            0);
  ASSERT_EQ(parent_sdk.CloseFd(lock_fd_p), 0);

  constexpr int kRounds = 5;
  constexpr int kWorkersPerRound = 4;

  for (int r = 0; r < kRounds; ++r) {
    struct ChildInfo {
      pid_t pid;
      int ready_fd;
    };
    std::vector<ChildInfo> children;

    for (int w = 0; w < kWorkersPerRound; ++w) {
      int pfd[2] = {-1, -1};
      ASSERT_EQ(::pipe2(pfd, O_CLOEXEC), 0);
      std::fflush(nullptr);
      pid_t pid = ::fork();
      ASSERT_GE(pid, 0);
      if (pid == 0) {
        ::close(pfd[0]);
        SnSdkClient child_sdk(h.MakeSdkConfig());
        if (child_sdk.Connect() != 0) _exit(2);
        uint32_t fd = 0;
        const std::string fname =
            "worker_" + std::to_string(r) + "_" + std::to_string(w);
        if (child_sdk.Create(kRootIno, fname, 0644, O_RDWR, &fd) != 0) _exit(3);
        uint32_t lfd = 0;
        if (child_sdk.Open(lock_attr.ino, O_RDWR, &lfd) == 0) {
          child_sdk.Flock(lfd, FlockOp::kShared, false);
        }
        std::vector<uint8_t> pat(4096, static_cast<uint8_t>(0x10 + w));
        child_sdk.Pwrite(fd, 0, pat.data(), pat.size());
        char ok = '1';
        ssize_t wr = ::write(pfd[1], &ok, 1);
        (void)wr;
        ::close(pfd[1]);
        // Keep issuing I/O until killed by SIGKILL mid-session.
        for (int iter = 1;; ++iter) {
          child_sdk.Pwrite(fd, (iter % 4) * 4096ULL, pat.data(), pat.size());
          child_sdk.Pread(fd, 0, pat.data(), pat.size());
        }
      }
      ::close(pfd[1]);
      children.push_back({pid, pfd[0]});
    }

    for (auto& c : children) {
      char ch = 0;
      ASSERT_EQ(::read(c.ready_fd, &ch, 1), 1);
      ::close(c.ready_fd);
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(3));
    for (auto& c : children) {
      ::kill(c.pid, SIGKILL);
    }
    for (auto& c : children) {
      int st = 0;
      ASSERT_EQ(::waitpid(c.pid, &st, 0), c.pid);
    }
  }

  // Wait for daemon epoll + teardown threads to drain all killed child
  // sessions (parent_sdk holds 1 active session).
  for (int i = 0; i < 400; ++i) {
    if (h.daemon->ActiveSessionCount() == 1U &&
        h.daemon->TotalDrainedSessions() >=
            static_cast<uint64_t>(kRounds * kWorkersPerRound)) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  EXPECT_EQ(h.daemon->ActiveSessionCount(), 1U);
  EXPECT_GE(h.daemon->TotalDrainedSessions(),
            static_cast<uint64_t>(kRounds * kWorkersPerRound));

  // Canary file & exclusive flock verify zero leak & zero cross-talk.
  std::vector<uint8_t> cr(4096, 0);
  uint32_t rb = 0;
  ASSERT_EQ(parent_sdk.Pread(canary_fd, 0, cr.data(), cr.size(), &rb), 0);
  EXPECT_EQ(rb, 4096U);
  EXPECT_EQ(cr, kCanary);

  uint32_t lock_fd2 = 0;
  ASSERT_EQ(parent_sdk.Open(lock_attr.ino, O_RDWR, &lock_fd2), 0);
  EXPECT_EQ(parent_sdk.Flock(lock_fd2, FlockOp::kExclusive, true), 0);
  EXPECT_EQ(parent_sdk.CloseFd(lock_fd2), 0);
  EXPECT_EQ(parent_sdk.CloseFd(canary_fd), 0);

  parent_sdk.Close();
  for (int i = 0; i < 200 && h.daemon->ActiveSessionCount() > 0; ++i) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  EXPECT_EQ(h.daemon->ActiveSessionCount(), 0U);
}

TEST(SnDaemonSdkTest, N7_DaemonRestartReplaysReadsNeverReplaysDirectOrAppendWrites) {
  // Part A: Full SnDaemon restart on persistent ChunkEngine + MemoryAsyncMeta.
  {
    DaemonHarness h("n7_restart");
    SnSdkClient sdk(h.MakeSdkConfig());
    ASSERT_EQ(sdk.Connect(), 0);

    uint32_t fd = 0, fd_unlinked = 0;
    Attr fattr{}, uattr{};
    ASSERT_EQ(sdk.Create(kRootIno, "n7_file", 0644, O_RDWR, &fd, &fattr), 0);
    ASSERT_EQ(sdk.Create(kRootIno, "n7_unlinked", 0644, O_RDWR, &fd_unlinked,
                         &uattr),
              0);

    const std::string kHdr = "INITIAL_HDR_";
    const std::string kUnl = "UNLINKED_DATA";
    ASSERT_EQ(sdk.Pwrite(fd, 0, kHdr.data(), kHdr.size()), 0);
    ASSERT_EQ(sdk.Fsync(fd), 0);
    ASSERT_EQ(sdk.Pwrite(fd_unlinked, 0, kUnl.data(), kUnl.size()), 0);
    ASSERT_EQ(sdk.Fsync(fd_unlinked), 0);

    // Simulate MDS 600s file-session lease holding unlinked inode live before
    // GC while daemon restarts.
    {
      std::latch l(1);
      h.meta->OpenSession(uattr.ino, 999999ULL, [&](int) { l.count_down(); });
      l.wait();
    }
    ASSERT_EQ(sdk.Unlink(kRootIno, "n7_unlinked"), 0);

    // Restart Daemon on same UDS path / engine / meta.
    h.daemon->Stop();
    h.daemon.reset();
    SnDaemon::Config d2_cfg;
    d2_cfg.uds_path = h.UdsPath();
    d2_cfg.lock_path = h.LockPath();
    d2_cfg.client_id = "sn-daemon-test";
    h.daemon = std::make_unique<SnDaemon>(d2_cfg, h.engine.get(), h.meta.get());
    ASSERT_EQ(h.daemon->Start(), 0);

    // Idempotent reads & stat transparently reconnect, restore fds, replay once.
    char rbuf[32] = {};
    uint32_t rb = 0;
    ASSERT_EQ(sdk.Pread(fd, 0, rbuf, kHdr.size(), &rb), 0);
    EXPECT_EQ(std::string(rbuf, rb), kHdr);
    EXPECT_EQ(sdk.ReplayCount(), 1U);

    Attr st{};
    ASSERT_EQ(sdk.Stat(fattr.ino, &st), 0);
    EXPECT_EQ(st.length, kHdr.size());

    // open-unlinked fd also survives daemon restart before MDS GC expires.
    std::memset(rbuf, 0, sizeof(rbuf));
    ASSERT_EQ(sdk.Pread(fd_unlinked, 0, rbuf, kUnl.size(), &rb), 0);
    EXPECT_EQ(std::string(rbuf, rb), kUnl);

    ASSERT_EQ(sdk.CloseFd(fd_unlinked), 0);
    {
      std::latch l(1);
      h.meta->CloseSession(uattr.ino, 999999ULL, [&](int) { l.count_down(); });
      l.wait();
    }
    EXPECT_EQ(sdk.Stat(uattr.ino, &st), -ENOENT);
    EXPECT_EQ(sdk.CloseFd(fd), 0);
  }

  // Part B: Deterministic mid-flight peer crash (POLLHUP) MUST fail
  // O_APPEND & O_DIRECT writes with -EIO and NEVER replay them.
  {
    ScopedTempDir dir("n7_midflight");
    const std::string uds = dir.path + "/fake_crash.sock";
    int lfd = ::socket(AF_UNIX, SOCK_STREAM | SOCK_CLOEXEC, 0);
    ASSERT_GE(lfd, 0);
    sockaddr_un addr{};
    addr.sun_family = AF_UNIX;
    std::memcpy(addr.sun_path, uds.c_str(), uds.size() + 1);
    ASSERT_EQ(::bind(lfd, reinterpret_cast<const sockaddr*>(&addr), sizeof(addr)),
              0);
    ASSERT_EQ(::listen(lfd, 8), 0);

    std::atomic<int> write_ops_seen{0};
    std::atomic<int> open_ops_seen{0};
    std::atomic<bool> stop_srv{false};

    std::thread srv([&]() {
      while (!stop_srv.load(std::memory_order_acquire)) {
        struct pollfd lp {
          lfd, POLLIN, 0
        };
        if (::poll(&lp, 1, 20) <= 0) continue;
        int cfd = ::accept4(lfd, nullptr, nullptr, SOCK_CLOEXEC);
        if (cfd < 0) continue;

        UdsCtrlMsg hello{};
        std::vector<int> fds;
        if (RecvUdsCtrlMsg(cfd, &hello, &fds) != 0 || fds.size() != 4) {
          for (int fd : fds) ::close(fd);
          ::close(cfd);
          continue;
        }
        MappedShmRegion r_reg, s_reg;
        const size_t ring_sz = ((sizeof(ControlRingMem) + 4095) / 4096) * 4096;
        if (MapReceivedMemfd(fds[0], ring_sz, false, &r_reg) != 0 ||
            MapReceivedMemfd(fds[1], hello.size, (hello.flags & 1U) != 0,
                             &s_reg) != 0) {
          ::close(fds[2]);
          ::close(fds[3]);
          ::close(cfd);
          continue;
        }
        const int sq_efd = fds[2];
        const int cq_efd = fds[3];
        auto* ring = static_cast<ControlRingMem*>(r_reg.addr);

        UdsCtrlMsg ack{};
        ack.type = static_cast<uint32_t>(UdsCtrlType::kHelloAck);
        ack.status = 0;
        ack.session_id = 42;
        SendUdsCtrlMsg(cfd, ack, nullptr, 0);

        while (!stop_srv.load(std::memory_order_acquire)) {
          const uint32_t h = ring->sq_head.load(std::memory_order_acquire);
          const uint32_t t = ring->sq_tail.load(std::memory_order_acquire);
          if (h == t) {
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
            continue;
          }
          const Sqe s = ring->sq[h & (ring->sq_cap - 1)];
          ring->sq_head.store(h + 1, std::memory_order_release);
          if (s.op == static_cast<uint16_t>(ShmOp::kOpen)) {
            open_ops_seen.fetch_add(1, std::memory_order_relaxed);
            const uint32_t ct = ring->cq_tail.load(std::memory_order_relaxed);
            Cqe c{};
            c.req_id = s.req_id;
            c.status = 0;
            c.ino = s.ino;
            c.fd = 1;
            ring->cq[ct & (ring->cq_cap - 1)] = c;
            ring->cq_tail.store(ct + 1, std::memory_order_release);
            uint64_t one = 1;
            ssize_t wr = ::write(cq_efd, &one, sizeof(one));
            (void)wr;
          } else if (s.op == static_cast<uint16_t>(ShmOp::kWrite)) {
            write_ops_seen.fetch_add(1, std::memory_order_relaxed);
            // Crash socket mid-flight BEFORE sending CQE.
            break;
          }
        }
        ::close(sq_efd);
        ::close(cq_efd);
        ::close(cfd);
      }
    });

    SnSdkClient::Config cfg;
    cfg.uds_path = uds;
    cfg.prefer_hugepages = false;
    cfg.initial_segment_bytes = 64ULL * 1024ULL;
    cfg.expand_segment_bytes = 64ULL * 1024ULL;
    cfg.cq_spin_us = 20;
    cfg.rpc_timeout_ms = 2000;
    SnSdkClient sdk(cfg);
    ASSERT_EQ(sdk.Connect(), 0);

    uint32_t fd = 0;
    ASSERT_EQ(sdk.Open(100, O_RDWR | O_APPEND, &fd), 0);

    // O_APPEND write aborted mid-flight -> -EIO, NEVER replayed.
    const char kApp[] = "APPEND_ONCE";
    EXPECT_EQ(sdk.WriteAppend(fd, kApp, sizeof(kApp) - 1), -EIO);
    EXPECT_EQ(write_ops_seen.load(), 1);
    EXPECT_EQ(sdk.ReplayCount(), 0U);

    // Direct write aborted mid-flight (reconnects first on new call, then
    // crashes on kWrite) -> -EIO, NEVER replayed.
    EXPECT_EQ(sdk.Pwrite(fd, 0, kApp, sizeof(kApp) - 1, /*o_direct=*/true),
              -EIO);
    EXPECT_EQ(write_ops_seen.load(), 2);
    EXPECT_EQ(sdk.ReplayCount(), 0U);

    stop_srv.store(true, std::memory_order_release);
    sdk.Close();
    ::close(lfd);
    srv.join();
  }
}

TEST(SnDaemonSdkTest, PendingCqeNoSpinNoOverwrite) {
  DaemonHarness h("pending_cqe");
  SnSdkClient sdk(h.MakeSdkConfig());
  ASSERT_EQ(sdk.Connect(), 0);
  ControlRingMem* ring = sdk.RawRingForTest();
  ASSERT_NE(ring, nullptr);

  SnSdkClient probe_sdk(h.MakeSdkConfig());
  ASSERT_EQ(probe_sdk.Connect(), 0);

  constexpr uint32_t kTotal = 400;
  uint32_t pushed = 0;
  std::set<uint64_t> seen_ids;

  // Push > kShmCqCapacity (256) kPing SQEs without advancing cq_head so the CQ
  // fills up and remaining CQEs queue into pending_cqes (zero spin, zero overwrite).
  const auto push_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (pushed < kTotal && std::chrono::steady_clock::now() < push_deadline) {
    const uint32_t sq_h = ring->sq_head.load(std::memory_order_acquire);
    const uint32_t sq_t = ring->sq_tail.load(std::memory_order_relaxed);
    if (sq_t - sq_h < kShmSqCapacity) {
      Sqe sqe{};
      sqe.req_id = pushed + 1;
      sqe.op = static_cast<uint16_t>(ShmOp::kPing);
      ring->sq[sq_t & (kShmSqCapacity - 1)] = sqe;
      ring->sq_tail.store(sq_t + 1, std::memory_order_release);
      ++pushed;
    } else {
      std::this_thread::yield();
    }
  }
  ASSERT_EQ(pushed, kTotal);

  const auto wait_sq_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (ring->sq_head.load(std::memory_order_acquire) < kTotal &&
         std::chrono::steady_clock::now() < wait_sq_deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  ASSERT_EQ(ring->sq_head.load(std::memory_order_acquire), kTotal);
  EXPECT_EQ(ring->cq_tail.load(std::memory_order_acquire), kShmCqCapacity);
  EXPECT_EQ(ring->cq[0].req_id, 1ULL);

  // Dispatch loop must remain completely responsive to other sessions.
  const auto ping_start = std::chrono::steady_clock::now();
  EXPECT_EQ(probe_sdk.Ping(), 0);
  const auto ping_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - ping_start).count();
  EXPECT_LT(ping_ms, 500);

  // Now drain CQ and verify all 400 CQEs arrive intact from pending_cqes.
  const auto drain_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  uint32_t cq_h = ring->cq_head.load(std::memory_order_acquire);
  while (seen_ids.size() < kTotal &&
         std::chrono::steady_clock::now() < drain_deadline) {
    const uint32_t cq_t = ring->cq_tail.load(std::memory_order_acquire);
    if (cq_h == cq_t) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
      continue;
    }
    while (cq_h != cq_t) {
      const Cqe c = ring->cq[cq_h & (kShmCqCapacity - 1)];
      EXPECT_EQ(c.status, 0);
      seen_ids.insert(c.req_id);
      ++cq_h;
    }
    ring->cq_head.store(cq_h, std::memory_order_release);
  }
  EXPECT_EQ(seen_ids.size(), kTotal);
  EXPECT_EQ(*seen_ids.begin(), 1ULL);
  EXPECT_EQ(*seen_ids.rbegin(), kTotal);

  probe_sdk.Close();
  sdk.Close();
}

TEST(SnDaemonSdkTest, AsyncConcurrentOAppend) {
  DaemonHarness h("async_oappend");
  SnSdkClient setup(h.MakeSdkConfig());
  ASSERT_EQ(setup.Connect(), 0);

  uint32_t cfd = 0;
  Attr fattr{};
  ASSERT_EQ(setup.Create(kRootIno, "append_target", 0644, O_RDWR, &cfd, &fattr),
            0);
  ASSERT_EQ(setup.CloseFd(cfd), 0);
  setup.Close();

  constexpr int kThreads = 4;
  constexpr int kOpsPerThread = 12;
  constexpr uint32_t kRecLen = 512;
  std::vector<std::thread> workers;
  std::atomic<int> errs{0};

  for (int t = 0; t < kThreads; ++t) {
    workers.emplace_back([&, t]() {
      SnSdkClient sdk(h.MakeSdkConfig());
      if (sdk.Connect() != 0) {
        errs.fetch_add(1);
        return;
      }
      uint32_t fd = 0;
      if (sdk.Open(fattr.ino, O_RDWR | O_APPEND, &fd) != 0) {
        errs.fetch_add(1);
        return;
      }
      for (int i = 0; i < kOpsPerThread; ++i) {
        const uint8_t tag = static_cast<uint8_t>(0x30 + t * 16 + i);
        std::vector<uint8_t> rec(kRecLen, tag);
        const bool direct = ((i % 2) == 1);
        uint32_t written = 0;
        if (sdk.WriteAppend(fd, rec.data(), kRecLen, direct, &written) != 0 ||
            written != kRecLen) {
          errs.fetch_add(1);
        }
      }
      if (sdk.Fsync(fd) != 0 || sdk.CloseFd(fd) != 0) {
        errs.fetch_add(1);
      }
      sdk.Close();
    });
  }
  for (auto& th : workers) th.join();
  EXPECT_EQ(errs.load(), 0);

  SnSdkClient verifier(h.MakeSdkConfig());
  ASSERT_EQ(verifier.Connect(), 0);
  Attr st{};
  ASSERT_EQ(verifier.Stat(fattr.ino, &st), 0);
  const uint64_t expected_len =
      static_cast<uint64_t>(kThreads * kOpsPerThread) * kRecLen;
  EXPECT_EQ(st.length, expected_len);

  uint32_t rfd = 0;
  ASSERT_EQ(verifier.Open(fattr.ino, O_RDONLY, &rfd), 0);
  std::vector<uint8_t> buf(expected_len, 0);
  uint32_t rb = 0;
  ASSERT_EQ(verifier.Pread(rfd, 0, buf.data(), buf.size(), &rb), 0);
  EXPECT_EQ(rb, expected_len);

  // Every 512-byte record must be completely uniform (no torn/overlapped appends)
  // and each record tag must appear once.
  std::set<uint8_t> seen_tags;
  for (size_t off = 0; off < expected_len; off += kRecLen) {
    const uint8_t tag = buf[off];
    for (size_t j = 1; j < kRecLen; ++j) {
      ASSERT_EQ(buf[off + j], tag) << "Torn O_APPEND record at off=" << off;
    }
    EXPECT_TRUE(seen_tags.insert(tag).second) << "Duplicate tag=" << int(tag);
  }
  EXPECT_EQ(seen_tags.size(), static_cast<size_t>(kThreads * kOpsPerThread));
  verifier.CloseFd(rfd);
  verifier.Close();
}

TEST(SnDaemonSdkTest, AsyncCloseNonBlocking) {
  DaemonHarness h("async_close_nonblock");
  SnSdkClient sdk_a(h.MakeSdkConfig());
  SnSdkClient sdk_b(h.MakeSdkConfig());
  ASSERT_EQ(sdk_a.Connect(), 0);
  ASSERT_EQ(sdk_b.Connect(), 0);

  uint32_t fda = 0, fdb = 0;
  Attr aa{}, ab{};
  ASSERT_EQ(sdk_a.Create(kRootIno, "close_slow", 0644, O_RDWR, &fda, &aa), 0);
  ASSERT_EQ(sdk_b.Create(kRootIno, "fast_probe", 0644, O_RDWR, &fdb, &ab), 0);

  std::vector<uint8_t> pa(4096, 0xAA), pb(4096, 0xBB);
  ASSERT_EQ(sdk_a.Pwrite(fda, 0, pa.data(), pa.size()), 0);
  ASSERT_EQ(sdk_b.Pwrite(fdb, 0, pb.data(), pb.size()), 0);
  ASSERT_EQ(sdk_b.Fsync(fdb), 0);

  // Hold FlushFile inside CloseFd on Session A.
  auto hold_flush = h.meta->HoldNextOp(MemoryAsyncMeta::OpType::kFlushFile);
  std::atomic<int> close_rc{-1};
  std::atomic<bool> close_done{false};
  std::thread closer([&]() {
    close_rc.store(sdk_a.CloseFd(fda));
    close_done.store(true, std::memory_order_release);
  });

  ASSERT_TRUE(hold_flush->WaitArrived(5000));
  EXPECT_FALSE(close_done.load(std::memory_order_acquire));

  // Session B must NOT be blocked while Session A CloseFd is in flight.
  for (int i = 0; i < 5; ++i) {
    EXPECT_EQ(sdk_b.Ping(), 0);
    std::vector<uint8_t> rb(4096, 0);
    uint32_t got = 0;
    ASSERT_EQ(sdk_b.Pread(fdb, 0, rb.data(), rb.size(), &got), 0);
    EXPECT_EQ(got, 4096U);
    EXPECT_EQ(rb, pb);
  }
  EXPECT_FALSE(close_done.load(std::memory_order_acquire));

  hold_flush->Release();
  closer.join();
  EXPECT_EQ(close_rc.load(), 0);

  sdk_b.CloseFd(fdb);
  sdk_a.Close();
  sdk_b.Close();
}

}  // namespace
}  // namespace sn
}  // namespace client
}  // namespace dingofs
