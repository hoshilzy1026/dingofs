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
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <linux/falloc.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <filesystem>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "brpc/callback.h"
#include "brpc/controller.h"
#include "brpc/errno.pb.h"
#include "brpc/server.h"
#include "client/sn/sn_sdk.h"
#include "client/sn/types.h"
#include "dingofs/error.pb.h"
#include "dingofs/mds.pb.h"
#include "mds/coordinator/dummy_coordinator_client.h"
#include "mds/filesystem/filesystem.h"
#include "mds/service/mds_service.h"
#include "mds/storage/dummy_storage.h"

namespace dingofs {
namespace client {
namespace sn {
namespace {

namespace fs = std::filesystem;

class TempDir {
 public:
  TempDir() {
    static std::atomic<uint64_t> seq{0};
    path_ = fs::temp_directory_path() /
            ("sn_e2e_" + std::to_string(::getpid()) + "_" +
             std::to_string(seq.fetch_add(1, std::memory_order_relaxed)));
    std::error_code ec;
    fs::remove_all(path_, ec);
    fs::create_directories(path_, ec);
  }

  ~TempDir() {
    std::error_code ec;
    fs::remove_all(path_, ec);
  }

  std::string Sub(const std::string& name) const {
    return (path_ / name).string();
  }

 private:
  fs::path path_;
};

std::string FindDaemonBinary() {
  char buf[4096] = {};
  const ssize_t n = ::readlink("/proc/self/exe", buf, sizeof(buf) - 1);
  if (n <= 0) return "";
  const fs::path exe_dir = fs::path(std::string(buf, n)).parent_path();
  const fs::path cand1 = exe_dir.parent_path() / "dingofs_sn_daemon";
  if (::access(cand1.c_str(), X_OK) == 0) return cand1.string();
  const fs::path cand2 = exe_dir / "dingofs_sn_daemon";
  if (::access(cand2.c_str(), X_OK) == 0) return cand2.string();
  return "";
}

class DaemonProc {
 public:
  DaemonProc() = default;
  ~DaemonProc() { KillAndWait(); }

  DaemonProc(const DaemonProc&) = delete;
  DaemonProc& operator=(const DaemonProc&) = delete;

  bool Spawn(const std::string& bin, const std::vector<std::string>& args) {
    pid_ = ::fork();
    if (pid_ < 0) {
      pid_ = -1;
      return false;
    }
    if (pid_ == 0) {
      std::vector<char*> argv;
      argv.reserve(args.size() + 2);
      argv.push_back(const_cast<char*>(bin.c_str()));
      for (const auto& a : args) {
        argv.push_back(const_cast<char*>(a.c_str()));
      }
      argv.push_back(nullptr);
      ::execv(bin.c_str(), argv.data());
      ::_exit(127);
    }
    reaped_ = false;
    return true;
  }

  bool WaitReady(const std::string& ready_file, int timeout_ms = 10000) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
      if (::access(ready_file.c_str(), F_OK) == 0) {
        return true;
      }
      int st = 0;
      const pid_t r = ::waitpid(pid_, &st, WNOHANG);
      if (r == pid_) {
        reaped_ = true;
        exit_status_ = st;
        return false;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return false;
  }

  bool WaitExit(int timeout_ms, int* out_status) {
    if (pid_ <= 0) return false;
    if (reaped_) {
      if (out_status) *out_status = exit_status_;
      return true;
    }
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
      int st = 0;
      const pid_t r = ::waitpid(pid_, &st, WNOHANG);
      if (r == pid_) {
        reaped_ = true;
        exit_status_ = st;
        if (out_status) *out_status = st;
        return true;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return false;
  }

  bool SignalAndWait(int sig, int timeout_ms, int* out_status) {
    if (pid_ <= 0 || reaped_) {
      if (reaped_ && out_status) *out_status = exit_status_;
      return reaped_;
    }
    ::kill(pid_, sig);
    return WaitExit(timeout_ms, out_status);
  }

  void KillAndWait() {
    if (pid_ > 0 && !reaped_) {
      ::kill(pid_, SIGKILL);
      int st = 0;
      ::waitpid(pid_, &st, 0);
      reaped_ = true;
      exit_status_ = st;
    }
  }

 private:
  pid_t pid_{-1};
  bool reaped_{false};
  int exit_status_{0};
};

class E2eMdsService final : public pb::mds::MDSService {
 public:
  E2eMdsService(mds::MDSServiceImpl* real_svc, mds::FileSystemSetSPtr fs_set)
      : real_svc_(real_svc), fs_set_(std::move(fs_set)) {}

  void Heartbeat(google::protobuf::RpcController*,
                 const pb::mds::HeartbeatRequest* request,
                 pb::mds::HeartbeatResponse* response,
                 google::protobuf::Closure* done) override {
    hb_count_.fetch_add(1, std::memory_order_acq_rel);
    if (request->role() == pb::mds::ROLE_CLIENT) {
      const auto& ci = request->client();
      last_hb_session_inos_.store(
          static_cast<uint64_t>(ci.file_sessions_size()),
          std::memory_order_release);
      auto fs_ptr = fs_set_->GetFileSystem(ci.fs_id());
      if (fs_ptr != nullptr) {
        if (!ci.file_sessions().empty()) {
          std::vector<pb::mds::HeartbeatRequest_FileSession> sess;
          sess.reserve(ci.file_sessions_size());
          for (const auto& s : ci.file_sessions()) {
            sess.push_back(s);
          }
          fs_ptr->AsyncKeepAliveFileSession(sess);
        }
        response->mutable_client()->set_last_fs_version(
            fs_ptr->GetFsInfo().version());
      }
    }
    done->Run();
  }

  uint64_t HeartbeatCount() const {
    return hb_count_.load(std::memory_order_acquire);
  }
  uint64_t LastHeartbeatSessionInos() const {
    return last_hb_session_inos_.load(std::memory_order_acquire);
  }

#define E2E_DELEGATE_RPC(Method, ReqType, RespType)                            \
  void Method(google::protobuf::RpcController* controller,                     \
              const pb::mds::ReqType* request, pb::mds::RespType* response,    \
              google::protobuf::Closure* done) override {                      \
    real_svc_->Method(controller, request, response, done);                    \
  }

  E2E_DELEGATE_RPC(Echo, EchoRequest, EchoResponse)
  E2E_DELEGATE_RPC(MountFs, MountFsRequest, MountFsResponse)
  E2E_DELEGATE_RPC(UmountFs, UmountFsRequest, UmountFsResponse)
  E2E_DELEGATE_RPC(GetFsInfo, GetFsInfoRequest, GetFsInfoResponse)
  E2E_DELEGATE_RPC(Lookup, LookupRequest, LookupResponse)
  E2E_DELEGATE_RPC(MkNod, MkNodRequest, MkNodResponse)
  E2E_DELEGATE_RPC(MkDir, MkDirRequest, MkDirResponse)
  E2E_DELEGATE_RPC(RmDir, RmDirRequest, RmDirResponse)
  E2E_DELEGATE_RPC(ReadDir, ReadDirRequest, ReadDirResponse)
  E2E_DELEGATE_RPC(Open, OpenRequest, OpenResponse)
  E2E_DELEGATE_RPC(Release, ReleaseRequest, ReleaseResponse)
  E2E_DELEGATE_RPC(FlushFile, FlushFileRequest, FlushFileResponse)
  E2E_DELEGATE_RPC(RollbackFile, RollbackFileRequest, RollbackFileResponse)
  E2E_DELEGATE_RPC(Link, LinkRequest, LinkResponse)
  E2E_DELEGATE_RPC(Symlink, SymlinkRequest, SymlinkResponse)
  E2E_DELEGATE_RPC(ReadLink, ReadLinkRequest, ReadLinkResponse)
  E2E_DELEGATE_RPC(GetAttr, GetAttrRequest, GetAttrResponse)
  E2E_DELEGATE_RPC(SetAttr, SetAttrRequest, SetAttrResponse)
  E2E_DELEGATE_RPC(GetXAttr, GetXAttrRequest, GetXAttrResponse)
  E2E_DELEGATE_RPC(SetXAttr, SetXAttrRequest, SetXAttrResponse)
  E2E_DELEGATE_RPC(RemoveXAttr, RemoveXAttrRequest, RemoveXAttrResponse)
  E2E_DELEGATE_RPC(ListXAttr, ListXAttrRequest, ListXAttrResponse)
  E2E_DELEGATE_RPC(UnLink, UnLinkRequest, UnLinkResponse)
  E2E_DELEGATE_RPC(Rename, RenameRequest, RenameResponse)
  E2E_DELEGATE_RPC(AllocSliceId, AllocSliceIdRequest, AllocSliceIdResponse)
  E2E_DELEGATE_RPC(WriteSlice, WriteSliceRequest, WriteSliceResponse)
  E2E_DELEGATE_RPC(ReadSlice, ReadSliceRequest, ReadSliceResponse)
  E2E_DELEGATE_RPC(Fallocate, FallocateRequest, FallocateResponse)

#undef E2E_DELEGATE_RPC

 private:
  mds::MDSServiceImpl* real_svc_;
  mds::FileSystemSetSPtr fs_set_;
  std::atomic<uint64_t> hb_count_{0};
  std::atomic<uint64_t> last_hb_session_inos_{0};
};

class RealMdsHarness {
 public:
  bool Start(uint64_t chunk_size = 256ULL * 1024ULL,
             uint64_t block_size = 64ULL * 1024ULL) {
    kv_ = mds::DummyStorage::New();
    if (!kv_ || !kv_->Init("")) return false;

    op_proc_ = mds::OperationProcessor::New(kv_);
    if (!op_proc_ || !op_proc_->Init()) return false;

    mds::MDSMeta self_mds;
    self_mds.SetID(1000);
    self_mds.SetHost("127.0.0.1");
    self_mds.SetPort(7400);
    self_mds.SetState(mds::MDSMeta::State::kNormal);

    auto mds_map = mds::MDSMetaMap::New();
    mds_map->UpsertMDSMeta(self_mds);

    fs_set_ = mds::FileSystemSet::New(kv_, self_mds, mds_map, op_proc_, nullptr);
    if (!fs_set_ || !fs_set_->Init()) return false;

    mds::FileSystemSet::CreateFsParam p;
    p.fs_id = 0;
    p.fs_name = "sn_mds_ut_fs";
    p.block_size = block_size;
    p.chunk_size = chunk_size;
    p.fs_type = pb::mds::FsType::S3;
    p.partition_type = pb::mds::PartitionType::MONOLITHIC_PARTITION;
    p.candidate_mds_ids = {1000};
    auto* s3 = p.fs_extra.mutable_s3_info();
    s3->set_ak("ak");
    s3->set_sk("sk");
    s3->set_endpoint("http://127.0.0.1:9000");
    s3->set_bucketname("sn-ut");
    p.enable_dir_stats = false;
    p.owner = "sn";
    p.capacity = 10ULL * 1024 * 1024 * 1024;
    p.recycle_time_hour = 24;

    mds::FsInfoEntry fs_entry;
    auto st = fs_set_->CreateFs(p, fs_entry);
    if (!st.ok()) return false;
    fs_id_ = fs_entry.fs_id();

    real_svc_ = mds::MDSServiceImpl::New(fs_set_, nullptr, nullptr, nullptr);
    if (!real_svc_ || !real_svc_->Init()) return false;

    svc_ = std::make_unique<E2eMdsService>(real_svc_.get(), fs_set_);
    if (server_.AddService(svc_.get(), brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
      return false;
    }

    brpc::ServerOptions sopts;
    if (server_.Start("127.0.0.1:0", &sopts) != 0) return false;
    addr_ = "127.0.0.1:" + std::to_string(server_.listen_address().port);
    return true;
  }

  void Stop() {
    server_.Stop(0);
    server_.Join();
    if (real_svc_) {
      real_svc_->Stop();
      real_svc_.reset();
    }
    svc_.reset();
    fs_set_.reset();
    if (op_proc_) {
      op_proc_->Stop();
      op_proc_.reset();
    }
    kv_.reset();
  }

  ~RealMdsHarness() { Stop(); }

  const std::string& addr() const { return addr_; }
  E2eMdsService* svc() { return svc_.get(); }

 private:
  mds::KVStorageSPtr kv_;
  mds::OperationProcessorSPtr op_proc_;
  mds::FileSystemSetSPtr fs_set_;
  mds::MDSServiceImplUPtr real_svc_;
  std::unique_ptr<E2eMdsService> svc_;
  brpc::Server server_;
  std::string addr_;
  uint32_t fs_id_{0};
};

TEST(SnDaemonMdsE2ETest, T26_FlockRejectsSecondDaemonSameClientId) {
  const std::string bin = FindDaemonBinary();
  ASSERT_FALSE(bin.empty());

  TempDir tmp;
  const std::string lock_path = tmp.Sub("client.lock");
  const std::string sock1 = tmp.Sub("d1.sock");
  const std::string sock2 = tmp.Sub("d2.sock");
  const std::string ready1 = tmp.Sub("d1.ready");
  const std::string ready2 = tmp.Sub("d2.ready");

  DaemonProc d1;
  ASSERT_TRUE(d1.Spawn(bin, {"--meta=mock",
                             "--backend=mock",
                             "--cores=2",
                             "--client_id=t26-client",
                             "--lock_path=" + lock_path,
                             "--uds_path=" + sock1,
                             "--ready_file=" + ready1}));
  ASSERT_TRUE(d1.WaitReady(ready1));

  // T26: Launching a second daemon with the same lock_path/client_id must be
  // rejected immediately while the first daemon continues serving normally.
  DaemonProc d2;
  ASSERT_TRUE(d2.Spawn(bin, {"--meta=mock",
                             "--backend=mock",
                             "--cores=2",
                             "--client_id=t26-client",
                             "--lock_path=" + lock_path,
                             "--uds_path=" + sock2,
                             "--ready_file=" + ready2}));
  int st2 = 0;
  ASSERT_TRUE(d2.WaitExit(5000, &st2));
  EXPECT_TRUE(WIFEXITED(st2));
  EXPECT_NE(WEXITSTATUS(st2), 0);
  EXPECT_NE(::access(ready2.c_str(), F_OK), 0);

  SnSdkClient::Config scfg;
  scfg.uds_path = sock1;
  scfg.prefer_hugepages = false;
  SnSdkClient sdk(scfg);
  ASSERT_EQ(sdk.Connect(), 0);
  EXPECT_EQ(sdk.Ping(), 0);
  sdk.Close();

  int st1 = 0;
  ASSERT_TRUE(d1.SignalAndWait(SIGTERM, 10000, &st1));
  EXPECT_TRUE(WIFEXITED(st1));
  EXPECT_EQ(WEXITSTATUS(st1), 0);
}

TEST(SnDaemonMdsE2ETest, T19_OpenUnlinkedSurvivesDaemonRestartWithRealMds) {
  const std::string bin = FindDaemonBinary();
  ASSERT_FALSE(bin.empty());

  RealMdsHarness mds;
  ASSERT_TRUE(mds.Start());

  TempDir tmp;
  const std::string blk_dir = tmp.Sub("blocks");
  const std::string lock_path = tmp.Sub("client.lock");
  const std::string sock_path = tmp.Sub("daemon.sock");
  const std::string ready1 = tmp.Sub("d1.ready");
  const std::string ready2 = tmp.Sub("d2.ready");
  const std::string cid = "e2e00019-0000-4000-8000-000000000019";

  const std::vector<std::string> base_args = {
      "--meta=mds",
      "--mds_addrs=" + mds.addr(),
      "--fs_name=sn_mds_ut_fs",
      "--client_id=" + cid,
      "--backend=mock",
      "--mock_data_dir=" + blk_dir,
      "--obj_shards=16",
      "--ec_cell_sz=32768",
      "--full_stripe_bytes=65536",
      "--cores=2",
      "--uds_path=" + sock_path,
      "--lock_path=" + lock_path,
      "--heartbeat_interval_ms=100",
      "--mds_offline_period_ms=5000",
      "--self_fence_ms=3000",
      "--lease_safety_margin_ms=1000",
  };

  auto args1 = base_args;
  args1.push_back("--ready_file=" + ready1);
  DaemonProc d1;
  ASSERT_TRUE(d1.Spawn(bin, args1));
  ASSERT_TRUE(d1.WaitReady(ready1));

  SnSdkClient::Config scfg;
  scfg.uds_path = sock_path;
  scfg.prefer_hugepages = false;
  SnSdkClient sdk(scfg);
  ASSERT_EQ(sdk.Connect(), 0);

  uint32_t fd = 0;
  Attr attr{};
  ASSERT_EQ(sdk.Create(kRootIno, "t19_unlinked", 0644, O_CREAT | O_RDWR, &fd,
                       &attr),
            0);
  ASSERT_GT(attr.ino, 0ULL);

  std::string payload1(8192, 'A');
  std::memcpy(payload1.data(), "before-unlink-payload", 21);
  uint32_t wbytes = 0;
  ASSERT_EQ(sdk.Pwrite(fd, 0, payload1.data(),
                       static_cast<uint32_t>(payload1.size()), false, false,
                       &wbytes),
            0);
  EXPECT_EQ(wbytes, payload1.size());
  ASSERT_EQ(sdk.Fsync(fd), 0);

  ASSERT_EQ(sdk.Unlink(kRootIno, "t19_unlinked"), 0);
  Attr missing{};
  EXPECT_EQ(sdk.Lookup(kRootIno, "t19_unlinked", &missing), -ENOENT);

  std::string rbuf1(payload1.size(), '\0');
  uint32_t rbytes = 0;
  ASSERT_EQ(sdk.Pread(fd, 0, rbuf1.data(), static_cast<uint32_t>(rbuf1.size()),
                      &rbytes),
            0);
  EXPECT_EQ(rbytes, payload1.size());
  EXPECT_EQ(rbuf1, payload1);

  // Wait for at least one heartbeat carrying open file_session before crash.
  const auto hb_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while (mds.svc()->HeartbeatCount() == 0 &&
         std::chrono::steady_clock::now() < hb_deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  EXPECT_GT(mds.svc()->HeartbeatCount(), 0ULL);

  // T19: Hard crash daemon #1 (SIGKILL preserves MDS file_session in KV).
  int st1 = 0;
  ASSERT_TRUE(d1.SignalAndWait(SIGKILL, 5000, &st1));
  ::unlink(ready1.c_str());

  // Start daemon #2 reusing the exact same client_id, lock_path, uds_path,
  // and persistent block store.
  auto args2 = base_args;
  args2.push_back("--ready_file=" + ready2);
  DaemonProc d2;
  ASSERT_TRUE(d2.Spawn(bin, args2));
  ASSERT_TRUE(d2.WaitReady(ready2));

  // Idempotent read triggers transparent SDK reconnect + kSqFlagReopen ->
  // ReattachOpenSession (no MDS::Open on nlink==0!) and reads original data.
  std::string rbuf2(payload1.size(), '\0');
  rbytes = 0;
  ASSERT_EQ(sdk.Pread(fd, 0, rbuf2.data(), static_cast<uint32_t>(rbuf2.size()),
                      &rbytes),
            0);
  EXPECT_EQ(rbytes, payload1.size());
  EXPECT_EQ(rbuf2, payload1);

  // Verify heartbeat on daemon #2 renews the reattached file_session.
  const uint64_t hb_before = mds.svc()->HeartbeatCount();
  const auto hb2_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while ((mds.svc()->HeartbeatCount() <= hb_before + 1 ||
          mds.svc()->LastHeartbeatSessionInos() == 0) &&
         std::chrono::steady_clock::now() < hb2_deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
  EXPECT_GT(mds.svc()->HeartbeatCount(), hb_before);
  EXPECT_GE(mds.svc()->LastHeartbeatSessionInos(), 1ULL);

  // Continue writing and fsyncing to the open-unlinked inode after restart.
  std::string payload2(4096, 'B');
  std::memcpy(payload2.data(), "after-restart-payload", 21);
  wbytes = 0;
  ASSERT_EQ(sdk.Pwrite(fd, 4096, payload2.data(),
                       static_cast<uint32_t>(payload2.size()), false, false,
                       &wbytes),
            0);
  EXPECT_EQ(wbytes, payload2.size());
  ASSERT_EQ(sdk.Fsync(fd), 0);

  std::string rbuf_tail(payload2.size(), '\0');
  rbytes = 0;
  ASSERT_EQ(sdk.Pread(fd, 4096, rbuf_tail.data(),
                      static_cast<uint32_t>(rbuf_tail.size()), &rbytes),
            0);
  EXPECT_EQ(rbytes, payload2.size());
  EXPECT_EQ(rbuf_tail, payload2);

  EXPECT_EQ(sdk.CloseFd(fd), 0);
  sdk.Close();

  int st2 = 0;
  ASSERT_TRUE(d2.SignalAndWait(SIGTERM, 10000, &st2));
  EXPECT_TRUE(WIFEXITED(st2));
  EXPECT_EQ(WEXITSTATUS(st2), 0);
}

TEST(SnDaemonMdsE2ETest, DaemonMdsE2E_LifecycleAndInvalidLeaseRejection) {
  const std::string bin = FindDaemonBinary();
  ASSERT_FALSE(bin.empty());

  TempDir tmp;
  // E5: Invalid lease self-check must fail fast before starting daemon.
  {
    DaemonProc bad;
    ASSERT_TRUE(bad.Spawn(bin, {"--meta=mds",
                                "--mds_addrs=127.0.0.1:1",
                                "--fs_name=sn_mds_ut_fs",
                                "--mds_offline_period_ms=15000",
                                "--self_fence_ms=14000",
                                "--lease_safety_margin_ms=5000",
                                "--lock_path=" + tmp.Sub("bad.lock"),
                                "--uds_path=" + tmp.Sub("bad.sock")}));
    int bad_st = 0;
    ASSERT_TRUE(bad.WaitExit(5000, &bad_st));
    EXPECT_TRUE(WIFEXITED(bad_st));
    EXPECT_NE(WEXITSTATUS(bad_st), 0);
  }

  RealMdsHarness mds;
  ASSERT_TRUE(mds.Start());

  const std::string ready = tmp.Sub("ok.ready");
  const std::string sock = tmp.Sub("ok.sock");
  DaemonProc d;
  ASSERT_TRUE(d.Spawn(bin, {"--meta=mds",
                            "--mds_addrs=" + mds.addr(),
                            "--fs_name=sn_mds_ut_fs",
                            "--client_id=e2e-lifecycle-node",
                            "--backend=mock",
                            "--enable_journal=true",
                            "--reconcile_quiet_period_ms=50",
                            "--obj_shards=16",
                            "--ec_cell_sz=32768",
                            "--full_stripe_bytes=65536",
                            "--cores=2",
                            "--lock_path=" + tmp.Sub("ok.lock"),
                            "--uds_path=" + sock,
                            "--ready_file=" + ready}));
  ASSERT_TRUE(d.WaitReady(ready));

  SnSdkClient::Config scfg;
  scfg.uds_path = sock;
  scfg.prefer_hugepages = false;
  SnSdkClient sdk(scfg);
  ASSERT_EQ(sdk.Connect(), 0);

  uint32_t fd = 0;
  Attr attr{};
  ASSERT_EQ(sdk.Create(kRootIno, "hello.txt", 0644, O_CREAT | O_RDWR, &fd,
                       &attr),
            0);
  const std::string data = "mds-daemon-e2e-data";
  uint32_t written = 0;
  ASSERT_EQ(sdk.Pwrite(fd, 0, data.data(), static_cast<uint32_t>(data.size()),
                       false, false, &written),
            0);
  ASSERT_EQ(sdk.Fsync(fd), 0);
  ASSERT_EQ(sdk.CloseFd(fd), 0);

  Attr st_attr{};
  ASSERT_EQ(sdk.Stat(attr.ino, &st_attr), 0);
  EXPECT_EQ(st_attr.length, data.size());

  uint32_t fd2 = 0;
  ASSERT_EQ(sdk.Open(attr.ino, O_RDONLY, &fd2), 0);
  std::string out(data.size(), '\0');
  uint32_t nread = 0;
  ASSERT_EQ(sdk.Pread(fd2, 0, out.data(), static_cast<uint32_t>(out.size()),
                      &nread),
            0);
  EXPECT_EQ(out, data);
  ASSERT_EQ(sdk.CloseFd(fd2), 0);

  ASSERT_EQ(sdk.Rename(kRootIno, "hello.txt", kRootIno, "world.txt"), 0);
  Attr looked{};
  ASSERT_EQ(sdk.Lookup(kRootIno, "world.txt", &looked), 0);
  EXPECT_EQ(looked.ino, attr.ino);
  ASSERT_EQ(sdk.Unlink(kRootIno, "world.txt"), 0);
  sdk.Close();

  int st = 0;
  ASSERT_TRUE(d.SignalAndWait(SIGTERM, 10000, &st));
  EXPECT_TRUE(WIFEXITED(st));
  EXPECT_EQ(WEXITSTATUS(st), 0);
}

}  // namespace
}  // namespace sn
}  // namespace client
}  // namespace dingofs
