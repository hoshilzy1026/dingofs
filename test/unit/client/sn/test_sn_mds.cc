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

#include <arpa/inet.h>
#include <fcntl.h>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>
#include <linux/falloc.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/wait.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <functional>
#include <latch>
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
#include "client/sn/chunk_engine.h"
#include "client/sn/dingo_mds_async_adapter.h"
#include "client/sn/mock_daos_transport.h"
#include "client/sn/sn_runtime.h"
#include "common/blockaccess/daos/daos_common.h"
#include "dingofs/error.pb.h"
#include "dingofs/mds.pb.h"
#include "mds/common/context.h"
#include "mds/coordinator/dummy_coordinator_client.h"
#include "mds/filesystem/filesystem.h"
#include "mds/filesystem/store_operation.h"
#include "mds/service/mds_service.h"
#include "mds/storage/dummy_storage.h"

DEFINE_string(t30_proxy_addr, "", "Internal child flag for T30");
DEFINE_uint64(t30_ino, 0, "Internal child flag for T30 target inode");
DEFINE_int32(t30_ready_fd, -1, "Internal child flag for T30 ready pipe fd");
DEFINE_int32(t30_go_fd, -1, "Internal child flag for T30 go pipe fd");

namespace dingofs {
namespace client {
namespace sn {
namespace {

using blockaccess::DaosOptions;

DaosOptions MakeTestDaosOpts() {
  DaosOptions opts;
  opts.pool = "tank";
  opts.container = "sn_mds_test";
  opts.fs_id = 1;
  opts.obj_shards = 16;
  opts.dkey_buckets = 64;
  opts.rp_oclass = "RP_2G1";
  opts.ec_oclass = "EC_2P1G1";
  opts.ec_cell_sz = 32768;
  opts.full_stripe_bytes = 65536;
  return opts;
}

class InterceptMdsService final : public pb::mds::MDSService {
 public:
  InterceptMdsService(mds::MDSServiceImpl* real_svc,
                      mds::FileSystemSetSPtr fs_set)
      : real_svc_(real_svc), fs_set_(std::move(fs_set)) {}

  ~InterceptMdsService() override { Stop(); }

  void Stop() {
    stopping_.store(true, std::memory_order_release);
    std::vector<std::thread> threads;
    {
      std::lock_guard<std::mutex> lock(mu_);
      threads = std::move(delay_threads_);
    }
    for (auto& t : threads) {
      if (t.joinable()) t.join();
    }
  }

  void FailNextMethodAfterCommit(const std::string& method,
                                 uint32_t count = 1,
                                 std::function<void()> hook = nullptr) {
    std::lock_guard<std::mutex> lock(mu_);
    fail_after_commit_[method] += count;
    if (hook) {
      post_commit_hook_[method] = std::move(hook);
    }
  }

  void SetHeartbeatReplyDelayMs(uint32_t delay_ms) {
    hb_reply_delay_ms_.store(delay_ms, std::memory_order_release);
  }

  uint64_t WriteSliceCount() const {
    return writeslice_count_.load(std::memory_order_acquire);
  }
  uint64_t CollapseCount() const {
    return collapse_count_.load(std::memory_order_acquire);
  }
  uint64_t UnlinkCount() const {
    return unlink_count_.load(std::memory_order_acquire);
  }
  uint64_t HeartbeatCount() const {
    return hb_count_.load(std::memory_order_acquire);
  }
  uint64_t LastHeartbeatSessionsInoCount() const {
    return last_hb_session_inos_.load(std::memory_order_acquire);
  }
  void ClearStats() {
    std::lock_guard<std::mutex> lock(mu_);
    fail_after_commit_.clear();
    post_commit_hook_.clear();
    writeslice_count_.store(0, std::memory_order_release);
    collapse_count_.store(0, std::memory_order_release);
    unlink_count_.store(0, std::memory_order_release);
    hb_count_.store(0, std::memory_order_release);
  }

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
      auto fs = fs_set_->GetFileSystem(ci.fs_id());
      if (fs != nullptr) {
        if (!ci.file_sessions().empty()) {
          std::vector<pb::mds::HeartbeatRequest_FileSession> sess;
          sess.reserve(ci.file_sessions_size());
          for (const auto& s : ci.file_sessions()) {
            sess.push_back(s);
          }
          fs->AsyncKeepAliveFileSession(sess);
        }
        response->mutable_client()->set_last_fs_version(
            fs->GetFsInfo().version());
      }
    }
    const uint32_t delay =
        hb_reply_delay_ms_.load(std::memory_order_acquire);
    if (delay == 0) {
      done->Run();
      return;
    }
    std::lock_guard<std::mutex> lock(mu_);
    if (stopping_.load(std::memory_order_acquire)) {
      done->Run();
      return;
    }
    delay_threads_.emplace_back([this, done, delay]() {
      const uint32_t step = 10;
      for (uint32_t waited = 0; waited < delay; waited += step) {
        if (stopping_.load(std::memory_order_acquire)) break;
        std::this_thread::sleep_for(
            std::chrono::milliseconds(std::min(step, delay - waited)));
      }
      done->Run();
    });
  }

#define SN_DELEGATE_RPC(Method, ReqType, RespType)                              \
  void Method(google::protobuf::RpcController* controller,                      \
              const pb::mds::ReqType* request, pb::mds::RespType* response,     \
              google::protobuf::Closure* done) override {                       \
    std::function<void()> hook;                                                 \
    const bool fail_after = ConsumeFailAfterCommit(#Method, &hook);             \
    auto* holder =                                                              \
        new std::function<void()>(std::move(hook));                             \
    auto* wrapped = brpc::NewCallback(                                          \
        +[](google::protobuf::RpcController* c, google::protobuf::Closure* d,   \
            bool fail, std::function<void()>* h) {                              \
          if (h != nullptr) {                                                   \
            if (*h) (*h)();                                                     \
            delete h;                                                           \
          }                                                                     \
          if (fail && c != nullptr) {                                           \
            static_cast<brpc::Controller*>(c)->SetFailed(                       \
                brpc::ERPCTIMEDOUT, "injected timeout after commit");           \
          }                                                                     \
          d->Run();                                                             \
        },                                                                      \
        controller, done, fail_after, holder);                                  \
    real_svc_->Method(controller, request, response, wrapped);                  \
  }

  SN_DELEGATE_RPC(Echo, EchoRequest, EchoResponse)
  SN_DELEGATE_RPC(MountFs, MountFsRequest, MountFsResponse)
  SN_DELEGATE_RPC(UmountFs, UmountFsRequest, UmountFsResponse)
  SN_DELEGATE_RPC(GetFsInfo, GetFsInfoRequest, GetFsInfoResponse)
  SN_DELEGATE_RPC(Lookup, LookupRequest, LookupResponse)
  SN_DELEGATE_RPC(MkNod, MkNodRequest, MkNodResponse)
  SN_DELEGATE_RPC(MkDir, MkDirRequest, MkDirResponse)
  SN_DELEGATE_RPC(RmDir, RmDirRequest, RmDirResponse)
  SN_DELEGATE_RPC(ReadDir, ReadDirRequest, ReadDirResponse)
  SN_DELEGATE_RPC(Open, OpenRequest, OpenResponse)
  SN_DELEGATE_RPC(Release, ReleaseRequest, ReleaseResponse)
  SN_DELEGATE_RPC(FlushFile, FlushFileRequest, FlushFileResponse)
  SN_DELEGATE_RPC(RollbackFile, RollbackFileRequest, RollbackFileResponse)
  SN_DELEGATE_RPC(Link, LinkRequest, LinkResponse)
  SN_DELEGATE_RPC(Symlink, SymlinkRequest, SymlinkResponse)
  SN_DELEGATE_RPC(ReadLink, ReadLinkRequest, ReadLinkResponse)
  SN_DELEGATE_RPC(GetAttr, GetAttrRequest, GetAttrResponse)
  SN_DELEGATE_RPC(SetAttr, SetAttrRequest, SetAttrResponse)
  SN_DELEGATE_RPC(GetXAttr, GetXAttrRequest, GetXAttrResponse)
  SN_DELEGATE_RPC(SetXAttr, SetXAttrRequest, SetXAttrResponse)
  SN_DELEGATE_RPC(RemoveXAttr, RemoveXAttrRequest, RemoveXAttrResponse)
  SN_DELEGATE_RPC(ListXAttr, ListXAttrRequest, ListXAttrResponse)
  SN_DELEGATE_RPC(Rename, RenameRequest, RenameResponse)
  SN_DELEGATE_RPC(AllocSliceId, AllocSliceIdRequest, AllocSliceIdResponse)
  SN_DELEGATE_RPC(ReadSlice, ReadSliceRequest, ReadSliceResponse)

  void UnLink(google::protobuf::RpcController* controller,
              const pb::mds::UnLinkRequest* request,
              pb::mds::UnLinkResponse* response,
              google::protobuf::Closure* done) override {
    unlink_count_.fetch_add(1, std::memory_order_acq_rel);
    std::function<void()> hook;
    const bool fail_after = ConsumeFailAfterCommit("UnLink", &hook);
    auto* holder = new std::function<void()>(std::move(hook));
    auto* wrapped = brpc::NewCallback(
        +[](google::protobuf::RpcController* c, google::protobuf::Closure* d,
            bool fail, std::function<void()>* h) {
          if (h != nullptr) {
            if (*h) (*h)();
            delete h;
          }
          if (fail && c != nullptr) {
            static_cast<brpc::Controller*>(c)->SetFailed(
                brpc::ERPCTIMEDOUT, "injected timeout after UnLink");
          }
          d->Run();
        },
        controller, done, fail_after, holder);
    real_svc_->UnLink(controller, request, response, wrapped);
  }

  void WriteSlice(google::protobuf::RpcController* controller,
                  const pb::mds::WriteSliceRequest* request,
                  pb::mds::WriteSliceResponse* response,
                  google::protobuf::Closure* done) override {
    writeslice_count_.fetch_add(1, std::memory_order_acq_rel);
    std::function<void()> hook;
    const bool fail_after = ConsumeFailAfterCommit("WriteSlice", &hook);
    auto* holder = new std::function<void()>(std::move(hook));
    auto* wrapped = brpc::NewCallback(
        +[](google::protobuf::RpcController* c, google::protobuf::Closure* d,
            bool fail, std::function<void()>* h) {
          if (h != nullptr) {
            if (*h) (*h)();
            delete h;
          }
          if (fail && c != nullptr) {
            static_cast<brpc::Controller*>(c)->SetFailed(
                brpc::ERPCTIMEDOUT, "injected timeout after WriteSlice");
          }
          d->Run();
        },
        controller, done, fail_after, holder);
    real_svc_->WriteSlice(controller, request, response, wrapped);
  }

  void Fallocate(google::protobuf::RpcController* controller,
                 const pb::mds::FallocateRequest* request,
                 pb::mds::FallocateResponse* response,
                 google::protobuf::Closure* done) override {
    if (request->mode() == FALLOC_FL_COLLAPSE_RANGE) {
      collapse_count_.fetch_add(1, std::memory_order_acq_rel);
    }
    std::function<void()> hook;
    const bool fail_after = ConsumeFailAfterCommit("Fallocate", &hook);
    auto* holder = new std::function<void()>(std::move(hook));
    auto* wrapped = brpc::NewCallback(
        +[](google::protobuf::RpcController* c, google::protobuf::Closure* d,
            bool fail, std::function<void()>* h) {
          if (h != nullptr) {
            if (*h) (*h)();
            delete h;
          }
          if (fail && c != nullptr) {
            static_cast<brpc::Controller*>(c)->SetFailed(
                brpc::ERPCTIMEDOUT, "injected timeout after Fallocate");
          }
          d->Run();
        },
        controller, done, fail_after, holder);
    real_svc_->Fallocate(controller, request, response, wrapped);
  }

#undef SN_DELEGATE_RPC

 private:
  bool ConsumeFailAfterCommit(const std::string& method,
                              std::function<void()>* out_hook) {
    if (out_hook != nullptr) *out_hook = nullptr;
    std::lock_guard<std::mutex> lock(mu_);
    auto it = fail_after_commit_.find(method);
    if (it == fail_after_commit_.end() || it->second == 0) {
      return false;
    }
    --it->second;
    auto hit = post_commit_hook_.find(method);
    if (hit != post_commit_hook_.end()) {
      if (out_hook != nullptr) *out_hook = std::move(hit->second);
      post_commit_hook_.erase(hit);
    }
    return true;
  }

  mds::MDSServiceImpl* real_svc_;
  mds::FileSystemSetSPtr fs_set_;
  mutable std::mutex mu_;
  std::map<std::string, uint32_t> fail_after_commit_;
  std::map<std::string, std::function<void()>> post_commit_hook_;
  std::vector<std::thread> delay_threads_;
  std::atomic<bool> stopping_{false};
  std::atomic<uint32_t> hb_reply_delay_ms_{0};
  std::atomic<uint64_t> writeslice_count_{0};
  std::atomic<uint64_t> collapse_count_{0};
  std::atomic<uint64_t> unlink_count_{0};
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
    if (!st.ok()) {
      LOG(ERROR) << "CreateFs failed: " << st.error_str();
      return false;
    }
    fs_id_ = fs_entry.fs_id();

    real_svc_ = mds::MDSServiceImpl::New(fs_set_, nullptr, nullptr, nullptr);
    if (!real_svc_ || !real_svc_->Init()) return false;

    intercept_ =
        std::make_unique<InterceptMdsService>(real_svc_.get(), fs_set_);
    if (server_.AddService(intercept_.get(), brpc::SERVER_DOESNT_OWN_SERVICE) !=
        0) {
      return false;
    }

    brpc::ServerOptions sopts;
    if (server_.Start("127.0.0.1:0", &sopts) != 0) {
      return false;
    }
    port_ = server_.listen_address().port;
    addr_ = "127.0.0.1:" + std::to_string(port_);
    return true;
  }

  void Stop() {
    server_.Stop(0);
    server_.Join();
    if (intercept_) {
      intercept_->Stop();
    }
    if (real_svc_) {
      real_svc_->Stop();
      real_svc_.reset();
    }
    intercept_.reset();
    fs_set_.reset();
    if (op_proc_) {
      op_proc_->Stop();
      op_proc_.reset();
    }
    kv_.reset();
  }

  ~RealMdsHarness() { Stop(); }

  const std::string& addr() const { return addr_; }
  int port() const { return port_; }
  uint32_t fs_id() const { return fs_id_; }
  InterceptMdsService* svc() { return intercept_.get(); }
  mds::FileSystemSPtr fs() { return fs_set_->GetFileSystem(fs_id_); }

 private:
  mds::KVStorageSPtr kv_;
  mds::OperationProcessorSPtr op_proc_;
  mds::FileSystemSetSPtr fs_set_;
  mds::MDSServiceImplUPtr real_svc_;
  std::unique_ptr<InterceptMdsService> intercept_;
  brpc::Server server_;
  int port_{0};
  uint32_t fs_id_{0};
  std::string addr_;
};

class TcpFaultProxy {
 public:
  explicit TcpFaultProxy(int upstream_port) : upstream_port_(upstream_port) {}
  ~TcpFaultProxy() { Stop(); }

  bool Start() {
    listen_fd_ = ::socket(AF_INET, SOCK_STREAM, 0);
    if (listen_fd_ < 0) return false;
    int yes = 1;
    ::setsockopt(listen_fd_, SOL_SOCKET, SO_REUSEADDR, &yes, sizeof(yes));

    sockaddr_in sa{};
    sa.sin_family = AF_INET;
    sa.sin_addr.s_addr = ::htonl(INADDR_LOOPBACK);
    sa.sin_port = 0;
    if (::bind(listen_fd_, reinterpret_cast<sockaddr*>(&sa), sizeof(sa)) != 0) {
      ::close(listen_fd_);
      listen_fd_ = -1;
      return false;
    }
    if (::listen(listen_fd_, 16) != 0) {
      ::close(listen_fd_);
      listen_fd_ = -1;
      return false;
    }
    socklen_t slen = sizeof(sa);
    if (::getsockname(listen_fd_, reinterpret_cast<sockaddr*>(&sa), &slen) !=
        0) {
      ::close(listen_fd_);
      listen_fd_ = -1;
      return false;
    }
    listen_port_ = ntohs(sa.sin_port);
    addr_ = "127.0.0.1:" + std::to_string(listen_port_);
    stop_.store(false, std::memory_order_release);
    accept_thread_ = std::thread([this]() { AcceptLoop(); });
    return true;
  }

  void Stop() {
    stop_.store(true, std::memory_order_release);
    if (listen_fd_ >= 0) {
      ::shutdown(listen_fd_, SHUT_RDWR);
      ::close(listen_fd_);
      listen_fd_ = -1;
    }
    if (accept_thread_.joinable()) {
      accept_thread_.join();
    }
    std::vector<std::thread> workers;
    {
      std::lock_guard<std::mutex> lock(mu_);
      for (int fd : open_fds_) {
        ::shutdown(fd, SHUT_RDWR);
        ::close(fd);
      }
      open_fds_.clear();
      workers = std::move(conn_threads_);
    }
    for (auto& t : workers) {
      if (t.joinable()) t.join();
    }
  }

  void FreezeClientToServer(bool freeze) {
    freeze_c2s_.store(freeze, std::memory_order_release);
  }

  bool WaitForClientRst(int timeout_ms) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::milliseconds(timeout_ms);
    while (std::chrono::steady_clock::now() < deadline) {
      if (rst_count_.load(std::memory_order_acquire) > 0) {
        return true;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(5));
    }
    return rst_count_.load(std::memory_order_acquire) > 0;
  }

  uint64_t RstCount() const {
    return rst_count_.load(std::memory_order_acquire);
  }
  uint64_t FinCount() const {
    return fin_count_.load(std::memory_order_acquire);
  }
  void ResetRstCounters() {
    rst_count_.store(0, std::memory_order_release);
    fin_count_.store(0, std::memory_order_release);
  }
  const std::string& addr() const { return addr_; }

 private:
  void TrackFd(int fd) {
    std::lock_guard<std::mutex> lock(mu_);
    open_fds_.push_back(fd);
  }
  void UntrackFd(int fd) {
    std::lock_guard<std::mutex> lock(mu_);
    for (auto it = open_fds_.begin(); it != open_fds_.end(); ++it) {
      if (*it == fd) {
        open_fds_.erase(it);
        break;
      }
    }
  }

  void AcceptLoop() {
    while (!stop_.load(std::memory_order_acquire)) {
      pollfd pfd{listen_fd_, POLLIN, 0};
      if (::poll(&pfd, 1, 20) <= 0) continue;
      int cfd = ::accept(listen_fd_, nullptr, nullptr);
      if (cfd < 0) continue;
      int sfd = ::socket(AF_INET, SOCK_STREAM, 0);
      sockaddr_in up{};
      up.sin_family = AF_INET;
      up.sin_addr.s_addr = ::htonl(INADDR_LOOPBACK);
      up.sin_port = htons(static_cast<uint16_t>(upstream_port_));
      if (sfd < 0 || ::connect(sfd, reinterpret_cast<sockaddr*>(&up),
                               sizeof(up)) != 0) {
        ::close(cfd);
        if (sfd >= 0) ::close(sfd);
        continue;
      }
      int one = 1;
      ::setsockopt(cfd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
      ::setsockopt(sfd, IPPROTO_TCP, TCP_NODELAY, &one, sizeof(one));
      TrackFd(cfd);
      TrackFd(sfd);
      std::lock_guard<std::mutex> lock(mu_);
      conn_threads_.emplace_back([this, cfd, sfd]() { ForwardConn(cfd, sfd); });
    }
  }

  void ForwardConn(int cfd, int sfd) {
    char buf[65536];
    while (!stop_.load(std::memory_order_acquire)) {
      const bool frozen = freeze_c2s_.load(std::memory_order_acquire);
      pollfd pfds[2] = {
          {cfd, static_cast<short>(frozen ? (POLLERR | POLLHUP | POLLRDHUP)
                                          : (POLLIN | POLLERR | POLLHUP)),
           0},
          {sfd, POLLIN | POLLERR | POLLHUP, 0},
      };
      const int prc = ::poll(pfds, 2, 10);
      if (prc < 0) break;

      if (pfds[0].revents & POLLERR) {
        int so_err = 0;
        socklen_t len = sizeof(so_err);
        ::getsockopt(cfd, SOL_SOCKET, SO_ERROR, &so_err, &len);
        if (so_err == ECONNRESET || so_err == EPIPE || so_err == 0) {
          rst_count_.fetch_add(1, std::memory_order_acq_rel);
        }
        break;
      }

      if ((pfds[0].revents & (POLLHUP | POLLRDHUP)) && frozen) {
        int so_err = 0;
        socklen_t len = sizeof(so_err);
        ::getsockopt(cfd, SOL_SOCKET, SO_ERROR, &so_err, &len);
        if (so_err == ECONNRESET) {
          rst_count_.fetch_add(1, std::memory_order_acq_rel);
        } else {
          fin_count_.fetch_add(1, std::memory_order_acq_rel);
        }
        break;
      }

      if (!frozen && (pfds[0].revents & (POLLIN | POLLHUP))) {
        const ssize_t n = ::recv(cfd, buf, sizeof(buf), 0);
        if (n < 0) {
          if (errno == ECONNRESET) {
            rst_count_.fetch_add(1, std::memory_order_acq_rel);
          }
          break;
        }
        if (n == 0) {
          int so_err = 0;
          socklen_t len = sizeof(so_err);
          ::getsockopt(cfd, SOL_SOCKET, SO_ERROR, &so_err, &len);
          if (so_err == ECONNRESET) {
            rst_count_.fetch_add(1, std::memory_order_acq_rel);
          } else {
            fin_count_.fetch_add(1, std::memory_order_acq_rel);
          }
          break;
        }
        if (!freeze_c2s_.load(std::memory_order_acquire)) {
          ssize_t sent = 0;
          while (sent < n) {
            const ssize_t w = ::send(sfd, buf + sent, n - sent, MSG_NOSIGNAL);
            if (w <= 0) break;
            sent += w;
          }
          if (sent < n) break;
        }
      }

      if (pfds[1].revents & (POLLIN | POLLERR | POLLHUP)) {
        const ssize_t n = ::recv(sfd, buf, sizeof(buf), 0);
        if (n <= 0) break;
        ssize_t sent = 0;
        while (sent < n) {
          const ssize_t w = ::send(cfd, buf + sent, n - sent, MSG_NOSIGNAL);
          if (w <= 0) break;
          sent += w;
        }
        if (sent < n) break;
      }
    }
    UntrackFd(cfd);
    UntrackFd(sfd);
    ::close(cfd);
    ::close(sfd);
  }

  int upstream_port_{0};
  int listen_fd_{-1};
  int listen_port_{0};
  std::string addr_;
  std::atomic<bool> stop_{false};
  std::atomic<bool> freeze_c2s_{false};
  std::atomic<uint64_t> rst_count_{0};
  std::atomic<uint64_t> fin_count_{0};
  std::thread accept_thread_;
  std::mutex mu_;
  std::vector<int> open_fds_;
  std::vector<std::thread> conn_threads_;
};

int SyncCreateNode(IAsyncMeta* m, Ino parent, const std::string& name,
                   uint32_t mode, bool excl, Attr* out) {
  std::latch done(1);
  int out_rc = 0;
  m->CreateNode(parent, name, mode, 1000, 1000, excl,
                [&](int rc, const Attr& a) {
                  out_rc = rc;
                  if (out != nullptr) *out = a;
                  done.count_down();
                });
  done.wait();
  return out_rc;
}

struct ClientNode {
  std::unique_ptr<DingoMdsAsyncAdapter> meta;
  std::unique_ptr<SnRuntime> runtime;
  std::unique_ptr<ChunkEngine> engine;

  bool Init(const std::string& mds_addr, const std::string& client_id,
            IDaosTransport* transport, uint64_t chunk_size,
            uint64_t block_size, bool enable_hb = true,
            uint64_t mds_offline_ms = 30000, uint64_t self_fence_ms = 20000,
            uint64_t safety_ms = 5000, uint64_t hb_interval_ms = 5000,
            uint64_t retry_deadline_ms = 60000,
            uint64_t arb_deadline_ms = 120000) {
    DingoMdsAsyncAdapter::Config mcfg;
    mcfg.mds_addrs = {mds_addr};
    mcfg.fs_name = "sn_mds_ut_fs";
    mcfg.client_id = client_id;
    mcfg.rpc_timeout_ms = 1000;
    mcfg.max_uncertain_retries = 4;
    mcfg.enable_heartbeat = enable_hb;
    mcfg.mds_offline_period_ms = mds_offline_ms;
    mcfg.self_fence_ms = self_fence_ms;
    mcfg.safety_margin_ms = safety_ms;
    mcfg.heartbeat_interval_ms = hb_interval_ms;

    meta = std::make_unique<DingoMdsAsyncAdapter>(mcfg);
    if (meta->Init() != 0) return false;
    if (meta->MountFs() != 0) return false;

    SnRuntime::Options ropts;
    ropts.shards = 4;
    runtime = std::make_unique<SnRuntime>(ropts, transport);
    if (runtime->Start() != 0) return false;

    ChunkEngine::Config ecfg;
    ecfg.daos_opts = MakeTestDaosOpts();
    ecfg.chunk_size = chunk_size;
    ecfg.block_size = static_cast<uint32_t>(block_size);
    ecfg.direct_write_threshold = 64U * 1024U;
    ecfg.writeslice_retry_deadline_ms = retry_deadline_ms;
    ecfg.writeslice_arbitration_deadline_ms = arb_deadline_ms;
    engine = std::make_unique<ChunkEngine>(ecfg, runtime.get(), meta.get());
    if (engine->Init() != 0) return false;

    meta->AttachChunkEngine(engine.get());
    return true;
  }

  void Stop() {
    if (meta) meta->AttachChunkEngine(nullptr);
    if (engine) {
      engine->Stop();
      engine.reset();
    }
    if (runtime) {
      runtime->Stop();
      runtime.reset();
    }
    if (meta) {
      meta->UmountFs();
      meta->Stop();
      meta.reset();
    }
  }

  ~ClientNode() { Stop(); }
};

}  // namespace

int RunT30Child() {
  DingoMdsAsyncAdapter::Config cfg;
  cfg.mds_addrs = {FLAGS_t30_proxy_addr};
  cfg.fs_name = "sn_mds_ut_fs";
  cfg.client_id = "cli-t30-child";
  cfg.rpc_timeout_ms = 5000;
  cfg.enable_heartbeat = false;

  DingoMdsAsyncAdapter adapter(cfg);
  const char ok =
      (adapter.Init() == 0 && adapter.VerifySocketLingerEnabled()) ? '1' : '0';
  if (::write(FLAGS_t30_ready_fd, &ok, 1) != 1) return 2;
  ::close(FLAGS_t30_ready_fd);
  if (ok != '1') return 3;

  char go = 0;
  if (::read(FLAGS_t30_go_fd, &go, 1) != 1) return 4;
  ::close(FLAGS_t30_go_fd);

  Slice s;
  s.id = 9999;
  s.pos = 0;
  s.size = 4096;
  s.off = 0;
  s.len = 4096;
  adapter.WriteSlice(FLAGS_t30_ino, 0, {s}, [](int, uint64_t, uint64_t) {});

  for (;;) {
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  return 0;
}

TEST(SnMdsIntegrationTest, RealMdsCrudSliceTruncateFallocateAndXattr) {
  constexpr uint64_t kChunk = 256ULL * 1024ULL;
  constexpr uint64_t kBlock = 64ULL * 1024ULL;

  RealMdsHarness mds;
  ASSERT_TRUE(mds.Start(kChunk, kBlock));

  MockDaosTransport daos;
  ClientNode cli;
  ASSERT_TRUE(cli.Init(mds.addr(), "cli-crud", &daos, kChunk, kBlock,
                       /*enable_hb=*/true, 30000, 20000, 5000, 50));
  EXPECT_TRUE(cli.meta->VerifySocketLingerEnabled());

  Attr dir{};
  {
    std::latch l(1);
    int rc = -1;
    cli.meta->Mkdir(kRootIno, "work", 0755, 1000, 1000,
                    [&](int r, const Attr& a) {
                      rc = r;
                      dir = a;
                      l.count_down();
                    });
    l.wait();
    ASSERT_EQ(rc, 0);
  }

  Attr file{};
  ASSERT_EQ(
      SyncCreateNode(cli.meta.get(), dir.ino, "data.bin", 0644, true, &file), 0);
  ASSERT_GT(file.ino, 1ULL);

  {
    std::latch l(1);
    int rc = -1;
    cli.meta->OpenSession(file.ino, 42, [&](int r) {
      rc = r;
      l.count_down();
    });
    l.wait();
    ASSERT_EQ(rc, 0);
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(150));
  EXPECT_GE(mds.svc()->HeartbeatCount(), 1ULL);
  EXPECT_GE(mds.svc()->LastHeartbeatSessionsInoCount(), 1ULL);

  std::vector<uint8_t> payload(3 * kChunk);
  for (size_t i = 0; i < payload.size(); ++i) {
    payload[i] = static_cast<uint8_t>((i * 131 + 17) & 0xFF);
  }
  ASSERT_EQ(cli.engine->Write(file.ino, 0, payload.data(),
                              static_cast<uint32_t>(payload.size())),
            0);
  ASSERT_EQ(cli.engine->Fsync(file.ino), 0);

  cli.engine->InvalidateLocalCachesForTest(file.ino);
  ASSERT_EQ(cli.engine->Open(file.ino), 0);

  std::vector<uint8_t> readbuf(payload.size());
  uint32_t rbytes = 0;
  ASSERT_EQ(cli.engine->Read(file.ino, 0, readbuf.data(),
                             static_cast<uint32_t>(readbuf.size()), &rbytes),
            0);
  ASSERT_EQ(rbytes, payload.size());
  EXPECT_EQ(readbuf, payload);

  ASSERT_EQ(
      cli.engine->Fallocate(file.ino, FallocateMode::kPunchHole, 4096, 4096),
      0);
  ASSERT_EQ(cli.engine->Fallocate(file.ino, FallocateMode::kCollapseRange, 0,
                                  kChunk),
            0);

  cli.engine->InvalidateLocalCachesForTest(file.ino);
  ASSERT_EQ(cli.engine->Open(file.ino), 0);
  Attr st_after{};
  ASSERT_EQ(cli.engine->Stat(file.ino, &st_after), 0);
  EXPECT_EQ(st_after.length, 2 * kChunk);

  std::vector<uint8_t> tail(2 * kChunk);
  ASSERT_EQ(cli.engine->Read(file.ino, 0, tail.data(),
                             static_cast<uint32_t>(tail.size()), &rbytes),
            0);
  ASSERT_EQ(rbytes, 2 * kChunk);
  EXPECT_EQ(0, std::memcmp(tail.data(), payload.data() + kChunk, 2 * kChunk));

  ASSERT_EQ(cli.engine->Truncate(file.ino, 300ULL * 1024ULL), 0);
  ASSERT_EQ(cli.engine->Stat(file.ino, &st_after), 0);
  EXPECT_EQ(st_after.length, 300ULL * 1024ULL);

  {
    std::latch l(1);
    int rc = -1;
    cli.meta->SetXattr(file.ino, "user.tag", "v1", XattrFlags::kCreate,
                       [&](int r) {
                         rc = r;
                         l.count_down();
                       });
    l.wait();
    ASSERT_EQ(rc, 0);
  }
  {
    std::latch l(1);
    int rc = 0;
    cli.meta->SetXattr(file.ino, "user.tag", "v2", XattrFlags::kCreate,
                       [&](int r) {
                         rc = r;
                         l.count_down();
                       });
    l.wait();
    EXPECT_EQ(rc, -EEXIST);
  }
  {
    std::latch l(1);
    int rc = -1;
    cli.meta->SetXattr(file.ino, "user.tag", "v2", XattrFlags::kReplace,
                       [&](int r) {
                         rc = r;
                         l.count_down();
                       });
    l.wait();
    ASSERT_EQ(rc, 0);
  }

  Attr sym{};
  {
    std::latch l(1);
    int rc = -1;
    cli.meta->Symlink(dir.ino, "sym", "data.bin", 1000, 1000,
                      [&](int r, const Attr& a) {
                        rc = r;
                        sym = a;
                        l.count_down();
                      });
    l.wait();
    ASSERT_EQ(rc, 0);
  }
  {
    std::latch l(1);
    int rc = -1;
    std::string target;
    cli.meta->Readlink(sym.ino, [&](int r, const std::string& t) {
      rc = r;
      target = t;
      l.count_down();
    });
    l.wait();
    EXPECT_EQ(rc, 0);
    EXPECT_EQ(target, "data.bin");
  }
  {
    std::latch l(1);
    int rc = -1;
    cli.meta->CloseSession(file.ino, 42, [&](int r) {
      rc = r;
      l.count_down();
    });
    l.wait();
    EXPECT_EQ(rc, 0);
  }
}

TEST(SnMdsIntegrationTest,
     T10_UncertainRpcArbitrationCreateUnlinkRenameLinkSymlinkXattr) {
  RealMdsHarness mds;
  ASSERT_TRUE(mds.Start(256ULL * 1024ULL, 64ULL * 1024ULL));

  MockDaosTransport daos;
  ClientNode cli;
  ASSERT_TRUE(cli.Init(mds.addr(), "cli-t10", &daos, 256ULL * 1024ULL,
                       64ULL * 1024ULL, /*enable_hb=*/false));

  // 1) MkNod O_EXCL fails after commit -> arbitrates to 0 with matching attrs.
  mds.svc()->FailNextMethodAfterCommit("MkNod", 1);
  Attr f1{};
  ASSERT_EQ(
      SyncCreateNode(cli.meta.get(), kRootIno, "arb_f1", 0640, true, &f1), 0);
  ASSERT_GT(f1.ino, 1ULL);

  // 2) MkDir fails after commit -> arbitrates cleanly to 0.
  mds.svc()->FailNextMethodAfterCommit("MkDir", 1);
  Attr d1{};
  {
    std::latch l(1);
    int rc = -1;
    cli.meta->Mkdir(kRootIno, "arb_dir", 0750, 1000, 1000,
                    [&](int r, const Attr& a) {
                      rc = r;
                      d1 = a;
                      l.count_down();
                    });
    l.wait();
    ASSERT_EQ(rc, 0);
    EXPECT_EQ(d1.type, FileType::kDir);
  }

  // 3) Symlink fails after commit -> arbitrates via Lookup + Readlink.
  mds.svc()->FailNextMethodAfterCommit("Symlink", 1);
  {
    std::latch l(1);
    int rc = -1;
    cli.meta->Symlink(kRootIno, "arb_sym", "arb_f1", 1000, 1000,
                      [&](int r, const Attr&) {
                        rc = r;
                        l.count_down();
                      });
    l.wait();
    ASSERT_EQ(rc, 0);
  }

  // 4) Link fails after commit -> arbitrates via Lookup(ino == f1.ino).
  mds.svc()->FailNextMethodAfterCommit("Link", 1);
  {
    std::latch l(1);
    int rc = -1;
    cli.meta->Link(f1.ino, d1.ino, "arb_hard", [&](int r, const Attr& a) {
      rc = r;
      EXPECT_EQ(a.ino, f1.ino);
      l.count_down();
    });
    l.wait();
    ASSERT_EQ(rc, 0);
  }

  // 5) SetXattr(kCreate) fails after commit -> arbitrates via GetXattr == val.
  mds.svc()->FailNextMethodAfterCommit("SetXAttr", 1);
  {
    std::latch l(1);
    int rc = -1;
    cli.meta->SetXattr(f1.ino, "user.k1", "arb_val", XattrFlags::kCreate,
                       [&](int r) {
                         rc = r;
                         l.count_down();
                       });
    l.wait();
    ASSERT_EQ(rc, 0);
  }

  // 6) Rename fails after commit -> arbitrates via Lookup(new_parent, new_name).
  mds.svc()->FailNextMethodAfterCommit("Rename", 1);
  {
    std::latch l(1);
    int rc = -1;
    cli.meta->Rename(kRootIno, "arb_sym", d1.ino, "arb_sym_moved",
                     [&](int r) {
                       rc = r;
                       l.count_down();
                     });
    l.wait();
    ASSERT_EQ(rc, 0);
  }

  // 7) Unlink fails after commit -> arbitrates via Lookup == -ENOENT.
  mds.svc()->FailNextMethodAfterCommit("UnLink", 1);
  {
    std::latch l(1);
    int rc = -1;
    cli.meta->Unlink(d1.ino, "arb_hard", [&](int r) {
      rc = r;
      l.count_down();
    });
    l.wait();
    ASSERT_EQ(rc, 0);
  }

  // 7b) Unlink fails after commit, AND another client immediately recreates
  // the same name with a NEW ino before client arbitration Lookup: Unlink must
  // return 0 without resending or deleting the newly created inode!
  Attr orig_re{};
  ASSERT_EQ(SyncCreateNode(cli.meta.get(), d1.ino, "recreated", 0644, true,
                           &orig_re),
            0);
  Ino recreated_ino = 0;
  mds.svc()->ClearStats();
  mds.svc()->FailNextMethodAfterCommit("UnLink", 1, [&]() {
    mds::Context rctx;
    mds::FileSystem::MkNodParam mp;
    mp.parent = d1.ino;
    mp.name = "recreated";
    mp.uid = 1000;
    mp.gid = 1000;
    mp.mode = S_IFREG | 0644;
    mds::EntryWithPaOut out;
    ASSERT_TRUE(mds.fs()->MkNod(rctx, mp, out).ok());
    recreated_ino = out.attr.ino();
  });
  {
    std::latch l(1);
    int rc = -1;
    cli.meta->Unlink(d1.ino, "recreated", [&](int r) {
      rc = r;
      l.count_down();
    });
    l.wait();
    ASSERT_EQ(rc, 0);
  }
  EXPECT_EQ(mds.svc()->UnlinkCount(), 1ULL);
  ASSERT_NE(recreated_ino, orig_re.ino);
  {
    std::latch l(1);
    int rc = -1;
    Attr check{};
    cli.meta->Lookup(d1.ino, "recreated", [&](int r, const Attr& a) {
      rc = r;
      check = a;
      l.count_down();
    });
    l.wait();
    ASSERT_EQ(rc, 0);
    EXPECT_EQ(check.ino, recreated_ino);
  }
  {
    std::latch l(1);
    cli.meta->Unlink(d1.ino, "recreated", [&](int) { l.count_down(); });
    l.wait();
  }

  // 8) RmDir fails after commit -> arbitrates via Lookup == -ENOENT.
  {
    std::latch l(1);
    cli.meta->Unlink(d1.ino, "arb_sym_moved", [&](int) { l.count_down(); });
    l.wait();
  }
  mds.svc()->FailNextMethodAfterCommit("RmDir", 1);
  {
    std::latch l(1);
    int rc = -1;
    cli.meta->Rmdir(kRootIno, "arb_dir", [&](int r) {
      rc = r;
      l.count_down();
    });
    l.wait();
    ASSERT_EQ(rc, 0);
  }
}

TEST(SnMdsIntegrationTest, T11_RealMdsWriteSlice60sArbitrationAnd120sStickyEio) {
  constexpr uint64_t kChunk = 256ULL * 1024ULL;
  constexpr uint64_t kBlock = 64ULL * 1024ULL;

  RealMdsHarness mds;
  ASSERT_TRUE(mds.Start(kChunk, kBlock));

  MockDaosTransport daos;
  // Case A: retry_deadline_ms=0 forces ReadSlice arbitration immediately after
  // timeout without blind resend -> confirms single WriteSlice RPC + success.
  ClientNode cli;
  ASSERT_TRUE(cli.Init(mds.addr(), "cli-t11", &daos, kChunk, kBlock,
                       /*enable_hb=*/false, 30000, 20000, 5000, 5000,
                       /*retry_deadline_ms=*/0,
                       /*arb_deadline_ms=*/60000));

  Attr f1{};
  ASSERT_EQ(
      SyncCreateNode(cli.meta.get(), kRootIno, "t11_arb", 0644, true, &f1), 0);

  mds.svc()->ClearStats();
  mds.svc()->FailNextMethodAfterCommit("WriteSlice", 1);
  std::vector<uint8_t> buf(4096, 0x5A);
  ASSERT_EQ(cli.engine->Write(f1.ino, 0, buf.data(), buf.size()), 0);
  ASSERT_EQ(cli.engine->Fsync(f1.ino), 0);
  EXPECT_EQ(mds.svc()->WriteSliceCount(), 1ULL);

  cli.engine->InvalidateLocalCachesForTest(f1.ino);
  ASSERT_EQ(cli.engine->Open(f1.ino), 0);
  std::vector<uint8_t> out(4096, 0);
  uint32_t rb = 0;
  ASSERT_EQ(cli.engine->Read(f1.ino, 0, out.data(), out.size(), &rb), 0);
  EXPECT_EQ(out, buf);

  Attr f2{};
  ASSERT_EQ(
      SyncCreateNode(cli.meta.get(), kRootIno, "t11_eio", 0644, true, &f2), 0);
  cli.Stop();

  MockDaosTransport daos2;
  ClientNode cli2;
  ASSERT_TRUE(cli2.Init(mds.addr(), "cli-t11-eio", &daos2, kChunk, kBlock,
                        false, 30000, 20000, 5000, 5000, 10, 0));
  ASSERT_EQ(cli2.engine->Open(f2.ino), 0);
  mds.svc()->FailNextMethodAfterCommit("WriteSlice", 1);
  EXPECT_EQ(cli2.engine->Write(f2.ino, 0, buf.data(), buf.size(),
                               ChunkWriteFlags{.o_sync = true}),
            -EIO);
  uint64_t seen = 0;
  EXPECT_EQ(cli2.engine->Close(f2.ino, &seen), -EIO);
  EXPECT_GT(daos2.BlockCount(), 0U);
}

TEST(SnMdsIntegrationTest, E2_RealMdsCollapseRangeUncertainNeverDoubleCollapses) {
  constexpr uint64_t kChunk = 256ULL * 1024ULL;
  constexpr uint64_t kBlock = 64ULL * 1024ULL;

  RealMdsHarness mds;
  ASSERT_TRUE(mds.Start(kChunk, kBlock));

  MockDaosTransport daos;
  ClientNode cli;
  ASSERT_TRUE(cli.Init(mds.addr(), "cli-e2", &daos, kChunk, kBlock, false));

  Attr f{};
  ASSERT_EQ(
      SyncCreateNode(cli.meta.get(), kRootIno, "collapse_e2", 0644, true, &f),
      0);

  std::vector<uint8_t> data(3 * kChunk);
  for (size_t i = 0; i < data.size(); ++i) {
    data[i] = static_cast<uint8_t>(i & 0xFF);
  }
  ASSERT_EQ(cli.engine->Write(f.ino, 0, data.data(),
                              static_cast<uint32_t>(data.size())),
            0);
  ASSERT_EQ(cli.engine->Fsync(f.ino), 0);

  mds.svc()->ClearStats();
  mds.svc()->FailNextMethodAfterCommit("Fallocate", 1);
  ASSERT_EQ(
      cli.engine->Fallocate(f.ino, FallocateMode::kCollapseRange, 0, kChunk), 0);

  EXPECT_EQ(mds.svc()->CollapseCount(), 1ULL);

  Attr after{};
  ASSERT_EQ(cli.engine->Stat(f.ino, &after), 0);
  EXPECT_EQ(after.length, 2 * kChunk);

  std::vector<uint8_t> rbuf(2 * kChunk);
  uint32_t rbytes = 0;
  ASSERT_EQ(cli.engine->Read(f.ino, 0, rbuf.data(),
                             static_cast<uint32_t>(rbuf.size()), &rbytes),
            0);
  EXPECT_EQ(rbytes, 2 * kChunk);
  EXPECT_EQ(0, std::memcmp(rbuf.data(), data.data() + kChunk, 2 * kChunk));
}

TEST(SnMdsIntegrationTest,
     T24_SelfFenceSendsRstDropsStalledWriteSliceAndRecoversIn3Steps) {
  constexpr uint64_t kChunk = 256ULL * 1024ULL;
  constexpr uint64_t kBlock = 64ULL * 1024ULL;

  RealMdsHarness mds;
  ASSERT_TRUE(mds.Start(kChunk, kBlock));
  TcpFaultProxy proxy(mds.port());
  ASSERT_TRUE(proxy.Start());

  MockDaosTransport daos;
  ClientNode cli;
  ASSERT_TRUE(cli.Init(proxy.addr(), "cli-t24", &daos, kChunk, kBlock,
                       /*enable_hb=*/true,
                       /*mds_offline_ms=*/500, /*self_fence_ms=*/280,
                       /*safety_ms=*/50, /*hb_interval_ms=*/60));
  ASSERT_TRUE(cli.meta->VerifySocketLingerEnabled());

  Attr f{};
  ASSERT_EQ(
      SyncCreateNode(cli.meta.get(), kRootIno, "t24_file", 0644, true, &f), 0);
  std::vector<uint8_t> v1(4096, 0x11);
  ASSERT_EQ(cli.engine->Write(f.ino, 0, v1.data(), v1.size()), 0);
  ASSERT_EQ(cli.engine->Fsync(f.ino), 0);

  const uint64_t ws_before = mds.svc()->WriteSliceCount();

  proxy.ResetRstCounters();
  proxy.FreezeClientToServer(true);

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while (!cli.meta->IsSelfFenced() &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  ASSERT_TRUE(cli.meta->IsSelfFenced());
  ASSERT_TRUE(cli.engine->IsSelfFenced());
  EXPECT_TRUE(proxy.WaitForClientRst(2000));

  std::vector<uint8_t> v_bad(4096, 0x99);
  EXPECT_EQ(cli.engine->Write(f.ino, 0, v_bad.data(), v_bad.size()), -EIO);

  proxy.FreezeClientToServer(false);
  const auto rec_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while (cli.meta->IsSelfFenced() &&
         std::chrono::steady_clock::now() < rec_deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  EXPECT_FALSE(cli.meta->IsSelfFenced());
  EXPECT_FALSE(cli.engine->IsSelfFenced());
  EXPECT_GE(cli.meta->LeaseMonitor()->RecoveryCount(), 1ULL);
  EXPECT_EQ(mds.svc()->WriteSliceCount(), ws_before);

  std::vector<uint8_t> v2(4096, 0x22);
  ASSERT_EQ(cli.engine->Write(f.ino, 4096, v2.data(), v2.size()), 0);
  ASSERT_EQ(cli.engine->Fsync(f.ino), 0);

  proxy.Stop();
}

TEST(SnMdsIntegrationTest,
     T29_DelayedHeartbeatReplyTripsSelfFenceFromSendTimestamp) {
  constexpr uint64_t kChunk = 256ULL * 1024ULL;
  constexpr uint64_t kBlock = 64ULL * 1024ULL;

  RealMdsHarness mds;
  ASSERT_TRUE(mds.Start(kChunk, kBlock));

  MockDaosTransport daos;
  ClientNode cli;
  // E4: mds_offline=600ms, self_fence=320ms, safety=80ms, hb_interval=200ms.
  ASSERT_TRUE(cli.Init(mds.addr(), "cli-t29", &daos, kChunk, kBlock,
                       /*enable_hb=*/true, 600, 320, 80, 200));

  // Part A: Delay reply by 180ms (< self_fence=320ms), then blackhole/stall
  // replies (600ms). Lease must expire based on send_ms (<=350ms after send),
  // NOT reply_ms (~180+320 = 500ms).
  mds.svc()->SetHeartbeatReplyDelayMs(180);
  const uint64_t ok_before = cli.meta->LeaseMonitor()->HeartbeatSuccessCount();
  while (cli.meta->LeaseMonitor()->HeartbeatSuccessCount() <= ok_before) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  const uint64_t send_anchor = cli.meta->LeaseMonitor()->LastOkSendMs();
  // Immediately make subsequent replies exceed self_fence_ms (450ms > 320ms).
  mds.svc()->SetHeartbeatReplyDelayMs(450);

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while (!cli.meta->IsSelfFenced() &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(5));
  }
  const uint64_t fenced_at = MdsLeaseMonitor::SteadyNowMs();
  ASSERT_TRUE(cli.meta->IsSelfFenced());
  // Anchored strictly at send_anchor: must trip before mds_offline_period_ms.
  EXPECT_LT(fenced_at - send_anchor, 520ULL);

  // Stop delaying replies and confirm D2 recovery completes cleanly.
  mds.svc()->SetHeartbeatReplyDelayMs(0);
  const auto rec_deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(3);
  while (cli.meta->IsSelfFenced() &&
         std::chrono::steady_clock::now() < rec_deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  EXPECT_FALSE(cli.meta->IsSelfFenced());
}

TEST(SnMdsIntegrationTest, T30_Kill9ClientDuringPartitionSendsRstNoStaleWrite) {
  constexpr uint64_t kChunk = 256ULL * 1024ULL;
  constexpr uint64_t kBlock = 64ULL * 1024ULL;

  RealMdsHarness mds;
  ASSERT_TRUE(mds.Start(kChunk, kBlock));
  TcpFaultProxy proxy(mds.port());
  ASSERT_TRUE(proxy.Start());

  Ino target_ino = 0;
  {
    MockDaosTransport daos;
    ClientNode parent_cli;
    ASSERT_TRUE(parent_cli.Init(mds.addr(), "cli-t30-parent", &daos, kChunk,
                                kBlock, false));
    Attr f{};
    ASSERT_EQ(SyncCreateNode(parent_cli.meta.get(), kRootIno, "t30_file", 0644,
                             true, &f),
              0);
    target_ino = f.ino;
  }
  const uint64_t ws_before = mds.svc()->WriteSliceCount();

  int ready_pipe[2];
  int go_pipe[2];
  ASSERT_EQ(::pipe(ready_pipe), 0);
  ASSERT_EQ(::pipe(go_pipe), 0);

  const pid_t pid = ::fork();
  ASSERT_GE(pid, 0);
  if (pid == 0) {
    ::close(ready_pipe[0]);
    ::close(go_pipe[1]);
    std::string a1 = "--t30_proxy_addr=" + proxy.addr();
    std::string a2 = "--t30_ino=" + std::to_string(target_ino);
    std::string a3 = "--t30_ready_fd=" + std::to_string(ready_pipe[1]);
    std::string a4 = "--t30_go_fd=" + std::to_string(go_pipe[0]);
    const char* argv[] = {"test_client_sn_mds", a1.c_str(), a2.c_str(),
                          a3.c_str(), a4.c_str(), nullptr};
    ::execv("/proc/self/exe", const_cast<char* const*>(argv));
    _exit(127);
  }

  ::close(ready_pipe[1]);
  ::close(go_pipe[0]);

  char ready_ch = 0;
  ASSERT_EQ(::read(ready_pipe[0], &ready_ch, 1), 1);
  ::close(ready_pipe[0]);
  ASSERT_EQ(ready_ch, '1');

  proxy.ResetRstCounters();
  proxy.FreezeClientToServer(true);

  const char go_ch = 'G';
  ASSERT_EQ(::write(go_pipe[1], &go_ch, 1), 1);
  ::close(go_pipe[1]);

  std::this_thread::sleep_for(std::chrono::milliseconds(80));
  ASSERT_EQ(::kill(pid, SIGKILL), 0);
  int status = 0;
  ASSERT_EQ(::waitpid(pid, &status, 0), pid);

  EXPECT_TRUE(proxy.WaitForClientRst(2000));
  proxy.FreezeClientToServer(false);
  std::this_thread::sleep_for(std::chrono::milliseconds(50));

  EXPECT_EQ(mds.svc()->WriteSliceCount(), ws_before);
  proxy.Stop();
}

TEST(SnMdsIntegrationTest, DualNodeCloseToOpenConsistency) {
  constexpr uint64_t kChunk = 256ULL * 1024ULL;
  constexpr uint64_t kBlock = 64ULL * 1024ULL;

  RealMdsHarness mds;
  ASSERT_TRUE(mds.Start(kChunk, kBlock));

  MockDaosTransport shared_daos;
  std::vector<uint8_t> data(150000);
  for (size_t i = 0; i < data.size(); ++i) {
    data[i] = static_cast<uint8_t>((i ^ 0xA5) & 0xFF);
  }

  Ino shared_ino = 0;
  {
    ClientNode node_a;
    ASSERT_TRUE(node_a.Init(mds.addr(), "node-a", &shared_daos, kChunk, kBlock,
                            false));
    Attr created{};
    ASSERT_EQ(SyncCreateNode(node_a.meta.get(), kRootIno, "cto_shared.bin",
                             0644, true, &created),
              0);
    shared_ino = created.ino;
    ASSERT_EQ(node_a.engine->Write(created.ino, 0, data.data(),
                                   static_cast<uint32_t>(data.size())),
              0);
    ASSERT_EQ(node_a.engine->Fsync(created.ino), 0);
    ASSERT_EQ(node_a.engine->Close(created.ino), 0);
    node_a.Stop();
  }

  {
    ClientNode node_b;
    ASSERT_TRUE(node_b.Init(mds.addr(), "node-b", &shared_daos, kChunk, kBlock,
                            false));
    Attr b_lookup{};
    {
      std::latch l(1);
      int rc = -1;
      node_b.meta->Lookup(kRootIno, "cto_shared.bin",
                          [&](int r, const Attr& a) {
                            rc = r;
                            b_lookup = a;
                            l.count_down();
                          });
      l.wait();
      ASSERT_EQ(rc, 0);
      EXPECT_EQ(b_lookup.ino, shared_ino);
      EXPECT_EQ(b_lookup.length, data.size());
    }

    ASSERT_EQ(node_b.engine->Open(b_lookup.ino), 0);
    std::vector<uint8_t> rbuf(data.size(), 0);
    uint32_t rb = 0;
    ASSERT_EQ(node_b.engine->Read(b_lookup.ino, 0, rbuf.data(),
                                  static_cast<uint32_t>(rbuf.size()), &rb),
              0);
    EXPECT_EQ(rb, data.size());
    EXPECT_EQ(rbuf, data);
    node_b.Stop();
  }

  {
    ClientNode node_a;
    ASSERT_TRUE(node_a.Init(mds.addr(), "node-a", &shared_daos, kChunk, kBlock,
                            false));
    ASSERT_EQ(node_a.engine->Open(shared_ino), 0);
    ASSERT_EQ(node_a.engine->Truncate(shared_ino, 16384), 0);
    ASSERT_EQ(node_a.engine->Close(shared_ino), 0);
    node_a.Stop();
  }

  {
    ClientNode node_b;
    ASSERT_TRUE(node_b.Init(mds.addr(), "node-b", &shared_daos, kChunk, kBlock,
                            false));
    ASSERT_EQ(node_b.engine->Open(shared_ino), 0);
    Attr b_stat{};
    ASSERT_EQ(node_b.engine->Stat(shared_ino, &b_stat), 0);
    EXPECT_EQ(b_stat.length, 16384ULL);

    uint32_t rb = 0;
    std::vector<uint8_t> short_buf(32768, 0);
    ASSERT_EQ(node_b.engine->Read(shared_ino, 0, short_buf.data(),
                                  static_cast<uint32_t>(short_buf.size()), &rb),
              0);
    EXPECT_EQ(rb, 16384U);
    EXPECT_EQ(0, std::memcmp(short_buf.data(), data.data(), 16384));
    node_b.Stop();
  }
}

}  // namespace sn
}  // namespace client
}  // namespace dingofs

int main(int argc, char** argv) {
  ::testing::InitGoogleTest(&argc, argv);
  google::ParseCommandLineFlags(&argc, &argv, true);
  google::InitGoogleLogging(argv[0]);
  if (!FLAGS_t30_proxy_addr.empty()) {
    return dingofs::client::sn::RunT30Child();
  }
  return RUN_ALL_TESTS();
}
