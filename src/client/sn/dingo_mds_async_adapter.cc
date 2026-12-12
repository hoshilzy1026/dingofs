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

#include "client/sn/dingo_mds_async_adapter.h"

#include <fcntl.h>
#include <glog/logging.h>
#include <linux/falloc.h>
#include <sys/stat.h>
#include <unistd.h>

#include <algorithm>
#include <array>
#include <cerrno>
#include <chrono>
#include <cstdio>
#include <latch>
#include <string_view>

#include "brpc/callback.h"
#include "brpc/controller.h"
#include "client/sn/chunk_engine.h"
#include "client/sn/mds_socket_rst.h"

namespace dingofs {
namespace client {
namespace sn {

namespace {

// Matches src/common/meta.h SetAttr bitmasks without importing colliding
// dingofs::Attr / dingofs::FileType symbols.
inline constexpr uint32_t kMdsSetAttrMode = 1U << 0;
inline constexpr uint32_t kMdsSetAttrUid = 1U << 1;
inline constexpr uint32_t kMdsSetAttrGid = 1U << 2;
inline constexpr uint32_t kMdsSetAttrSize = 1U << 3;
inline constexpr uint32_t kMdsSetAttrAtime = 1U << 4;
inline constexpr uint32_t kMdsSetAttrMtime = 1U << 5;
inline constexpr uint32_t kMdsSetAttrCtime = 1U << 10;

uint64_t WallNowNs() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count());
}

uint64_t FnvMix64(uint64_t h, std::string_view sv) {
  for (unsigned char ch : sv) {
    h ^= ch;
    h *= 0x100000001b3ULL;
  }
  h ^= h >> 30;
  h *= 0xbf58476d1ce4e5b9ULL;
  h ^= h >> 27;
  h *= 0x94d049bb133111ebULL;
  h ^= h >> 31;
  return h;
}

std::string DeterministicUuid36(std::string_view seed) {
  const uint64_t hi = FnvMix64(0xcbf29ce484222325ULL, seed);
  const uint64_t lo = FnvMix64(0x9e3779b97f4a7c15ULL ^ hi, seed);
  const uint32_t d1 = static_cast<uint32_t>(hi >> 32);
  const uint16_t d2 = static_cast<uint16_t>((hi >> 16) & 0xFFFFU);
  const uint16_t d3 = static_cast<uint16_t>((hi & 0x0FFFU) | 0x4000U);
  const uint16_t d4 = static_cast<uint16_t>(((lo >> 48) & 0x3FFFU) | 0x8000U);
  const uint64_t d5 = lo & 0xFFFFFFFFFFFFULL;
  char buf[40] = {};
  std::snprintf(buf, sizeof(buf), "%08x-%04x-%04x-%04x-%012llx", d1, d2, d3, d4,
                static_cast<unsigned long long>(d5));
  return std::string(buf, 36);
}

bool IsUncertainRpcFailure(const brpc::Controller* cntl,
                           pb::error::Errno mds_err) {
  if (cntl != nullptr && cntl->Failed()) {
    return true;
  }
  switch (mds_err) {
    case pb::error::ETIMEOUT:
    case pb::error::ESTORE_MAYBE_RETRY:
    case pb::error::ESERVICE_STOPPED:
    case pb::error::EREDIRECT:
    case pb::error::ENOT_CAN_CONNECTED:
      return true;
    default:
      return false;
  }
}

template <typename Req, typename Resp, typename CallFn, typename DoneFn>
void DispatchAsyncRpc(brpc::Channel* channel, butil::EndPoint ep,
                      uint32_t timeout_ms, std::unique_ptr<Req> req,
                      CallFn&& call_fn, DoneFn&& done_fn) {
  auto* cntl = new brpc::Controller();
  cntl->set_timeout_ms(static_cast<int64_t>(timeout_ms));
  cntl->set_max_retry(0);
  auto* resp = new Resp();
  auto* req_ptr = req.release();
  auto cb_holder =
      std::make_shared<std::decay_t<DoneFn>>(std::forward<DoneFn>(done_fn));

  google::protobuf::Closure* done = brpc::NewCallback(
      +[](brpc::Controller* c, Req* rq, Resp* rp, butil::EndPoint peer,
          std::shared_ptr<std::decay_t<DoneFn>> cb) {
        std::unique_ptr<brpc::Controller> c_guard(c);
        std::unique_ptr<Req> rq_guard(rq);
        std::unique_ptr<Resp> rp_guard(rp);
        if (c_guard->Failed()) {
          EnsureLingerOnEndpoint(peer, nullptr);
        }
        (*cb)(c_guard.get(), *rp_guard);
      },
      cntl, req_ptr, resp, ep, std::move(cb_holder));

  call_fn(channel, cntl, req_ptr, resp, done);
}

template <typename Req, typename Resp, typename CallFn>
int RunSyncRpc(brpc::Channel* channel, butil::EndPoint ep, uint32_t timeout_ms,
               Req* req, Resp* resp, CallFn&& call_fn) {
  brpc::Controller cntl;
  cntl.set_timeout_ms(static_cast<int64_t>(timeout_ms));
  cntl.set_max_retry(0);
  pb::mds::MDSService_Stub stub(channel);
  call_fn(&stub, &cntl, req, resp);
  EnsureLingerOnEndpoint(ep, nullptr);
  if (cntl.Failed()) {
    return -ETIMEDOUT;
  }
  if (resp->has_error() && resp->error().errcode() != pb::error::OK) {
    return DingoMdsAsyncAdapter::MapMdsErrno(resp->error().errcode());
  }
  return 0;
}

uint32_t NormalizeCreateFileMode(uint32_t mode) {
  if ((mode & S_IFMT) != 0) return mode;
  return S_IFREG | (mode & 07777U);
}

uint32_t NormalizeCreateDirMode(uint32_t mode) {
  if ((mode & S_IFMT) != 0) return mode;
  return S_IFDIR | (mode & 07777U);
}

int ToPosixFallocateMode(FallocateMode m) {
  switch (m) {
    case FallocateMode::kPunchHole:
      return FALLOC_FL_PUNCH_HOLE | FALLOC_FL_KEEP_SIZE;
    case FallocateMode::kZeroRange:
      return FALLOC_FL_ZERO_RANGE;
    case FallocateMode::kZeroRangeKeepSize:
      return FALLOC_FL_ZERO_RANGE | FALLOC_FL_KEEP_SIZE;
    case FallocateMode::kCollapseRange:
      return FALLOC_FL_COLLAPSE_RANGE;
  }
  return 0;
}

}  // namespace

int DingoMdsAsyncAdapter::MapMdsErrno(pb::error::Errno err) {
  switch (err) {
    case pb::error::OK:
      return 0;
    case pb::error::EILLEGAL_PARAMTETER:
      return -EINVAL;
    case pb::error::ENOT_SUPPORT:
    case pb::error::EQUOTA_ILLEGAL:
      return -ENOTSUP;
    case pb::error::ENOT_FOUND:
    case pb::error::EINODE_DELETED:
    case pb::error::EDELETED:
      return -ENOENT;
    case pb::error::EEXISTED:
      return -EEXIST;
    case pb::error::ENOT_EMPTY:
      return -ENOTEMPTY;
    case pb::error::ENOT_FILE:
      return -EISDIR;
    case pb::error::ENOT_SYMLINK:
      return -EINVAL;
    case pb::error::EOUT_OF_RANGE:
      return -EINVAL;
    case pb::error::ENO_DATA:
      return -ENODATA;
    case pb::error::EQUOTA_EXCEED:
      return -EDQUOT;
    case pb::error::ENO_PERMISSION:
      return -EACCES;
    case pb::error::EBUSYING:
    case pb::error::ELOCKED:
      return -EBUSY;
    case pb::error::ETIMEOUT:
    case pb::error::ENOT_CAN_CONNECTED:
      return -ETIMEDOUT;
    default:
      return -EIO;
  }
}

Attr DingoMdsAsyncAdapter::FromPbInode(const pb::mds::Inode& in) {
  Attr a{};
  a.ino = in.ino();
  switch (in.type()) {
    case pb::mds::DIRECTORY:
      a.type = FileType::kDir;
      break;
    case pb::mds::SYM_LINK:
      a.type = FileType::kSymlink;
      break;
    case pb::mds::FILE:
    default:
      a.type = FileType::kFile;
      break;
  }
  a.length = in.length();
  a.version = in.version();
  a.atime_ns = in.atime();
  a.mtime_ns = in.mtime();
  a.ctime_ns = in.ctime();
  a.mode = in.mode();
  a.uid = in.uid();
  a.gid = in.gid();
  a.nlink = in.nlink();
  return a;
}

DingoMdsAsyncAdapter::DingoMdsAsyncAdapter(Config cfg)
    : cfg_(std::move(cfg)), fs_id_(cfg_.fs_id) {
  if (cfg_.client_id.size() != 36) {
    cfg_.client_id = DeterministicUuid36(cfg_.client_id);
  }
  if (!cfg_.hostname.empty()) {
    hostname_ = cfg_.hostname;
  } else {
    char buf[256] = {};
    if (::gethostname(buf, sizeof(buf) - 1) == 0) {
      hostname_ = buf;
    } else {
      hostname_ = "localhost";
    }
  }
}

DingoMdsAsyncAdapter::~DingoMdsAsyncAdapter() { Stop(); }

void DingoMdsAsyncAdapter::AttachChunkEngine(ChunkEngine* engine) {
  chunk_engine_.store(engine, std::memory_order_release);
  if (engine != nullptr) {
    engine->SetSelfFenced(IsSelfFenced());
  }
}

int DingoMdsAsyncAdapter::Init() {
  if (initialized_.exchange(true, std::memory_order_acq_rel)) {
    return 0;
  }
  if (cfg_.mds_addrs.empty()) {
    initialized_.store(false, std::memory_order_release);
    return -EINVAL;
  }

  stopping_.store(false, std::memory_order_release);
  self_fenced_.store(false, std::memory_order_release);

  brpc::ChannelOptions ch_opts;
  ch_opts.connect_timeout_ms =
      static_cast<int32_t>(std::min<uint32_t>(cfg_.rpc_timeout_ms, 2000U));
  ch_opts.timeout_ms = static_cast<int32_t>(cfg_.rpc_timeout_ms);
  ch_opts.max_retry = 0;

  std::vector<std::shared_ptr<EndpointState>> built;
  for (const auto& addr : cfg_.mds_addrs) {
    butil::EndPoint ep;
    if (butil::str2endpoint(addr.c_str(), &ep) != 0) {
      LOG(ERROR) << "Invalid MDS address: " << addr;
      initialized_.store(false, std::memory_order_release);
      return -EINVAL;
    }
    auto st = std::make_shared<EndpointState>();
    st->ep = ep;
    if (InitRstBrpcChannel(&st->channel, ep, ch_opts, &st->preinserted) != 0) {
      LOG(ERROR) << "Failed to init brpc channel to MDS " << addr;
      if (st->preinserted) CleanupRstBrpcSocketMapEntry(ep);
      initialized_.store(false, std::memory_order_release);
      return -EIO;
    }
    built.push_back(std::move(st));
  }

  {
    std::lock_guard<std::mutex> lock(ep_mu_);
    endpoints_ = std::move(built);
  }

  if (fs_id_.load(std::memory_order_acquire) == 0 && !cfg_.fs_name.empty()) {
    pb::mds::FsInfo fs_info;
    const int grc = GetFsInfo(&fs_info);
    if (grc != 0) {
      LOG(ERROR) << "GetFsInfo failed during Init fs_name=" << cfg_.fs_name
                 << " rc=" << grc;
      Stop();
      return grc;
    }
  } else {
    const int erc = Echo("init");
    if (erc != 0) {
      LOG(ERROR) << "Initial MDS Echo failed rc=" << erc;
      Stop();
      return erc;
    }
  }

  if (cfg_.enable_heartbeat) {
    MdsLeaseMonitor::Config lcfg;
    lcfg.mds_offline_period_ms = cfg_.mds_offline_period_ms;
    lcfg.self_fence_ms = cfg_.self_fence_ms;
    lcfg.safety_margin_ms = cfg_.safety_margin_ms;
    lcfg.heartbeat_interval_ms = cfg_.heartbeat_interval_ms;
    lcfg.compacted_slice_ttl_ms = cfg_.compacted_slice_ttl_ms;
    lcfg.reconcile_extra_margin_ms = cfg_.reconcile_extra_margin_ms;
    lcfg.try_realtime_priority = cfg_.try_realtime_heartbeat;
    lcfg.pin_cpu = cfg_.heartbeat_pin_cpu;

    MdsLeaseMonitor::Hooks lhooks;
    lhooks.send_heartbeat =
        [this](const std::map<Ino, std::vector<std::string>>& sessions,
               MdsLeaseMonitor::HeartbeatDoneCb done) {
          SendHeartbeatAsync(sessions, std::move(done));
        };
    lhooks.on_self_fence = [this]() {
      self_fenced_.store(true, std::memory_order_release);
      if (auto* ce = chunk_engine_.load(std::memory_order_acquire)) {
        ce->SetSelfFenced(true);
      }
      ForceResetSockets();
      if (cfg_.on_self_fence) {
        cfg_.on_self_fence();
      }
    };
    lhooks.on_recover_check_taken_over = cfg_.on_recover_check_taken_over;
    lhooks.on_recover_invalidate_uncommitted = [this](bool taken_over) {
      if (auto* ce = chunk_engine_.load(std::memory_order_acquire)) {
        ce->MarkAllUncommittedLostEio();
      }
      if (cfg_.on_recover_invalidate_uncommitted) {
        cfg_.on_recover_invalidate_uncommitted(taken_over);
      }
    };
    lhooks.on_recover_alloc_fresh_range = [this]() -> int {
      if (cfg_.on_recover_alloc_fresh_range) {
        return cfg_.on_recover_alloc_fresh_range();
      }
      SliceId base = 0;
      const int arc = AllocSliceIdWithBypassForRecovery(64, &base);
      (void)base;
      return arc;
    };
    lhooks.on_recover_complete = [this](bool taken_over) {
      self_fenced_.store(false, std::memory_order_release);
      if (auto* ce = chunk_engine_.load(std::memory_order_acquire)) {
        ce->SetSelfFenced(false);
      }
      if (cfg_.on_recover_complete) {
        cfg_.on_recover_complete(taken_over);
      }
    };

    lease_monitor_ = std::make_unique<MdsLeaseMonitor>(lcfg, std::move(lhooks));
    const int lrc = lease_monitor_->Start();
    if (lrc != 0) {
      LOG(ERROR) << "MdsLeaseMonitor::Start failed rc=" << lrc;
      Stop();
      return lrc;
    }
  }

  return 0;
}

void DingoMdsAsyncAdapter::Stop() {
  stopping_.store(true, std::memory_order_release);
  if (lease_monitor_) {
    lease_monitor_->Stop();
    lease_monitor_.reset();
  }
  std::vector<std::shared_ptr<EndpointState>> old;
  {
    std::lock_guard<std::mutex> lock(ep_mu_);
    old = std::move(endpoints_);
  }
  for (const auto& st : old) {
    if (st->preinserted) {
      CleanupRstBrpcSocketMapEntry(st->ep);
    }
  }
  initialized_.store(false, std::memory_order_release);
}

std::shared_ptr<DingoMdsAsyncAdapter::EndpointState>
DingoMdsAsyncAdapter::PickEndpoint(size_t idx) const {
  std::lock_guard<std::mutex> lock(ep_mu_);
  if (endpoints_.empty()) return nullptr;
  return endpoints_[idx % endpoints_.size()];
}

void DingoMdsAsyncAdapter::FillReqMeta(pb::mds::RequestInfo* info,
                                       pb::mds::Context* ctx,
                                       uint32_t retry_times) {
  if (info != nullptr) {
    const uint64_t seq = seq_gen_.fetch_add(1, std::memory_order_relaxed);
    info->set_request_id(cfg_.client_id + "-" + std::to_string(seq));
    info->set_timeout_ms(cfg_.rpc_timeout_ms);
    info->set_retry_times(retry_times);
  }
  if (ctx != nullptr) {
    ctx->set_epoch(partition_epoch_.load(std::memory_order_acquire));
    ctx->set_client_id(cfg_.client_id);
  }
}

std::string DingoMdsAsyncAdapter::MakeSessionIdStr(uint64_t session_id) const {
  return DeterministicUuid36(cfg_.client_id + ":" + std::to_string(session_id));
}

bool DingoMdsAsyncAdapter::VerifySocketLingerEnabled() const {
  auto ep = PickEndpoint();
  if (!ep) return false;
  bool verified = false;
  (void)EnsureLingerOnEndpoint(ep->ep, &verified);
  return verified;
}

size_t DingoMdsAsyncAdapter::ForceResetSockets() {
  std::vector<butil::EndPoint> eps;
  {
    std::lock_guard<std::mutex> lock(ep_mu_);
    eps.reserve(endpoints_.size());
    for (const auto& st : endpoints_) {
      eps.push_back(st->ep);
    }
  }
  return ForceResetMdsSockets(eps);
}

void DingoMdsAsyncAdapter::TriggerSelfFenceForTest() {
  if (lease_monitor_) {
    lease_monitor_->TriggerSelfFenceNow();
  } else {
    self_fenced_.store(true, std::memory_order_release);
    if (auto* ce = chunk_engine_.load(std::memory_order_acquire)) {
      ce->SetSelfFenced(true);
    }
    ForceResetSockets();
  }
}

int DingoMdsAsyncAdapter::Echo(const std::string& msg) {
  auto ep = PickEndpoint();
  if (!ep) return -EINVAL;
  pb::mds::EchoRequest req;
  pb::mds::EchoResponse resp;
  FillReqMeta(req.mutable_info(), req.mutable_context(), 0);
  req.set_message(msg);
  return RunSyncRpc(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, &req, &resp,
      [](pb::mds::MDSService_Stub* stub, brpc::Controller* cntl,
         pb::mds::EchoRequest* rq, pb::mds::EchoResponse* rp) {
        stub->Echo(cntl, rq, rp, nullptr);
      });
}

int DingoMdsAsyncAdapter::GetFsInfo(pb::mds::FsInfo* out_fs_info) {
  auto ep = PickEndpoint();
  if (!ep) return -EINVAL;
  pb::mds::GetFsInfoRequest req;
  pb::mds::GetFsInfoResponse resp;
  FillReqMeta(req.mutable_info(), req.mutable_context(), 0);
  const uint32_t cur_fs = fs_id_.load(std::memory_order_acquire);
  if (cur_fs != 0) {
    req.set_fs_id(cur_fs);
  } else {
    req.set_fs_name(cfg_.fs_name);
  }
  const int rc = RunSyncRpc(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, &req, &resp,
      [](pb::mds::MDSService_Stub* stub, brpc::Controller* cntl,
         pb::mds::GetFsInfoRequest* rq, pb::mds::GetFsInfoResponse* rp) {
        stub->GetFsInfo(cntl, rq, rp, nullptr);
      });
  if (rc == 0) {
    fs_id_.store(resp.fs_info().fs_id(), std::memory_order_release);
    partition_epoch_.store(resp.fs_info().partition_policy().epoch(),
                           std::memory_order_release);
    if (out_fs_info != nullptr) {
      *out_fs_info = resp.fs_info();
    }
  }
  return rc;
}

int DingoMdsAsyncAdapter::MountFs() {
  auto ep = PickEndpoint();
  if (!ep) return -EINVAL;
  pb::mds::MountFsRequest req;
  pb::mds::MountFsResponse resp;
  FillReqMeta(req.mutable_info(), req.mutable_context(), 0);
  req.set_fs_name(cfg_.fs_name);
  auto* mp = req.mutable_mount_point();
  mp->set_client_id(cfg_.client_id);
  mp->set_hostname(hostname_);
  mp->set_ip("127.0.0.1");
  mp->set_port(cfg_.client_port);
  mp->set_path(cfg_.mountpoint);
  mp->set_cto(true);
  return RunSyncRpc(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, &req, &resp,
      [](pb::mds::MDSService_Stub* stub, brpc::Controller* cntl,
         pb::mds::MountFsRequest* rq, pb::mds::MountFsResponse* rp) {
        stub->MountFs(cntl, rq, rp, nullptr);
      });
}

int DingoMdsAsyncAdapter::UmountFs() {
  auto ep = PickEndpoint();
  if (!ep) return -EINVAL;
  pb::mds::UmountFsRequest req;
  pb::mds::UmountFsResponse resp;
  FillReqMeta(req.mutable_info(), req.mutable_context(), 0);
  req.set_fs_name(cfg_.fs_name);
  req.set_client_id(cfg_.client_id);
  return RunSyncRpc(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, &req, &resp,
      [](pb::mds::MDSService_Stub* stub, brpc::Controller* cntl,
         pb::mds::UmountFsRequest* rq, pb::mds::UmountFsResponse* rp) {
        stub->UmountFs(cntl, rq, rp, nullptr);
      });
}

void DingoMdsAsyncAdapter::SendHeartbeatAsync(
    const std::map<Ino, std::vector<std::string>>& sessions,
    MdsLeaseMonitor::HeartbeatDoneCb done) {
  auto ep = PickEndpoint();
  if (!ep || stopping_.load(std::memory_order_acquire)) {
    done(-EIO, 0);
    return;
  }
  auto req = std::make_unique<pb::mds::HeartbeatRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), 0);
  req->set_role(pb::mds::ROLE_CLIENT);
  auto* ci = req->mutable_client();
  ci->set_fs_id(fs_id_.load(std::memory_order_acquire));
  auto* cl = ci->mutable_client();
  cl->set_id(cfg_.client_id);
  cl->set_hostname(hostname_);
  cl->set_port(cfg_.client_port);
  cl->set_mountpoint(cfg_.mountpoint);
  cl->set_fs_name(cfg_.fs_name);
  cl->set_ip("127.0.0.1");

  for (const auto& [ino, sids] : sessions) {
    auto* fsess = ci->add_file_sessions();
    fsess->set_ino(ino);
    for (const auto& sid : sids) {
      fsess->add_session_ids(sid);
    }
  }

  DispatchAsyncRpc<pb::mds::HeartbeatRequest, pb::mds::HeartbeatResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::HeartbeatRequest* rq,
         pb::mds::HeartbeatResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.Heartbeat(c, rq, rp, d);
      },
      [done = std::move(done)](brpc::Controller* cntl,
                               const pb::mds::HeartbeatResponse& resp) {
        if (cntl->Failed()) {
          done(-ETIMEDOUT, 0);
          return;
        }
        if (resp.has_error() && resp.error().errcode() != pb::error::OK) {
          done(MapMdsErrno(resp.error().errcode()), 0);
          return;
        }
        const uint64_t ver =
            resp.has_client() ? resp.client().last_fs_version() : 0;
        done(0, ver);
      });
}

void DingoMdsAsyncAdapter::RefreshEpochAsync(std::function<void()> done) {
  auto ep = PickEndpoint();
  if (!ep) {
    done();
    return;
  }
  auto req = std::make_unique<pb::mds::GetFsInfoRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), 0);
  const uint32_t cur_fs = fs_id_.load(std::memory_order_acquire);
  if (cur_fs != 0) {
    req->set_fs_id(cur_fs);
  } else {
    req->set_fs_name(cfg_.fs_name);
  }
  DispatchAsyncRpc<pb::mds::GetFsInfoRequest, pb::mds::GetFsInfoResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::GetFsInfoRequest* rq,
         pb::mds::GetFsInfoResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.GetFsInfo(c, rq, rp, d);
      },
      [this, done = std::move(done)](brpc::Controller* cntl,
                                     const pb::mds::GetFsInfoResponse& resp) {
        if (!cntl->Failed() &&
            (!resp.has_error() || resp.error().errcode() == pb::error::OK)) {
          fs_id_.store(resp.fs_info().fs_id(), std::memory_order_release);
          partition_epoch_.store(resp.fs_info().partition_policy().epoch(),
                                 std::memory_order_release);
        }
        done();
      });
}

void DingoMdsAsyncAdapter::AcquireCreateSlot(Ino parent,
                                               const std::string& name,
                                               std::function<void()> run) {
  std::function<void()> to_run;
  {
    std::lock_guard<std::mutex> lock(create_mu_);
    auto& q = create_queues_[{parent, name}];
    if (!q.active) {
      q.active = true;
      to_run = std::move(run);
    } else {
      q.waiters.push_back(std::move(run));
    }
  }
  if (to_run) {
    to_run();
  }
}

void DingoMdsAsyncAdapter::ReleaseCreateSlot(Ino parent,
                                               const std::string& name) {
  std::function<void()> next;
  {
    std::lock_guard<std::mutex> lock(create_mu_);
    auto it = create_queues_.find({parent, name});
    if (it == create_queues_.end()) return;
    if (!it->second.waiters.empty()) {
      next = std::move(it->second.waiters.front());
      it->second.waiters.pop_front();
    } else {
      create_queues_.erase(it);
    }
  }
  if (next) {
    next();
  }
}

void DingoMdsAsyncAdapter::CreateFile(Ino, uint64_t, MetaAttrCb cb) {
  // Real MDS allocates inode IDs inside MkNod; synthetic ino seeding is only
  // used by MemoryAsyncMeta unit tests.
  cb(-ENOTSUP, Attr{});
}

void DingoMdsAsyncAdapter::GetAttr(Ino ino, MetaAttrCb cb) {
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL, Attr{});
    return;
  }
  auto req = std::make_unique<pb::mds::GetAttrRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), 0);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_ino(ino);
  req->set_reason("sn_getattr");

  DispatchAsyncRpc<pb::mds::GetAttrRequest, pb::mds::GetAttrResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::GetAttrRequest* rq,
         pb::mds::GetAttrResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.GetAttr(c, rq, rp, d);
      },
      [this, ino, cb = std::move(cb)](brpc::Controller* cntl,
                                      const pb::mds::GetAttrResponse& resp) {
        if (cntl->Failed()) {
          cb(-ETIMEDOUT, Attr{});
          return;
        }
        if (resp.has_error() && resp.error().errcode() != pb::error::OK) {
          cb(MapMdsErrno(resp.error().errcode()), Attr{});
          return;
        }
        Attr attr = FromPbInode(resp.inode());
        {
          std::lock_guard<std::mutex> lock(len_mu_);
          known_lengths_[ino] = attr.length;
        }
        cb(0, attr);
      });
}

void DingoMdsAsyncAdapter::AllocSliceId(uint32_t count, MetaAllocSliceCb cb) {
  DoAllocSliceId(count, /*bypass_fence=*/false, std::move(cb));
}

int DingoMdsAsyncAdapter::AllocSliceIdWithBypassForRecovery(
    uint32_t count, SliceId* out_base) {
  std::latch done(1);
  int out_rc = -EIO;
  SliceId base = 0;
  DoAllocSliceId(count, /*bypass_fence=*/true,
                 [&](int rc, SliceId b, uint32_t) {
                   out_rc = rc;
                   base = b;
                   done.count_down();
                 });
  done.wait();
  if (out_base != nullptr) *out_base = base;
  return out_rc;
}

void DingoMdsAsyncAdapter::DoAllocSliceId(uint32_t count, bool bypass_fence,
                                          MetaAllocSliceCb cb) {
  if (!bypass_fence && IsSelfFenced()) {
    cb(-EIO, 0, 0);
    return;
  }
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL, 0, 0);
    return;
  }
  auto req = std::make_unique<pb::mds::AllocSliceIdRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), 0);
  req->set_alloc_num(count);
  req->set_min_slice_id(
      last_allocated_slice_id_.load(std::memory_order_acquire));

  DispatchAsyncRpc<pb::mds::AllocSliceIdRequest, pb::mds::AllocSliceIdResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c,
         pb::mds::AllocSliceIdRequest* rq, pb::mds::AllocSliceIdResponse* rp,
         google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.AllocSliceId(c, rq, rp, d);
      },
      [this, count, cb = std::move(cb)](
          brpc::Controller* cntl, const pb::mds::AllocSliceIdResponse& resp) {
        if (cntl->Failed()) {
          cb(-ETIMEDOUT, 0, 0);
          return;
        }
        if (resp.has_error() && resp.error().errcode() != pb::error::OK) {
          cb(MapMdsErrno(resp.error().errcode()), 0, 0);
          return;
        }
        const SliceId base = resp.slice_id();
        const SliceId hi = base + count;
        uint64_t prev =
            last_allocated_slice_id_.load(std::memory_order_acquire);
        while (hi > prev && !last_allocated_slice_id_.compare_exchange_weak(
                                prev, hi, std::memory_order_acq_rel)) {
        }
        cb(0, base, count);
      });
}

void DingoMdsAsyncAdapter::ReadSlice(Ino ino, ChunkIdx chunk_idx,
                                     uint64_t expected_version,
                                     bool bypass_version_cache,
                                     MetaReadSliceCb cb) {
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL, 0, {}, {});
    return;
  }
  auto req = std::make_unique<pb::mds::ReadSliceRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), 0);
  req->mutable_context()->set_is_bypass_cache(bypass_version_cache);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_ino(ino);
  auto* desc = req->add_chunk_descriptors();
  desc->set_index(static_cast<uint32_t>(chunk_idx));
  desc->set_version(bypass_version_cache ? 0 : expected_version);

  DispatchAsyncRpc<pb::mds::ReadSliceRequest, pb::mds::ReadSliceResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::ReadSliceRequest* rq,
         pb::mds::ReadSliceResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.ReadSlice(c, rq, rp, d);
      },
      [chunk_idx, cb = std::move(cb)](brpc::Controller* cntl,
                                      const pb::mds::ReadSliceResponse& resp) {
        if (cntl->Failed()) {
          cb(-ETIMEDOUT, 0, {}, {});
          return;
        }
        if (resp.has_error() && resp.error().errcode() != pb::error::OK) {
          cb(MapMdsErrno(resp.error().errcode()), 0, {}, {});
          return;
        }
        uint64_t ver = 0;
        std::vector<Slice> slices;
        std::vector<SliceId> compacted;
        for (const auto& ch : resp.chunks()) {
          if (ch.index() != chunk_idx && resp.chunks_size() > 1) continue;
          ver = ch.version();
          slices.reserve(ch.slices_size());
          for (const auto& s : ch.slices()) {
            Slice out;
            out.id = s.id();
            out.pos = s.pos();
            out.size = s.size();
            out.off = s.off();
            out.len = s.len();
            out.is_zero = (s.id() == 0);
            slices.push_back(out);
          }
          for (const auto& comp : ch.compacted_slices()) {
            for (uint64_t cid : comp.slice_ids()) {
              compacted.push_back(cid);
            }
          }
          break;
        }
        cb(0, ver, slices, compacted);
      });
}

void DingoMdsAsyncAdapter::WriteSlice(Ino ino, ChunkIdx chunk_idx,
                                      const std::vector<Slice>& delta_slices,
                                      MetaWriteSliceCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO, 0, 0);
    return;
  }
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL, 0, 0);
    return;
  }

  auto req = std::make_unique<pb::mds::WriteSliceRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), 0);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_ino(ino);

  auto* ds = req->add_delta_slices();
  ds->set_chunk_index(chunk_idx);
  ds->set_curr_version(0);
  for (const auto& s : delta_slices) {
    auto* ps = ds->add_slices();
    ps->set_id(s.is_zero ? 0 : s.id);
    ps->set_pos(s.pos);
    ps->set_size(s.size);
    ps->set_off(s.off);
    ps->set_len(s.len);
  }

  DispatchAsyncRpc<pb::mds::WriteSliceRequest, pb::mds::WriteSliceResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::WriteSliceRequest* rq,
         pb::mds::WriteSliceResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.WriteSlice(c, rq, rp, d);
      },
      [this, ino, chunk_idx, cb = std::move(cb)](
          brpc::Controller* cntl, const pb::mds::WriteSliceResponse& resp) {
        const pb::error::Errno err =
            resp.has_error() ? resp.error().errcode() : pb::error::OK;
        if (IsUncertainRpcFailure(cntl, err)) {
          // Return -ETIMEDOUT so ChunkEngine drives §5.4 60s/120s retry +
          // ReadSlice arbitration without Layer-1 punching past 120s.
          cb(-ETIMEDOUT, 0, 0);
          return;
        }
        if (err != pb::error::OK) {
          cb(MapMdsErrno(err), 0, 0);
          return;
        }
        uint64_t ver = 0;
        for (const auto& ch : resp.chunks()) {
          if (ch.index() == chunk_idx || resp.chunks_size() == 1) {
            ver = ch.version();
            break;
          }
        }
        const uint64_t new_len = resp.inode().length();
        {
          std::lock_guard<std::mutex> lock(len_mu_);
          known_lengths_[ino] = new_len;
        }
        cb(0, ver, new_len);
      });
}

void DingoMdsAsyncAdapter::FlushFile(Ino ino, uint64_t length, MetaAttrCb cb) {
  DoFlushOrRollback(ino, length, /*is_rollback=*/false, 0, 0, std::move(cb));
}

void DingoMdsAsyncAdapter::RollbackFile(Ino ino, uint64_t length,
                                        MetaAttrCb cb) {
  uint64_t last_w = length;
  {
    std::lock_guard<std::mutex> lock(len_mu_);
    auto it = known_lengths_.find(ino);
    if (it != known_lengths_.end()) {
      last_w = std::max(last_w, it->second);
    }
  }
  DoFlushOrRollback(ino, length, /*is_rollback=*/true, last_w, 0,
                    std::move(cb));
}

void DingoMdsAsyncAdapter::DoFlushOrRollback(Ino ino, uint64_t length,
                                             bool is_rollback,
                                             uint64_t prev_write_len,
                                             uint32_t attempt, MetaAttrCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO, Attr{});
    return;
  }
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL, Attr{});
    return;
  }

  if (!is_rollback) {
    auto req = std::make_unique<pb::mds::FlushFileRequest>();
    FillReqMeta(req->mutable_info(), req->mutable_context(), attempt);
    req->set_fs_id(fs_id_.load(std::memory_order_acquire));
    req->set_ino(ino);
    req->set_length(length);

    DispatchAsyncRpc<pb::mds::FlushFileRequest, pb::mds::FlushFileResponse>(
        &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
        [](brpc::Channel* ch, brpc::Controller* c,
           pb::mds::FlushFileRequest* rq, pb::mds::FlushFileResponse* rp,
           google::protobuf::Closure* d) {
          pb::mds::MDSService_Stub stub(ch);
          stub.FlushFile(c, rq, rp, d);
        },
        [this, ino, length, attempt, cb = std::move(cb)](
            brpc::Controller* cntl,
            const pb::mds::FlushFileResponse& resp) mutable {
          const pb::error::Errno err =
              resp.has_error() ? resp.error().errcode() : pb::error::OK;
          if (IsUncertainRpcFailure(cntl, err) &&
              attempt < cfg_.max_uncertain_retries && !IsSelfFenced()) {
            DoFlushOrRollback(ino, length, false, 0, attempt + 1,
                              std::move(cb));
            return;
          }
          if (cntl->Failed()) {
            cb(-ETIMEDOUT, Attr{});
            return;
          }
          if (err != pb::error::OK) {
            cb(MapMdsErrno(err), Attr{});
            return;
          }
          Attr a = FromPbInode(resp.inode());
          {
            std::lock_guard<std::mutex> lock(len_mu_);
            known_lengths_[ino] = a.length;
          }
          cb(0, a);
        });
  } else {
    auto req = std::make_unique<pb::mds::RollbackFileRequest>();
    FillReqMeta(req->mutable_info(), req->mutable_context(), attempt);
    req->set_fs_id(fs_id_.load(std::memory_order_acquire));
    req->set_ino(ino);
    req->set_last_write_length(prev_write_len);
    req->set_rollback_to_length(length);

    DispatchAsyncRpc<pb::mds::RollbackFileRequest,
                     pb::mds::RollbackFileResponse>(
        &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
        [](brpc::Channel* ch, brpc::Controller* c,
           pb::mds::RollbackFileRequest* rq, pb::mds::RollbackFileResponse* rp,
           google::protobuf::Closure* d) {
          pb::mds::MDSService_Stub stub(ch);
          stub.RollbackFile(c, rq, rp, d);
        },
        [this, ino, length, prev_write_len, attempt, cb = std::move(cb)](
            brpc::Controller* cntl,
            const pb::mds::RollbackFileResponse& resp) mutable {
          const pb::error::Errno err =
              resp.has_error() ? resp.error().errcode() : pb::error::OK;
          if (IsUncertainRpcFailure(cntl, err) &&
              attempt < cfg_.max_uncertain_retries && !IsSelfFenced()) {
            DoFlushOrRollback(ino, length, true, prev_write_len, attempt + 1,
                              std::move(cb));
            return;
          }
          if (cntl->Failed()) {
            cb(-ETIMEDOUT, Attr{});
            return;
          }
          if (err != pb::error::OK) {
            cb(MapMdsErrno(err), Attr{});
            return;
          }
          Attr a = FromPbInode(resp.inode());
          {
            std::lock_guard<std::mutex> lock(len_mu_);
            known_lengths_[ino] = a.length;
          }
          cb(0, a);
        });
  }
}

void DingoMdsAsyncAdapter::SetAttrSize(Ino ino, uint64_t new_size,
                                       MetaAttrCb cb) {
  SetAttrReq req;
  req.has_size = true;
  req.size = new_size;
  SetAttr(ino, req, std::move(cb));
}

void DingoMdsAsyncAdapter::SetAttr(Ino ino, const SetAttrReq& req,
                                   MetaAttrCb cb) {
  DoSetAttrAttempt(ino, req, 0, std::move(cb));
}

void DingoMdsAsyncAdapter::DoSetAttrAttempt(Ino ino, SetAttrReq sreq,
                                            uint32_t attempt, MetaAttrCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO, Attr{});
    return;
  }
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL, Attr{});
    return;
  }

  auto req = std::make_unique<pb::mds::SetAttrRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), attempt);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_ino(ino);

  uint32_t to_set = 0;
  if (sreq.has_mode) {
    req->set_mode(sreq.mode);
    to_set |= kMdsSetAttrMode;
  }
  if (sreq.has_uid) {
    req->set_uid(sreq.uid);
    to_set |= kMdsSetAttrUid;
  }
  if (sreq.has_gid) {
    req->set_gid(sreq.gid);
    to_set |= kMdsSetAttrGid;
  }
  if (sreq.has_size) {
    req->set_length(sreq.size);
    to_set |= kMdsSetAttrSize;
  }
  if (sreq.has_atime) {
    req->set_atime(sreq.atime_ns);
    to_set |= kMdsSetAttrAtime;
  }
  if (sreq.has_mtime) {
    req->set_mtime(sreq.mtime_ns);
    to_set |= kMdsSetAttrMtime;
  }
  req->set_ctime(WallNowNs());
  to_set |= kMdsSetAttrCtime;
  req->set_to_set(to_set);

  DispatchAsyncRpc<pb::mds::SetAttrRequest, pb::mds::SetAttrResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::SetAttrRequest* rq,
         pb::mds::SetAttrResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.SetAttr(c, rq, rp, d);
      },
      [this, ino, sreq, attempt, cb = std::move(cb)](
          brpc::Controller* cntl, const pb::mds::SetAttrResponse& resp) mutable {
        const pb::error::Errno err =
            resp.has_error() ? resp.error().errcode() : pb::error::OK;
        // E2: SetAttr(size) and attribute overwrites use absolute values and are
        // safe to retry on uncertain outcomes under fence isolation.
        if (IsUncertainRpcFailure(cntl, err) &&
            attempt < cfg_.max_uncertain_retries && !IsSelfFenced()) {
          DoSetAttrAttempt(ino, sreq, attempt + 1, std::move(cb));
          return;
        }
        if (cntl->Failed()) {
          cb(-ETIMEDOUT, Attr{});
          return;
        }
        if (err != pb::error::OK) {
          cb(MapMdsErrno(err), Attr{});
          return;
        }
        Attr a = FromPbInode(resp.inode());
        {
          std::lock_guard<std::mutex> lock(len_mu_);
          known_lengths_[ino] = a.length;
        }
        cb(0, a);
      });
}

void DingoMdsAsyncAdapter::Fallocate(Ino ino, FallocateMode mode, uint64_t off,
                                     uint64_t len, MetaAttrCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO, Attr{});
    return;
  }
  if (mode != FallocateMode::kCollapseRange) {
    DoFallocateSimple(ino, mode, off, len, 0, std::move(cb));
    return;
  }

  // E2: COLLAPSE_RANGE is NOT idempotent! Capture old_len first; on uncertain
  // outcome, NEVER retry—arbitrate strictly via GetAttr(length == old_len-len).
  GetAttr(ino, [this, ino, off, len, cb = std::move(cb)](
                   int grc, const Attr& before) mutable {
    if (grc != 0) {
      cb(grc, Attr{});
      return;
    }
    const uint64_t old_len = before.length;
    auto ep = PickEndpoint();
    if (!ep) {
      cb(-EINVAL, Attr{});
      return;
    }
    if (IsSelfFenced()) {
      cb(-EIO, Attr{});
      return;
    }
    auto req = std::make_unique<pb::mds::FallocateRequest>();
    FillReqMeta(req->mutable_info(), req->mutable_context(), 0);
    req->set_fs_id(fs_id_.load(std::memory_order_acquire));
    req->set_ino(ino);
    req->set_mode(ToPosixFallocateMode(FallocateMode::kCollapseRange));
    req->set_offset(off);
    req->set_len(len);

    DispatchAsyncRpc<pb::mds::FallocateRequest, pb::mds::FallocateResponse>(
        &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
        [](brpc::Channel* ch, brpc::Controller* c,
           pb::mds::FallocateRequest* rq, pb::mds::FallocateResponse* rp,
           google::protobuf::Closure* d) {
          pb::mds::MDSService_Stub stub(ch);
          stub.Fallocate(c, rq, rp, d);
        },
        [this, ino, len, old_len, cb = std::move(cb)](
            brpc::Controller* cntl,
            const pb::mds::FallocateResponse& resp) mutable {
          const pb::error::Errno err =
              resp.has_error() ? resp.error().errcode() : pb::error::OK;
          if (IsUncertainRpcFailure(cntl, err)) {
            GetAttr(ino, [old_len, len, cb = std::move(cb)](
                             int arc, const Attr& after) {
              if (arc == 0 && old_len >= len && after.length == old_len - len) {
                cb(0, after);
              } else {
                cb(-EIO, Attr{});
              }
            });
            return;
          }
          if (err != pb::error::OK) {
            cb(MapMdsErrno(err), Attr{});
            return;
          }
          Attr a = FromPbInode(resp.inode());
          {
            std::lock_guard<std::mutex> lock(len_mu_);
            known_lengths_[ino] = a.length;
          }
          cb(0, a);
        });
  });
}

void DingoMdsAsyncAdapter::DoFallocateSimple(Ino ino, FallocateMode mode,
                                             uint64_t off, uint64_t len,
                                             uint32_t attempt, MetaAttrCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO, Attr{});
    return;
  }
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL, Attr{});
    return;
  }
  auto req = std::make_unique<pb::mds::FallocateRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), attempt);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_ino(ino);
  req->set_mode(ToPosixFallocateMode(mode));
  req->set_offset(off);
  req->set_len(len);

  DispatchAsyncRpc<pb::mds::FallocateRequest, pb::mds::FallocateResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::FallocateRequest* rq,
         pb::mds::FallocateResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.Fallocate(c, rq, rp, d);
      },
      [this, ino, mode, off, len, attempt, cb = std::move(cb)](
          brpc::Controller* cntl,
          const pb::mds::FallocateResponse& resp) mutable {
        const pb::error::Errno err =
            resp.has_error() ? resp.error().errcode() : pb::error::OK;
        // E2: PUNCH_HOLE and ZERO_RANGE are idempotent (append zero slices).
        if (IsUncertainRpcFailure(cntl, err) &&
            attempt < cfg_.max_uncertain_retries && !IsSelfFenced()) {
          DoFallocateSimple(ino, mode, off, len, attempt + 1, std::move(cb));
          return;
        }
        if (cntl->Failed()) {
          cb(-ETIMEDOUT, Attr{});
          return;
        }
        if (err != pb::error::OK) {
          cb(MapMdsErrno(err), Attr{});
          return;
        }
        Attr a = FromPbInode(resp.inode());
        {
          std::lock_guard<std::mutex> lock(len_mu_);
          known_lengths_[ino] = a.length;
        }
        cb(0, a);
      });
}

void DingoMdsAsyncAdapter::Lookup(Ino parent, const std::string& name,
                                  MetaAttrCb cb) {
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL, Attr{});
    return;
  }
  auto req = std::make_unique<pb::mds::LookupRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), 0);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_parent(parent);
  req->set_name(name);

  DispatchAsyncRpc<pb::mds::LookupRequest, pb::mds::LookupResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::LookupRequest* rq,
         pb::mds::LookupResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.Lookup(c, rq, rp, d);
      },
      [this, cb = std::move(cb)](brpc::Controller* cntl,
                                 const pb::mds::LookupResponse& resp) {
        if (cntl->Failed()) {
          cb(-ETIMEDOUT, Attr{});
          return;
        }
        if (resp.has_error() && resp.error().errcode() != pb::error::OK) {
          cb(MapMdsErrno(resp.error().errcode()), Attr{});
          return;
        }
        Attr a = FromPbInode(resp.inode());
        {
          std::lock_guard<std::mutex> lock(len_mu_);
          known_lengths_[a.ino] = a.length;
        }
        cb(0, a);
      });
}

void DingoMdsAsyncAdapter::CreateNode(Ino parent, const std::string& name,
                                      uint32_t mode, uint32_t uid, uint32_t gid,
                                      bool excl, MetaAttrCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO, Attr{});
    return;
  }
  if (name.size() > 255) {
    cb(-ENAMETOOLONG, Attr{});
    return;
  }
  AcquireCreateSlot(parent, name,
                    [this, parent, name, mode, uid, gid, excl,
                     cb = std::move(cb)]() mutable {
                      const uint64_t t0 = WallNowNs();
                      DoCreateNodeAttempt(parent, std::move(name), mode, uid,
                                          gid, excl, t0, 0, true,
                                          std::move(cb));
                    });
}

void DingoMdsAsyncAdapter::DoCreateNodeAttempt(
    Ino parent, std::string name, uint32_t mode, uint32_t uid, uint32_t gid,
    bool excl, uint64_t t0_ns, uint32_t attempt, bool release_slot,
    MetaAttrCb cb) {
  auto finish = [this, parent, name, release_slot,
                 cb = std::move(cb)](int rc, const Attr& a) {
    if (release_slot) ReleaseCreateSlot(parent, name);
    cb(rc, a);
  };
  if (IsSelfFenced()) {
    finish(-EIO, Attr{});
    return;
  }
  auto ep = PickEndpoint();
  if (!ep) {
    finish(-EINVAL, Attr{});
    return;
  }

  const uint32_t norm_mode = NormalizeCreateFileMode(mode);
  auto req = std::make_unique<pb::mds::MkNodRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), attempt);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_parent(parent);
  req->set_name(name);
  req->set_mode(norm_mode);
  req->set_uid(uid);
  req->set_gid(gid);
  req->set_rdev(0);
  req->set_length(0);
  req->set_flag(excl ? (O_CREAT | O_EXCL) : O_CREAT);

  DispatchAsyncRpc<pb::mds::MkNodRequest, pb::mds::MkNodResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::MkNodRequest* rq,
         pb::mds::MkNodResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.MkNod(c, rq, rp, d);
      },
      [this, parent, name, mode, norm_mode, uid, gid, excl, t0_ns, attempt,
       finish = std::move(finish)](brpc::Controller* cntl,
                                   const pb::mds::MkNodResponse& resp) mutable {
        const pb::error::Errno err =
            resp.has_error() ? resp.error().errcode() : pb::error::OK;
        const bool uncertain = IsUncertainRpcFailure(cntl, err);
        const bool eexist_after_retry =
            (attempt > 0 && err == pb::error::EEXISTED);

        if ((uncertain || eexist_after_retry) &&
            attempt < cfg_.max_uncertain_retries && !IsSelfFenced()) {
          Lookup(
              parent, name,
              [this, parent, name, mode, norm_mode, uid, gid, excl, t0_ns,
               attempt, finish = std::move(finish)](int lrc,
                                                    const Attr& got) mutable {
                if (lrc == 0) {
                  const uint64_t skew_ns = cfg_.clock_skew_ms * 1000000ULL;
                  const uint64_t lo = t0_ns > skew_ns ? (t0_ns - skew_ns) : 0;
                  const uint64_t hi = WallNowNs() + skew_ns;
                  const bool match =
                      got.type == FileType::kFile && got.uid == uid &&
                      got.gid == gid &&
                      (got.mode & 07777U) == (norm_mode & 07777U) &&
                      got.ctime_ns >= lo && got.ctime_ns <= hi;
                  if (match) {
                    finish(0, got);
                  } else {
                    finish(-EEXIST, Attr{});
                  }
                  return;
                }
                if (lrc == -ENOENT) {
                  DoCreateNodeAttempt(parent, name, mode, uid, gid, excl,
                                      t0_ns, attempt + 1, false,
                                      [finish = std::move(finish)](
                                          int r2, const Attr& a2) mutable {
                                        finish(r2, a2);
                                      });
                  return;
                }
                finish(lrc, Attr{});
              });
          return;
        }
        if (cntl->Failed()) {
          finish(-ETIMEDOUT, Attr{});
          return;
        }
        if (err != pb::error::OK) {
          finish(MapMdsErrno(err), Attr{});
          return;
        }
        Attr a = FromPbInode(resp.inode());
        {
          std::lock_guard<std::mutex> lock(len_mu_);
          known_lengths_[a.ino] = a.length;
        }
        finish(0, a);
      });
}

void DingoMdsAsyncAdapter::Mkdir(Ino parent, const std::string& name,
                                 uint32_t mode, uint32_t uid, uint32_t gid,
                                 MetaAttrCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO, Attr{});
    return;
  }
  if (name.size() > 255) {
    cb(-ENAMETOOLONG, Attr{});
    return;
  }
  AcquireCreateSlot(parent, name,
                    [this, parent, name, mode, uid, gid,
                     cb = std::move(cb)]() mutable {
                      const uint64_t t0 = WallNowNs();
                      DoMkdirAttempt(parent, std::move(name), mode, uid, gid,
                                     t0, 0, true, std::move(cb));
                    });
}

void DingoMdsAsyncAdapter::DoMkdirAttempt(Ino parent, std::string name,
                                          uint32_t mode, uint32_t uid,
                                          uint32_t gid, uint64_t t0_ns,
                                          uint32_t attempt, bool release_slot,
                                          MetaAttrCb cb) {
  auto finish = [this, parent, name, release_slot,
                 cb = std::move(cb)](int rc, const Attr& a) {
    if (release_slot) ReleaseCreateSlot(parent, name);
    cb(rc, a);
  };
  if (IsSelfFenced()) {
    finish(-EIO, Attr{});
    return;
  }
  auto ep = PickEndpoint();
  if (!ep) {
    finish(-EINVAL, Attr{});
    return;
  }

  const uint32_t norm_mode = NormalizeCreateDirMode(mode);
  auto req = std::make_unique<pb::mds::MkDirRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), attempt);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_parent(parent);
  req->set_name(name);
  req->set_mode(norm_mode);
  req->set_uid(uid);
  req->set_gid(gid);
  req->set_rdev(0);
  req->set_length(0);

  DispatchAsyncRpc<pb::mds::MkDirRequest, pb::mds::MkDirResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::MkDirRequest* rq,
         pb::mds::MkDirResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.MkDir(c, rq, rp, d);
      },
      [this, parent, name, mode, norm_mode, uid, gid, t0_ns, attempt,
       finish = std::move(finish)](brpc::Controller* cntl,
                                   const pb::mds::MkDirResponse& resp) mutable {
        const pb::error::Errno err =
            resp.has_error() ? resp.error().errcode() : pb::error::OK;
        const bool uncertain = IsUncertainRpcFailure(cntl, err);
        const bool eexist_after_retry =
            (attempt > 0 && err == pb::error::EEXISTED);

        if ((uncertain || eexist_after_retry) &&
            attempt < cfg_.max_uncertain_retries && !IsSelfFenced()) {
          Lookup(parent, name,
                 [this, parent, name, mode, norm_mode, uid, gid, t0_ns, attempt,
                  finish = std::move(finish)](int lrc,
                                              const Attr& got) mutable {
                   if (lrc == 0) {
                     const uint64_t skew_ns = cfg_.clock_skew_ms * 1000000ULL;
                     const uint64_t lo = t0_ns > skew_ns ? (t0_ns - skew_ns) : 0;
                     const uint64_t hi = WallNowNs() + skew_ns;
                     const bool match =
                         got.type == FileType::kDir && got.uid == uid &&
                         got.gid == gid &&
                         (got.mode & 07777U) == (norm_mode & 07777U) &&
                         got.ctime_ns >= lo && got.ctime_ns <= hi;
                     if (match) {
                       finish(0, got);
                     } else {
                       finish(-EEXIST, Attr{});
                     }
                     return;
                   }
                   if (lrc == -ENOENT) {
                     DoMkdirAttempt(parent, name, mode, uid, gid, t0_ns,
                                    attempt + 1, false,
                                    [finish = std::move(finish)](
                                        int r2, const Attr& a2) mutable {
                                      finish(r2, a2);
                                    });
                     return;
                   }
                   finish(lrc, Attr{});
                 });
          return;
        }
        if (cntl->Failed()) {
          finish(-ETIMEDOUT, Attr{});
          return;
        }
        if (err != pb::error::OK) {
          finish(MapMdsErrno(err), Attr{});
          return;
        }
        finish(0, FromPbInode(resp.inode()));
      });
}

void DingoMdsAsyncAdapter::Symlink(Ino parent, const std::string& name,
                                   const std::string& target, uint32_t uid,
                                   uint32_t gid, MetaAttrCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO, Attr{});
    return;
  }
  if (name.size() > 255) {
    cb(-ENAMETOOLONG, Attr{});
    return;
  }
  AcquireCreateSlot(parent, name,
                    [this, parent, name, target, uid, gid,
                     cb = std::move(cb)]() mutable {
                      const uint64_t t0 = WallNowNs();
                      DoSymlinkAttempt(parent, std::move(name),
                                       std::move(target), uid, gid, t0, 0, true,
                                       std::move(cb));
                    });
}

void DingoMdsAsyncAdapter::DoSymlinkAttempt(Ino parent, std::string name,
                                            std::string target, uint32_t uid,
                                            uint32_t gid, uint64_t t0_ns,
                                            uint32_t attempt, bool release_slot,
                                            MetaAttrCb cb) {
  auto finish = [this, parent, name, release_slot,
                 cb = std::move(cb)](int rc, const Attr& a) {
    if (release_slot) ReleaseCreateSlot(parent, name);
    cb(rc, a);
  };
  if (IsSelfFenced()) {
    finish(-EIO, Attr{});
    return;
  }
  auto ep = PickEndpoint();
  if (!ep) {
    finish(-EINVAL, Attr{});
    return;
  }

  auto req = std::make_unique<pb::mds::SymlinkRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), attempt);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_new_parent(parent);
  req->set_new_name(name);
  req->set_uid(uid);
  req->set_gid(gid);
  req->set_symlink(target);

  DispatchAsyncRpc<pb::mds::SymlinkRequest, pb::mds::SymlinkResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::SymlinkRequest* rq,
         pb::mds::SymlinkResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.Symlink(c, rq, rp, d);
      },
      [this, parent, name, target, uid, gid, t0_ns, attempt,
       finish = std::move(finish)](
          brpc::Controller* cntl,
          const pb::mds::SymlinkResponse& resp) mutable {
        const pb::error::Errno err =
            resp.has_error() ? resp.error().errcode() : pb::error::OK;
        const bool uncertain = IsUncertainRpcFailure(cntl, err);
        const bool eexist_after_retry =
            (attempt > 0 && err == pb::error::EEXISTED);

        if ((uncertain || eexist_after_retry) &&
            attempt < cfg_.max_uncertain_retries && !IsSelfFenced()) {
          Lookup(parent, name,
                 [this, parent, name, target, uid, gid, t0_ns, attempt,
                  finish = std::move(finish)](int lrc,
                                              const Attr& got) mutable {
                   if (lrc == 0) {
                     const uint64_t skew_ns = cfg_.clock_skew_ms * 1000000ULL;
                     const uint64_t lo = t0_ns > skew_ns ? (t0_ns - skew_ns) : 0;
                     const uint64_t hi = WallNowNs() + skew_ns;
                     const bool attr_ok = got.type == FileType::kSymlink &&
                                          got.uid == uid && got.gid == gid &&
                                          got.ctime_ns >= lo &&
                                          got.ctime_ns <= hi;
                     if (!attr_ok) {
                       finish(-EEXIST, Attr{});
                       return;
                     }
                     Readlink(got.ino, [got, target,
                                        finish = std::move(finish)](
                                           int rrc, const std::string& sym) {
                       if (rrc == 0 && sym == target) {
                         finish(0, got);
                       } else {
                         finish(-EEXIST, Attr{});
                       }
                     });
                     return;
                   }
                   if (lrc == -ENOENT) {
                     DoSymlinkAttempt(parent, name, target, uid, gid, t0_ns,
                                      attempt + 1, false,
                                      [finish = std::move(finish)](
                                          int r2, const Attr& a2) mutable {
                                        finish(r2, a2);
                                      });
                     return;
                   }
                   finish(lrc, Attr{});
                 });
          return;
        }
        if (cntl->Failed()) {
          finish(-ETIMEDOUT, Attr{});
          return;
        }
        if (err != pb::error::OK) {
          finish(MapMdsErrno(err), Attr{});
          return;
        }
        finish(0, FromPbInode(resp.inode()));
      });
}

void DingoMdsAsyncAdapter::Unlink(Ino parent, const std::string& name,
                                  MetaVoidCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO);
    return;
  }
  Lookup(parent, name,
         [this, parent, name, cb = std::move(cb)](int lrc,
                                                  const Attr& attr) mutable {
           if (lrc != 0) {
             cb(lrc);
             return;
           }
           DoUnlinkWithTarget(parent, name, /*is_dir=*/false, attr.ino, 0,
                              std::move(cb));
         });
}

void DingoMdsAsyncAdapter::Rmdir(Ino parent, const std::string& name,
                                 MetaVoidCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO);
    return;
  }
  Lookup(parent, name,
         [this, parent, name, cb = std::move(cb)](int lrc,
                                                  const Attr& attr) mutable {
           if (lrc != 0) {
             cb(lrc);
             return;
           }
           DoUnlinkWithTarget(parent, name, /*is_dir=*/true, attr.ino, 0,
                              std::move(cb));
         });
}

void DingoMdsAsyncAdapter::DoUnlinkWithTarget(Ino parent, std::string name,
                                              bool is_dir, Ino orig_ino,
                                              uint32_t attempt, MetaVoidCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO);
    return;
  }
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL);
    return;
  }

  auto handle_result = [this, parent, name, is_dir, orig_ino, attempt,
                        cb = std::move(cb)](brpc::Controller* cntl,
                                            pb::error::Errno err) mutable {
    if (IsUncertainRpcFailure(cntl, err) &&
        attempt < cfg_.max_uncertain_retries && !IsSelfFenced()) {
      Lookup(parent, name,
             [this, parent, name, is_dir, orig_ino, attempt,
              cb = std::move(cb)](int lrc, const Attr& got) mutable {
               if (lrc == -ENOENT) {
                 // Target no longer exists -> original unlink/rmdir succeeded.
                 cb(0);
                 return;
               }
               if (lrc == 0 && got.ino != orig_ino) {
                 // Recreated by someone else with a different ino -> do NOT
                 // resend and accidentally delete the new entry (§5.4).
                 cb(0);
                 return;
               }
               if (lrc == 0 && got.ino == orig_ino) {
                 DoUnlinkWithTarget(parent, name, is_dir, orig_ino, attempt + 1,
                                    std::move(cb));
                 return;
               }
               cb(lrc);
             });
      return;
    }
    if (cntl->Failed()) {
      cb(-ETIMEDOUT);
      return;
    }
    cb(MapMdsErrno(err));
  };

  if (!is_dir) {
    auto req = std::make_unique<pb::mds::UnLinkRequest>();
    FillReqMeta(req->mutable_info(), req->mutable_context(), attempt);
    req->set_fs_id(fs_id_.load(std::memory_order_acquire));
    req->set_parent(parent);
    req->set_name(name);

    DispatchAsyncRpc<pb::mds::UnLinkRequest, pb::mds::UnLinkResponse>(
        &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
        [](brpc::Channel* ch, brpc::Controller* c, pb::mds::UnLinkRequest* rq,
           pb::mds::UnLinkResponse* rp, google::protobuf::Closure* d) {
          pb::mds::MDSService_Stub stub(ch);
          stub.UnLink(c, rq, rp, d);
        },
        [handle_result = std::move(handle_result)](
            brpc::Controller* cntl,
            const pb::mds::UnLinkResponse& resp) mutable {
          const pb::error::Errno err =
              resp.has_error() ? resp.error().errcode() : pb::error::OK;
          handle_result(cntl, err);
        });
  } else {
    auto req = std::make_unique<pb::mds::RmDirRequest>();
    FillReqMeta(req->mutable_info(), req->mutable_context(), attempt);
    req->set_fs_id(fs_id_.load(std::memory_order_acquire));
    req->set_parent(parent);
    req->set_name(name);

    DispatchAsyncRpc<pb::mds::RmDirRequest, pb::mds::RmDirResponse>(
        &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
        [](brpc::Channel* ch, brpc::Controller* c, pb::mds::RmDirRequest* rq,
           pb::mds::RmDirResponse* rp, google::protobuf::Closure* d) {
          pb::mds::MDSService_Stub stub(ch);
          stub.RmDir(c, rq, rp, d);
        },
        [handle_result = std::move(handle_result)](
            brpc::Controller* cntl,
            const pb::mds::RmDirResponse& resp) mutable {
          const pb::error::Errno err =
              resp.has_error() ? resp.error().errcode() : pb::error::OK;
          handle_result(cntl, err);
        });
  }
}

void DingoMdsAsyncAdapter::Rename(Ino old_parent, const std::string& old_name,
                                  Ino new_parent, const std::string& new_name,
                                  MetaVoidCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO);
    return;
  }
  if (new_name.size() > 255) {
    cb(-ENAMETOOLONG);
    return;
  }
  Lookup(old_parent, old_name,
         [this, old_parent, old_name, new_parent, new_name,
          cb = std::move(cb)](int lrc, const Attr& src_attr) mutable {
           if (lrc != 0) {
             cb(lrc);
             return;
           }
           DoRenameWithSrc(old_parent, old_name, new_parent, new_name,
                           src_attr.ino, 0, std::move(cb));
         });
}

void DingoMdsAsyncAdapter::DoRenameWithSrc(Ino old_parent, std::string old_name,
                                           Ino new_parent, std::string new_name,
                                           Ino src_ino, uint32_t attempt,
                                           MetaVoidCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO);
    return;
  }
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL);
    return;
  }

  auto req = std::make_unique<pb::mds::RenameRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), attempt);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_old_parent(old_parent);
  req->set_old_name(old_name);
  req->set_new_parent(new_parent);
  req->set_new_name(new_name);

  DispatchAsyncRpc<pb::mds::RenameRequest, pb::mds::RenameResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::RenameRequest* rq,
         pb::mds::RenameResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.Rename(c, rq, rp, d);
      },
      [this, old_parent, old_name, new_parent, new_name, src_ino, attempt,
       cb = std::move(cb)](brpc::Controller* cntl,
                           const pb::mds::RenameResponse& resp) mutable {
        const pb::error::Errno err =
            resp.has_error() ? resp.error().errcode() : pb::error::OK;
        if (IsUncertainRpcFailure(cntl, err) &&
            attempt < cfg_.max_uncertain_retries && !IsSelfFenced()) {
          Lookup(new_parent, new_name,
                 [this, old_parent, old_name, new_parent, new_name, src_ino,
                  attempt, cb = std::move(cb)](int dst_rc,
                                              const Attr& dst_attr) mutable {
                   if (dst_rc == 0 && dst_attr.ino == src_ino) {
                     cb(0);
                     return;
                   }
                   Lookup(old_parent, old_name,
                          [this, old_parent, old_name, new_parent, new_name,
                           src_ino, attempt, cb = std::move(cb)](
                              int src_rc, const Attr& s_attr) mutable {
                            if (src_rc == 0 && s_attr.ino == src_ino) {
                              DoRenameWithSrc(old_parent, old_name, new_parent,
                                              new_name, src_ino, attempt + 1,
                                              std::move(cb));
                              return;
                            }
                            cb(src_rc == 0 ? -ENOENT : src_rc);
                          });
                 });
          return;
        }
        if (cntl->Failed()) {
          cb(-ETIMEDOUT);
          return;
        }
        cb(MapMdsErrno(err));
      });
}

void DingoMdsAsyncAdapter::Link(Ino ino, Ino new_parent,
                                const std::string& new_name, MetaAttrCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO, Attr{});
    return;
  }
  if (new_name.size() > 255) {
    cb(-ENAMETOOLONG, Attr{});
    return;
  }
  DoLinkAttempt(ino, new_parent, new_name, 0, std::move(cb));
}

void DingoMdsAsyncAdapter::DoLinkAttempt(Ino ino, Ino new_parent,
                                         std::string new_name, uint32_t attempt,
                                         MetaAttrCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO, Attr{});
    return;
  }
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL, Attr{});
    return;
  }

  auto req = std::make_unique<pb::mds::LinkRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), attempt);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_ino(ino);
  req->set_new_parent(new_parent);
  req->set_new_name(new_name);

  DispatchAsyncRpc<pb::mds::LinkRequest, pb::mds::LinkResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::LinkRequest* rq,
         pb::mds::LinkResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.Link(c, rq, rp, d);
      },
      [this, ino, new_parent, new_name, attempt, cb = std::move(cb)](
          brpc::Controller* cntl, const pb::mds::LinkResponse& resp) mutable {
        const pb::error::Errno err =
            resp.has_error() ? resp.error().errcode() : pb::error::OK;
        const bool uncertain = IsUncertainRpcFailure(cntl, err);
        const bool eexist_after_retry =
            (attempt > 0 && err == pb::error::EEXISTED);
        if ((uncertain || eexist_after_retry) &&
            attempt < cfg_.max_uncertain_retries && !IsSelfFenced()) {
          Lookup(new_parent, new_name,
                 [this, ino, new_parent, new_name, attempt,
                  cb = std::move(cb)](int lrc, const Attr& got) mutable {
                   if (lrc == 0 && got.ino == ino) {
                     cb(0, got);
                     return;
                   }
                   if (lrc == 0) {
                     cb(-EEXIST, Attr{});
                     return;
                   }
                   if (lrc == -ENOENT) {
                     DoLinkAttempt(ino, new_parent, new_name, attempt + 1,
                                   std::move(cb));
                     return;
                   }
                   cb(lrc, Attr{});
                 });
          return;
        }
        if (cntl->Failed()) {
          cb(-ETIMEDOUT, Attr{});
          return;
        }
        if (err != pb::error::OK) {
          cb(MapMdsErrno(err), Attr{});
          return;
        }
        cb(0, FromPbInode(resp.inode()));
      });
}

void DingoMdsAsyncAdapter::Readlink(Ino ino, MetaReadlinkCb cb) {
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL, "");
    return;
  }
  auto req = std::make_unique<pb::mds::ReadLinkRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), 0);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_ino(ino);

  DispatchAsyncRpc<pb::mds::ReadLinkRequest, pb::mds::ReadLinkResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::ReadLinkRequest* rq,
         pb::mds::ReadLinkResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.ReadLink(c, rq, rp, d);
      },
      [cb = std::move(cb)](brpc::Controller* cntl,
                           const pb::mds::ReadLinkResponse& resp) {
        if (cntl->Failed()) {
          cb(-ETIMEDOUT, "");
          return;
        }
        if (resp.has_error() && resp.error().errcode() != pb::error::OK) {
          cb(MapMdsErrno(resp.error().errcode()), "");
          return;
        }
        cb(0, resp.symlink());
      });
}

void DingoMdsAsyncAdapter::Readdir(Ino dir, MetaReaddirCb cb) {
  DoReaddirPage(dir, "", {}, std::move(cb));
}

void DingoMdsAsyncAdapter::DoReaddirPage(Ino dir, std::string last_name,
                                         std::vector<DirEntry> acc,
                                         MetaReaddirCb cb) {
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL, {});
    return;
  }
  constexpr uint32_t kPageLimit = 1000;
  auto req = std::make_unique<pb::mds::ReadDirRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), 0);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_ino(dir);
  req->set_last_name(last_name);
  req->set_limit(kPageLimit);
  req->set_with_attr(true);
  req->set_is_refresh(false);
  req->set_fh(0);

  DispatchAsyncRpc<pb::mds::ReadDirRequest, pb::mds::ReadDirResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::ReadDirRequest* rq,
         pb::mds::ReadDirResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.ReadDir(c, rq, rp, d);
      },
      [this, dir, acc = std::move(acc), cb = std::move(cb)](
          brpc::Controller* cntl, const pb::mds::ReadDirResponse& resp) mutable {
        if (cntl->Failed()) {
          cb(-ETIMEDOUT, {});
          return;
        }
        if (resp.has_error() && resp.error().errcode() != pb::error::OK) {
          cb(MapMdsErrno(resp.error().errcode()), {});
          return;
        }
        std::string next_last;
        for (const auto& e : resp.entries()) {
          DirEntry de;
          de.name = e.name();
          de.ino = e.ino();
          if (e.has_inode()) {
            de.type = FromPbInode(e.inode()).type;
          }
          acc.push_back(std::move(de));
          next_last = e.name();
        }
        if (resp.entries_size() >= static_cast<int>(kPageLimit) &&
            !next_last.empty()) {
          DoReaddirPage(dir, std::move(next_last), std::move(acc),
                        std::move(cb));
          return;
        }
        cb(0, acc);
      });
}

void DingoMdsAsyncAdapter::SetXattr(Ino ino, const std::string& name,
                                    const std::string& val, XattrFlags flags,
                                    MetaVoidCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO);
    return;
  }
  if (flags == XattrFlags::kCreate || flags == XattrFlags::kReplace) {
    GetXattr(ino, name,
             [this, ino, name, val, flags, cb = std::move(cb)](
                 int grc, const std::string&) mutable {
               if (flags == XattrFlags::kCreate) {
                 if (grc == 0) {
                   cb(-EEXIST);
                   return;
                 }
                 if (grc != -ENODATA && grc != -ENOENT) {
                   cb(grc);
                   return;
                 }
               } else if (flags == XattrFlags::kReplace) {
                 if (grc == -ENODATA) {
                   cb(-ENODATA);
                   return;
                 }
                 if (grc != 0) {
                   cb(grc);
                   return;
                 }
               }
               DoSetXattrAttempt(ino, name, val, flags, 0, std::move(cb));
             });
    return;
  }
  DoSetXattrAttempt(ino, name, val, flags, 0, std::move(cb));
}

void DingoMdsAsyncAdapter::DoSetXattrAttempt(Ino ino, std::string name,
                                             std::string val, XattrFlags flags,
                                             uint32_t attempt, MetaVoidCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO);
    return;
  }
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL);
    return;
  }
  auto req = std::make_unique<pb::mds::SetXAttrRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), attempt);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_ino(ino);
  (*req->mutable_xattrs())[name] = val;

  DispatchAsyncRpc<pb::mds::SetXAttrRequest, pb::mds::SetXAttrResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::SetXAttrRequest* rq,
         pb::mds::SetXAttrResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.SetXAttr(c, rq, rp, d);
      },
      [this, ino, name, val, flags, attempt, cb = std::move(cb)](
          brpc::Controller* cntl, const pb::mds::SetXAttrResponse& resp) mutable {
        const pb::error::Errno err =
            resp.has_error() ? resp.error().errcode() : pb::error::OK;
        if (IsUncertainRpcFailure(cntl, err) &&
            attempt < cfg_.max_uncertain_retries && !IsSelfFenced()) {
          GetXattr(ino, name,
                   [this, ino, name, val, flags, attempt,
                    cb = std::move(cb)](int grc,
                                        const std::string& got) mutable {
                     if (grc == 0 && got == val) {
                       cb(0);
                       return;
                     }
                     if (grc == 0 && flags == XattrFlags::kCreate) {
                       cb(-EEXIST);
                       return;
                     }
                     if (grc == -ENODATA || flags == XattrFlags::kCreateOrReplace ||
                         flags == XattrFlags::kReplace) {
                       DoSetXattrAttempt(ino, name, val, flags, attempt + 1,
                                         std::move(cb));
                       return;
                     }
                     cb(grc);
                   });
          return;
        }
        if (cntl->Failed()) {
          cb(-ETIMEDOUT);
          return;
        }
        cb(MapMdsErrno(err));
      });
}

void DingoMdsAsyncAdapter::GetXattr(Ino ino, const std::string& name,
                                    MetaXattrGetCb cb) {
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL, "");
    return;
  }
  // Real MDS DoGetXAttr returns Status::OK() with "" for missing keys; query
  // ListXAttr so missing xattrs accurately return -ENODATA while present empty
  // values return 0.
  auto req = std::make_unique<pb::mds::ListXAttrRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), 0);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_ino(ino);

  DispatchAsyncRpc<pb::mds::ListXAttrRequest, pb::mds::ListXAttrResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::ListXAttrRequest* rq,
         pb::mds::ListXAttrResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.ListXAttr(c, rq, rp, d);
      },
      [name, cb = std::move(cb)](brpc::Controller* cntl,
                                 const pb::mds::ListXAttrResponse& resp) {
        if (cntl->Failed()) {
          cb(-ETIMEDOUT, "");
          return;
        }
        if (resp.has_error() && resp.error().errcode() != pb::error::OK) {
          cb(MapMdsErrno(resp.error().errcode()), "");
          return;
        }
        auto it = resp.xattrs().find(name);
        if (it == resp.xattrs().end()) {
          cb(-ENODATA, "");
          return;
        }
        cb(0, it->second);
      });
}

void DingoMdsAsyncAdapter::RemoveXattr(Ino ino, const std::string& name,
                                       MetaVoidCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO);
    return;
  }
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL);
    return;
  }
  auto req = std::make_unique<pb::mds::RemoveXAttrRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), 0);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_ino(ino);
  req->set_name(name);

  DispatchAsyncRpc<pb::mds::RemoveXAttrRequest, pb::mds::RemoveXAttrResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::RemoveXAttrRequest* rq,
         pb::mds::RemoveXAttrResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.RemoveXAttr(c, rq, rp, d);
      },
      [cb = std::move(cb)](brpc::Controller* cntl,
                           const pb::mds::RemoveXAttrResponse& resp) {
        if (cntl->Failed()) {
          cb(-ETIMEDOUT);
          return;
        }
        const pb::error::Errno err =
            resp.has_error() ? resp.error().errcode() : pb::error::OK;
        cb(MapMdsErrno(err));
      });
}

void DingoMdsAsyncAdapter::ListXattr(Ino ino, MetaXattrListCb cb) {
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL, {});
    return;
  }
  auto req = std::make_unique<pb::mds::ListXAttrRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), 0);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_ino(ino);

  DispatchAsyncRpc<pb::mds::ListXAttrRequest, pb::mds::ListXAttrResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::ListXAttrRequest* rq,
         pb::mds::ListXAttrResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.ListXAttr(c, rq, rp, d);
      },
      [cb = std::move(cb)](brpc::Controller* cntl,
                           const pb::mds::ListXAttrResponse& resp) {
        if (cntl->Failed()) {
          cb(-ETIMEDOUT, {});
          return;
        }
        if (resp.has_error() && resp.error().errcode() != pb::error::OK) {
          cb(MapMdsErrno(resp.error().errcode()), {});
          return;
        }
        std::vector<std::string> names;
        names.reserve(resp.xattrs_size());
        for (const auto& kv : resp.xattrs()) {
          names.push_back(kv.first);
        }
        std::sort(names.begin(), names.end());
        cb(0, names);
      });
}

void DingoMdsAsyncAdapter::OpenSession(Ino ino, uint64_t session_id,
                                       MetaVoidCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO);
    return;
  }
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL);
    return;
  }
  const std::string sid_str = MakeSessionIdStr(session_id);
  auto req = std::make_unique<pb::mds::OpenRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), 0);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_ino(ino);
  req->set_flags(O_RDWR);
  req->set_session_id(sid_str);
  req->set_prefetch_chunk(false);

  DispatchAsyncRpc<pb::mds::OpenRequest, pb::mds::OpenResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::OpenRequest* rq,
         pb::mds::OpenResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.Open(c, rq, rp, d);
      },
      [this, ino, sid_str, cb = std::move(cb)](
          brpc::Controller* cntl, const pb::mds::OpenResponse& resp) {
        if (cntl->Failed()) {
          cb(-ETIMEDOUT);
          return;
        }
        if (resp.has_error() && resp.error().errcode() != pb::error::OK) {
          cb(MapMdsErrno(resp.error().errcode()));
          return;
        }
        {
          std::lock_guard<std::mutex> lock(len_mu_);
          known_lengths_[ino] = resp.inode().length();
        }
        if (lease_monitor_) {
          lease_monitor_->RegisterOpenSession(ino, sid_str);
        }
        cb(0);
      });
}

void DingoMdsAsyncAdapter::ReattachOpenSession(Ino ino, uint64_t session_id,
                                               MetaVoidCb cb) {
  if (IsSelfFenced()) {
    cb(-EIO);
    return;
  }
  const std::string sid_str = MakeSessionIdStr(session_id);
  if (lease_monitor_) {
    lease_monitor_->RegisterOpenSession(ino, sid_str);
  }
  cb(0);
}

void DingoMdsAsyncAdapter::CloseSession(Ino ino, uint64_t session_id,
                                        MetaVoidCb cb) {
  auto ep = PickEndpoint();
  if (!ep) {
    cb(-EINVAL);
    return;
  }
  const std::string sid_str = MakeSessionIdStr(session_id);
  if (lease_monitor_) {
    lease_monitor_->UnregisterOpenSession(ino, sid_str);
  }
  auto req = std::make_unique<pb::mds::ReleaseRequest>();
  FillReqMeta(req->mutable_info(), req->mutable_context(), 0);
  req->set_fs_id(fs_id_.load(std::memory_order_acquire));
  req->set_ino(ino);
  req->set_session_id(sid_str);

  DispatchAsyncRpc<pb::mds::ReleaseRequest, pb::mds::ReleaseResponse>(
      &ep->channel, ep->ep, cfg_.rpc_timeout_ms, std::move(req),
      [](brpc::Channel* ch, brpc::Controller* c, pb::mds::ReleaseRequest* rq,
         pb::mds::ReleaseResponse* rp, google::protobuf::Closure* d) {
        pb::mds::MDSService_Stub stub(ch);
        stub.Release(c, rq, rp, d);
      },
      [cb = std::move(cb)](brpc::Controller* cntl,
                           const pb::mds::ReleaseResponse& resp) {
        if (cntl->Failed()) {
          cb(-ETIMEDOUT);
          return;
        }
        const pb::error::Errno err =
            resp.has_error() ? resp.error().errcode() : pb::error::OK;
        cb(MapMdsErrno(err));
      });
}

}  // namespace sn
}  // namespace client
}  // namespace dingofs
