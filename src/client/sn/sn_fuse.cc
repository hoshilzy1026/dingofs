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

#define FUSE_USE_VERSION 317

#include "client/sn/sn_fuse.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <glog/logging.h>
#include <linux/falloc.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <sys/xattr.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <latch>
#include <map>
#include <memory>
#include <mutex>
#include <utility>
#include <string>
#include <thread>
#include <vector>

#include "fuse3/fuse_lowlevel.h"
#include "fuse3/fuse_opt.h"

namespace dingofs {
namespace client {
namespace sn {

namespace {

inline constexpr uint64_t kFuseSessionId = 0x4655534500000001ULL;

inline uint64_t NowRealNs() {
  struct timespec ts {};
  ::clock_gettime(CLOCK_REALTIME, &ts);
  return static_cast<uint64_t>(ts.tv_sec) * 1000000000ULL +
         static_cast<uint64_t>(ts.tv_nsec);
}

inline void ReplyErr(fuse_req_t req, int rc) {
  const int err = (rc < 0) ? -rc : rc;
  ::fuse_reply_err(req, err == 0 ? 0 : err);
}

inline void NsToTimespec(uint64_t ns, struct timespec* ts) {
  ts->tv_sec = static_cast<time_t>(ns / 1000000000ULL);
  ts->tv_nsec = static_cast<long>(ns % 1000000000ULL);
}

inline void AttrToStat(const Attr& a, struct stat* st) {
  std::memset(st, 0, sizeof(*st));
  mode_t type_bits = S_IFREG;
  if (a.type == FileType::kDir) {
    type_bits = S_IFDIR;
  } else if (a.type == FileType::kSymlink) {
    type_bits = S_IFLNK;
  }
  st->st_ino = a.ino;
  st->st_mode = type_bits | (a.mode & 07777U);
  st->st_nlink = std::max<uint32_t>(1, a.nlink);
  st->st_uid = a.uid;
  st->st_gid = a.gid;
  st->st_size =
      (a.type == FileType::kDir) ? 4096 : static_cast<off_t>(a.length);
  st->st_blksize = 65536;
  st->st_blocks = (st->st_size + 511) / 512;
  NsToTimespec(a.atime_ns, &st->st_atim);
  NsToTimespec(a.mtime_ns, &st->st_mtim);
  NsToTimespec(a.ctime_ns, &st->st_ctim);
}

inline PeerCred CtxToPeerCred(const struct fuse_ctx* ctx) {
  PeerCred c;
  if (ctx != nullptr) {
    c.pid = static_cast<uint32_t>(ctx->pid);
    c.uid = ctx->uid;
    c.gid = ctx->gid;
  }
  return c;
}

inline int OpenFlagsToAccess(int flags) {
  const int acc = flags & O_ACCMODE;
  if (acc == O_RDONLY) return kAccessRead;
  if (acc == O_WRONLY) return kAccessWrite;
  if (acc == O_RDWR) return kAccessRead | kAccessWrite;
  return 0;
}

inline unsigned char TypeToDt(FileType t) {
  switch (t) {
    case FileType::kDir:
      return DT_DIR;
    case FileType::kSymlink:
      return DT_LNK;
    default:
      return DT_REG;
  }
}

struct FuseHandle {
  Ino ino{0};
  bool writable{false};
  bool direct_io{false};
  bool append_mode{false};
  uint64_t seen_wb_err_seq{0};
};

class LibfuseNotifyBackend final : public IFuseNotifyBackend {
 public:
  explicit LibfuseNotifyBackend(struct fuse_session* se) : se_(se) {}

  void SetSession(struct fuse_session* se) noexcept {
    se_.store(se, std::memory_order_release);
  }

  int InvalInode(Ino ino, int64_t off, int64_t len) override {
    struct fuse_session* se = se_.load(std::memory_order_acquire);
    if (se == nullptr) return -ENOTCONN;
    return ::fuse_lowlevel_notify_inval_inode(se, static_cast<fuse_ino_t>(ino),
                                              static_cast<off_t>(off),
                                              static_cast<off_t>(len));
  }

  int InvalEntry(Ino parent, const std::string& name) override {
    struct fuse_session* se = se_.load(std::memory_order_acquire);
    if (se == nullptr) return -ENOTCONN;
    return ::fuse_lowlevel_notify_inval_entry(se,
                                              static_cast<fuse_ino_t>(parent),
                                              name.c_str(), name.size());
  }

  int NotifyDelete(Ino parent, Ino child, const std::string& name) override {
    struct fuse_session* se = se_.load(std::memory_order_acquire);
    if (se == nullptr) return -ENOTCONN;
    return ::fuse_lowlevel_notify_delete(
        se, static_cast<fuse_ino_t>(parent), static_cast<fuse_ino_t>(child),
        name.c_str(), name.size());
  }

 private:
  std::atomic<struct fuse_session*> se_{nullptr};
};

inline uint64_t SteadyNs() {
  return static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(
          std::chrono::steady_clock::now().time_since_epoch())
          .count());
}

struct FuseLatAcc {
  uint64_t count{0};
  uint64_t total_ns{0};
  uint64_t buf_ns{0};
  uint64_t post_ns{0};
  uint64_t engine_ns{0};
  uint64_t daos_ns{0};
  uint64_t reply_ns{0};
};

}  // namespace

struct SnFuseServer::Impl {
  Config cfg;
  ChunkEngine* engine{nullptr};
  IAsyncMeta* meta{nullptr};

  InodeLookupTracker tracker;
  LibfuseNotifyBackend backend{nullptr};
  std::unique_ptr<FuseNotifyWorker> notify_worker;

  struct fuse_args args{};
  struct fuse_session* se{nullptr};
  struct fuse_loop_config* loop_cfg{nullptr};
  bool mounted{false};
  std::thread loop_thread;
  std::atomic<bool> stopping{false};
  std::atomic<uint32_t> readpage_delay_us{0};
  std::mutex append_mu;
  std::mutex trace_mu;
  std::map<std::pair<uint8_t, uint32_t>, FuseLatAcc> trace_stats;

  void RecordTrace(uint8_t op, uint32_t bytes, const IoTrace& tr) {
    const uint64_t total =
        (tr.t4_cqe_ns >= tr.t0_sdk_ns) ? (tr.t4_cqe_ns - tr.t0_sdk_ns) : 0;
    const uint64_t buf =
        (tr.t1_pop_ns >= tr.t0_sdk_ns) ? (tr.t1_pop_ns - tr.t0_sdk_ns) : 0;
    const uint64_t post =
        (tr.t2_shard_ns >= tr.t1_pop_ns) ? (tr.t2_shard_ns - tr.t1_pop_ns) : 0;
    uint64_t engine = 0;
    uint64_t daos = 0;
    if (tr.t_daos_submit_ns >= tr.t2_shard_ns &&
        tr.t3_daos_done_ns >= tr.t_daos_submit_ns) {
      engine = tr.t_daos_submit_ns - tr.t2_shard_ns;
      daos = tr.t3_daos_done_ns - tr.t_daos_submit_ns;
    } else if (tr.t3_daos_done_ns >= tr.t2_shard_ns) {
      engine = tr.t3_daos_done_ns - tr.t2_shard_ns;
    }
    const uint64_t reply =
        (tr.t4_cqe_ns >= tr.t3_daos_done_ns && tr.t3_daos_done_ns != 0)
            ? (tr.t4_cqe_ns - tr.t3_daos_done_ns)
            : 0;
    std::lock_guard<std::mutex> lk(trace_mu);
    FuseLatAcc& acc = trace_stats[std::make_pair(op, bytes)];
    ++acc.count;
    acc.total_ns += total;
    acc.buf_ns += buf;
    acc.post_ns += post;
    acc.engine_ns += engine;
    acc.daos_ns += daos;
    acc.reply_ns += reply;
  }

  void RecordFsyncTrace(uint64_t total_ns) {
    std::lock_guard<std::mutex> lk(trace_mu);
    FuseLatAcc& acc = trace_stats[std::make_pair(uint8_t{2}, uint32_t{0})];
    ++acc.count;
    acc.total_ns += total_ns;
    acc.engine_ns += total_ns;
  }

  Impl(Config c, ChunkEngine* e, IAsyncMeta* m)
      : cfg(std::move(c)), engine(e), meta(m) {
    FuseNotifyWorker::Config ncfg;
    ncfg.worker_threads = cfg.notify_workers;
    ncfg.cqe_wait_timeout_ms = cfg.notify_cqe_timeout_ms;
    ncfg.retry_backoff_ms = cfg.notify_retry_backoff_ms;
    notify_worker =
        std::make_unique<FuseNotifyWorker>(ncfg, &tracker, &backend);
  }

  double AttrTimeoutFor(Ino ino) const {
    return tracker.HasAppendOpen(ino) ? 0.0 : cfg.attr_timeout_s;
  }

  void GetMergedAttr(Ino ino, std::function<void(int, Attr)> cb) {
    meta->GetAttr(ino, [this, ino, cb = std::move(cb)](int rc, Attr mattr) {
      if (rc == 0 && mattr.type == FileType::kFile) {
        Attr eng{};
        if (engine->Stat(ino, &eng) == 0) {
          if (eng.length > mattr.length || eng.mtime_ns > mattr.mtime_ns) {
            mattr.length = eng.length;
            mattr.mtime_ns = std::max(mattr.mtime_ns, eng.mtime_ns);
          }
        }
        mattr.ctime_ns = std::max(mattr.ctime_ns, mattr.mtime_ns);
      }
      cb(rc, mattr);
    });
  }

  void FillEntryParam(const Attr& a, struct fuse_entry_param* e) const {
    std::memset(e, 0, sizeof(*e));
    e->ino = a.ino;
    e->generation = 1;
    AttrToStat(a, &e->attr);
    e->attr_timeout = AttrTimeoutFor(a.ino);
    e->entry_timeout = cfg.entry_timeout_s;
  }

  // ---- libfuse3 lowlevel callbacks ----

  static Impl* Self(fuse_req_t req) {
    return static_cast<Impl*>(::fuse_req_userdata(req));
  }

  static void OpInit(void* userdata, struct fuse_conn_info* conn) {
    (void)userdata;
    if (conn->capable & FUSE_CAP_ASYNC_READ) {
      conn->want |= FUSE_CAP_ASYNC_READ;
    }
    if (conn->capable & FUSE_CAP_PARALLEL_DIROPS) {
      conn->want |= FUSE_CAP_PARALLEL_DIROPS;
    }
    if (conn->capable & FUSE_CAP_ATOMIC_O_TRUNC) {
      conn->want |= FUSE_CAP_ATOMIC_O_TRUNC;
    }
    // Single-machine strong consistency relies on immediate write visibility;
    // keep kernel writeback cache disabled.
    conn->want &= ~FUSE_CAP_WRITEBACK_CACHE;
  }

  static void OpDestroy(void* userdata) { (void)userdata; }

  static void OpLookup(fuse_req_t req, fuse_ino_t parent, const char* name) {
    Impl* self = Self(req);
    const PeerCred cred = CtxToPeerCred(::fuse_req_ctx(req));
    const std::string cname(name);
    if (cname.size() > 255) {
      ReplyErr(req, -ENAMETOOLONG);
      return;
    }
    self->meta->GetAttr(parent, [self, req, parent, cname, cred](
                                    int prc, const Attr& pattr) {
      if (prc != 0) {
        ReplyErr(req, prc);
        return;
      }
      if (!CheckPosixAccess(pattr, cred, kAccessExec)) {
        ReplyErr(req, -EACCES);
        return;
      }
      self->meta->Lookup(
          parent, cname, [self, req](int lrc, const Attr& cattr) {
            if (lrc != 0) {
              ReplyErr(req, lrc);
              return;
            }
            auto finish = [self, req](const Attr& final_a) {
              struct fuse_entry_param e {};
              self->FillEntryParam(final_a, &e);
              self->tracker.AddLookup(final_a.ino, 1);
              ::fuse_reply_entry(req, &e);
            };
            if (cattr.type == FileType::kFile) {
              self->GetMergedAttr(cattr.ino,
                                  [cattr, finish](int grc, const Attr& ma) {
                                    finish(grc == 0 ? ma : cattr);
                                  });
            } else {
              finish(cattr);
            }
          });
    });
  }

  static void OpForget(fuse_req_t req, fuse_ino_t ino, uint64_t nlookup) {
    Impl* self = Self(req);
    self->tracker.Forget(ino, nlookup);
    ::fuse_reply_none(req);
  }

  static void OpForgetMulti(fuse_req_t req, size_t count,
                            struct fuse_forget_data* forgets) {
    Impl* self = Self(req);
    for (size_t i = 0; i < count; ++i) {
      self->tracker.Forget(forgets[i].ino, forgets[i].nlookup);
    }
    ::fuse_reply_none(req);
  }

  static void OpGetAttr(fuse_req_t req, fuse_ino_t ino,
                        struct fuse_file_info* fi) {
    (void)fi;
    Impl* self = Self(req);
    self->GetMergedAttr(ino, [self, req, ino](int rc, const Attr& a) {
      if (rc != 0) {
        ReplyErr(req, rc);
        return;
      }
      struct stat st {};
      AttrToStat(a, &st);
      ::fuse_reply_attr(req, &st, self->AttrTimeoutFor(ino));
    });
  }

  static void OpSetAttr(fuse_req_t req, fuse_ino_t ino, struct stat* attr,
                        int to_set, struct fuse_file_info* fi) {
    (void)fi;
    Impl* self = Self(req);
    const PeerCred cred = CtxToPeerCred(::fuse_req_ctx(req));
    SetAttrReq sreq;
    if ((to_set & FUSE_SET_ATTR_MODE) != 0) {
      sreq.has_mode = true;
      sreq.mode = attr->st_mode & 07777U;
    }
    if ((to_set & FUSE_SET_ATTR_UID) != 0) {
      sreq.has_uid = true;
      sreq.uid = attr->st_uid;
    }
    if ((to_set & FUSE_SET_ATTR_GID) != 0) {
      sreq.has_gid = true;
      sreq.gid = attr->st_gid;
    }
    if ((to_set & FUSE_SET_ATTR_SIZE) != 0) {
      sreq.has_size = true;
      sreq.size = static_cast<uint64_t>(attr->st_size);
    }
    if ((to_set & FUSE_SET_ATTR_ATIME_NOW) != 0) {
      sreq.has_atime = true;
      sreq.atime_ns = NowRealNs();
    } else if ((to_set & FUSE_SET_ATTR_ATIME) != 0) {
      sreq.has_atime = true;
      sreq.atime_ns = static_cast<uint64_t>(attr->st_atim.tv_sec) * 1000000000ULL +
                      static_cast<uint64_t>(attr->st_atim.tv_nsec);
    }
    if ((to_set & FUSE_SET_ATTR_MTIME_NOW) != 0) {
      sreq.has_mtime = true;
      sreq.mtime_ns = NowRealNs();
    } else if ((to_set & FUSE_SET_ATTR_MTIME) != 0) {
      sreq.has_mtime = true;
      sreq.mtime_ns = static_cast<uint64_t>(attr->st_mtim.tv_sec) * 1000000000ULL +
                      static_cast<uint64_t>(attr->st_mtim.tv_nsec);
    }

    self->meta->GetAttr(ino, [self, req, ino, sreq, cred](int grc,
                                                          const Attr& cur) {
      if (grc != 0) {
        ReplyErr(req, grc);
        return;
      }
      if (cred.uid != 0) {
        if ((sreq.has_uid && sreq.uid != cur.uid) ||
            (sreq.has_gid && sreq.gid != cur.gid && cred.uid != cur.uid)) {
          ReplyErr(req, -EPERM);
          return;
        }
        if ((sreq.has_mode || sreq.has_atime || sreq.has_mtime) &&
            cred.uid != cur.uid) {
          ReplyErr(req, -EPERM);
          return;
        }
        if (sreq.has_size && !CheckPosixAccess(cur, cred, kAccessWrite)) {
          ReplyErr(req, -EACCES);
          return;
        }
      }

      auto finish_meta = [self, req, ino, sreq]() {
        SetAttrReq r2 = sreq;
        r2.has_size = false;
        if (!r2.has_mode && !r2.has_uid && !r2.has_gid && !r2.has_atime &&
            !r2.has_mtime) {
          self->GetMergedAttr(ino, [self, req, ino](int rc, const Attr& out) {
            if (rc != 0) {
              ReplyErr(req, rc);
              return;
            }
            struct stat st {};
            AttrToStat(out, &st);
            ::fuse_reply_attr(req, &st, self->AttrTimeoutFor(ino));
          });
          return;
        }
        self->meta->SetAttr(
            ino, r2, [self, req, ino](int rc, const Attr& out) {
              if (rc != 0) {
                ReplyErr(req, rc);
                return;
              }
              struct stat st {};
              AttrToStat(out, &st);
              ::fuse_reply_attr(req, &st, self->AttrTimeoutFor(ino));
            });
      };

      if (sreq.has_size) {
        self->engine->TruncateAsync(ino, sreq.size,
                                    [req, finish_meta](int trc) {
                                      if (trc != 0) {
                                        ReplyErr(req, trc);
                                        return;
                                      }
                                      finish_meta();
                                    });
      } else {
        finish_meta();
      }
    });
  }

  static void OpReadlink(fuse_req_t req, fuse_ino_t ino) {
    Impl* self = Self(req);
    self->meta->Readlink(ino, [req](int rc, const std::string& target) {
      if (rc != 0) {
        ReplyErr(req, rc);
        return;
      }
      ::fuse_reply_readlink(req, target.c_str());
    });
  }

  static void OpMkdir(fuse_req_t req, fuse_ino_t parent, const char* name,
                      mode_t mode) {
    Impl* self = Self(req);
    const PeerCred cred = CtxToPeerCred(::fuse_req_ctx(req));
    const std::string dname(name);
    if (dname.size() > 255) {
      ReplyErr(req, -ENAMETOOLONG);
      return;
    }
    self->meta->GetAttr(
        parent, [self, req, parent, dname, mode, cred](int prc,
                                                       const Attr& pattr) {
          if (prc != 0) {
            ReplyErr(req, prc);
            return;
          }
          if (!CheckPosixAccess(pattr, cred, kAccessWrite | kAccessExec)) {
            ReplyErr(req, -EACCES);
            return;
          }
          self->meta->Mkdir(
              parent, dname, mode & 07777U, cred.uid, cred.gid,
              [self, req](int rc, const Attr& a) {
                if (rc != 0) {
                  ReplyErr(req, rc);
                  return;
                }
                struct fuse_entry_param e {};
                self->FillEntryParam(a, &e);
                self->tracker.AddLookup(a.ino, 1);
                ::fuse_reply_entry(req, &e);
              });
        });
  }

  static void OpUnlink(fuse_req_t req, fuse_ino_t parent, const char* name) {
    Impl* self = Self(req);
    const PeerCred cred = CtxToPeerCred(::fuse_req_ctx(req));
    const std::string fname(name);
    if (fname.size() > 255) {
      ReplyErr(req, -ENAMETOOLONG);
      return;
    }
    self->meta->GetAttr(parent, [self, req, parent, fname, cred](
                                    int prc, const Attr& pattr) {
      if (prc != 0) {
        ReplyErr(req, prc);
        return;
      }
      if (!CheckPosixAccess(pattr, cred, kAccessWrite | kAccessExec)) {
        ReplyErr(req, -EACCES);
        return;
      }
      self->meta->Unlink(parent, fname,
                         [req](int rc) { ReplyErr(req, rc); });
    });
  }

  static void OpRmdir(fuse_req_t req, fuse_ino_t parent, const char* name) {
    Impl* self = Self(req);
    const PeerCred cred = CtxToPeerCred(::fuse_req_ctx(req));
    const std::string dname(name);
    if (dname.size() > 255) {
      ReplyErr(req, -ENAMETOOLONG);
      return;
    }
    self->meta->GetAttr(parent, [self, req, parent, dname, cred](
                                    int prc, const Attr& pattr) {
      if (prc != 0) {
        ReplyErr(req, prc);
        return;
      }
      if (!CheckPosixAccess(pattr, cred, kAccessWrite | kAccessExec)) {
        ReplyErr(req, -EACCES);
        return;
      }
      self->meta->Rmdir(parent, dname, [req](int rc) { ReplyErr(req, rc); });
    });
  }

  static void OpSymlink(fuse_req_t req, const char* link, fuse_ino_t parent,
                        const char* name) {
    Impl* self = Self(req);
    const PeerCred cred = CtxToPeerCred(::fuse_req_ctx(req));
    const std::string sname(name);
    if (sname.size() > 255) {
      ReplyErr(req, -ENAMETOOLONG);
      return;
    }
    const std::string starget(link);
    self->meta->GetAttr(parent, [self, req, parent, sname, starget, cred](
                                    int prc, const Attr& pattr) {
      if (prc != 0) {
        ReplyErr(req, prc);
        return;
      }
      if (!CheckPosixAccess(pattr, cred, kAccessWrite | kAccessExec)) {
        ReplyErr(req, -EACCES);
        return;
      }
      self->meta->Symlink(
          parent, sname, starget, cred.uid, cred.gid,
          [self, req](int rc, const Attr& a) {
            if (rc != 0) {
              ReplyErr(req, rc);
              return;
            }
            struct fuse_entry_param e {};
            self->FillEntryParam(a, &e);
            self->tracker.AddLookup(a.ino, 1);
            ::fuse_reply_entry(req, &e);
          });
    });
  }

  static void OpRename(fuse_req_t req, fuse_ino_t parent, const char* name,
                       fuse_ino_t newparent, const char* newname,
                       unsigned int flags) {
    if (flags != 0) {
      ReplyErr(req, -EINVAL);
      return;
    }
    Impl* self = Self(req);
    const PeerCred cred = CtxToPeerCred(::fuse_req_ctx(req));
    const std::string oname(name);
    const std::string nname(newname);
    if (oname.size() > 255 || nname.size() > 255) {
      ReplyErr(req, -ENAMETOOLONG);
      return;
    }
    self->meta->GetAttr(
        parent, [self, req, parent, oname, newparent, nname, cred](
                    int prc, const Attr& pattr) {
          if (prc != 0) {
            ReplyErr(req, prc);
            return;
          }
          if (!CheckPosixAccess(pattr, cred, kAccessWrite | kAccessExec)) {
            ReplyErr(req, -EACCES);
            return;
          }
          self->meta->GetAttr(
              newparent, [self, req, parent, oname, newparent, nname, cred](
                             int nrc, const Attr& npattr) {
                if (nrc != 0) {
                  ReplyErr(req, nrc);
                  return;
                }
                if (!CheckPosixAccess(npattr, cred,
                                      kAccessWrite | kAccessExec)) {
                  ReplyErr(req, -EACCES);
                  return;
                }
                self->meta->Rename(parent, oname, newparent, nname,
                                   [req](int rc) { ReplyErr(req, rc); });
              });
        });
  }

  static void OpLink(fuse_req_t req, fuse_ino_t ino, fuse_ino_t newparent,
                     const char* newname) {
    Impl* self = Self(req);
    const PeerCred cred = CtxToPeerCred(::fuse_req_ctx(req));
    const std::string nname(newname);
    if (nname.size() > 255) {
      ReplyErr(req, -ENAMETOOLONG);
      return;
    }
    self->meta->GetAttr(
        newparent, [self, req, ino, newparent, nname, cred](
                       int prc, const Attr& npattr) {
          if (prc != 0) {
            ReplyErr(req, prc);
            return;
          }
          if (!CheckPosixAccess(npattr, cred, kAccessWrite | kAccessExec)) {
            ReplyErr(req, -EACCES);
            return;
          }
          self->meta->Link(ino, newparent, nname,
                           [self, req](int rc, const Attr& a) {
                             if (rc != 0) {
                               ReplyErr(req, rc);
                               return;
                             }
                             struct fuse_entry_param e {};
                             self->FillEntryParam(a, &e);
                             self->tracker.AddLookup(a.ino, 1);
                             ::fuse_reply_entry(req, &e);
                           });
        });
  }

  static void OpCreate(fuse_req_t req, fuse_ino_t parent, const char* name,
                       mode_t mode, struct fuse_file_info* fi) {
    Impl* self = Self(req);
    const PeerCred cred = CtxToPeerCred(::fuse_req_ctx(req));
    const std::string fname(name);
    if (fname.size() > 255) {
      ReplyErr(req, -ENAMETOOLONG);
      return;
    }
    const bool excl = (fi->flags & O_EXCL) != 0;
    const struct fuse_file_info fi_copy = *fi;

    self->meta->GetAttr(
        parent, [self, req, parent, fname, mode, excl, fi_copy, cred](
                    int prc, const Attr& pattr) {
          if (prc != 0) {
            ReplyErr(req, prc);
            return;
          }
          if (!CheckPosixAccess(pattr, cred, kAccessWrite | kAccessExec)) {
            ReplyErr(req, -EACCES);
            return;
          }
          self->meta->CreateNode(
              parent, fname, mode & 07777U, cred.uid, cred.gid, excl,
              [self, req, fi_copy](int crc, const Attr& attr) {
                if (crc != 0) {
                  ReplyErr(req, crc);
                  return;
                }
                self->meta->OpenSession(
                    attr.ino, kFuseSessionId,
                    [self, req, attr, fi_copy](int orc) {
                      if (orc != 0) {
                        ReplyErr(req, orc);
                        return;
                      }
                      uint64_t seq = 0;
                      const int eorc = self->engine->Open(attr.ino, &seq);
                      if (eorc != 0) {
                        self->meta->CloseSession(attr.ino, kFuseSessionId,
                                                 [](int) {});
                        ReplyErr(req, eorc);
                        return;
                      }
                      auto finish_reply = [self, req, attr, fi_copy, seq]() {
                        auto fh = std::make_unique<FuseHandle>();
                        fh->ino = attr.ino;
                        fh->writable = (OpenFlagsToAccess(fi_copy.flags) &
                                        kAccessWrite) != 0;
                        fh->append_mode = (fi_copy.flags & O_APPEND) != 0;
                        const bool o_direct = (fi_copy.flags & O_DIRECT) != 0;
                        fh->direct_io =
                            self->cfg.enable_direct_io || o_direct ||
                            fh->append_mode;
                        fh->seen_wb_err_seq = seq;

                        struct fuse_file_info out_fi = fi_copy;
                        out_fi.fh = reinterpret_cast<uint64_t>(fh.release());
                        out_fi.direct_io =
                            (self->cfg.enable_direct_io || o_direct ||
                             ((fi_copy.flags & O_APPEND) != 0))
                                ? 1
                                : 0;
                        out_fi.keep_cache =
                            (self->cfg.enable_keep_cache && !out_fi.direct_io)
                                ? 1
                                : 0;
                        if ((fi_copy.flags & O_APPEND) != 0) {
                          self->tracker.AddAppendOpen(attr.ino);
                        }
                        struct fuse_entry_param e {};
                        self->FillEntryParam(attr, &e);
                        self->tracker.AddLookup(attr.ino, 1);
                        ::fuse_reply_create(req, &e, &out_fi);
                      };

                      if ((fi_copy.flags & O_TRUNC) != 0 &&
                          (OpenFlagsToAccess(fi_copy.flags) & kAccessWrite) !=
                              0 &&
                          attr.length > 0) {
                        self->engine->TruncateAsync(
                            attr.ino, 0, [self, req, attr, finish_reply](
                                             int trc) {
                              if (trc != 0) {
                                self->meta->CloseSession(
                                    attr.ino, kFuseSessionId, [](int) {});
                                ReplyErr(req, trc);
                                return;
                              }
                              finish_reply();
                            });
                      } else {
                        finish_reply();
                      }
                    });
              });
        });
  }

  static void OpOpen(fuse_req_t req, fuse_ino_t ino,
                     struct fuse_file_info* fi) {
    Impl* self = Self(req);
    const PeerCred cred = CtxToPeerCred(::fuse_req_ctx(req));
    const int need = OpenFlagsToAccess(fi->flags);
    const struct fuse_file_info fi_copy = *fi;

    self->meta->GetAttr(ino, [self, req, ino, need, fi_copy, cred](
                                 int grc, const Attr& a) {
      if (grc != 0) {
        ReplyErr(req, grc);
        return;
      }
      if (a.type == FileType::kDir && (need & kAccessWrite) != 0) {
        ReplyErr(req, -EISDIR);
        return;
      }
      if (!CheckPosixAccess(a, cred, need)) {
        ReplyErr(req, -EACCES);
        return;
      }
      self->meta->OpenSession(
          ino, kFuseSessionId, [self, req, ino, need, fi_copy](int orc) {
            if (orc != 0) {
              ReplyErr(req, orc);
              return;
            }
            uint64_t seq = 0;
            const int eorc = self->engine->Open(ino, &seq);
            if (eorc != 0) {
              self->meta->CloseSession(ino, kFuseSessionId, [](int) {});
              ReplyErr(req, eorc);
              return;
            }

            auto finish_reply = [self, req, ino, need, fi_copy, seq]() {
              auto fh = std::make_unique<FuseHandle>();
              fh->ino = ino;
              fh->writable = (need & kAccessWrite) != 0;
              fh->append_mode = (fi_copy.flags & O_APPEND) != 0;
              const bool o_direct = (fi_copy.flags & O_DIRECT) != 0;
              fh->direct_io =
                  self->cfg.enable_direct_io || o_direct || fh->append_mode;
              fh->seen_wb_err_seq = seq;

              struct fuse_file_info out_fi = fi_copy;
              out_fi.fh = reinterpret_cast<uint64_t>(fh.release());
              out_fi.direct_io = (self->cfg.enable_direct_io || o_direct ||
                                  ((fi_copy.flags & O_APPEND) != 0))
                                     ? 1
                                     : 0;
              out_fi.keep_cache =
                  (self->cfg.enable_keep_cache && !out_fi.direct_io) ? 1 : 0;
              if ((fi_copy.flags & O_APPEND) != 0) {
                self->tracker.AddAppendOpen(ino);
              }
              ::fuse_reply_open(req, &out_fi);
            };

            if ((fi_copy.flags & O_TRUNC) != 0 && (need & kAccessWrite) != 0) {
              self->engine->TruncateAsync(
                  ino, 0, [self, req, ino, finish_reply](int trc) {
                    if (trc != 0) {
                      self->meta->CloseSession(ino, kFuseSessionId, [](int) {});
                      ReplyErr(req, trc);
                      return;
                    }
                    finish_reply();
                  });
            } else {
              finish_reply();
            }
          });
    });
  }

  static void OpRead(fuse_req_t req, fuse_ino_t ino, size_t size, off_t off,
                     struct fuse_file_info* fi) {
    (void)fi;
    Impl* self = Self(req);
    const uint32_t dly =
        self->readpage_delay_us.load(std::memory_order_relaxed);
    if (dly > 0) {
      std::this_thread::sleep_for(std::chrono::microseconds(dly));
    }
    if (!self->cfg.trace_latency) {
      auto buf = std::make_shared<std::vector<uint8_t>>(size);
      self->engine->ReadAsync(
          ino, static_cast<uint64_t>(off), buf->data(),
          static_cast<uint32_t>(size), [req, buf](int rc, uint32_t bytes) {
            if (rc != 0) {
              ReplyErr(req, rc);
              return;
            }
            ::fuse_reply_buf(req, reinterpret_cast<const char*>(buf->data()),
                             bytes);
          });
      return;
    }
    auto tr = std::make_shared<IoTrace>();
    tr->t0_sdk_ns = SteadyNs();
    auto buf = std::make_shared<std::vector<uint8_t>>(size);
    const uint32_t req_sz = static_cast<uint32_t>(size);
    tr->t1_pop_ns = SteadyNs();
    self->engine->ReadAsync(
        ino, static_cast<uint64_t>(off), buf->data(), req_sz,
        [self, req, buf, req_sz, tr](int rc, uint32_t bytes) {
          if (rc != 0) {
            ReplyErr(req, rc);
            return;
          }
          ::fuse_reply_buf(req, reinterpret_cast<const char*>(buf->data()),
                           bytes);
          tr->t4_cqe_ns = SteadyNs();
          self->RecordTrace(0, req_sz, *tr);
        },
        tr.get());
  }

  static void OpWrite(fuse_req_t req, fuse_ino_t ino, const char* buf,
                      size_t size, off_t off, struct fuse_file_info* fi) {
    Impl* self = Self(req);
    auto* fh = reinterpret_cast<FuseHandle*>(fi != nullptr ? fi->fh : 0);
    const bool is_append = (fh != nullptr && fh->append_mode) ||
                           (fi != nullptr && (fi->flags & O_APPEND) != 0);
    const bool is_direct = (fi != nullptr && (fi->flags & O_DIRECT) != 0);
    const bool is_sync = (fi != nullptr && (fi->flags & O_SYNC) != 0);

    ChunkEngine::WriteFlags wf;
    wf.o_direct = is_direct;
    wf.o_sync = is_sync;

    if (is_append) {
      // Serialize concurrent FUSE O_APPEND writes on this node and resolve
      // authoritative EOF from ChunkEngine (never stale kernel i_size).
      std::lock_guard<std::mutex> alk(self->append_mu);
      Attr cur{};
      const int src = self->engine->Stat(ino, &cur);
      if (src != 0) {
        ReplyErr(req, src);
        return;
      }
      int wrc = 0;
      std::latch done(1);
      self->engine->WriteAsync(ino, cur.length, buf,
                               static_cast<uint32_t>(size), wf,
                               [&](int rc) {
                                 wrc = rc;
                                 done.count_down();
                               });
      done.wait();
      if (wrc != 0) {
        ReplyErr(req, wrc);
      } else {
        ::fuse_reply_write(req, size);
      }
      return;
    }

    // Copy libfuse worker receive buffer before returning because
    // fuse_session_loop_mt reuses the thread's fbuf immediately once OpWrite
    // returns while WriteAsync runs asynchronously on CoreReactor.
    if (!self->cfg.trace_latency) {
      auto owned = std::make_shared<std::vector<uint8_t>>(
          reinterpret_cast<const uint8_t*>(buf),
          reinterpret_cast<const uint8_t*>(buf) + size);
      self->engine->WriteAsync(
          ino, static_cast<uint64_t>(off), owned->data(),
          static_cast<uint32_t>(size), wf, [req, size, owned](int rc) {
            if (rc != 0) {
              ReplyErr(req, rc);
              return;
            }
            ::fuse_reply_write(req, size);
          });
      return;
    }
    auto tr = std::make_shared<IoTrace>();
    tr->is_write = true;
    tr->t0_sdk_ns = SteadyNs();
    auto owned = std::make_shared<std::vector<uint8_t>>(
        reinterpret_cast<const uint8_t*>(buf),
        reinterpret_cast<const uint8_t*>(buf) + size);
    const uint32_t req_sz = static_cast<uint32_t>(size);
    tr->t1_pop_ns = SteadyNs();
    self->engine->WriteAsync(
        ino, static_cast<uint64_t>(off), owned->data(), req_sz, wf,
        [self, req, size, owned, req_sz, tr](int rc) {
          if (rc != 0) {
            ReplyErr(req, rc);
            return;
          }
          ::fuse_reply_write(req, size);
          tr->t4_cqe_ns = SteadyNs();
          self->RecordTrace(1, req_sz, *tr);
        },
        tr.get());
  }

  static void OpFlush(fuse_req_t req, fuse_ino_t ino,
                      struct fuse_file_info* fi) {
    Impl* self = Self(req);
    auto* fh = reinterpret_cast<FuseHandle*>(fi != nullptr ? fi->fh : 0);
    if (fh == nullptr || !fh->writable) {
      ReplyErr(req, 0);
      return;
    }
    auto seq_holder = std::make_shared<uint64_t>(fh->seen_wb_err_seq);
    self->engine->FsyncAsync(
        ino, seq_holder.get(), [req, fh, seq_holder](int rc) {
          fh->seen_wb_err_seq = *seq_holder;
          ReplyErr(req, rc);
        });
  }

  static void OpRelease(fuse_req_t req, fuse_ino_t ino,
                        struct fuse_file_info* fi) {
    Impl* self = Self(req);
    std::unique_ptr<FuseHandle> fh(
        reinterpret_cast<FuseHandle*>(fi != nullptr ? fi->fh : 0));
    uint64_t seq = 0;
    if (fh) {
      if (fh->append_mode) {
        self->tracker.RemoveAppendOpen(ino);
      }
      seq = fh->seen_wb_err_seq;
    }
    const int crc = self->engine->Close(ino, &seq);
    self->meta->CloseSession(ino, kFuseSessionId, [req, crc](int mrc) {
      ReplyErr(req, crc != 0 ? crc : mrc);
    });
  }

  static void OpFsync(fuse_req_t req, fuse_ino_t ino, int datasync,
                      struct fuse_file_info* fi) {
    (void)datasync;
    Impl* self = Self(req);
    auto* fh = reinterpret_cast<FuseHandle*>(fi != nullptr ? fi->fh : 0);
    auto seq_holder =
        std::make_shared<uint64_t>(fh != nullptr ? fh->seen_wb_err_seq : 0);
    const uint64_t t0 = self->cfg.trace_latency ? SteadyNs() : 0;
    self->engine->FsyncAsync(
        ino, seq_holder.get(), [self, req, fh, seq_holder, t0](int rc) {
          if (fh != nullptr) fh->seen_wb_err_seq = *seq_holder;
          ReplyErr(req, rc);
          if (t0 != 0 && rc == 0) {
            const uint64_t t1 = SteadyNs();
            if (t1 >= t0) self->RecordFsyncTrace(t1 - t0);
          }
        });
  }

  static void OpFallocate(fuse_req_t req, fuse_ino_t ino, int mode, off_t off,
                          off_t len, struct fuse_file_info* fi) {
    (void)fi;
    Impl* self = Self(req);
    FallocateMode fmode = FallocateMode::kZeroRange;
    if ((mode & FALLOC_FL_PUNCH_HOLE) != 0) {
      fmode = FallocateMode::kPunchHole;
    } else if ((mode & FALLOC_FL_COLLAPSE_RANGE) != 0) {
      fmode = FallocateMode::kCollapseRange;
    } else if ((mode & FALLOC_FL_ZERO_RANGE) != 0) {
      fmode = ((mode & FALLOC_FL_KEEP_SIZE) != 0)
                  ? FallocateMode::kZeroRangeKeepSize
                  : FallocateMode::kZeroRange;
    } else if (mode != 0) {
      ReplyErr(req, -ENOTSUP);
      return;
    }
    self->engine->FallocateAsync(ino, fmode, static_cast<uint64_t>(off),
                                 static_cast<uint64_t>(len),
                                 [req](int rc) { ReplyErr(req, rc); });
  }

  static void OpOpenDir(fuse_req_t req, fuse_ino_t ino,
                        struct fuse_file_info* fi) {
    Impl* self = Self(req);
    const PeerCred cred = CtxToPeerCred(::fuse_req_ctx(req));
    const struct fuse_file_info fi_copy = *fi;
    self->meta->GetAttr(
        ino, [req, fi_copy, cred](int rc, const Attr& a) {
          if (rc != 0) {
            ReplyErr(req, rc);
            return;
          }
          if (a.type != FileType::kDir) {
            ReplyErr(req, -ENOTDIR);
            return;
          }
          if (!CheckPosixAccess(a, cred, kAccessRead)) {
            ReplyErr(req, -EACCES);
            return;
          }
          struct fuse_file_info out_fi = fi_copy;
          ::fuse_reply_open(req, &out_fi);
        });
  }

  static void OpReadDir(fuse_req_t req, fuse_ino_t ino, size_t size, off_t off,
                        struct fuse_file_info* fi) {
    (void)fi;
    Impl* self = Self(req);
    self->meta->Readdir(
        ino, [req, ino, size, off](int rc, const std::vector<DirEntry>& ents) {
          if (rc != 0) {
            ReplyErr(req, rc);
            return;
          }
          std::vector<char> out(size);
          size_t used = 0;

          auto emit = [&](const char* name, fuse_ino_t eino, unsigned char dt,
                          off_t next_off) -> bool {
            struct stat st {};
            st.st_ino = eino;
            st.st_mode = static_cast<mode_t>(dt) << 12;
            const size_t need = ::fuse_add_direntry(
                req, out.data() + used, size - used, name, &st, next_off);
            if (used + need > size) return false;
            used += need;
            return true;
          };

          if (off <= 0) {
            if (!emit(".", ino, DT_DIR, 1)) {
              ::fuse_reply_buf(req, out.data(), used);
              return;
            }
          }
          if (off <= 1) {
            if (!emit("..", ino, DT_DIR, 2)) {
              ::fuse_reply_buf(req, out.data(), used);
              return;
            }
          }
          const size_t start_idx =
              (off > 2) ? static_cast<size_t>(off - 2) : 0;
          for (size_t i = start_idx; i < ents.size(); ++i) {
            if (!emit(ents[i].name.c_str(), ents[i].ino,
                      TypeToDt(ents[i].type), static_cast<off_t>(i + 3))) {
              break;
            }
          }
          ::fuse_reply_buf(req, out.data(), used);
        });
  }

  static void OpReleaseDir(fuse_req_t req, fuse_ino_t ino,
                           struct fuse_file_info* fi) {
    (void)ino;
    (void)fi;
    ::fuse_reply_err(req, 0);
  }

  static void OpStatFs(fuse_req_t req, fuse_ino_t ino) {
    (void)ino;
    struct statvfs sv {};
    sv.f_bsize = 4096;
    sv.f_frsize = 4096;
    sv.f_blocks = 1ULL << 30;
    sv.f_bfree = 1ULL << 29;
    sv.f_bavail = 1ULL << 29;
    sv.f_files = 1ULL << 24;
    sv.f_ffree = 1ULL << 23;
    sv.f_favail = 1ULL << 23;
    sv.f_namemax = 255;
    ::fuse_reply_statfs(req, &sv);
  }

  static void OpAccess(fuse_req_t req, fuse_ino_t ino, int mask) {
    Impl* self = Self(req);
    const PeerCred cred = CtxToPeerCred(::fuse_req_ctx(req));
    self->meta->GetAttr(ino, [req, mask, cred](int rc, const Attr& a) {
      if (rc != 0) {
        ReplyErr(req, rc);
        return;
      }
      if (mask == F_OK || CheckPosixAccess(a, cred, mask)) {
        ::fuse_reply_err(req, 0);
      } else {
        ReplyErr(req, -EACCES);
      }
    });
  }

  static void OpSetXattr(fuse_req_t req, fuse_ino_t ino, const char* name,
                         const char* value, size_t size, int flags) {
    Impl* self = Self(req);
    XattrFlags xf = XattrFlags::kCreateOrReplace;
    if ((flags & XATTR_CREATE) != 0) xf = XattrFlags::kCreate;
    if ((flags & XATTR_REPLACE) != 0) xf = XattrFlags::kReplace;
    self->meta->SetXattr(ino, name, std::string(value, size), xf,
                         [req](int rc) { ReplyErr(req, rc); });
  }

  static void OpGetXattr(fuse_req_t req, fuse_ino_t ino, const char* name,
                         size_t size) {
    Impl* self = Self(req);
    self->meta->GetXattr(ino, name,
                         [req, size](int rc, const std::string& val) {
                           if (rc != 0) {
                             ReplyErr(req, rc);
                             return;
                           }
                           if (size == 0) {
                             ::fuse_reply_xattr(req, val.size());
                             return;
                           }
                           if (val.size() > size) {
                             ReplyErr(req, -ERANGE);
                             return;
                           }
                           ::fuse_reply_buf(req, val.data(), val.size());
                         });
  }

  static void OpListXattr(fuse_req_t req, fuse_ino_t ino, size_t size) {
    Impl* self = Self(req);
    self->meta->ListXattr(
        ino, [req, size](int rc, const std::vector<std::string>& names) {
          if (rc != 0) {
            ReplyErr(req, rc);
            return;
          }
          size_t need = 0;
          for (const auto& n : names) need += n.size() + 1;
          if (size == 0) {
            ::fuse_reply_xattr(req, need);
            return;
          }
          if (need > size) {
            ReplyErr(req, -ERANGE);
            return;
          }
          std::string buf;
          buf.reserve(need);
          for (const auto& n : names) {
            buf.append(n);
            buf.push_back('\0');
          }
          ::fuse_reply_buf(req, buf.data(), buf.size());
        });
  }

  static void OpRemoveXattr(fuse_req_t req, fuse_ino_t ino, const char* name) {
    Impl* self = Self(req);
    self->meta->RemoveXattr(ino, name, [req](int rc) { ReplyErr(req, rc); });
  }

  static struct fuse_lowlevel_ops BuildOps() {
    struct fuse_lowlevel_ops ops {};
    ops.init = &OpInit;
    ops.destroy = &OpDestroy;
    ops.lookup = &OpLookup;
    ops.forget = &OpForget;
    ops.forget_multi = &OpForgetMulti;
    ops.getattr = &OpGetAttr;
    ops.setattr = &OpSetAttr;
    ops.readlink = &OpReadlink;
    ops.mkdir = &OpMkdir;
    ops.unlink = &OpUnlink;
    ops.rmdir = &OpRmdir;
    ops.symlink = &OpSymlink;
    ops.rename = &OpRename;
    ops.link = &OpLink;
    ops.create = &OpCreate;
    ops.open = &OpOpen;
    ops.read = &OpRead;
    ops.write = &OpWrite;
    ops.flush = &OpFlush;
    ops.release = &OpRelease;
    ops.fsync = &OpFsync;
    ops.fallocate = &OpFallocate;
    ops.opendir = &OpOpenDir;
    ops.readdir = &OpReadDir;
    ops.releasedir = &OpReleaseDir;
    ops.statfs = &OpStatFs;
    ops.access = &OpAccess;
    ops.setxattr = &OpSetXattr;
    ops.getxattr = &OpGetXattr;
    ops.listxattr = &OpListXattr;
    ops.removexattr = &OpRemoveXattr;
    return ops;
  }
};

SnFuseServer::SnFuseServer(Config cfg, ChunkEngine* engine, IAsyncMeta* meta)
    : impl_(std::make_unique<Impl>(std::move(cfg), engine, meta)) {}

SnFuseServer::~SnFuseServer() { Stop(); }

int SnFuseServer::Start() {
  if (running_.load(std::memory_order_acquire)) return -EALREADY;
  if (impl_->cfg.mountpoint.empty() || !impl_->engine || !impl_->meta) {
    return -EINVAL;
  }

  impl_->args = FUSE_ARGS_INIT(0, nullptr);
  ::fuse_opt_add_arg(&impl_->args, "dingofs_sn");
  ::fuse_opt_add_arg(&impl_->args, "-o");
  std::string opts = "fsname=" + impl_->cfg.fsname +
                     ",subtype=dingofs_sn,default_permissions";
  if (impl_->cfg.allow_other) {
    opts += ",allow_other";
  }
  ::fuse_opt_add_arg(&impl_->args, opts.c_str());

  const auto ops = Impl::BuildOps();
  impl_->se = ::fuse_session_new(&impl_->args, &ops, sizeof(ops), impl_.get());
  if (impl_->se == nullptr) {
    ::fuse_opt_free_args(&impl_->args);
    return -EINVAL;
  }

  if (::fuse_session_mount(impl_->se, impl_->cfg.mountpoint.c_str()) != 0) {
    ::fuse_session_destroy(impl_->se);
    impl_->se = nullptr;
    ::fuse_opt_free_args(&impl_->args);
    return -EIO;
  }
  impl_->mounted = true;
  impl_->backend.SetSession(impl_->se);

  impl_->loop_cfg = ::fuse_loop_cfg_create();
  if (impl_->loop_cfg == nullptr) {
    ::fuse_session_unmount(impl_->se);
    impl_->mounted = false;
    ::fuse_session_destroy(impl_->se);
    impl_->se = nullptr;
    ::fuse_opt_free_args(&impl_->args);
    return -ENOMEM;
  }
  ::fuse_loop_cfg_set_clone_fd(impl_->loop_cfg, impl_->cfg.clone_fd ? 1 : 0);
  ::fuse_loop_cfg_set_max_threads(impl_->loop_cfg, impl_->cfg.max_threads);

  int nrc = impl_->notify_worker->Start();
  if (nrc != 0) {
    ::fuse_loop_cfg_destroy(impl_->loop_cfg);
    impl_->loop_cfg = nullptr;
    ::fuse_session_unmount(impl_->se);
    impl_->mounted = false;
    ::fuse_session_destroy(impl_->se);
    impl_->se = nullptr;
    ::fuse_opt_free_args(&impl_->args);
    return nrc;
  }

  impl_->stopping.store(false, std::memory_order_release);
  running_.store(true, std::memory_order_release);
  impl_->loop_thread = std::thread([this]() {
    ::fuse_session_loop_mt(impl_->se, impl_->loop_cfg);
  });
  return 0;
}

void SnFuseServer::Stop() {
  if (!running_.exchange(false, std::memory_order_acq_rel)) {
    return;
  }
  impl_->stopping.store(true, std::memory_order_release);
  if (impl_->se != nullptr) {
    ::fuse_session_exit(impl_->se);
    if (impl_->mounted) {
      ::fuse_session_unmount(impl_->se);
      impl_->mounted = false;
    }
  }
  if (impl_->loop_thread.joinable()) {
    impl_->loop_thread.join();
  }
  if (impl_->notify_worker) {
    impl_->notify_worker->Stop();
  }
  impl_->backend.SetSession(nullptr);
  if (impl_->se != nullptr) {
    ::fuse_session_destroy(impl_->se);
    impl_->se = nullptr;
  }
  if (impl_->loop_cfg != nullptr) {
    ::fuse_loop_cfg_destroy(impl_->loop_cfg);
    impl_->loop_cfg = nullptr;
  }
  ::fuse_opt_free_args(&impl_->args);
  if (impl_->cfg.trace_latency) {
    std::lock_guard<std::mutex> lk(impl_->trace_mu);
    for (const auto& kv : impl_->trace_stats) {
      const uint8_t op = kv.first.first;
      const uint32_t bytes = kv.first.second;
      const FuseLatAcc& a = kv.second;
      if (a.count == 0) continue;
      const char* op_name = (op == 0) ? "READ" : (op == 1 ? "WRITE" : "FSYNC");
      const double n = static_cast<double>(a.count);
      std::fprintf(
          stderr,
          "FUSE_TRACE op=%s bytes=%u count=%llu total_us=%.2f buf_us=%.2f "
          "post_us=%.2f engine_us=%.2f daos_us=%.2f reply_us=%.2f\n",
          op_name, bytes, static_cast<unsigned long long>(a.count),
          a.total_ns / n / 1000.0, a.buf_ns / n / 1000.0,
          a.post_ns / n / 1000.0, a.engine_ns / n / 1000.0,
          a.daos_ns / n / 1000.0, a.reply_ns / n / 1000.0);
    }
    std::fflush(stderr);
  }
}

InodeLookupTracker* SnFuseServer::LookupTracker() noexcept {
  return &impl_->tracker;
}

FuseNotifyWorker* SnFuseServer::NotifyWorker() noexcept {
  return impl_->notify_worker.get();
}

SnDaemon::AsyncInodeMutateHook SnFuseServer::MakeDaemonInodeMutateHook() {
  FuseNotifyWorker* nw = impl_->notify_worker.get();
  return [nw](Ino ino, int64_t off, int64_t len,
              std::function<void()> on_ready) {
    nw->EnqueueInvalInodeAsync(ino, off, len, std::move(on_ready));
  };
}

SnDaemon::AsyncEntryMutateHook SnFuseServer::MakeDaemonEntryMutateHook() {
  FuseNotifyWorker* nw = impl_->notify_worker.get();
  return [nw](Ino parent, const std::string& name, Ino child_ino,
              bool is_delete, std::function<void()> on_ready) {
    nw->EnqueueInvalEntryAsync(parent, name, child_ino, is_delete,
                               std::move(on_ready));
  };
}

void SnFuseServer::SetReadpageTestDelayUs(uint32_t us) {
  impl_->readpage_delay_us.store(us, std::memory_order_relaxed);
}

}  // namespace sn
}  // namespace client
}  // namespace dingofs
