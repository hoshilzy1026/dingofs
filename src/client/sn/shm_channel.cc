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

#include "client/sn/shm_channel.h"

#include <fcntl.h>
#include <linux/memfd.h>
#include <sys/mman.h>
#include <sys/socket.h>
#include <sys/syscall.h>
#include <unistd.h>

#include <cerrno>
#include <cstdio>
#include <cstring>
#include <new>

namespace dingofs {
namespace client {
namespace sn {

namespace {

int MemfdCreate(const char* name, unsigned int flags) {
#ifdef __NR_memfd_create
  return static_cast<int>(::syscall(__NR_memfd_create, name, flags));
#else
  return ::memfd_create(name, flags);
#endif
}

size_t AlignUp(size_t val, size_t align) {
  return (val + align - 1) & ~(align - 1);
}

}  // namespace

MappedShmRegion::~MappedShmRegion() { Reset(); }

MappedShmRegion::MappedShmRegion(MappedShmRegion&& o) noexcept
    : fd(o.fd), addr(o.addr), size(o.size), used_hugepages(o.used_hugepages) {
  o.fd = -1;
  o.addr = nullptr;
  o.size = 0;
  o.used_hugepages = false;
}

MappedShmRegion& MappedShmRegion::operator=(MappedShmRegion&& o) noexcept {
  if (this != &o) {
    Reset();
    fd = o.fd;
    addr = o.addr;
    size = o.size;
    used_hugepages = o.used_hugepages;
    o.fd = -1;
    o.addr = nullptr;
    o.size = 0;
    o.used_hugepages = false;
  }
  return *this;
}

void MappedShmRegion::Reset() {
  if (addr != nullptr && addr != MAP_FAILED && size > 0) {
    ::munmap(addr, size);
  }
  addr = nullptr;
  size = 0;
  if (fd >= 0) {
    ::close(fd);
    fd = -1;
  }
  used_hugepages = false;
}

int GetPeerCreds(int uds_fd, PeerCred* out) {
  if (out == nullptr) return -EINVAL;
  struct ucred uc {};
  socklen_t len = sizeof(uc);
  if (::getsockopt(uds_fd, SOL_SOCKET, SO_PEERCRED, &uc, &len) != 0) {
    return -errno;
  }
  out->pid = static_cast<uint32_t>(uc.pid);
  out->uid = static_cast<uint32_t>(uc.uid);
  out->gid = static_cast<uint32_t>(uc.gid);
  out->groups.clear();

#ifdef SO_PEERGROUPS
  std::vector<gid_t> grps(64);
  socklen_t gbytes = static_cast<socklen_t>(grps.size() * sizeof(gid_t));
  if (::getsockopt(uds_fd, SOL_SOCKET, SO_PEERGROUPS, grps.data(), &gbytes) !=
      0) {
    if (errno == ERANGE && gbytes > 0) {
      grps.resize(gbytes / sizeof(gid_t));
      if (::getsockopt(uds_fd, SOL_SOCKET, SO_PEERGROUPS, grps.data(),
                       &gbytes) != 0) {
        gbytes = 0;
      }
    } else {
      gbytes = 0;
    }
  }
  const size_t cnt = static_cast<size_t>(gbytes) / sizeof(gid_t);
  out->groups.reserve(cnt);
  for (size_t i = 0; i < cnt; ++i) {
    out->groups.push_back(static_cast<uint32_t>(grps[i]));
  }
#endif
  return 0;
}

uint64_t ReadHugePagesFree() {
  FILE* fp = std::fopen("/proc/meminfo", "r");
  if (fp == nullptr) return 0;
  char line[256];
  uint64_t free_pages = 0;
  while (std::fgets(line, sizeof(line), fp) != nullptr) {
    unsigned long long v = 0;
    if (std::sscanf(line, "HugePages_Free: %llu", &v) == 1) {
      free_pages = static_cast<uint64_t>(v);
      break;
    }
  }
  std::fclose(fp);
  return free_pages;
}

int AllocControlRing(MappedShmRegion* out_region) {
  if (out_region == nullptr) return -EINVAL;
  out_region->Reset();
  const size_t sz = AlignUp(sizeof(ControlRingMem), 4096);
  const int fd = MemfdCreate("sn_ctrl_ring", MFD_CLOEXEC);
  if (fd < 0) return -errno;
  if (::ftruncate(fd, static_cast<off_t>(sz)) != 0) {
    const int err = -errno;
    ::close(fd);
    return err;
  }
  void* addr = ::mmap(nullptr, sz, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  if (addr == MAP_FAILED) {
    const int err = -errno;
    ::close(fd);
    return err;
  }
  new (addr) ControlRingMem();
  out_region->fd = fd;
  out_region->addr = addr;
  out_region->size = sz;
  out_region->used_hugepages = false;
  return 0;
}

int AllocMemfdSegment(size_t bytes, bool prefer_hugepages,
                      uint64_t reserve_pages, MappedShmRegion* out_region) {
  if (out_region == nullptr || bytes == 0) return -EINVAL;
  out_region->Reset();

  if (prefer_hugepages) {
    constexpr size_t kHugeSize = 2ULL * 1024 * 1024;
    const size_t hsz = AlignUp(bytes, kHugeSize);
    const uint64_t need_pages = hsz / kHugeSize;
    const uint64_t free_pages = ReadHugePagesFree();
    if (free_pages >= need_pages + reserve_pages) {
      const int hfd = MemfdCreate("sn_arena_hp", MFD_CLOEXEC | MFD_HUGETLB);
      if (hfd >= 0) {
        if (::ftruncate(hfd, static_cast<off_t>(hsz)) == 0) {
          void* addr = ::mmap(nullptr, hsz, PROT_READ | PROT_WRITE,
                              MAP_SHARED | MAP_POPULATE, hfd, 0);
          if (addr != MAP_FAILED) {
            out_region->fd = hfd;
            out_region->addr = addr;
            out_region->size = hsz;
            out_region->used_hugepages = true;
            return 0;
          }
        }
        ::close(hfd);
      }
    }
  }

  const size_t sz = AlignUp(bytes, 4096);
  const int fd = MemfdCreate("sn_arena_4k", MFD_CLOEXEC);
  if (fd < 0) return -errno;
  if (::ftruncate(fd, static_cast<off_t>(sz)) != 0) {
    const int err = -errno;
    ::close(fd);
    return err;
  }
  void* addr = ::mmap(nullptr, sz, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  if (addr == MAP_FAILED) {
    const int err = -errno;
    ::close(fd);
    return err;
  }
  out_region->fd = fd;
  out_region->addr = addr;
  out_region->size = sz;
  out_region->used_hugepages = false;
  return 0;
}

int MapReceivedMemfd(int fd, size_t bytes, bool used_hugepages,
                     MappedShmRegion* out_region) {
  if (out_region == nullptr || fd < 0 || bytes == 0) return -EINVAL;
  out_region->Reset();
  void* addr = ::mmap(nullptr, bytes, PROT_READ | PROT_WRITE, MAP_SHARED, fd, 0);
  if (addr == MAP_FAILED) {
    return -errno;
  }
  out_region->fd = fd;
  out_region->addr = addr;
  out_region->size = bytes;
  out_region->used_hugepages = used_hugepages;
  return 0;
}

int SendUdsCtrlMsg(int sock, const UdsCtrlMsg& msg, const int* fds,
                   size_t nfds) {
  if (nfds > 8) return -EINVAL;
  struct msghdr mh {};
  struct iovec iov {};
  iov.iov_base = const_cast<UdsCtrlMsg*>(&msg);
  iov.iov_len = sizeof(msg);
  mh.msg_iov = &iov;
  mh.msg_iovlen = 1;

  alignas(struct cmsghdr) char cbuf[CMSG_SPACE(sizeof(int) * 8)]{};
  if (nfds > 0 && fds != nullptr) {
    mh.msg_control = cbuf;
    mh.msg_controllen = static_cast<socklen_t>(CMSG_SPACE(sizeof(int) * nfds));
    struct cmsghdr* cm = CMSG_FIRSTHDR(&mh);
    cm->cmsg_level = SOL_SOCKET;
    cm->cmsg_type = SCM_RIGHTS;
    cm->cmsg_len = static_cast<socklen_t>(CMSG_LEN(sizeof(int) * nfds));
    std::memcpy(CMSG_DATA(cm), fds, sizeof(int) * nfds);
  }

  for (;;) {
    const ssize_t n = ::sendmsg(sock, &mh, MSG_NOSIGNAL);
    if (n < 0) {
      if (errno == EINTR) continue;
      return -errno;
    }
    if (static_cast<size_t>(n) != sizeof(msg)) return -EIO;
    return 0;
  }
}

int RecvUdsCtrlMsg(int sock, UdsCtrlMsg* msg, std::vector<int>* out_fds) {
  if (msg == nullptr) return -EINVAL;
  if (out_fds != nullptr) out_fds->clear();
  struct msghdr mh {};
  struct iovec iov {};
  iov.iov_base = msg;
  iov.iov_len = sizeof(*msg);
  mh.msg_iov = &iov;
  mh.msg_iovlen = 1;

  alignas(struct cmsghdr) char cbuf[CMSG_SPACE(sizeof(int) * 8)]{};
  mh.msg_control = cbuf;
  mh.msg_controllen = sizeof(cbuf);

  for (;;) {
    const ssize_t n = ::recvmsg(sock, &mh, MSG_CMSG_CLOEXEC);
    if (n < 0) {
      if (errno == EINTR) continue;
      return -errno;
    }
    if (n == 0) return -ECONNRESET;
    if (static_cast<size_t>(n) != sizeof(*msg)) return -EPROTO;
    break;
  }

  if (out_fds != nullptr) {
    for (struct cmsghdr* cm = CMSG_FIRSTHDR(&mh); cm != nullptr;
         cm = CMSG_NXTHDR(&mh, cm)) {
      if (cm->cmsg_level == SOL_SOCKET && cm->cmsg_type == SCM_RIGHTS) {
        const size_t bytes = cm->cmsg_len - CMSG_LEN(0);
        const size_t nfds = bytes / sizeof(int);
        const auto* fptr = reinterpret_cast<const int*>(CMSG_DATA(cm));
        out_fds->insert(out_fds->end(), fptr, fptr + nfds);
      }
    }
  }
  return 0;
}

bool ValidateSegmentBounds(const std::vector<MappedShmRegion>& segs,
                           uint32_t pool_id, uint64_t seg_offset,
                           uint64_t len) {
  if (pool_id >= segs.size()) return false;
  const size_t cap = segs[pool_id].size;
  if (seg_offset > cap || len > cap - seg_offset) return false;
  return true;
}

void EncodeAttrWire(const Attr& a, void* dst) {
  ShmAttrWire w;
  w.ino = a.ino;
  w.type = static_cast<uint8_t>(a.type);
  w.length = a.length;
  w.version = a.version;
  w.atime_ns = a.atime_ns;
  w.mtime_ns = a.mtime_ns;
  w.ctime_ns = a.ctime_ns;
  w.mode = a.mode;
  w.uid = a.uid;
  w.gid = a.gid;
  w.nlink = a.nlink;
  std::memcpy(dst, &w, sizeof(w));
}

void DecodeAttrWire(const void* src, Attr* a) {
  ShmAttrWire w;
  std::memcpy(&w, src, sizeof(w));
  a->ino = w.ino;
  a->type = static_cast<FileType>(w.type);
  a->length = w.length;
  a->version = w.version;
  a->atime_ns = w.atime_ns;
  a->mtime_ns = w.mtime_ns;
  a->ctime_ns = w.ctime_ns;
  a->mode = w.mode;
  a->uid = w.uid;
  a->gid = w.gid;
  a->nlink = w.nlink;
}

}  // namespace sn
}  // namespace client
}  // namespace dingofs
