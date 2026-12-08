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

#include <butil/iobuf.h>
#include <gflags/gflags.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstring>
#include <future>
#include <list>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "blockcache/core/runtime/bootstrap.h"
#include "client/vfs/blockstore/block_store_impl.h"
#include "common/block/block_handle.h"
#include "common/block/block_key.h"
#include "common/blockaccess/block_accesser.h"
#include "common/options/cache.h"
#include "common/options/client.h"
#include "common/trace/trace_manager.h"
#include "test/unit/client/vfs/mock/mock_vfs_hub.h"

namespace dingofs {
namespace client {
namespace vfs {
namespace {

using ::testing::AnyNumber;
using ::testing::Return;

void NoopDeleter(void*) {}

class ScriptedBlockAccesser final : public blockaccess::BlockAccesser {
 public:
  bool non_blocking{true};
  std::function<void(const std::string&,
                     std::shared_ptr<blockaccess::PutObjectAsyncContext>)>
      on_async_put;
  std::function<void(const std::string&,
                     std::shared_ptr<blockaccess::GetObjectAsyncContext>)>
      on_async_get;
  std::atomic<int> async_put_calls{0};
  std::atomic<int> async_get_calls{0};
  std::atomic<int> async_delete_calls{0};

  Status Init() override { return Status::OK(); }
  Status Stop() override { return Status::OK(); }
  bool ContainerExist() override { return true; }

  Status Put(const std::string&, const blockaccess::PutPayload&) override {
    return Status::NotSupport("sync put unused");
  }

  void AsyncPut(
      const std::string& key,
      std::shared_ptr<blockaccess::PutObjectAsyncContext> context) override {
    async_put_calls.fetch_add(1, std::memory_order_relaxed);
    if (on_async_put) {
      on_async_put(key, std::move(context));
      return;
    }
    context->status = Status::OK();
    context->cb(context);
  }

  Status Get(const std::string&, std::string*) override {
    return Status::NotSupport("sync get unused");
  }

  void AsyncGet(
      const std::string& key,
      std::shared_ptr<blockaccess::GetObjectAsyncContext> context) override {
    async_get_calls.fetch_add(1, std::memory_order_relaxed);
    if (on_async_get) {
      on_async_get(key, std::move(context));
      return;
    }
    if (context->buf != nullptr && context->len > 0) {
      std::memset(context->buf, 'R', context->len);
    }
    context->actual_len = context->len;
    context->status = Status::OK();
    context->cb(context);
  }

  Status Range(const std::string&, off_t, size_t, char*) override {
    return Status::NotSupport("sync range unused");
  }
  bool BlockExist(const std::string&) override { return true; }
  Status Delete(const std::string&) override { return Status::OK(); }

  void AsyncDelete(
      const std::string&,
      std::shared_ptr<blockaccess::DeleteObjectAsyncContext> context) override {
    async_delete_calls.fetch_add(1, std::memory_order_relaxed);
    context->status = Status::OK();
    context->cb(context);
  }

  Status BatchDelete(const std::list<std::string>&) override {
    return Status::OK();
  }
  void AsyncBatchDelete(
      const std::list<std::string>&,
      std::shared_ptr<blockaccess::BatchDeleteObjectAsyncContext> context)
      override {
    context->status = Status::OK();
    context->cb(context);
  }

  bool IsNonBlockingAsync() const override { return non_blocking; }
};

class BlockStoreDirectTest : public ::testing::Test {
 protected:
  void SetUp() override {
    ON_CALL(hub_, GetTraceManager()).WillByDefault(Return(&trace_manager_));
    EXPECT_CALL(hub_, GetTraceManager()).Times(AnyNumber());
    ON_CALL(hub_, GetBlockAccesser()).WillByDefault(Return(&accesser_));
    EXPECT_CALL(hub_, GetBlockAccesser()).Times(AnyNumber());

    blockcache::FLAGS_cache_store = "none";
    blockcache::FLAGS_cache_group = "";
    FLAGS_vfs_direct_passthrough = true;
    FLAGS_vfs_direct_io_max_retries = 3;
    ctx_ = std::make_shared<Context>("");
  }

  gflags::FlagSaver flag_saver_;
  TraceManager trace_manager_;
  test::MockVFSHub hub_;
  ScriptedBlockAccesser accesser_;
  ContextSPtr ctx_;
};

TEST_F(BlockStoreDirectTest,
       DirectPassthroughBypassesBlockCacheAndPreservesZeroCopy) {
  auto store = NewBlockStore(&hub_, "uuid-direct-1", /*fs_id=*/209,
                             /*block_size=*/4 * 1024 * 1024);
  ASSERT_TRUE(store->Start().ok());
  EXPECT_FALSE(store->EnableCache());
  // BlockCacheImpl process runtime must NOT even start in direct mode.
  EXPECT_FALSE(blockcache::ProcessRuntimeStarted());

  alignas(64) char seg0[128];
  alignas(64) char seg1[256];
  alignas(64) char seg2[512];
  std::memset(seg0, 'A', sizeof(seg0));
  std::memset(seg1, 'B', sizeof(seg1));
  std::memset(seg2, 'C', sizeof(seg2));

  butil::IOBuf iobuf;
  iobuf.append_user_data(seg0, sizeof(seg0), NoopDeleter);
  iobuf.append_user_data(seg1, sizeof(seg1), NoopDeleter);
  // Two adjacent slices of seg2 should coalesce into 1 PayloadSegment.
  iobuf.append_user_data(seg2, 200, NoopDeleter);
  iobuf.append_user_data(seg2 + 200, sizeof(seg2) - 200, NoopDeleter);

  const std::thread::id caller_tid = std::this_thread::get_id();
  BlockHandle handle(209, BlockKey(/*id=*/1001, /*index=*/2, /*size=*/896));

  accesser_.on_async_put =
      [&](const std::string& key,
          std::shared_ptr<blockaccess::PutObjectAsyncContext> put_ctx) {
        EXPECT_EQ(std::this_thread::get_id(), caller_tid);
        EXPECT_EQ(key, handle.StoreKey());
        EXPECT_EQ(put_ctx->max_retries, 3u);
        ASSERT_EQ(put_ctx->payload.SegmentCount(), 3u);
        EXPECT_EQ(put_ctx->payload.Segments()[0].data, seg0);
        EXPECT_EQ(put_ctx->payload.Segments()[0].size, sizeof(seg0));
        EXPECT_EQ(put_ctx->payload.Segments()[1].data, seg1);
        EXPECT_EQ(put_ctx->payload.Segments()[1].size, sizeof(seg1));
        EXPECT_EQ(put_ctx->payload.Segments()[2].data, seg2);
        EXPECT_EQ(put_ctx->payload.Segments()[2].size, sizeof(seg2));
        EXPECT_EQ(put_ctx->payload.Size(),
                  sizeof(seg0) + sizeof(seg1) + sizeof(seg2));
        put_ctx->status = Status::OK();
        put_ctx->cb(put_ctx);
      };

  PutReq put_req{.handle = handle, .data = IOBuffer(iobuf), .write_back = false};
  Status put_status = Status::Internal("unset");
  store->PutAsync(ctx_, put_req, [&](Status s) { put_status = std::move(s); });
  EXPECT_TRUE(put_status.ok()) << put_status.ToString();
  EXPECT_EQ(accesser_.async_put_calls.load(), 1);

  // RangeAsync submits directly on caller thread with zero bounce copies.
  std::vector<uint8_t> read_slot(512, 0);
  accesser_.on_async_get =
      [&](const std::string& key,
          std::shared_ptr<blockaccess::GetObjectAsyncContext> get_ctx) {
        EXPECT_EQ(std::this_thread::get_id(), caller_tid);
        EXPECT_EQ(key, handle.StoreKey());
        EXPECT_EQ(get_ctx->offset, 128);
        EXPECT_EQ(get_ctx->len, 256u);
        EXPECT_EQ(get_ctx->buf,
                  reinterpret_cast<char*>(read_slot.data() + 64));
        EXPECT_EQ(get_ctx->max_retries, 3u);
        std::memset(get_ctx->buf, 'Z', get_ctx->len);
        get_ctx->actual_len = get_ctx->len;
        get_ctx->status = Status::OK();
        get_ctx->cb(get_ctx);
      };

  RangeReq range_req{
      .handle = handle,
      .offset = 128,
      .length = 256,
      .dst = ReadBufView{read_slot.data(), /*offset=*/64, /*len=*/256}};
  Status range_status = Status::Internal("unset");
  store->RangeAsync(ctx_, range_req,
                    [&](Status s) { range_status = std::move(s); });
  EXPECT_TRUE(range_status.ok()) << range_status.ToString();
  EXPECT_EQ(read_slot[64], 'Z');
  EXPECT_EQ(read_slot[64 + 255], 'Z');
  EXPECT_EQ(accesser_.async_get_calls.load(), 1);

  // PrefetchAsync returns NotSupport when cache is disabled.
  Status prefetch_status = Status::OK();
  store->PrefetchAsync(ctx_, PrefetchReq{.handle = handle},
                       [&](Status s) { prefetch_status = std::move(s); });
  EXPECT_TRUE(prefetch_status.IsNotSupport()) << prefetch_status.ToString();

  // DeleteAsync is a cache-eviction no-op and MUST NOT delete backend data.
  Status del_status = Status::Internal("unset");
  store->DeleteAsync(ctx_, DeleteReq{.handle = handle},
                     [&](Status s) { del_status = std::move(s); });
  EXPECT_TRUE(del_status.ok()) << del_status.ToString();
  EXPECT_EQ(accesser_.async_delete_calls.load(), 0);

  store->Shutdown();
}

TEST_F(BlockStoreDirectTest,
       DirectPassthroughRetriesTransientErrorsAndFastFailsFatalErrors) {
  FLAGS_vfs_direct_io_max_retries = 2;
  auto store = NewBlockStore(&hub_, "uuid-direct-2", /*fs_id=*/209,
                             /*block_size=*/4 * 1024 * 1024);
  ASSERT_TRUE(store->Start().ok());

  char payload_buf[64]{'X'};
  butil::IOBuf iobuf;
  iobuf.append_user_data(payload_buf, sizeof(payload_buf), NoopDeleter);
  BlockHandle handle(209, BlockKey(2002, 0, sizeof(payload_buf)));

  // 1) When DaosAccesser Reactor already retried internally (backend_retried =
  // true), BlockStoreImpl must NOT double-retry.
  accesser_.async_put_calls.store(0);
  accesser_.on_async_put =
      [&](const std::string&,
          std::shared_ptr<blockaccess::PutObjectAsyncContext> c) {
        c->backend_retried = true;
        c->retry = 2;
        c->status = Status::Stale(ESTALE, "reactor retries exhausted");
        c->cb(c);
      };
  {
    std::promise<Status> done;
    store->PutAsync(ctx_, PutReq{.handle = handle, .data = IOBuffer(iobuf)},
                    [&](Status s) { done.set_value(std::move(s)); });
    Status st = done.get_future().get();
    EXPECT_TRUE(st.IsStale()) << st.ToString();
    EXPECT_EQ(accesser_.async_put_calls.load(), 1);
  }

  // 2) Fallback retry when backend_retried == false: 2 transient failures
  // followed by OK succeeds on attempt 3.
  accesser_.async_put_calls.store(0);
  accesser_.on_async_put =
      [&](const std::string&,
          std::shared_ptr<blockaccess::PutObjectAsyncContext> c) {
        const int call = accesser_.async_put_calls.load();
        if (call == 1) {
          c->status = Status::Stale(ESTALE, "handle excluded");
        } else if (call == 2) {
          c->status = Status::Timeout(ETIMEDOUT, "cart rpc timeout");
        } else {
          c->status = Status::OK();
        }
        c->cb(c);
      };
  {
    std::promise<Status> done;
    store->PutAsync(ctx_, PutReq{.handle = handle, .data = IOBuffer(iobuf)},
                    [&](Status s) { done.set_value(std::move(s)); });
    Status st = done.get_future().get();
    EXPECT_TRUE(st.ok()) << st.ToString();
    EXPECT_EQ(accesser_.async_put_calls.load(), 3);
  }

  // 3) Fatal error (ENOSPC) fast-fails with zero retries.
  accesser_.async_put_calls.store(0);
  accesser_.on_async_put =
      [&](const std::string&,
          std::shared_ptr<blockaccess::PutObjectAsyncContext> c) {
        c->status = Status::NoSpace(ENOSPC, "daos pool full");
        c->cb(c);
      };
  {
    std::promise<Status> done;
    store->PutAsync(ctx_, PutReq{.handle = handle, .data = IOBuffer(iobuf)},
                    [&](Status s) { done.set_value(std::move(s)); });
    Status st = done.get_future().get();
    EXPECT_TRUE(st.IsNoSpace()) << st.ToString();
    EXPECT_EQ(accesser_.async_put_calls.load(), 1);
  }

  // 4) RangeAsync transient retry + NotFound fast-fail.
  std::vector<uint8_t> rbuf(64, 0);
  RangeReq rreq{.handle = handle,
                .offset = 0,
                .length = 64,
                .dst = ReadBufView{rbuf.data(), 0, 64}};
  accesser_.async_get_calls.store(0);
  accesser_.on_async_get =
      [&](const std::string&,
          std::shared_ptr<blockaccess::GetObjectAsyncContext> c) {
        if (accesser_.async_get_calls.load() == 1) {
          c->status = Status::NetError(EIO, "transient hg error");
        } else {
          std::memset(c->buf, 'M', c->len);
          c->actual_len = c->len;
          c->status = Status::OK();
        }
        c->cb(c);
      };
  {
    std::promise<Status> done;
    store->RangeAsync(ctx_, rreq,
                      [&](Status s) { done.set_value(std::move(s)); });
    Status st = done.get_future().get();
    EXPECT_TRUE(st.ok()) << st.ToString();
    EXPECT_EQ(accesser_.async_get_calls.load(), 2);
    EXPECT_EQ(rbuf[0], 'M');
  }

  accesser_.async_get_calls.store(0);
  accesser_.on_async_get =
      [&](const std::string&,
          std::shared_ptr<blockaccess::GetObjectAsyncContext> c) {
        c->status = Status::NotFound(ENOENT, "no such object");
        c->cb(c);
      };
  {
    std::promise<Status> done;
    store->RangeAsync(ctx_, rreq,
                      [&](Status s) { done.set_value(std::move(s)); });
    Status st = done.get_future().get();
    EXPECT_TRUE(st.IsNotFound()) << st.ToString();
    EXPECT_EQ(accesser_.async_get_calls.load(), 1);
  }

  store->Shutdown();
}

TEST_F(BlockStoreDirectTest, ShutdownDrainsInflightDirectCallbacks) {
  auto store = NewBlockStore(&hub_, "uuid-direct-drain", /*fs_id=*/209,
                             /*block_size=*/4 * 1024 * 1024);
  ASSERT_TRUE(store->Start().ok());

  char payload_buf[32]{'D'};
  butil::IOBuf iobuf;
  iobuf.append_user_data(payload_buf, sizeof(payload_buf), NoopDeleter);
  BlockHandle handle(209, BlockKey(3003, 0, sizeof(payload_buf)));

  std::mutex mu;
  std::condition_variable cv;
  std::shared_ptr<blockaccess::PutObjectAsyncContext> held_ctx;
  bool release_put = false;
  std::atomic<bool> user_cb_finished{false};

  accesser_.on_async_put =
      [&](const std::string&,
          std::shared_ptr<blockaccess::PutObjectAsyncContext> c) {
        std::lock_guard<std::mutex> lock(mu);
        held_ctx = std::move(c);
        cv.notify_all();
      };

  store->PutAsync(ctx_, PutReq{.handle = handle, .data = IOBuffer(iobuf)},
                  [&](Status s) {
                    EXPECT_TRUE(s.ok()) << s.ToString();
                    std::this_thread::sleep_for(std::chrono::milliseconds(15));
                    user_cb_finished.store(true, std::memory_order_release);
                  });

  {
    std::unique_lock<std::mutex> lock(mu);
    ASSERT_TRUE(cv.wait_for(lock, std::chrono::seconds(2),
                            [&] { return held_ctx != nullptr; }));
  }

  std::thread reactor_sim([&]() {
    std::unique_lock<std::mutex> lock(mu);
    cv.wait(lock, [&] { return release_put; });
    auto c = std::move(held_ctx);
    lock.unlock();
    c->status = Status::OK();
    c->cb(c);
  });

  auto shutdown_fut =
      std::async(std::launch::async, [&]() { store->Shutdown(); });

  // Shutdown must stay blocked while held_ctx is still in flight.
  EXPECT_EQ(shutdown_fut.wait_for(std::chrono::milliseconds(20)),
            std::future_status::timeout);

  {
    std::lock_guard<std::mutex> lock(mu);
    release_put = true;
  }
  cv.notify_all();

  ASSERT_EQ(shutdown_fut.wait_for(std::chrono::seconds(5)),
            std::future_status::ready);
  EXPECT_TRUE(user_cb_finished.load(std::memory_order_acquire));
  reactor_sim.join();
}

TEST_F(BlockStoreDirectTest,
       DualModeCoexistenceFallsBackToBlockCacheWhenFlagOffOrBlockingBackend) {
  blockcache::FLAGS_shards = 2;
  blockcache::FLAGS_buffer_pool_mb = 4;
  blockcache::FLAGS_offload_threads = 2;

  char payload_buf[64]{'C'};
  butil::IOBuf iobuf;
  iobuf.append_user_data(payload_buf, sizeof(payload_buf), NoopDeleter);
  BlockHandle handle(209, BlockKey(4004, 0, sizeof(payload_buf)));
  const std::thread::id caller_tid = std::this_thread::get_id();

  std::thread::id submit_tid;
  uint32_t observed_max_retries = 99;
  accesser_.on_async_put =
      [&](const std::string&,
          std::shared_ptr<blockaccess::PutObjectAsyncContext> c) {
        submit_tid = std::this_thread::get_id();
        observed_max_retries = c->max_retries;
        c->status = Status::OK();
        c->cb(c);
      };

  // Case A: --vfs_direct_passthrough=false forces BlockCacheImpl mode even for
  // a non-blocking accesser, leaving ObjectStorage in charge of retries
  // (ctx->max_retries == 0).
  FLAGS_vfs_direct_passthrough = false;
  {
    auto store = NewBlockStore(&hub_, "uuid-cached-fallback-a", /*fs_id=*/209,
                               /*block_size=*/4 * 1024 * 1024);
    ASSERT_TRUE(store->Start().ok());
    EXPECT_TRUE(blockcache::ProcessRuntimeStarted());

    std::promise<Status> done;
    store->PutAsync(ctx_, PutReq{.handle = handle, .data = IOBuffer(iobuf)},
                    [&](Status s) { done.set_value(std::move(s)); });
    ASSERT_TRUE(done.get_future().get().ok());
    EXPECT_NE(submit_tid, caller_tid);
    EXPECT_EQ(observed_max_retries, 0u);

    store->Shutdown();
    EXPECT_FALSE(blockcache::ProcessRuntimeStarted());
  }

  // Case B: --vfs_direct_passthrough=true with a blocking backend
  // (IsNonBlockingAsync() == false, e.g. S3/RADOS or active throttle) also
  // automatically falls back to BlockCacheImpl + GlobalThreadPool.
  FLAGS_vfs_direct_passthrough = true;
  accesser_.non_blocking = false;
  submit_tid = caller_tid;
  observed_max_retries = 99;
  {
    auto store = NewBlockStore(&hub_, "uuid-cached-fallback-b", /*fs_id=*/209,
                               /*block_size=*/4 * 1024 * 1024);
    ASSERT_TRUE(store->Start().ok());
    EXPECT_TRUE(blockcache::ProcessRuntimeStarted());

    std::promise<Status> done;
    store->PutAsync(ctx_, PutReq{.handle = handle, .data = IOBuffer(iobuf)},
                    [&](Status s) { done.set_value(std::move(s)); });
    ASSERT_TRUE(done.get_future().get().ok());
    EXPECT_NE(submit_tid, caller_tid);
    EXPECT_EQ(observed_max_retries, 0u);

    store->Shutdown();
    EXPECT_FALSE(blockcache::ProcessRuntimeStarted());
  }
  accesser_.on_async_put = nullptr;
}

}  // namespace
}  // namespace vfs
}  // namespace client
}  // namespace dingofs
