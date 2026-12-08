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

#include <gtest/gtest.h>

#include <atomic>
#include <cstring>
#include <functional>
#include <list>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "blockcache/object/client.h"
#include "blockcache/object/object.h"
#include "common/blockaccess/block_accesser.h"
#include "test/unit/blockcache/base/runtime.h"

namespace dingofs {
namespace blockcache {
namespace {

class StubDaosBlockAccesser : public blockaccess::BlockAccesser {
 public:
  bool non_blocking{true};
  std::atomic<int> put_calls{0};
  std::atomic<int> get_calls{0};
  std::thread::id last_submit_tid{};
  std::string stored_data;
  std::string last_key;
  size_t last_segment_count{0};
  std::function<Status(int)> put_responder;
  std::function<Status(int)> get_responder;

  Status Init() override { return Status::OK(); }
  Status Stop() override { return Status::OK(); }
  bool ContainerExist() override { return true; }
  bool IsNonBlockingAsync() const override { return non_blocking; }

  Status Put(const std::string&, const blockaccess::PutPayload&) override {
    return Status::NotSupport("sync unused");
  }

  void AsyncPut(
      const std::string& key,
      std::shared_ptr<blockaccess::PutObjectAsyncContext> ctx) override {
    const int attempt = ++put_calls;
    last_submit_tid = std::this_thread::get_id();
    last_key = key;
    last_segment_count = ctx->payload.SegmentCount();
    stored_data.clear();
    for (const auto& seg : ctx->payload.Segments()) {
      stored_data.append(seg.data, seg.size);
    }
    ctx->status = put_responder ? put_responder(attempt) : Status::OK();
    ctx->cb(ctx);
  }

  Status Get(const std::string&, std::string*) override {
    return Status::NotSupport("sync unused");
  }

  void AsyncGet(
      const std::string& key,
      std::shared_ptr<blockaccess::GetObjectAsyncContext> ctx) override {
    const int attempt = ++get_calls;
    last_submit_tid = std::this_thread::get_id();
    last_key = key;
    Status st = get_responder ? get_responder(attempt) : Status::OK();
    if (st.ok()) {
      const size_t off = static_cast<size_t>(ctx->offset);
      if (off + ctx->len <= stored_data.size()) {
        std::memcpy(ctx->buf, stored_data.data() + off, ctx->len);
        ctx->actual_len = ctx->len;
      } else {
        st = Status::NotFound("out of range");
      }
    }
    ctx->status = st;
    ctx->cb(ctx);
  }

  Status Range(const std::string&, off_t, size_t, char*) override {
    return Status::NotSupport("sync unused");
  }
  bool BlockExist(const std::string&) override { return !stored_data.empty(); }
  Status Delete(const std::string&) override { return Status::OK(); }
  void AsyncDelete(
      const std::string&,
      std::shared_ptr<blockaccess::DeleteObjectAsyncContext> ctx) override {
    ctx->status = Status::OK();
    ctx->cb(ctx);
  }
  Status BatchDelete(const std::list<std::string>&) override {
    return Status::OK();
  }
  void AsyncBatchDelete(
      const std::list<std::string>&,
      std::shared_ptr<blockaccess::BatchDeleteObjectAsyncContext> ctx)
      override {
    ctx->status = Status::OK();
    ctx->cb(ctx);
  }
};

class StubStorageClient : public StorageClient {
 public:
  explicit StubStorageClient(blockaccess::BlockAccesser* accesser)
      : StorageClient(nullptr), accesser_(accesser) {}

  Status GetOrCreate(uint64_t,
                     blockaccess::BlockAccesser** accesser) override {
    ++get_or_create_calls;
    *accesser = accesser_;
    return Status::OK();
  }

  bool TryGetExisting(uint64_t,
                      blockaccess::BlockAccesser** accesser) override {
    ++try_get_calls;
    if (!allow_try_get) return false;
    *accesser = accesser_;
    return accesser_ != nullptr;
  }

  blockaccess::BlockAccesser* accesser_{nullptr};
  bool allow_try_get{true};
  std::atomic<int> get_or_create_calls{0};
  std::atomic<int> try_get_calls{0};
};

class ObjectStorageDaosFastPathTest : public ::testing::Test {
 protected:
  ScopedRuntime runtime_;
};

TEST_F(ObjectStorageDaosFastPathTest,
       InlineSubmitRunsDirectlyOnShardWithoutThreadPoolHop) {
  StubDaosBlockAccesser accesser;
  accesser.non_blocking = true;
  StubStorageClient client(&accesser);
  client.Start();
  ObjectStorage storage(&client);

  const std::string seg1 = "hello-zero-copy-";
  const std::string seg2 = "daos-scatter-gather";
  const BufferView views[] = {
      {seg1.data(), static_cast<uint32_t>(seg1.size())},
      {seg2.data(), static_cast<uint32_t>(seg2.size())},
  };
  const BlockHandle handle{
      .fs_id = 77,
      .id = 9001,
      .index = 2,
      .size = static_cast<uint32_t>(seg1.size() + seg2.size()),
  };

  std::thread::id shard_tid{};
  Status put_st = RunOnShard(0, [&]() -> Future<Status> {
    shard_tid = std::this_thread::get_id();
    co_return co_await storage.Put(handle, BufferViews(views, 2));
  });
  ASSERT_TRUE(put_st.ok()) << put_st.ToString();
  EXPECT_EQ(accesser.put_calls.load(), 1);
  EXPECT_EQ(accesser.last_submit_tid, shard_tid);
  EXPECT_EQ(client.try_get_calls.load(), 1);
  EXPECT_EQ(client.get_or_create_calls.load(), 0);
  EXPECT_EQ(accesser.last_segment_count, 2u);
  EXPECT_EQ(accesser.stored_data, seg1 + seg2);

  std::string read_buf(9, '\0');
  Status get_st = RunOnShard(0, [&]() -> Future<Status> {
    co_return co_await storage.Get(handle, /*offset=*/6, /*length=*/9,
                                   read_buf.data());
  });
  ASSERT_TRUE(get_st.ok()) << get_st.ToString();
  EXPECT_EQ(read_buf, "zero-copy");
  EXPECT_EQ(accesser.last_submit_tid, shard_tid);
  client.Shutdown();
}

TEST_F(ObjectStorageDaosFastPathTest,
       BlockingAccesserFallsBackToGlobalThreadPool) {
  StubDaosBlockAccesser accesser;
  accesser.non_blocking = false;
  StubStorageClient client(&accesser);
  client.Start();
  ObjectStorage storage(&client);

  const std::string data = "offloaded";
  const BufferView view{data.data(), static_cast<uint32_t>(data.size())};
  const BlockHandle handle{.fs_id = 77, .id = 1, .index = 0, .size = 9};

  std::thread::id shard_tid{};
  Status st = RunOnShard(0, [&]() -> Future<Status> {
    shard_tid = std::this_thread::get_id();
    co_return co_await storage.Put(handle, BufferViews(&view, 1));
  });
  ASSERT_TRUE(st.ok()) << st.ToString();
  EXPECT_NE(accesser.last_submit_tid, shard_tid);
  EXPECT_EQ(client.get_or_create_calls.load(), 1);
  client.Shutdown();
}

TEST_F(ObjectStorageDaosFastPathTest,
       UnretriableDaosErrorsStopImmediatelyWhileStaleHandleRetries) {
  StubDaosBlockAccesser accesser;
  accesser.non_blocking = true;
  StubStorageClient client(&accesser);
  client.Start();
  ObjectStorage storage(&client);

  const std::string data = "payload";
  const BufferView view{data.data(), static_cast<uint32_t>(data.size())};
  const BlockHandle handle{.fs_id = 88, .id = 55, .index = 0, .size = 7};

  // Unretriable DAOS errors: ENOSPC (-DER_NOSPACE), EACCES (-DER_NO_PERM),
  // EINVAL (-DER_INVAL) must NOT retry 10 times!
  for (const Status& fatal_err : {
           Status::NoSpace(ENOSPC, "DER_NOSPACE"),
           Status::NoPermission(EACCES, "DER_NO_PERM"),
           Status::InvalidParam(EINVAL, "DER_INVAL"),
       }) {
    accesser.put_calls = 0;
    accesser.put_responder = [fatal_err](int) { return fatal_err; };
    Status st = RunOnShard(0, [&]() -> Future<Status> {
      co_return co_await storage.Put(handle, BufferViews(&view, 1),
                                     ObjectPutOption{.max_tries = 5});
    });
    EXPECT_FALSE(st.ok());
    EXPECT_EQ(accesser.put_calls.load(), 1)
        << "Unexpected retry for unretriable status: " << fatal_err.ToString();
  }

  // Retriable DAOS stale-handle error (-DER_EXCLUDED -> Status::Stale) retries
  // once and succeeds on attempt 2!
  accesser.put_calls = 0;
  accesser.put_responder = [](int attempt) {
    return attempt == 1 ? Status::Stale(ESTALE, "DER_EXCLUDED") : Status::OK();
  };
  Status retry_st = RunOnShard(0, [&]() -> Future<Status> {
    co_return co_await storage.Put(handle, BufferViews(&view, 1),
                                   ObjectPutOption{.max_tries = 3});
  });
  EXPECT_TRUE(retry_st.ok()) << retry_st.ToString();
  EXPECT_EQ(accesser.put_calls.load(), 2);

  client.Shutdown();
}

}  // namespace
}  // namespace blockcache
}  // namespace dingofs
