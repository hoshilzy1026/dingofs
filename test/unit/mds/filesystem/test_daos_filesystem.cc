// Copyright (c) 2026 dingodb.com, Inc. All Rights Reserved
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

#include <gtest/gtest.h>

#include <functional>
#include <string>

#include "common/options/mds.h"
#include "dingofs/error.pb.h"
#include "dingofs/mds.pb.h"
#include "mds/common/codec.h"
#include "mds/common/tracing.h"
#include "mds/coordinator/dummy_coordinator_client.h"
#include "mds/filesystem/filesystem.h"
#include "mds/filesystem/id_generator.h"
#include "mds/filesystem/store_operation.h"
#include "mds/storage/dummy_storage.h"

namespace dingofs {
namespace mds {
namespace unit_test {
namespace {

pb::mds::FsInfo MakePersistedDaosFsInfo(uint32_t fs_id,
                                        const std::string& fs_name) {
  pb::mds::FsInfo fs_info;
  fs_info.set_fs_id(fs_id);
  fs_info.set_fs_name(fs_name);
  fs_info.set_fs_type(pb::mds::FsType::DAOS);
  fs_info.set_status(pb::mds::FsStatus::NORMAL);
  fs_info.set_root_ino(1);
  fs_info.set_block_size(4 * 1024 * 1024);
  fs_info.set_chunk_size(64 * 1024 * 1024);
  fs_info.set_capacity(10ULL * 1024 * 1024 * 1024);
  fs_info.set_owner("dingo");
  fs_info.set_recycle_time_hour(1);
  fs_info.set_trash_days(1);
  fs_info.set_enable_dir_stats(true);
  fs_info.set_enable_uid_gid_map(true);
  fs_info.set_version(1);

  auto* d = fs_info.mutable_extra()->mutable_daos_info();
  d->set_sys_name("daos_server");
  d->set_pool("tank");
  d->set_pool_uuid("11111111-2222-3333-4444-555555555555");
  d->set_container("dingofs_501");
  d->set_container_uuid("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
  d->set_exclusive_container(true);
  d->set_layout_version(1);
  d->set_otype("DAOS_OT_MULTI_UINT64");
  d->set_obj_shards(1024);
  d->set_dkey_buckets(64);
  d->set_rp_oclass("RP_2G1");
  d->set_ec_oclass("EC_2P1G1");
  d->set_ec_cell_sz(131072);
  d->set_full_stripe_bytes(262144);
  d->set_rd_fac(1);
  d->set_rd_lvl(2);
  d->set_csum("crc32");
  d->set_csum_chunk_size(32768);
  d->set_csum_server_verify(true);
  return fs_info;
}

class DaosControlPlaneTest : public ::testing::Test {
 protected:
  void SetUp() override {
    auto coor = DummyCoordinatorClient::New();
    ASSERT_TRUE(coor->Init(""));

    auto fs_id_gen = CoorAutoIncrementIdGenerator::New(
        coor, "daos-ut-fs-id", 71001, 20000, 8);
    ASSERT_TRUE(fs_id_gen->Init());

    auto slice_id_gen = CoorAutoIncrementIdGenerator::NewShare(
        coor, "daos-ut-slice-id", 71002, 20001, 8);
    ASSERT_TRUE(slice_id_gen->Init());

    kv_storage_ = DummyStorage::New();
    ASSERT_TRUE(kv_storage_->Init(""));

    op_processor_ = OperationProcessor::New(kv_storage_);
    ASSERT_TRUE(op_processor_->Init());

    MDSMeta self_mds;
    self_mds.SetID(1000);
    self_mds.SetHost("127.0.0.1");
    self_mds.SetPort(7400);
    self_mds.SetState(MDSMeta::State::kNormal);

    auto mds_map = MDSMetaMap::New();
    mds_map->UpsertMDSMeta(self_mds);

    fs_set_ = FileSystemSet::New(kv_storage_, self_mds, mds_map, op_processor_,
                                 nullptr);
    ASSERT_TRUE(fs_set_->Init());
  }

  void TearDown() override {
    fs_set_.reset();
    if (op_processor_ != nullptr) {
      op_processor_->Stop();
      op_processor_.reset();
    }
  }

  Status RunAloneOp(Operation* op) { return op_processor_->RunAlone(op); }

  KVStorageSPtr kv_storage_;
  OperationProcessorSPtr op_processor_;
  FileSystemSetSPtr fs_set_;
};

TEST_F(DaosControlPlaneTest, CreateFsValidatesDaosParametersBeforeProvisioning) {
  auto make_base_param = []() {
    FileSystemSet::CreateFsParam p;
    p.fs_name = "bad_daos_fs";
    p.fs_type = pb::mds::FsType::DAOS;
    p.block_size = 4 * 1024 * 1024;
    p.chunk_size = 64 * 1024 * 1024;
    p.partition_type = pb::mds::PartitionType::MONOLITHIC_PARTITION;
    return p;
  };

  FsInfoEntry out;
  const std::string saved_default_pool = FLAGS_mds_daos_default_pool;
  struct RestoreDefaultPool {
    std::string val;
    ~RestoreDefaultPool() { FLAGS_mds_daos_default_pool = val; }
  } restore_pool{saved_default_pool};

  // Empty pool & pool_uuid when mds_daos_default_pool is unset
  {
    FLAGS_mds_daos_default_pool.clear();
    auto p = make_base_param();
    Status st = fs_set_->CreateFs(p, out);
    EXPECT_EQ(st.error_code(), pb::error::EILLEGAL_PARAMTETER);
  }
  FLAGS_mds_daos_default_pool = saved_default_pool;

  // Shared container mode (exclusive_container=false) MUST be rejected.
  {
    auto p = make_base_param();
    auto* d = p.fs_extra.mutable_daos_info();
    d->set_exclusive_container(false);
    Status st = fs_set_->CreateFs(p, out);
    EXPECT_EQ(st.error_code(), pb::error::EILLEGAL_PARAMTETER);
  }

  // Invalid non-power-of-two obj_shards (even when relying on default pool)
  {
    auto p = make_base_param();
    auto* d = p.fs_extra.mutable_daos_info();
    d->set_obj_shards(100);
    Status st = fs_set_->CreateFs(p, out);
    EXPECT_EQ(st.error_code(), pb::error::EILLEGAL_PARAMTETER);
  }

  // Invalid non-power-of-two dkey_buckets
  {
    auto p = make_base_param();
    auto* d = p.fs_extra.mutable_daos_info();
    d->set_pool("tank");
    d->set_dkey_buckets(30);
    Status st = fs_set_->CreateFs(p, out);
    EXPECT_EQ(st.error_code(), pb::error::EILLEGAL_PARAMTETER);
  }

  // Invalid ec_oclass
  {
    auto p = make_base_param();
    auto* d = p.fs_extra.mutable_daos_info();
    d->set_pool("tank");
    d->set_ec_oclass("INVALID_EC");
    Status st = fs_set_->CreateFs(p, out);
    EXPECT_EQ(st.error_code(), pb::error::EILLEGAL_PARAMTETER);
  }
}

TEST_F(DaosControlPlaneTest,
       UpdateFsOperationRejectsAllAddressingMutationsAndAllowsRuntimeUpdates) {
  const std::string fs_name = "daos_immutable_fs";
  const auto initial = MakePersistedDaosFsInfo(501, fs_name);

  Trace trace;
  CreateFsOperation create_op(trace, initial);
  ASSERT_TRUE(RunAloneOp(&create_op).ok());

  auto expect_immutable_rejected =
      [&](const std::function<void(pb::mds::DaosInfo*)>& mutate) {
        pb::mds::FsInfo req = initial;
        mutate(req.mutable_extra()->mutable_daos_info());
        Trace utrace;
        UpdateFsOperation upd_op(utrace, fs_name, req);
        Status st = RunAloneOp(&upd_op);
        EXPECT_EQ(st.error_code(), pb::error::EILLEGAL_PARAMTETER)
            << st.error_str();
      };

  expect_immutable_rejected([](auto* d) { d->set_pool("other_pool"); });
  expect_immutable_rejected(
      [](auto* d) { d->set_pool_uuid("99999999-2222-3333-4444-555555555555"); });
  expect_immutable_rejected([](auto* d) { d->set_container("other_cont"); });
  expect_immutable_rejected([](auto* d) {
    d->set_container_uuid("99999999-bbbb-cccc-dddd-eeeeeeeeeeee");
  });
  expect_immutable_rejected(
      [](auto* d) { d->set_exclusive_container(false); });
  expect_immutable_rejected([](auto* d) { d->set_layout_version(2); });
  expect_immutable_rejected(
      [](auto* d) { d->set_otype("DAOS_OT_MULTI_HASHED"); });
  expect_immutable_rejected([](auto* d) { d->set_obj_shards(512); });
  expect_immutable_rejected([](auto* d) { d->set_dkey_buckets(32); });
  expect_immutable_rejected([](auto* d) { d->set_rp_oclass("RP_3G1"); });
  expect_immutable_rejected([](auto* d) { d->set_ec_oclass("EC_4P2G1"); });
  expect_immutable_rejected([](auto* d) { d->set_ec_cell_sz(65536); });
  expect_immutable_rejected([](auto* d) { d->set_full_stripe_bytes(524288); });

  // Allowed updates: read-modify-write flipping trash_days / enable_dir_stats
  // and updating mutable runtime hint sys_name!
  pb::mds::FsInfo valid_rmw = initial;
  valid_rmw.set_trash_days(7);
  valid_rmw.set_enable_dir_stats(false);
  valid_rmw.mutable_extra()->mutable_daos_info()->set_sys_name("daos_new_sys");

  {
    Trace utrace;
    UpdateFsOperation upd_op(utrace, fs_name, valid_rmw);
    Status st = RunAloneOp(&upd_op);
    ASSERT_TRUE(st.ok()) << st.error_str();
  }

  Trace gtrace;
  GetFsOperation get_op(gtrace, fs_name);
  ASSERT_TRUE(RunAloneOp(&get_op).ok());
  const auto& updated = get_op.GetResult().fs_info;
  EXPECT_EQ(updated.trash_days(), 7u);
  EXPECT_FALSE(updated.enable_dir_stats());
  EXPECT_EQ(updated.extra().daos_info().sys_name(), "daos_new_sys");
  EXPECT_EQ(updated.extra().daos_info().obj_shards(), 1024u);
  EXPECT_EQ(updated.extra().daos_info().dkey_buckets(), 64u);
  EXPECT_EQ(updated.extra().daos_info().full_stripe_bytes(), 262144u);
  EXPECT_TRUE(updated.extra().daos_info().exclusive_container());
}

TEST_F(DaosControlPlaneTest, UpdateFsRejectsDaosExtraOnNonDaosFilesystem) {
  pb::mds::FsInfo s3_fs;
  s3_fs.set_fs_id(601);
  s3_fs.set_fs_name("s3_only_fs");
  s3_fs.set_fs_type(pb::mds::FsType::S3);
  s3_fs.set_status(pb::mds::FsStatus::NORMAL);
  s3_fs.set_block_size(4 * 1024 * 1024);
  s3_fs.set_chunk_size(64 * 1024 * 1024);
  s3_fs.mutable_extra()->mutable_s3_info()->set_endpoint("http://127.0.0.1");

  Trace ctrace;
  CreateFsOperation create_op(ctrace, s3_fs);
  ASSERT_TRUE(RunAloneOp(&create_op).ok());

  pb::mds::FsInfo bad_req;
  bad_req.mutable_extra()->mutable_daos_info()->set_sys_name("daos_sys");
  Trace utrace;
  UpdateFsOperation upd_op(utrace, "s3_only_fs", bad_req);
  Status st = RunAloneOp(&upd_op);
  EXPECT_EQ(st.error_code(), pb::error::EILLEGAL_PARAMTETER);
}

TEST_F(DaosControlPlaneTest, DeleteFsKeepDataImmediatelyCleansDaosMetadata) {
  const std::string fs_name = "daos_del_keep_fs";
  const uint32_t fs_id = 701;
  auto range = MetaCodec::GetFsMetaTableRange(fs_id);
  KVStorage::TableOption opt{.start_key = range.start, .end_key = range.end};
  int64_t table_id = 0;
  ASSERT_TRUE(kv_storage_->CreateTable("daos_ut_meta_701", opt, table_id).ok());

  auto initial = MakePersistedDaosFsInfo(fs_id, fs_name);
  Trace ctrace;
  CreateFsOperation create_op(ctrace, initial);
  ASSERT_TRUE(RunAloneOp(&create_op).ok());

  Context ctx;
  Status st = fs_set_->DeleteFs(ctx, fs_name, /*is_force=*/true,
                                /*keep_data=*/true, /*immediately=*/true);
  ASSERT_TRUE(st.ok()) << st.error_str();

  FsInfoEntry fetched;
  Status gst = fs_set_->GetFsInfo(ctx, fs_name, fetched);
  EXPECT_EQ(gst.error_code(), pb::error::ENOT_FOUND);
}

}  // namespace
}  // namespace unit_test
}  // namespace mds
}  // namespace dingofs
