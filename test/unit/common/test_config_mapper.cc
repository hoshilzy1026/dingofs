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

#include "common/config_mapper.h"

#include <unistd.h>

#include <string>

#include <gtest/gtest.h>

namespace dingofs {

TEST(ConfigMapperTest, FillsS3OptionsFromS3FsInfo) {
  pb::mds::FsInfo fs_info;
  fs_info.set_fs_type(pb::mds::FsType::S3);
  auto* s3_info = fs_info.mutable_extra()->mutable_s3_info();
  s3_info->set_ak("ak-value");
  s3_info->set_sk("sk-value");
  s3_info->set_endpoint("http://s3.example.com");
  s3_info->set_bucketname("my-bucket");

  blockaccess::BlockAccessOptions options;
  FillBlockAccessOption(fs_info, &options);

  EXPECT_EQ(options.type, blockaccess::AccesserType::kS3);
  EXPECT_EQ(options.s3_options.s3_info.ak, "ak-value");
  EXPECT_EQ(options.s3_options.s3_info.sk, "sk-value");
  EXPECT_EQ(options.s3_options.s3_info.endpoint, "http://s3.example.com");
  EXPECT_EQ(options.s3_options.s3_info.bucket_name, "my-bucket");
  // Regression: the AWS SDK log prefix must come from the --s3_*/--log_dir
  // gflags. If it stays empty the SDK writes <cwd>/<YYYY-MM-DD-HH>.log.
  EXPECT_NE(options.s3_options.aws_sdk_config.log_prefix.find(
                fmt::format("aws_sdk_{}_", getpid())),
            std::string::npos);
}

TEST(ConfigMapperTest, FillsRadosOptionsFromRadosFsInfo) {
  pb::mds::FsInfo fs_info;
  fs_info.set_fs_type(pb::mds::FsType::RADOS);
  auto* rados_info = fs_info.mutable_extra()->mutable_rados_info();
  rados_info->set_mon_host("1.2.3.4:6789");
  rados_info->set_user_name("admin");
  rados_info->set_key("secret-key");
  rados_info->set_pool_name("pool-a");

  blockaccess::BlockAccessOptions options;
  FillBlockAccessOption(fs_info, &options);

  EXPECT_EQ(options.type, blockaccess::AccesserType::kRados);
  EXPECT_EQ(options.rados_options.mon_host, "1.2.3.4:6789");
  EXPECT_EQ(options.rados_options.user_name, "admin");
  EXPECT_EQ(options.rados_options.key, "secret-key");
  EXPECT_EQ(options.rados_options.pool_name, "pool-a");
}

TEST(ConfigMapperTest, RadosClusterNameDefaultsWhenNotSetInFsInfo) {
  pb::mds::FsInfo fs_info;
  fs_info.set_fs_type(pb::mds::FsType::RADOS);
  auto* rados_info = fs_info.mutable_extra()->mutable_rados_info();
  rados_info->set_mon_host("1.2.3.4:6789");
  rados_info->set_pool_name("pool-a");
  // cluster_name intentionally left unset.

  blockaccess::RadosOptions defaults;
  const std::string default_cluster_name = defaults.cluster_name;

  blockaccess::BlockAccessOptions options;
  options.rados_options.cluster_name = default_cluster_name;
  FillBlockAccessOption(fs_info, &options);

  EXPECT_EQ(options.rados_options.cluster_name, default_cluster_name);
}

TEST(ConfigMapperTest, RadosClusterNameOverriddenWhenSetInFsInfo) {
  pb::mds::FsInfo fs_info;
  fs_info.set_fs_type(pb::mds::FsType::RADOS);
  auto* rados_info = fs_info.mutable_extra()->mutable_rados_info();
  rados_info->set_mon_host("1.2.3.4:6789");
  rados_info->set_pool_name("pool-a");
  rados_info->set_cluster_name("custom-cluster");

  blockaccess::BlockAccessOptions options;
  FillBlockAccessOption(fs_info, &options);

  EXPECT_EQ(options.rados_options.cluster_name, "custom-cluster");
}

TEST(ConfigMapperTest, FillsLocalFileOptionsFromLocalFsInfo) {
  pb::mds::FsInfo fs_info;
  fs_info.set_fs_type(pb::mds::FsType::LOCALFILE);
  fs_info.mutable_extra()->mutable_file_info()->set_path("/mnt/data");

  blockaccess::BlockAccessOptions options;
  FillBlockAccessOption(fs_info, &options);

  EXPECT_EQ(options.type, blockaccess::AccesserType::kLocalFile);
  EXPECT_EQ(options.file_options.path, "/mnt/data");
}

TEST(ConfigMapperTest, FillsDaosOptionsFromDaosFsInfoExclusiveAndShared) {
  pb::mds::FsInfo fs_info;
  fs_info.set_fs_id(42);
  fs_info.set_fs_name("daos-fs");
  fs_info.set_fs_type(pb::mds::FsType::DAOS);
  auto* d = fs_info.mutable_extra()->mutable_daos_info();
  d->set_sys_name("daos_server");
  d->set_pool("tank");
  d->set_pool_uuid("11111111-2222-3333-4444-555555555555");
  d->set_container("shared_cont");
  d->set_container_uuid("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
  d->set_exclusive_container(false);
  d->set_layout_version(1);
  d->set_otype("DAOS_OT_MULTI_UINT64");
  d->set_obj_shards(512);
  d->set_dkey_buckets(32);
  d->set_rp_oclass("S1");
  d->set_ec_oclass("EC_4P2G1");
  d->set_ec_cell_sz(65536);
  d->set_full_stripe_bytes(262144);
  d->set_rd_fac(0);  // explicit RF:0 must not be clobbered to 1
  d->set_rd_lvl(1);
  d->set_csum("crc64");
  d->set_csum_chunk_size(65536);
  d->set_csum_server_verify(false);

  blockaccess::BlockAccessOptions options;
  FillBlockAccessOption(fs_info, &options);

  EXPECT_EQ(options.type, blockaccess::AccesserType::kDaos);
  const auto& out = options.daos_options;
  EXPECT_TRUE(out.use_fs_layout);
  EXPECT_TRUE(out.verify_container_layout);
  EXPECT_EQ(out.fs_id, 42u);
  EXPECT_EQ(out.fs_name, "daos-fs");
  EXPECT_EQ(out.sys, "daos_server");
  EXPECT_EQ(out.pool, "tank");
  EXPECT_EQ(out.EffectivePool(), "11111111-2222-3333-4444-555555555555");
  EXPECT_EQ(out.EffectiveContainer(), "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee");
  EXPECT_FALSE(out.exclusive_container);
  EXPECT_EQ(out.obj_shards, 512u);
  EXPECT_EQ(out.dkey_buckets, 32u);
  EXPECT_EQ(out.rp_oclass, "S1");
  EXPECT_EQ(out.ec_oclass, "EC_4P2G1");
  EXPECT_EQ(out.ec_cell_sz, 65536u);
  EXPECT_EQ(out.full_stripe_bytes, 262144u);
  EXPECT_EQ(out.rd_fac, 0u);
  EXPECT_EQ(out.rd_lvl, 1u);
  EXPECT_EQ(out.csum, "crc64");
  EXPECT_EQ(out.csum_chunk_size, 65536u);
  EXPECT_FALSE(out.csum_server_verify);

  // Verify defaults when optional fields are omitted.
  pb::mds::FsInfo minimal_fs;
  minimal_fs.set_fs_id(7);
  minimal_fs.set_fs_name("min-daos");
  minimal_fs.set_fs_type(pb::mds::FsType::DAOS);
  minimal_fs.mutable_extra()->mutable_daos_info()->set_pool("p0");
  minimal_fs.mutable_extra()->mutable_daos_info()->set_container("c0");

  blockaccess::BlockAccessOptions min_opts;
  FillBlockAccessOption(minimal_fs, &min_opts);
  EXPECT_TRUE(min_opts.daos_options.exclusive_container);
  EXPECT_EQ(min_opts.daos_options.rd_fac, 1u);
  EXPECT_TRUE(min_opts.daos_options.csum_server_verify);
  EXPECT_EQ(min_opts.daos_options.obj_shards, 1024u);
  EXPECT_EQ(min_opts.daos_options.dkey_buckets, 64u);
  EXPECT_EQ(min_opts.daos_options.EffectivePool(), "p0");
  EXPECT_EQ(min_opts.daos_options.EffectiveContainer(), "c0");
}

TEST(ConfigMapperDeathTest, S3TypeWithoutS3InfoAborts) {
  pb::mds::FsInfo fs_info;
  fs_info.set_fs_type(pb::mds::FsType::S3);
  blockaccess::BlockAccessOptions options;
  EXPECT_DEATH(FillBlockAccessOption(fs_info, &options), "S3 info not set");
}

TEST(ConfigMapperDeathTest, DaosTypeWithoutDaosInfoAborts) {
  pb::mds::FsInfo fs_info;
  fs_info.set_fs_type(pb::mds::FsType::DAOS);
  blockaccess::BlockAccessOptions options;
  EXPECT_DEATH(FillBlockAccessOption(fs_info, &options), "DAOS info not set");
}

}  // namespace dingofs
