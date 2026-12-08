/*
 * Copyright (c) 2025 dingodb.com, Inc. All Rights Reserved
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

#ifndef DINGOFS_COMMON_CONFIG_MAPPER_H_
#define DINGOFS_COMMON_CONFIG_MAPPER_H_

#include "common/blockaccess/accesser_common.h"
#include "dingofs/mds.pb.h"

namespace dingofs {

static inline void FillDaosOptionsFromProto(
    uint32_t fs_id, const std::string& fs_name,
    const pb::mds::DaosInfo& daos_info, blockaccess::DaosOptions* out) {
  out->use_fs_layout = true;
  out->verify_container_layout = true;
  out->fs_id = fs_id;
  out->fs_name = fs_name;
  out->sys = daos_info.sys_name();
  out->pool = daos_info.pool();
  out->pool_uuid = daos_info.pool_uuid();
  out->container = daos_info.container();
  out->container_uuid = daos_info.container_uuid();
  out->exclusive_container = daos_info.has_exclusive_container()
                                 ? daos_info.exclusive_container()
                                 : true;
  out->layout_version =
      daos_info.layout_version() > 0 ? daos_info.layout_version() : 1;
  out->otype = daos_info.otype().empty() ? "DAOS_OT_MULTI_UINT64"
                                         : daos_info.otype();
  out->obj_shards =
      daos_info.obj_shards() > 0 ? daos_info.obj_shards() : 1024;
  out->dkey_buckets =
      daos_info.dkey_buckets() > 0 ? daos_info.dkey_buckets() : 64;
  out->rp_oclass =
      daos_info.rp_oclass().empty() ? "RP_2G1" : daos_info.rp_oclass();
  out->ec_oclass = daos_info.ec_oclass();
  out->ec_cell_sz =
      daos_info.ec_cell_sz() > 0 ? daos_info.ec_cell_sz() : 131072;
  out->full_stripe_bytes = daos_info.full_stripe_bytes();
  out->rd_fac = daos_info.has_rd_fac() ? daos_info.rd_fac() : 1;
  out->rd_lvl = daos_info.rd_lvl() > 0 ? daos_info.rd_lvl() : 2;
  out->csum = daos_info.csum().empty() ? "crc32" : daos_info.csum();
  out->csum_chunk_size =
      daos_info.csum_chunk_size() > 0 ? daos_info.csum_chunk_size() : 32768;
  out->csum_server_verify = daos_info.has_csum_server_verify()
                                ? daos_info.csum_server_verify()
                                : true;
}

static inline void FillBlockAccessOption(
    const pb::mds::FsInfo& fs_info,
    blockaccess::BlockAccessOptions* block_access_opt) {
  if (fs_info.fs_type() == pb::mds::FsType::S3) {
    CHECK(fs_info.extra().has_s3_info()) << "ilegall fs_info, S3 info not set";

    const auto& s3_info = fs_info.extra().s3_info();

    block_access_opt->type = blockaccess::AccesserType::kS3;
    block_access_opt->s3_options.s3_info.ak = s3_info.ak();
    block_access_opt->s3_options.s3_info.sk = s3_info.sk();
    block_access_opt->s3_options.s3_info.endpoint = s3_info.endpoint();
    block_access_opt->s3_options.s3_info.bucket_name = s3_info.bucketname();
    // S3 backend config (log dir/prefix, crt client, timeouts, ...) comes
    // from the --s3_* gflags; without this the AWS SDK falls back to an empty
    // log prefix and writes <cwd>/<YYYY-MM-DD-HH>.log.
    blockaccess::FillAwsSdkConfigFromGFlags(
        &block_access_opt->s3_options.aws_sdk_config);
  } else if (fs_info.fs_type() == pb::mds::FsType::RADOS) {
    CHECK(fs_info.extra().has_rados_info())
        << "ilegall storage_info, RADOS info not set";

    const auto& rados_info = fs_info.extra().rados_info();

    block_access_opt->type = blockaccess::AccesserType::kRados;
    block_access_opt->rados_options.mon_host = rados_info.mon_host();
    block_access_opt->rados_options.user_name = rados_info.user_name();
    block_access_opt->rados_options.key = rados_info.key();
    block_access_opt->rados_options.pool_name = rados_info.pool_name();
    if (!rados_info.cluster_name().empty()) {
      block_access_opt->rados_options.cluster_name = rados_info.cluster_name();
    }
  } else if (fs_info.fs_type() == pb::mds::FsType::LOCALFILE) {
    CHECK(fs_info.extra().has_file_info())
        << "ilegall fs_info, file info not set";

    const auto& file_info = fs_info.extra().file_info();

    block_access_opt->type = blockaccess::AccesserType::kLocalFile;
    block_access_opt->file_options.path = file_info.path();
  } else if (fs_info.fs_type() == pb::mds::FsType::DAOS) {
    CHECK(fs_info.extra().has_daos_info())
        << "illegal fs_info, DAOS info not set";

    block_access_opt->type = blockaccess::AccesserType::kDaos;
    FillDaosOptionsFromProto(fs_info.fs_id(), fs_info.fs_name(),
                             fs_info.extra().daos_info(),
                             &block_access_opt->daos_options);
  } else {
    CHECK(false) << "Unsupported fs type: "
                 << pb::mds::FsType_Name(fs_info.fs_type());
  }
}

}  // namespace dingofs

#endif  // DINGOFS_COMMON_CONFIG_MAPPER_H_
