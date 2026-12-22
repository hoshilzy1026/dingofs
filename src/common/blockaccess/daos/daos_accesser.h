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

#ifndef DINGOFS_COMMON_BLOCK_ACCESS_DAOS_ACCESSER_H_
#define DINGOFS_COMMON_BLOCK_ACCESS_DAOS_ACCESSER_H_

#include <list>
#include <memory>
#include <string>

#include "common/blockaccess/accesser.h"
#include "common/blockaccess/daos/daos_common.h"

namespace dingofs {
namespace blockaccess {

// Control-plane helper for MDS CreateFs (1 FS = 1 exclusive unlabeled UUID
// container):
// - Normalizes & validates *opts (enforcing exclusive_container == true);
// - Connects to pool and fills opts->pool_uuid;
// - Creates a brand-new unlabeled dedicated container via daos_cont_create
//   (with rd_fac, rd_lvl, ec_cell_sz, csum properties), writes
//   dingofs.container.mode="exclusive" and dingofs.fs.layout;
// - Clears opts->container, fills opts->container_uuid, and sets
//   *created_new_container = true.
Status ProvisionDaosContainerForCreateFs(DaosOptions* opts,
                                         bool* created_new_container);

// Control-plane rollback helper when MDS KV persistence fails after
// ProvisionDaosContainerForCreateFs succeeded.
Status RollbackDaosContainerForCreateFs(const DaosOptions& opts,
                                        bool created_new_container);

// Control-plane helper for MDS GC ScanDelFs (RECYCLING state, keep_data=false):
// Verifies container is not marked "shared" and destroys the entire exclusive
// container in O(1) via daos_cont_destroy(force=1).
Status RecycleDaosFsData(const DaosOptions& opts);

// Control-plane helper for MDS StatFs (df -h) & fsstat_service monitoring:
// Queries SCM & NVMe total/free bytes, disabled targets, and rebuild status.
Status QueryDaosPoolSpace(const std::string& sys, const std::string& pool,
                          DaosPoolSpaceInfo* info);

// libdaos native block data-plane accesser.
// Built for real only with -DWITH_LIBDAOS=ON; otherwise stubbed cleanly.
class DaosAccesser : public Accesser {
 public:
  explicit DaosAccesser(const DaosOptions& options);
  ~DaosAccesser() override;

  bool Init() override;
  bool Stop() override;

  bool ContainerExist() override;

  Status Put(const std::string& key, const PutPayload& payload) override;
  void AsyncPut(const std::string& key,
                std::shared_ptr<PutObjectAsyncContext> context) override;

  Status Get(const std::string& key, std::string* data) override;
  Status Range(const std::string& key, off_t offset, size_t length,
               char* buffer) override;
  void AsyncGet(const std::string& key,
                std::shared_ptr<GetObjectAsyncContext> context) override;

  bool BlockExist(const std::string& key) override;

  Status Delete(const std::string& key) override;
  void AsyncDelete(const std::string& key,
                   std::shared_ptr<DeleteObjectAsyncContext> context) override;

  Status BatchDelete(const std::list<std::string>& keys) override;
  void AsyncBatchDelete(
      const std::list<std::string>& keys,
      std::shared_ptr<BatchDeleteObjectAsyncContext> context) override;

 private:
  struct Impl;

  const DaosOptions options_;
  std::unique_ptr<Impl> impl_;
};

}  // namespace blockaccess
}  // namespace dingofs

#endif  // DINGOFS_COMMON_BLOCK_ACCESS_DAOS_ACCESSER_H_
