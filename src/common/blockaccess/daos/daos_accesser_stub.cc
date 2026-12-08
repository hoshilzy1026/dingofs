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

#include "common/blockaccess/daos/daos_accesser.h"

#include <glog/logging.h>

namespace dingofs {
namespace blockaccess {

Status ProvisionDaosContainerForCreateFs(DaosOptions*,
                                         bool* created_new_container) {
  if (created_new_container != nullptr) *created_new_container = false;
  return Status::NotSupport(
      "DAOS support is not linked (rebuild with -DWITH_LIBDAOS=ON)");
}

Status RollbackDaosContainerForCreateFs(const DaosOptions&, bool) {
  return Status::NotSupport("DAOS support is not linked");
}

Status RecycleDaosFsData(const DaosOptions&) {
  return Status::NotSupport("DAOS support is not linked");
}

Status QueryDaosPoolSpace(const std::string&, const std::string&,
                          DaosPoolSpaceInfo*) {
  return Status::NotSupport("DAOS support is not linked");
}

struct DaosAccesser::Impl {};

DaosAccesser::DaosAccesser(const DaosOptions& options) : options_(options) {}

DaosAccesser::~DaosAccesser() = default;

bool DaosAccesser::Init() {
  LOG(ERROR) << "DAOS block access is not linked. Rebuild with "
                "-DWITH_LIBDAOS=ON -DDAOS_ROOT=<prefix>";
  return false;
}

bool DaosAccesser::Stop() { return true; }

bool DaosAccesser::ContainerExist() { return false; }

Status DaosAccesser::Put(const std::string&, const PutPayload&) {
  return Status::NotSupport("DAOS block access is not linked");
}

void DaosAccesser::AsyncPut(const std::string&,
                            std::shared_ptr<PutObjectAsyncContext> context) {
  context->status = Status::NotSupport("DAOS block access is not linked");
  context->cb(context);
}

Status DaosAccesser::Get(const std::string&, std::string*) {
  return Status::NotSupport("DAOS block access is not linked");
}

Status DaosAccesser::Range(const std::string&, off_t, size_t, char*) {
  return Status::NotSupport("DAOS block access is not linked");
}

void DaosAccesser::AsyncGet(const std::string&,
                            std::shared_ptr<GetObjectAsyncContext> context) {
  context->status = Status::NotSupport("DAOS block access is not linked");
  context->cb(context);
}

bool DaosAccesser::BlockExist(const std::string&) { return false; }

Status DaosAccesser::Delete(const std::string&) {
  return Status::NotSupport("DAOS block access is not linked");
}

void DaosAccesser::AsyncDelete(
    const std::string&, std::shared_ptr<DeleteObjectAsyncContext> context) {
  context->status = Status::NotSupport("DAOS block access is not linked");
  context->cb(context);
}

Status DaosAccesser::BatchDelete(const std::list<std::string>& keys) {
  if (keys.empty()) return Status::OK();
  return Status::NotSupport("DAOS block access is not linked");
}

void DaosAccesser::AsyncBatchDelete(
    const std::list<std::string>& keys,
    std::shared_ptr<BatchDeleteObjectAsyncContext> context) {
  if (keys.empty()) {
    context->status = Status::OK();
    context->cb(context);
    return;
  }
  context->status = Status::NotSupport("DAOS block access is not linked");
  context->cb(context);
}

}  // namespace blockaccess
}  // namespace dingofs
