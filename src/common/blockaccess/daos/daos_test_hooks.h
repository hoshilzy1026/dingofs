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

#ifndef DINGOFS_COMMON_BLOCK_ACCESS_DAOS_TEST_HOOKS_H_
#define DINGOFS_COMMON_BLOCK_ACCESS_DAOS_TEST_HOOKS_H_

#include <daos.h>
#include <daos_cont.h>
#include <daos_event.h>
#include <daos_obj.h>
#include <daos_pool.h>

namespace dingofs {
namespace blockaccess {

// Internal seam allowing unit tests to intercept libdaos C API calls on
// DaosRuntime and DaosAccesser (e.g. enforcing libdaos's -DER_BUSY child-handle
// invariants and simulating -DER_NO_HDL / daos_agent restart without a live
// DAOS cluster). Production always uses the default direct pass-through table.
struct DaosClientOps {
  decltype(&daos_init) init;
  decltype(&daos_fini) fini;
  decltype(&daos_pool_connect) pool_connect;
  decltype(&daos_pool_disconnect) pool_disconnect;
  decltype(&daos_pool_query) pool_query;
  decltype(&daos_cont_create) cont_create;
  decltype(&daos_cont_destroy) cont_destroy;
  decltype(&daos_cont_open) cont_open;
  decltype(&daos_cont_close) cont_close;
  decltype(&daos_cont_query) cont_query;
  decltype(&daos_cont_set_attr) cont_set_attr;
  decltype(&daos_cont_get_attr) cont_get_attr;
  decltype(&daos_cont_del_attr) cont_del_attr;
  decltype(&daos_obj_generate_oid) obj_generate_oid;
  decltype(&daos_obj_open) obj_open;
  decltype(&daos_obj_close) obj_close;
  decltype(&daos_obj_update) obj_update;
  decltype(&daos_obj_fetch) obj_fetch;
  decltype(&daos_obj_punch_dkeys) obj_punch_dkeys;
  decltype(&daos_obj_punch_akeys) obj_punch_akeys;
  decltype(&daos_obj_query_key) obj_query_key;
  decltype(&daos_eq_create) eq_create;
  decltype(&daos_eq_destroy) eq_destroy;
  decltype(&daos_eq_poll) eq_poll;
  decltype(&daos_event_init) event_init;
  decltype(&daos_event_fini) event_fini;
};

const DaosClientOps* GetDefaultDaosClientOps();
const DaosClientOps* SetDaosClientOpsForTest(const DaosClientOps* ops);

class ScopedDaosClientOps {
 public:
  explicit ScopedDaosClientOps(const DaosClientOps* ops)
      : prev_(SetDaosClientOpsForTest(ops)) {}
  ~ScopedDaosClientOps() { SetDaosClientOpsForTest(prev_); }
  ScopedDaosClientOps(const ScopedDaosClientOps&) = delete;
  ScopedDaosClientOps& operator=(const ScopedDaosClientOps&) = delete;

 private:
  const DaosClientOps* prev_;
};

}  // namespace blockaccess
}  // namespace dingofs

#endif  // DINGOFS_COMMON_BLOCK_ACCESS_DAOS_TEST_HOOKS_H_
