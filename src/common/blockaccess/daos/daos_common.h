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

#ifndef DINGOFS_COMMON_BLOCK_ACCESS_DAOS_COMMON_H_
#define DINGOFS_COMMON_BLOCK_ACCESS_DAOS_COMMON_H_

#include <cstdint>
#include <string>

#include <gflags/gflags_declare.h>

namespace dingofs {
namespace blockaccess {

// Pool and container are labels or UUID strings, the same form
// daos_pool_connect / daos_cont_open accept. sys empty means the default DAOS
// system. oclass empty means OC_UNKNOWN: the container property picks the
// class.
struct DaosOptions {
  std::string pool;
  std::string container;
  std::string sys;
  std::string oclass;
};

// Read once in DaosAccesser::Init. Changing them later does not retune an
// open accesser.
DECLARE_string(daos_mode);
DECLARE_int32(daos_event_queues);
DECLARE_uint64(daos_array_chunk_size);
DECLARE_bool(daos_put_truncate);
DECLARE_uint32(daos_obj_shards);
DECLARE_bool(daos_poll_busy);
DECLARE_bool(daos_pin_pollers);
DECLARE_bool(daos_profile);

}  // namespace blockaccess
}  // namespace dingofs

#endif  // DINGOFS_COMMON_BLOCK_ACCESS_DAOS_COMMON_H_
