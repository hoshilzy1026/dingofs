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

#include "common/blockaccess/daos/daos_common.h"

#include <gflags/gflags.h>

namespace dingofs {
namespace blockaccess {

DEFINE_string(daos_mode, "array",
              "DAOS storage mode: 'array' (Scheme 1: DAOS Array + 96-bit "
              "deterministic OID) or 'sharded_obj' (Scheme 2: pre-opened "
              "sharded daos_obj + dkey=key)");
DEFINE_int32(daos_event_queues, 4,
             "number of DAOS event queues (one reactor/poller thread and one "
             "CaRT context each)");
DEFINE_uint64(daos_array_chunk_size, 1048576,
              "DAOS array chunk size in bytes; cell size is 1");
DEFINE_bool(daos_put_truncate, false,
            "after a DAOS array write, set_size so a shorter put truncates "
            "the previous object (not needed for immutable DingoFS blocks)");
DEFINE_uint32(daos_obj_shards, 256,
              "number of pre-opened sharded DAOS objects in sharded_obj mode");
DEFINE_bool(daos_poll_busy, true,
            "use DAOS_EQ_NOWAIT polling while ops are inflight (sleeps on "
            "condvar when idle)");
DEFINE_bool(daos_pin_pollers, false,
            "pin DAOS EQ poller threads to CPUs inside the process affinity "
            "mask");
DEFINE_bool(daos_profile, false,
            "collect per-layer nanosecond latency breakdown and print on Stop");

}  // namespace blockaccess
}  // namespace dingofs
