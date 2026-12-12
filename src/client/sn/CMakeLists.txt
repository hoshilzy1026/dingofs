# Copyright (c) 2026 dingodb.com, Inc. All Rights Reserved
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

set(DINGOFS_SN_SRCS
  mock_daos_transport.cc
  sn_runtime.cc
  memory_async_meta.cc
  chunk_engine.cc
  daemon_lock.cc
  shm_channel.cc
  sn_daemon.cc
  sn_sdk.cc
  fuse_notify.cc
  sn_fuse.cc
  mds_socket_rst.cc
  mds_lease.cc
  dingo_mds_async_adapter.cc
  slice_journal.cc
  offline_gc.cc
)

if(WITH_LIBDAOS)
  list(APPEND DINGOFS_SN_SRCS libdaos_transport.cc)
endif()

add_library(dingofs_sn_core ${DINGOFS_SN_SRCS})
target_compile_features(dingofs_sn_core PUBLIC cxx_std_20)
target_include_directories(dingofs_sn_core PUBLIC
  ${CMAKE_SOURCE_DIR}/src
)

if(WITH_LIBDAOS)
  target_compile_definitions(dingofs_sn_core PUBLIC DINGOFS_SN_WITH_LIBDAOS=1)
  target_include_directories(dingofs_sn_core PUBLIC ${DAOS_INCLUDE_DIR})
endif()

target_link_libraries(dingofs_sn_core
  PUBLIC
  blockcache_core
  daos_accesser
  PROTO_OBJS
  brpc::brpc
  glog::glog
  gflags::gflags
  ${FUSE3_LIBRARY}
)

add_executable(dingofs_sn_daemon
  sn_daemon_main.cc
)
target_compile_features(dingofs_sn_daemon PRIVATE cxx_std_20)
target_link_libraries(dingofs_sn_daemon PRIVATE dingofs_sn_core)
if(USE_TCMALLOC)
  target_link_libraries(dingofs_sn_daemon PRIVATE tcmalloc unwind)
endif()
set_target_properties(dingofs_sn_daemon PROPERTIES
  RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin
)
