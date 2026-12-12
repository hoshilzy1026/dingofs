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

add_executable(test_client_sn
  test_daos_route_golden.cc
  test_runtime_and_transport.cc
  test_memory_async_meta.cc
  test_chunk_engine.cc
)
target_compile_features(test_client_sn PRIVATE cxx_std_20)

target_link_libraries(test_client_sn
  PRIVATE
  dingofs_sn_core
  GTest::gtest
  GTest::gtest_main
  glog::glog
  gflags::gflags
)

if(USE_TCMALLOC)
  target_link_libraries(test_client_sn PRIVATE tcmalloc unwind)
endif()

set_target_properties(test_client_sn PROPERTIES
  RUNTIME_OUTPUT_DIRECTORY ${TEST_EXECUTABLE_OUTPUT_PATH}
)

add_executable(test_client_sn_daemon
  test_daemon_sdk.cc
)
target_compile_features(test_client_sn_daemon PRIVATE cxx_std_20)

target_link_libraries(test_client_sn_daemon
  PRIVATE
  dingofs_sn_core
  GTest::gtest
  GTest::gtest_main
  glog::glog
  gflags::gflags
)

if(USE_TCMALLOC)
  target_link_libraries(test_client_sn_daemon PRIVATE tcmalloc unwind)
endif()

set_target_properties(test_client_sn_daemon PROPERTIES
  RUNTIME_OUTPUT_DIRECTORY ${TEST_EXECUTABLE_OUTPUT_PATH}
)

add_executable(test_client_sn_fuse
  test_sn_fuse.cc
)
target_compile_features(test_client_sn_fuse PRIVATE cxx_std_20)

target_link_libraries(test_client_sn_fuse
  PRIVATE
  dingofs_sn_core
  ${FUSE3_LIBRARY}
  GTest::gtest
  GTest::gtest_main
  glog::glog
  gflags::gflags
)

if(USE_TCMALLOC)
  target_link_libraries(test_client_sn_fuse PRIVATE tcmalloc unwind)
endif()

set_target_properties(test_client_sn_fuse PROPERTIES
  RUNTIME_OUTPUT_DIRECTORY ${TEST_EXECUTABLE_OUTPUT_PATH}
)


add_executable(test_client_sn_mds
  test_sn_mds.cc
)
target_compile_features(test_client_sn_mds PRIVATE cxx_std_20)

target_link_libraries(test_client_sn_mds
  PRIVATE
  dingofs_sn_core
  mds_lib
  PROTO_OBJS
  brpc::brpc
  protobuf::libprotobuf
  GTest::gtest
  glog::glog
  gflags::gflags
)

if(USE_TCMALLOC)
  target_link_libraries(test_client_sn_mds PRIVATE tcmalloc unwind)
endif()

set_target_properties(test_client_sn_mds PROPERTIES
  RUNTIME_OUTPUT_DIRECTORY ${TEST_EXECUTABLE_OUTPUT_PATH}
)


add_executable(test_client_sn_journal
  test_sn_journal.cc
)
target_compile_features(test_client_sn_journal PRIVATE cxx_std_20)

target_link_libraries(test_client_sn_journal
  PRIVATE
  dingofs_sn_core
  GTest::gtest
  GTest::gtest_main
  glog::glog
  gflags::gflags
)

if(USE_TCMALLOC)
  target_link_libraries(test_client_sn_journal PRIVATE tcmalloc unwind)
endif()

set_target_properties(test_client_sn_journal PROPERTIES
  RUNTIME_OUTPUT_DIRECTORY ${TEST_EXECUTABLE_OUTPUT_PATH}
)

add_executable(test_client_sn_e2e
  test_sn_daemon_mds_e2e.cc
)
target_compile_features(test_client_sn_e2e PRIVATE cxx_std_20)
target_link_libraries(test_client_sn_e2e
  PRIVATE
  dingofs_sn_core
  mds_lib
  PROTO_OBJS
  brpc::brpc
  protobuf::libprotobuf
  GTest::gtest
  GTest::gtest_main
  glog::glog
  gflags::gflags
)
if(USE_TCMALLOC)
  target_link_libraries(test_client_sn_e2e PRIVATE tcmalloc unwind)
endif()
set_target_properties(test_client_sn_e2e PROPERTIES
  RUNTIME_OUTPUT_DIRECTORY ${TEST_EXECUTABLE_OUTPUT_PATH}
)

if(WITH_LIBDAOS)
  add_executable(sn_sdk_live_bench
    sn_sdk_live_bench.cc
  )
  target_compile_features(sn_sdk_live_bench PRIVATE cxx_std_20)
  target_link_libraries(sn_sdk_live_bench
    PRIVATE
    dingofs_sn_core
    glog::glog
    gflags::gflags
  )
  if(USE_TCMALLOC)
    target_link_libraries(sn_sdk_live_bench PRIVATE tcmalloc unwind)
  endif()
  set_target_properties(sn_sdk_live_bench PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${TEST_EXECUTABLE_OUTPUT_PATH}
  )

  add_executable(sn_daos_live_bench
    sn_daos_live_bench.cc
  )
  target_compile_features(sn_daos_live_bench PRIVATE cxx_std_20)
  target_link_libraries(sn_daos_live_bench
    PRIVATE
    dingofs_sn_core
    glog::glog
    gflags::gflags
  )
  if(USE_TCMALLOC)
    target_link_libraries(sn_daos_live_bench PRIVATE tcmalloc unwind)
  endif()
  set_target_properties(sn_daos_live_bench PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${TEST_EXECUTABLE_OUTPUT_PATH}
  )
  add_executable(test_client_sn_live_daos
    test_sn_live_daos.cc
  )
  target_compile_features(test_client_sn_live_daos PRIVATE cxx_std_20)
  target_link_libraries(test_client_sn_live_daos
    PRIVATE
    dingofs_sn_core
    GTest::gtest
    glog::glog
    gflags::gflags
  )
  if(USE_TCMALLOC)
    target_link_libraries(test_client_sn_live_daos PRIVATE tcmalloc unwind)
  endif()
  set_target_properties(test_client_sn_live_daos PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY ${TEST_EXECUTABLE_OUTPUT_PATH}
  )
endif()
