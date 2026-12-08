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

add_library(daos_accesser
    daos_common.cc
)

if(WITH_LIBDAOS)
  set(DAOS_ROOT "" CACHE PATH "DAOS install prefix (include/daos.h, lib64/libdaos.so)")
  find_path(DAOS_INCLUDE_DIR NAMES daos.h
    HINTS ${DAOS_ROOT} $ENV{DAOS_ROOT}
    PATH_SUFFIXES include)
  find_library(DAOS_LIBRARY NAMES daos
    HINTS ${DAOS_ROOT} $ENV{DAOS_ROOT}
    PATH_SUFFIXES lib64 lib)
  find_library(DAOS_COMMON_LIBRARY NAMES daos_common
    HINTS ${DAOS_ROOT} $ENV{DAOS_ROOT}
    PATH_SUFFIXES lib64 lib)
  find_library(GURT_LIBRARY NAMES gurt
    HINTS ${DAOS_ROOT} $ENV{DAOS_ROOT}
    PATH_SUFFIXES lib64 lib)
  if(NOT DAOS_INCLUDE_DIR OR NOT DAOS_LIBRARY OR NOT DAOS_COMMON_LIBRARY OR NOT GURT_LIBRARY)
    message(FATAL_ERROR
      "WITH_LIBDAOS=ON but libdaos/libdaos_common/libgurt was not found. "
      "Pass -DDAOS_ROOT=<prefix> (directory with include/daos.h and lib64/libdaos.so).")
  endif()
  message(STATUS "libdaos include: ${DAOS_INCLUDE_DIR}")
  message(STATUS "libdaos library: ${DAOS_LIBRARY}")
  message(STATUS "libdaos_common library: ${DAOS_COMMON_LIBRARY}")
  message(STATUS "libgurt library: ${GURT_LIBRARY}")
  target_sources(daos_accesser PRIVATE daos_accesser.cc)
  target_include_directories(daos_accesser PRIVATE ${DAOS_INCLUDE_DIR})
  target_link_libraries(daos_accesser PUBLIC ${DAOS_LIBRARY} ${DAOS_COMMON_LIBRARY} ${GURT_LIBRARY})
  get_filename_component(_DAOS_LIB_DIR "${DAOS_LIBRARY}" DIRECTORY)
  get_filename_component(_DAOS_PREFIX_DIR "${_DAOS_LIB_DIR}" DIRECTORY)
  file(GLOB _DAOS_PREREQ_LIB_DIRS
    "${_DAOS_PREFIX_DIR}/prereq/release/*/lib"
    "${_DAOS_PREFIX_DIR}/prereq/release/*/lib64")
  set(_DAOS_RUNTIME_DIRS "")
  target_link_options(daos_accesser PUBLIC "-Wl,--disable-new-dtags")
  foreach(_dir IN LISTS _DAOS_LIB_DIR _DAOS_PREREQ_LIB_DIRS)
    if(IS_DIRECTORY "${_dir}")
      list(APPEND _DAOS_RUNTIME_DIRS "${_dir}")
      target_link_options(daos_accesser PUBLIC
        "-Wl,-rpath-link,${_dir}"
        "-Wl,-rpath,${_dir}")
    endif()
  endforeach()
  set(DINGOFS_DAOS_RUNTIME_LIB_DIRS "${_DAOS_RUNTIME_DIRS}" CACHE INTERNAL
      "DAOS and prereq shared library directories for link/runtime resolution")
else()
  message(STATUS "libdaos disabled (build with -DWITH_LIBDAOS=ON -DDAOS_ROOT=... to enable)")
  target_sources(daos_accesser PRIVATE daos_accesser_stub.cc)
endif()

target_link_libraries(daos_accesser
    PUBLIC
    blockaccess_options
    gflags::gflags
    glog::glog
)
