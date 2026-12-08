# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.

# where to put generated libraries.
set(LIBRARY_OUTPUT_PATH "${BUILD_OUTPUT_ROOT_DIRECTORY}/service")

# where to put generated binaries.
set(EXECUTABLE_OUTPUT_PATH "${BUILD_OUTPUT_ROOT_DIRECTORY}/service")

# Mark the protobuf file as generated
set_source_files_properties(${CONTROL_SERVICE_PROTO_SRCS} PROPERTIES GENERATED TRUE)
set_source_files_properties(${DATA_STREAM_SERVICE_PROTO_SRCS} PROPERTIES GENERATED TRUE)

add_library(Service
  child-query.cc
  client-request-state.cc
  ${CONTROL_SERVICE_PROTO_SRCS}
  control-service.cc
  ${DATA_STREAM_SERVICE_PROTO_SRCS}
  data-stream-service.cc
  frontend.cc
  fe-support.cc
  hs2-util.cc
  impala-beeswax-server.cc
  impala-hs2-server.cc
  impala-http-handler.cc
  impalad-main.cc
  impala-server.cc
  internal-server.cc
  odbc-helper.cc
  query-options.cc
  query-profile-parsing-tools.cc
  query-profile-ai-analysis.cc
  query-profile-redaction.cc
  query-result-set.cc
  query-state-record.cc
  workload-management-worker.cc
)
add_dependencies(Service gen-deps)

# this shared library provides Impala executor functionality to FE test.
add_library(fesupport SHARED
  fe-support.cc
)

# Hide all symbols from compression libraries so that users of this libfesupport.so
# don't have conflicts with libhadoop or other libraries.
# TODO: This should also hide most other symbols as a precaution.
# Note: Using the full library name with ".a" is needed for lld/mold linkers.
# It has no impact on gold, which supports with or without the .a.
set(LINK_FLAGS "-Wl,--exclude-libs=libbz2.a")
set(LINK_FLAGS "${LINK_FLAGS} -Wl,--exclude-libs=liblz4.a")
set(LINK_FLAGS "${LINK_FLAGS} -Wl,--exclude-libs=libsnappy.a")
set(LINK_FLAGS "${LINK_FLAGS} -Wl,--exclude-libs=libz.a")
set(LINK_FLAGS "${LINK_FLAGS} -Wl,--exclude-libs=libzstd.a")
set_target_properties(fesupport
  PROPERTIES
  LINK_FLAGS "${LINK_FLAGS}")
add_dependencies(fesupport gen-deps)

if ("${CMAKE_BUILD_TYPE}" STREQUAL "UBSAN"
    OR "${CMAKE_BUILD_TYPE}" STREQUAL "UBSAN_FULL")
  target_link_libraries(fesupport "-Wl,--whole-archive \
    $ENV{IMPALA_TOOLCHAIN_PACKAGES_HOME}/llvm-$ENV{IMPALA_LLVM_DEBUG_VERSION}/lib/clang/$ENV{IMPALA_LLVM_UBSAN_BASE_VERSION}/lib/${CMAKE_SYSTEM_PROCESSOR}-unknown-linux-gnu/libclang_rt.ubsan_standalone_cxx.a \
    $ENV{IMPALA_TOOLCHAIN_PACKAGES_HOME}/llvm-$ENV{IMPALA_LLVM_DEBUG_VERSION}/lib/clang/$ENV{IMPALA_LLVM_UBSAN_BASE_VERSION}/lib/${CMAKE_SYSTEM_PROCESSOR}-unknown-linux-gnu/libclang_rt.ubsan_standalone.a \
    -Wl,--no-whole-archive")
endif()

target_link_libraries(fesupport ${IMPALA_LINK_LIBS_DYNAMIC_TARGETS})

add_executable(impalad
  daemon-main.cc
)

# All Impala daemons run from the same binary. The code that is run is determined by the
# name (i.e. argv[0]) of the command that executes the binary, so we create symlinks for
# statestored and catalogd. The symlinks are relative so they can be installed along with
# the impalad binary.
set (STATESTORED_SYMLINK ${EXECUTABLE_OUTPUT_PATH}/statestored)
set (CATALOGD_SYMLINK ${EXECUTABLE_OUTPUT_PATH}/catalogd)
set (ADMISSIOND_SYMLINK ${EXECUTABLE_OUTPUT_PATH}/admissiond)

ADD_CUSTOM_COMMAND(
  OUTPUT ${STATESTORED_SYMLINK}
  COMMAND ${CMAKE_COMMAND} -E create_symlink impalad ${STATESTORED_SYMLINK}
  DEPENDS impalad)
ADD_CUSTOM_COMMAND(
  OUTPUT ${CATALOGD_SYMLINK}
  COMMAND ${CMAKE_COMMAND} -E create_symlink impalad ${CATALOGD_SYMLINK}
  DEPENDS impalad)
ADD_CUSTOM_COMMAND(
  OUTPUT ${ADMISSIOND_SYMLINK}
  COMMAND ${CMAKE_COMMAND} -E create_symlink impalad ${ADMISSIOND_SYMLINK}
  DEPENDS impalad)
ADD_CUSTOM_TARGET(statestored ALL DEPENDS ${STATESTORED_SYMLINK})
ADD_CUSTOM_TARGET(catalogd ALL DEPENDS ${CATALOGD_SYMLINK})
ADD_CUSTOM_TARGET(admissiond ALL DEPENDS ${ADMISSIOND_SYMLINK})

# This permits libraries loaded by dlopen to link to the symbols in the program.
set_target_properties(impalad PROPERTIES LINK_FLAGS -rdynamic)

target_link_libraries(impalad
  ${JAVA_JSIG_LIBRARY}
  ${IMPALA_LINK_LIBS}
)

# Deployments of statestored, catalogd, and admissiond using Docker often have
# constrained memory. If these daemons exceed their memory limit, they can be
# evicted. Using gperftools with aggressive memory decommit helps here because
# it returns unused memory immediately. When building against Google TCMalloc,
# also build an impalad linked against gperftools. It is only used by the
# statestored, catalogd, and admissiond Docker images.
if (USING_GOOGLE_TCMALLOC)
  add_executable(impalad_gperftools
    daemon-main.cc
  )
  set_target_properties(impalad_gperftools PROPERTIES LINK_FLAGS -rdynamic)
  target_link_libraries(impalad_gperftools
    ${JAVA_JSIG_LIBRARY}
    ${IMPALA_LINK_LIBS_NO_MALLOC}
    MallocUtilGperftools
  )
else()
  # The Docker build is expecting an impalad_gperftools binary to be available.
  # For builds that don't use Google TCMalloc, add a symlink from impalad_gperftools
  # to the regular impalad binary so that impalad_gperftools is always available.
  set(IMPALAD_GPERFTOOLS_SYMLINK ${EXECUTABLE_OUTPUT_PATH}/impalad_gperftools)
  add_custom_command(
    OUTPUT ${IMPALAD_GPERFTOOLS_SYMLINK}
    COMMAND ${CMAKE_COMMAND} -E create_symlink impalad ${IMPALAD_GPERFTOOLS_SYMLINK}
    DEPENDS impalad)
  add_custom_target(impalad_gperftools DEPENDS ${IMPALAD_GPERFTOOLS_SYMLINK})
endif()

# impalad_gperftools is included so that it is built for every build type. The Docker
# build uses it, and it must be present for each build type that has images.
ADD_CUSTOM_TARGET(daemons DEPENDS impalad impalad_gperftools statestored catalogd
  admissiond fesupport)

install(FILES ${STATESTORED_SYMLINK} DESTINATION ${IMPALA_INSTALLDIR}/sbin)
install(FILES ${CATALOGD_SYMLINK} DESTINATION ${IMPALA_INSTALLDIR}/sbin)
install(FILES ${ADMISSIOND_SYMLINK} DESTINATION ${IMPALA_INSTALLDIR}/sbin)
install(TARGETS impalad DESTINATION ${IMPALA_INSTALLDIR}/sbin)

if (BUILD_WITH_NO_TESTS)
  return()
endif()

add_executable(unifiedbetests
  unified-betest-main.cc
)

target_link_libraries(unifiedbetests
  ${JAVA_JSIG_LIBRARY} ${UNIFIED_TEST_LINK_LIBS})
ADD_DEPENDENCIES(unified-be-test-executable unifiedbetests)

add_library(ServiceTests STATIC
  hs2-util-test.cc
  impala-http-handler-test.cc
  impala-server-test.cc
  query-profile-ai-analysis-test.cc
  query-profile-parsing-tools-test.cc
  query-profile-redaction-test.cc
  query-options-test.cc
  query-state-record-test.cc
  workload-management-worker-test.cc
)
add_dependencies(ServiceTests gen-deps)

# Exception to unified be tests: Custom main() due to leak
ADD_BE_TEST(session-expiry-test session-expiry-test.cc) # TODO: this leaks thrift server
ADD_UNIFIED_BE_LSAN_TEST(hs2-util-test "StitchNullsTest.*:PrintTColumnValueTest.*")
ADD_UNIFIED_BE_LSAN_TEST(query-options-test QueryOptions.*)
ADD_UNIFIED_BE_LSAN_TEST(impala-http-handler-test ImpalaHttpHandlerTest.*)
ADD_UNIFIED_BE_LSAN_TEST(impala-server-test ImpalaServerTest.*)
ADD_UNIFIED_BE_LSAN_TEST(
  query-profile-ai-analysis-test
  QueryProfileAiAnalysisHelpersTest.*:QueryProfileAiAnalysisDeathTest.*)
ADD_UNIFIED_BE_LSAN_TEST(
  query-profile-parsing-tools-test QueryProfileParsingToolsTest.*)
ADD_UNIFIED_BE_LSAN_TEST(
  query-profile-redaction-test QueryProfileRedactionTest.*)
ADD_UNIFIED_BE_LSAN_TEST(query-state-record-test QueryStateRecordTest.*)
ADD_UNIFIED_BE_LSAN_TEST(workload-management-worker-test WorkloadManagementWorkerTest.*)
ADD_BE_LSAN_TEST(internal-server-test)
