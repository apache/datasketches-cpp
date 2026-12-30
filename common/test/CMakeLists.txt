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

# two parts here, the common test code for other parts to use,
# and an integration test using the other parts of the library.

# common dependencies for tests
add_library(common_test_lib OBJECT "")

include(FetchContent)

FetchContent_Declare(
  Catch2
  GIT_REPOSITORY https://github.com/catchorg/Catch2
  GIT_TAG        v2.13.9
)

FetchContent_MakeAvailable(Catch2)

target_link_libraries(common_test_lib PUBLIC Catch2::Catch2)

# Catch2 names each TEST_CASE with __COUNTER__ by default, which clang 22 reports
# under -pedantic ("'__COUNTER__' is a C2y extension") at every TEST_CASE.
# Use __LINE__ instead: every test target links this library.
target_compile_definitions(common_test_lib PUBLIC CATCH_CONFIG_NO_COUNTER)

# GCC 12 reports -Wuse-after-free falsely inside its own std::vector (fixed in GCC 13).
# Every test target links this library. The library's own flags don't change.
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU" AND CMAKE_CXX_COMPILER_VERSION VERSION_GREATER_EQUAL 12
    AND CMAKE_CXX_COMPILER_VERSION VERSION_LESS 13)
  target_compile_options(common_test_lib PUBLIC -Wno-use-after-free)
endif()

set_target_properties(common_test_lib PROPERTIES
  CXX_STANDARD_REQUIRED YES
)

target_include_directories(common_test_lib
  INTERFACE
    ${CMAKE_CURRENT_SOURCE_DIR}
)

# binary test data, accessed only through test_data_io.hpp
set(SERIALIZATION_TEST_DATA_DIR "${PROJECT_SOURCE_DIR}/serialization_test_data"
  CACHE PATH "Root of the cross-language sketch snapshots (<lang>_generated_files subdirectories)")
file(TO_CMAKE_PATH "${SERIALIZATION_TEST_DATA_DIR}" SERIALIZATION_TEST_DATA_DIR_NORMALIZED)
file(TO_CMAKE_PATH "${PROJECT_SOURCE_DIR}/test_resources" TEST_RESOURCES_DIR)

target_compile_definitions(common_test_lib
  PUBLIC
    SERIALIZATION_TEST_DATA_DIR="${SERIALIZATION_TEST_DATA_DIR_NORMALIZED}"
    TEST_RESOURCES_DIR="${TEST_RESOURCES_DIR}"
)

if (GENERATE)
  file(MAKE_DIRECTORY "${SERIALIZATION_TEST_DATA_DIR_NORMALIZED}/cpp_generated_files")
endif()

target_sources(common_test_lib
  INTERFACE
    ${CMAKE_CURRENT_SOURCE_DIR}/postfix_increment_check.hpp
    ${CMAKE_CURRENT_SOURCE_DIR}/test_data_io.hpp
    ${CMAKE_CURRENT_SOURCE_DIR}/test_allocator.hpp
    ${CMAKE_CURRENT_SOURCE_DIR}/test_type.hpp
    ${CMAKE_CURRENT_SOURCE_DIR}/undersized_serde.hpp
  PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/catch_runner.cpp
    ${CMAKE_CURRENT_SOURCE_DIR}/test_allocator.cpp
)

add_executable(common_test)

target_link_libraries(common_test common common_test_lib)

set_target_properties(common_test PROPERTIES
  CXX_STANDARD 11
  CXX_STANDARD_REQUIRED YES
)

add_test(
  NAME common_test
  COMMAND common_test
)

target_sources(common_test
  PRIVATE
    quantiles_sorted_view_test.cpp
    optional_test.cpp
    binomial_bounds_test.cpp
    hash_test.cpp
    serde_test.cpp
    inv_pow2_test.cpp
)

# now the integration test part
add_executable(integration_test)

target_link_libraries(integration_test count cpc density fi hll kll req sampling theta tuple quantiles common_test_lib)

# Use CMAKE_CXX_STANDARD if defined, otherwise C++11
set(_integration_cxx_standard 11)
if(DEFINED CMAKE_CXX_STANDARD)
  set(_integration_cxx_standard ${CMAKE_CXX_STANDARD})
endif()
set_target_properties(integration_test PROPERTIES
  CXX_STANDARD ${_integration_cxx_standard}
  CXX_STANDARD_REQUIRED YES
)

add_test(
  NAME integration_test
  COMMAND integration_test
)

target_sources(integration_test
  PRIVATE
    integration_test.cpp
)

# Separate hardening test executable (header-only, no pre-compiled libs)
# This ensures the sketch code is compiled with C++17 + hardening
# Always build this target - it will use CMAKE_CXX_STANDARD if set (and >= 17), otherwise C++17

add_executable(hardening_test)
target_link_libraries(hardening_test common common_test_lib)

# Include directories for header-only sketch implementations
target_include_directories(hardening_test PRIVATE
  ${CMAKE_SOURCE_DIR}/quantiles/include
  ${CMAKE_SOURCE_DIR}/kll/include
  ${CMAKE_SOURCE_DIR}/req/include
  ${CMAKE_SOURCE_DIR}/common/include
)

# Use C++17 minimum for hardening tests
set(_hardening_cxx_standard 17)
if(DEFINED CMAKE_CXX_STANDARD AND CMAKE_CXX_STANDARD GREATER_EQUAL 17)
  set(_hardening_cxx_standard ${CMAKE_CXX_STANDARD})
endif()
set_target_properties(hardening_test PROPERTIES
  CXX_STANDARD ${_hardening_cxx_standard}
  CXX_STANDARD_REQUIRED YES
)
message(STATUS "hardening_test will use C++${_hardening_cxx_standard}")

add_test(
  NAME hardening_test
  COMMAND hardening_test "[deserialize_hardening]"
)

target_sources(hardening_test
  PRIVATE
    deserialize_hardening_test.cpp
)
