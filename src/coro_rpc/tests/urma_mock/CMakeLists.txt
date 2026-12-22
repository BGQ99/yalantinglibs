cmake_minimum_required(VERSION 3.15)
project(ylt_urma_ordering_mock LANGUAGES CXX)

# Standalone build with SDK headers, without liburma or UB hardware.
# Validated SDK revision in openeuler-mirror/umdk:
# 0fa94eca342511a51be33f8bb619002cefd7f47d
#
# cmake -S src/coro_rpc/tests/urma_mock -B build/urma-mock \
#   -DURMA_INCLUDE_DIR=<sdk-core-include> \
#   -DURMA_BOND_INCLUDE_DIR=<sdk-bond-include>
# cmake --build build/urma-mock
# ctest --test-dir build/urma-mock --output-on-failure
# Both ordinary and performance-instrumented Mock suites run through CTest.

set(URMA_INCLUDE_DIR "" CACHE PATH "Directory containing urma_api.h")
set(URMA_BOND_INCLUDE_DIR "${URMA_INCLUDE_DIR}" CACHE PATH
    "Directory containing urma_ubagg.h")
if(NOT EXISTS "${URMA_INCLUDE_DIR}/urma_api.h" OR
   NOT EXISTS "${URMA_BOND_INCLUDE_DIR}/urma_ubagg.h")
    message(FATAL_ERROR "Set URMA_INCLUDE_DIR and URMA_BOND_INCLUDE_DIR to SDK header directories")
endif()

option(YLT_URMA_MOCK_SANITIZERS "Enable AddressSanitizer and UBSan" OFF)
if(YLT_URMA_MOCK_SANITIZERS AND NOT CMAKE_CXX_COMPILER_ID MATCHES "GNU|Clang")
    message(FATAL_ERROR "Mock sanitizers require GCC or Clang")
endif()
find_package(Threads REQUIRED)
get_filename_component(YLT_SOURCE_ROOT "${CMAKE_CURRENT_LIST_DIR}/../../../.." ABSOLUTE)
enable_testing()

function(add_urma_mock_test target)
    add_executable(${target}
        ../main.cpp
        ../test_urma_rpc.cpp
        ../test_urma_ordering.cpp
        urma_mock_sdk.cpp)
    target_compile_features(${target} PRIVATE cxx_std_20)
    target_compile_definitions(${target} PRIVATE
        YLT_ENABLE_URMA YLT_URMA_ORDERING_MOCK)
    target_include_directories(${target} PRIVATE
        "${YLT_SOURCE_ROOT}/include"
        "${YLT_SOURCE_ROOT}/include/ylt/thirdparty"
        "${YLT_SOURCE_ROOT}/include/ylt/standalone"
        "${YLT_SOURCE_ROOT}/src/include"
        "${CMAKE_CURRENT_SOURCE_DIR}"
        "${URMA_INCLUDE_DIR}"
        "${URMA_BOND_INCLUDE_DIR}")
    target_link_libraries(${target} PRIVATE Threads::Threads ${CMAKE_DL_LIBS})

    if(YLT_URMA_MOCK_SANITIZERS)
        target_compile_options(${target} PRIVATE
            -g -fsanitize=address,undefined -fno-omit-frame-pointer)
        target_link_options(${target} PRIVATE -fsanitize=address,undefined)
    endif()
    add_test(NAME ${target} COMMAND ${target})
endfunction()

add_urma_mock_test(urma_ordering_mock)
add_urma_mock_test(urma_ordering_mock_perf)
target_compile_definitions(urma_ordering_mock_perf PRIVATE
    YLT_URMA_MOCK_EXPECT_PERF
    YLT_RPC_PERF_PROVIDER="urma_mock_perf.hpp")
