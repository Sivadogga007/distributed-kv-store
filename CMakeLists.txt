cmake_minimum_required(VERSION 3.16)
project(distributed_kv_store CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE Release)
endif()
set(CMAKE_CXX_FLAGS_RELEASE "-O2")

find_package(Threads REQUIRED)

include_directories(
  ${CMAKE_SOURCE_DIR}
  ${CMAKE_SOURCE_DIR}/net
  ${CMAKE_SOURCE_DIR}/consensus
  ${CMAKE_SOURCE_DIR}/storage
  ${CMAKE_SOURCE_DIR}/kvstore
  ${CMAKE_SOURCE_DIR}/gateway
)

# Raft carries the only non-header translation unit.
add_library(kv_core STATIC consensus/coordinator/raft_node.cpp)
target_link_libraries(kv_core PUBLIC Threads::Threads)

enable_testing()

# --- tests ------------------------------------------------------------------
set(KV_TESTS
  test_kv_integration        # the seam: Raft -> LSM
  test_raft_consensus
  test_deterministic_simulation
  test_end_to_end
  test_thread_pool
  test_work_stealing
  test_priority_queue
  test_event_loop
  test_http_parser
  test_connection_pool
  test_lsm_tree
  test_skip_list
  test_sstable
  test_wal
  test_bloom_filter
  test_crash_recovery
  test_circuit_breaker
  test_rate_limiter
  test_resilience_retries
  test_routing_proxy
  test_auth_jwt
  test_read_index_linearizable
)

foreach(t ${KV_TESTS})
  if(EXISTS ${CMAKE_SOURCE_DIR}/tests/${t}.cpp)
    add_executable(${t} tests/${t}.cpp)
    target_link_libraries(${t} PRIVATE kv_core Threads::Threads)
    add_test(NAME ${t} COMMAND ${t})
  endif()
endforeach()

# --- benchmarks -------------------------------------------------------------
foreach(b bench_net bench_consensus bench_write_amplification)
  if(EXISTS ${CMAKE_SOURCE_DIR}/benchmarks/${b}.cpp)
    add_executable(${b} benchmarks/${b}.cpp)
    target_link_libraries(${b} PRIVATE kv_core Threads::Threads)
  endif()
endforeach()
