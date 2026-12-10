cmake_minimum_required(VERSION 3.24)
project(strategy_engine VERSION 1.0.0 LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
  set(CMAKE_BUILD_TYPE RelWithDebInfo CACHE STRING "Build type" FORCE)
endif()

set(STRAT_SANITIZER "" CACHE STRING "Sanitizer: address, undefined, or thread")
set(STRAT_OMS_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/third_party/oms" CACHE PATH "oms root")
set(STRAT_MATCHING_ENGINE_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/third_party/matching_engine" CACHE PATH
    "matching_engine root")
set(STRAT_MD_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/third_party/market_data_feed" CACHE PATH
    "market_data_feed root, reused for the shared-memory distribution channel")
foreach(dependency IN ITEMS OMS MATCHING_ENGINE MD)
  if(NOT EXISTS "${STRAT_${dependency}_ROOT}/CMakeLists.txt")
    message(FATAL_ERROR
      "Missing STRAT_${dependency}_ROOT=${STRAT_${dependency}_ROOT}; run git submodule update --init")
  endif()
endforeach()

find_package(Threads REQUIRED)
enable_testing()

function(strat_warnings target)
  target_compile_options(${target} PRIVATE -Wall -Wextra -Wpedantic -Wconversion -Wsign-conversion)
  if(STRAT_SANITIZER)
    if(NOT STRAT_SANITIZER MATCHES "^(address|undefined|thread)$")
      message(FATAL_ERROR "Unsupported STRAT_SANITIZER=${STRAT_SANITIZER}")
    endif()
    target_compile_options(${target} PRIVATE -fsanitize=${STRAT_SANITIZER} -fno-omit-frame-pointer)
    target_link_options(${target} PRIVATE -fsanitize=${STRAT_SANITIZER} -fno-omit-frame-pointer)
  endif()
endfunction()

# The runtime consumes the OMS execution/risk engine directly: signals and reports
# stay on one writer thread and never cross a process boundary.
set(OMS_BUILD_QUICKFIX OFF CACHE BOOL "" FORCE)
set(OMS_BUILD_OPENCTP OFF CACHE BOOL "" FORCE)
set(OMS_BUILD_MATCHING_ENGINE ON CACHE BOOL "" FORCE)
set(OMS_SANITIZER "${STRAT_SANITIZER}" CACHE STRING "" FORCE)
set(OMS_MD_ROOT "${STRAT_MD_ROOT}" CACHE PATH "" FORCE)
set(OMS_MATCHING_ENGINE_ROOT "${STRAT_MATCHING_ENGINE_ROOT}" CACHE PATH "" FORCE)
add_subdirectory("${STRAT_OMS_ROOT}" "${CMAKE_CURRENT_BINARY_DIR}/_deps/oms" EXCLUDE_FROM_ALL)

add_library(strategy_engine_core STATIC
  src/context.cpp
  src/market_feed.cpp
  src/metrics.cpp
  src/runtime.cpp
  src/snapshot.cpp
  "${STRAT_MD_ROOT}/src/distribution/shm_channel.cpp"
)
target_include_directories(strategy_engine_core PUBLIC
  "${CMAKE_CURRENT_SOURCE_DIR}/include" "${STRAT_MD_ROOT}/include")
target_link_libraries(strategy_engine_core PUBLIC oms_market oms_core Threads::Threads)
strat_warnings(strategy_engine_core)

add_library(strategy_engine_builtin STATIC
  src/grid.cpp
  src/maker.cpp
  src/momentum.cpp
)
target_include_directories(strategy_engine_builtin PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/include")
target_link_libraries(strategy_engine_builtin PUBLIC strategy_engine_core)
strat_warnings(strategy_engine_builtin)

function(strategy_engine_test name source)
  add_executable(${name} "${source}")
  target_link_libraries(${name} PRIVATE ${ARGN})
  strat_warnings(${name})
  add_test(NAME ${name} COMMAND ${name})
  set_tests_properties(${name} PROPERTIES TIMEOUT 120)
endfunction()

strategy_engine_test(strategy_engine_feed_tests tests/feed_tests.cpp strategy_engine_builtin)
strategy_engine_test(strategy_engine_grid_tests tests/grid_tests.cpp strategy_engine_builtin)
strategy_engine_test(strategy_engine_matching_runtime_tests tests/matching_runtime_tests.cpp
                     strategy_engine_builtin oms_matching_engine)
strategy_engine_test(strategy_engine_recovery_tests tests/recovery_tests.cpp
                     strategy_engine_builtin oms_matching_engine)
strategy_engine_test(strategy_engine_runtime_tests tests/runtime_tests.cpp strategy_engine_builtin)

add_executable(strategy_engine_live apps/strategy_engine_live.cpp)
target_link_libraries(strategy_engine_live PRIVATE strategy_engine_builtin oms_matching_engine)
strat_warnings(strategy_engine_live)

add_executable(strategy_engine_benchmark apps/strategy_engine_benchmark.cpp)
target_link_libraries(strategy_engine_benchmark PRIVATE strategy_engine_core)
strat_warnings(strategy_engine_benchmark)

add_executable(multiprocess_t2o_benchmark
  apps/multiprocess_t2o_benchmark.cpp
  "${STRAT_MD_ROOT}/src/ingest/custom_protocol.cpp"
  "${STRAT_MD_ROOT}/src/ingest/custom_tcp.cpp"
  "${STRAT_MD_ROOT}/src/distribution/legacy_dispatcher.cpp"
)
target_include_directories(multiprocess_t2o_benchmark PRIVATE "${STRAT_MD_ROOT}/include")
target_link_libraries(multiprocess_t2o_benchmark PRIVATE oms_core Threads::Threads)
strat_warnings(multiprocess_t2o_benchmark)
add_test(NAME strategy_engine_multiprocess_t2o_synthetic_tests
         COMMAND multiprocess_t2o_benchmark --mode synthetic --events 1000)
add_test(NAME strategy_engine_multiprocess_k2o_tests
         COMMAND multiprocess_t2o_benchmark --mode k2o --events 1000)
set_tests_properties(strategy_engine_multiprocess_t2o_synthetic_tests
                     strategy_engine_multiprocess_k2o_tests
                     PROPERTIES TIMEOUT 120 RUN_SERIAL TRUE)

set(STRATEGY_ENGINE_CHECK_TARGETS
  multiprocess_t2o_benchmark
  strategy_engine_feed_tests
  strategy_engine_grid_tests
  strategy_engine_matching_runtime_tests
  strategy_engine_recovery_tests
  strategy_engine_runtime_tests
  core_tests
  journal_tests
  market_data_tests
  matching_engine_gateway_tests
  reconcile_tests
  reconciliation_tests
  recovery_tests
)
add_custom_target(strategy_engine_check
  COMMAND "${CMAKE_CTEST_COMMAND}" --output-on-failure
          -R "^(strategy_engine_.*_tests|core_tests|journal_tests|market_data_tests|matching_engine_gateway_tests|reconcile_tests|reconciliation_tests|recovery_tests)$"
  DEPENDS ${STRATEGY_ENGINE_CHECK_TARGETS}
  WORKING_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}"
  VERBATIM
  USES_TERMINAL
)
