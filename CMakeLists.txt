cmake_minimum_required(VERSION 3.16)
project(takt VERSION 0.1.0 LANGUAGES CXX)

# The scheduling kernel and its HTTP boundary.
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(TAKT_BUILD_TESTS "Build the hermetic test suite" ON)

if(POLICY CMP0167)
    cmake_policy(SET CMP0167 NEW)
endif()
# Boost.System is header-only in the supported toolchain; asking for it as a
# compiled component fails with Boost 1.89's CMake config.
find_package(Boost 1.70 REQUIRED)
find_package(Threads REQUIRED)

add_library(takt_rapidjson INTERFACE)
target_include_directories(
    takt_rapidjson
    INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/3rd_party/rapidjson/include)

add_library(takt_agent
    agent/src/status.cpp
    agent/src/types.cpp
    agent/src/agent_spec.cpp
    agent/src/flow.cpp
    agent/src/store.cpp
    agent/src/json.cpp
    agent/src/scheduler.cpp
    agent/src/task_envelope.cpp
    agent/src/usage.cpp)
target_include_directories(takt_agent PUBLIC agent/include)
target_link_libraries(takt_agent PUBLIC takt_rapidjson Threads::Threads)
target_compile_options(takt_agent PRIVATE -Wall -Wextra -Wpedantic)

option(TAKT_ENABLE_SQLITE "Build the SQLite state store adapter" OFF)
if(TAKT_ENABLE_SQLITE)
    find_package(SQLite3 REQUIRED)
    add_library(takt_store_sqlite agent/src/sqlite_store.cpp)
    target_include_directories(takt_store_sqlite PUBLIC agent/include)
    target_link_libraries(takt_store_sqlite PUBLIC takt_agent SQLite::SQLite3)
    target_compile_options(takt_store_sqlite PRIVATE -Wall -Wextra -Wpedantic)
endif()

option(TAKT_WITH_CAPSULE "Build the Capsule AgentRuntime adapter" OFF)
set(TAKT_CAPSULE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/../capsule" CACHE PATH
    "Path to the Capsule repository")
if(TAKT_WITH_CAPSULE)
    if(NOT EXISTS "${TAKT_CAPSULE_DIR}/CMakeLists.txt")
        message(FATAL_ERROR "TAKT_CAPSULE_DIR does not contain Capsule: ${TAKT_CAPSULE_DIR}")
    endif()
    set(CAPSULE_BUILD_TESTS OFF CACHE BOOL "" FORCE)
    add_subdirectory("${TAKT_CAPSULE_DIR}" "${CMAKE_BINARY_DIR}/capsule")
endif()

add_library(takt_http
    api/src/http_client.cpp
    api/src/http_identity.cpp
    api/src/async_http_client.cpp
    api/src/http_server.cpp
    api/src/sha256.cpp)
target_include_directories(takt_http PUBLIC api/include)
target_link_libraries(takt_http PUBLIC Boost::headers Threads::Threads)
target_compile_definitions(takt_http PRIVATE TAKT_VERSION="${PROJECT_VERSION}")
target_compile_options(takt_http PRIVATE -Wall -Wextra -Wpedantic)

add_subdirectory(sdk)

set(TAKT_RUNNER_SOURCES
    runner/src/fake_runtime.cpp
    runner/src/process_runtime.cpp
    runner/src/runner.cpp)
if(TAKT_WITH_CAPSULE)
    list(APPEND TAKT_RUNNER_SOURCES
        runner/src/capsule_runtime.cpp
        runner/src/controller_artifact_store.cpp)
endif()

add_library(takt_runner ${TAKT_RUNNER_SOURCES})
target_include_directories(takt_runner PUBLIC runner/include)
target_link_libraries(takt_runner PUBLIC takt_agent takt_http)
if(TAKT_WITH_CAPSULE)
    target_link_libraries(takt_runner PUBLIC capsule)
    target_compile_definitions(takt_runner PUBLIC TAKT_HAS_CAPSULE=1)
endif()
target_compile_options(takt_runner PRIVATE -Wall -Wextra -Wpedantic)

add_library(takt_controller_lib controller/src/controller.cpp)
target_include_directories(takt_controller_lib PUBLIC controller/include)
target_link_libraries(takt_controller_lib PUBLIC takt_agent takt_http)
target_compile_options(takt_controller_lib PRIVATE -Wall -Wextra -Wpedantic)

add_executable(takt_controller controller/src/main.cpp)
target_link_libraries(takt_controller PRIVATE takt_controller_lib)
if(TAKT_ENABLE_SQLITE)
    target_link_libraries(takt_controller PRIVATE takt_store_sqlite)
    target_compile_definitions(takt_controller PRIVATE TAKT_HAS_SQLITE=1)
endif()

add_executable(takt_runner_app runner/src/main.cpp)
target_link_libraries(takt_runner_app PRIVATE takt_runner)

# One process per executing job. The runner supervises these workers; a real
# harness adapter replaces the fake runtime inside this binary.
add_executable(takt_job_worker runner/src/job_worker_main.cpp)
target_link_libraries(takt_job_worker PRIVATE takt_runner)

if(TAKT_ENABLE_SQLITE AND TAKT_WITH_CAPSULE)
    add_library(takt_usage_scenarios tools/usage_scenarios.cpp)
    target_include_directories(takt_usage_scenarios PUBLIC
        ${CMAKE_CURRENT_SOURCE_DIR}/tools)
    target_link_libraries(takt_usage_scenarios PUBLIC
        takt_agent takt_client takt_http takt_runner takt_controller_lib
        takt_store_sqlite capsule)
    target_compile_options(takt_usage_scenarios PRIVATE -Wall -Wextra -Wpedantic)
    add_executable(takt_usage_demo tools/usage_demo.cpp)
    target_link_libraries(takt_usage_demo PRIVATE takt_usage_scenarios)
    target_compile_options(takt_usage_demo PRIVATE -Wall -Wextra -Wpedantic)
endif()

if(TAKT_BUILD_TESTS)
    enable_testing()
    set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    add_subdirectory(3rd_party/gtest EXCLUDE_FROM_ALL)

    set(TAKT_TEST_SOURCES
        test/unit/test_contracts.cpp
        test/unit/test_scheduler.cpp
        test/unit/test_client.cpp
        test/integration/test_http.cpp
        test/integration/test_async_http.cpp
        test/integration/test_two_runners.cpp
        test/integration/test_runner_slots.cpp
        test/integration/test_runner_resilience.cpp
        test/integration/test_sdk_dag.cpp
        test/integration/test_usage.cpp)
    if(TAKT_WITH_CAPSULE)
        list(APPEND TAKT_TEST_SOURCES test/integration/test_artifacts.cpp)
        list(APPEND TAKT_TEST_SOURCES test/integration/test_docker_sandbox.cpp)
        list(APPEND TAKT_TEST_SOURCES test/integration/test_docker_chain.cpp)
        list(APPEND TAKT_TEST_SOURCES test/integration/test_r3_app.cpp)
    endif()
    if(TAKT_ENABLE_SQLITE)
        list(APPEND TAKT_TEST_SOURCES test/unit/test_sqlite_store.cpp)
        list(APPEND TAKT_TEST_SOURCES test/integration/test_restore_drill.cpp)
    endif()
    if(TAKT_WITH_CAPSULE)
        list(APPEND TAKT_TEST_SOURCES test/unit/test_capsule_runtime.cpp)
    endif()
    if(TAKT_ENABLE_SQLITE AND TAKT_WITH_CAPSULE)
        list(APPEND TAKT_TEST_SOURCES test/integration/test_usage_scenarios.cpp)
    endif()

    add_executable(takt_tests ${TAKT_TEST_SOURCES})
    target_link_libraries(takt_tests
        PRIVATE takt_agent takt_http takt_client takt_runner takt_controller_lib
                gtest_main)
    if(TAKT_ENABLE_SQLITE)
        target_link_libraries(takt_tests PRIVATE takt_store_sqlite)
        target_compile_definitions(takt_tests PRIVATE TAKT_HAS_SQLITE=1)
    endif()
    if(TAKT_WITH_CAPSULE)
        target_link_libraries(takt_tests PRIVATE capsule)
        target_compile_definitions(takt_tests PRIVATE TAKT_HAS_CAPSULE=1)
    endif()
    if(TAKT_ENABLE_SQLITE AND TAKT_WITH_CAPSULE)
        target_link_libraries(takt_tests PRIVATE takt_usage_scenarios)
    endif()
    target_compile_options(takt_tests PRIVATE -Wall -Wextra -Wpedantic)
    add_dependencies(takt_tests takt_job_worker)
    target_compile_definitions(takt_tests PRIVATE
        TAKT_JOB_WORKER_PATH="$<TARGET_FILE:takt_job_worker>")

    add_test(NAME takt_tests COMMAND takt_tests)
    if(TAKT_ENABLE_SQLITE)
        add_executable(takt_tick_bench test/bench/tick_bench.cpp)
        target_link_libraries(takt_tick_bench PRIVATE takt_agent takt_store_sqlite)
        add_executable(takt_mixed_bench test/bench/mixed_bench.cpp)
        target_link_libraries(takt_mixed_bench PRIVATE takt_agent takt_store_sqlite Threads::Threads)
        add_executable(takt_usage_bench test/bench/usage_bench.cpp)
        target_link_libraries(takt_usage_bench PRIVATE takt_agent takt_store_sqlite Threads::Threads)
    endif()
endif()

if(TAKT_ENABLE_SQLITE AND TAKT_WITH_CAPSULE)
    add_subdirectory(examples/continuity)

    find_package(Python3 COMPONENTS Interpreter QUIET)
    if(TAKT_BUILD_TESTS AND Python3_Interpreter_FOUND)
        add_test(
            NAME takt_e04_tests
            COMMAND ${CMAKE_COMMAND} -E env
                "TAKT_R8_CONTROLLER=$<TARGET_FILE:takt_controller>"
                "TAKT_R8_RUNNER=$<TARGET_FILE:takt_runner_app>"
                "TAKT_CAPSULE_DIR=${TAKT_CAPSULE_DIR}"
                "PYTHONDONTWRITEBYTECODE=1"
                "${Python3_EXECUTABLE}" -m unittest discover
                -s "${CMAKE_CURRENT_SOURCE_DIR}/examples/e04/tests"
                -p "test_*.py" -v
        )
        add_test(
            NAME takt_e05_tests
            COMMAND ${CMAKE_COMMAND} -E env
                "TAKT_R9_CONTROLLER=$<TARGET_FILE:takt_controller>"
                "TAKT_R9_RUNNER=$<TARGET_FILE:takt_runner_app>"
                "PYTHONDONTWRITEBYTECODE=1"
                "${Python3_EXECUTABLE}" -m unittest discover
                -s "${CMAKE_CURRENT_SOURCE_DIR}/examples/e05/tests"
                -p "test_*.py" -v
        )
        add_test(
            NAME takt_e06_tests
            COMMAND ${CMAKE_COMMAND} -E env
                "TAKT_R10_CONTROLLER=$<TARGET_FILE:takt_controller>"
                "TAKT_R10_RUNNER=$<TARGET_FILE:takt_runner_app>"
                "PYTHONDONTWRITEBYTECODE=1"
                "${Python3_EXECUTABLE}" -m unittest discover
                -s "${CMAKE_CURRENT_SOURCE_DIR}/examples/e06/tests"
                -p "test_*.py" -v
        )
    endif()
endif()
