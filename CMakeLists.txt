cmake_minimum_required(VERSION 3.16)
project(ordo VERSION 0.1.0 LANGUAGES CXX)

# The scheduling kernel and its HTTP boundary. The legacy event bus is not part
# of this target graph.
set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

option(ORDO_BUILD_TESTS "Build the hermetic test suite" ON)

if(POLICY CMP0167)
    cmake_policy(SET CMP0167 NEW)
endif()
# Boost.System is header-only in the supported toolchain; asking for it as a
# compiled component fails with Boost 1.89's CMake config.
find_package(Boost 1.70 REQUIRED)
find_package(Threads REQUIRED)

add_library(ordo_rapidjson INTERFACE)
target_include_directories(
    ordo_rapidjson
    INTERFACE ${CMAKE_CURRENT_SOURCE_DIR}/3rd_party/rapidjson/include)

add_library(ordo_agent
    agent/src/status.cpp
    agent/src/types.cpp
    agent/src/agent_spec.cpp
    agent/src/flow.cpp
    agent/src/store.cpp
    agent/src/json.cpp
    agent/src/scheduler.cpp)
target_include_directories(ordo_agent PUBLIC agent/include)
target_link_libraries(ordo_agent PUBLIC ordo_rapidjson Threads::Threads)
target_compile_options(ordo_agent PRIVATE -Wall -Wextra -Wpedantic)

option(ORDO_ENABLE_SQLITE "Build the SQLite state store adapter" OFF)
if(ORDO_ENABLE_SQLITE)
    find_package(SQLite3 REQUIRED)
    add_library(ordo_store_sqlite agent/src/sqlite_store.cpp)
    target_include_directories(ordo_store_sqlite PUBLIC agent/include)
    target_link_libraries(ordo_store_sqlite PUBLIC ordo_agent SQLite::SQLite3)
    target_compile_options(ordo_store_sqlite PRIVATE -Wall -Wextra -Wpedantic)
endif()

add_library(ordo_http
    api/src/http_client.cpp
    api/src/http_server.cpp)
target_include_directories(ordo_http PUBLIC api/include)
target_link_libraries(ordo_http PUBLIC Boost::headers Threads::Threads)
target_compile_options(ordo_http PRIVATE -Wall -Wextra -Wpedantic)

add_library(ordo_runner
    runner/src/fake_runtime.cpp
    runner/src/process_runtime.cpp
    runner/src/runner.cpp)
target_include_directories(ordo_runner PUBLIC runner/include)
target_link_libraries(ordo_runner PUBLIC ordo_agent ordo_http)
target_compile_options(ordo_runner PRIVATE -Wall -Wextra -Wpedantic)

add_library(ordo_controller_lib controller/src/controller.cpp)
target_include_directories(ordo_controller_lib PUBLIC controller/include)
target_link_libraries(ordo_controller_lib PUBLIC ordo_agent ordo_http)
target_compile_options(ordo_controller_lib PRIVATE -Wall -Wextra -Wpedantic)

add_executable(ordo_controller controller/src/main.cpp)
target_link_libraries(ordo_controller PRIVATE ordo_controller_lib)

add_executable(ordo_runner_app runner/src/main.cpp)
target_link_libraries(ordo_runner_app PRIVATE ordo_runner)

# One process per executing job. The runner supervises these workers; a real
# harness adapter replaces the fake runtime inside this binary.
add_executable(ordo_job_worker runner/src/job_worker_main.cpp)
target_link_libraries(ordo_job_worker PRIVATE ordo_runner)

if(ORDO_BUILD_TESTS)
    enable_testing()
    set(BUILD_GMOCK OFF CACHE BOOL "" FORCE)
    set(INSTALL_GTEST OFF CACHE BOOL "" FORCE)
    add_subdirectory(3rd_party/gtest EXCLUDE_FROM_ALL)

    set(ORDO_TEST_SOURCES
        test/unit/test_contracts.cpp
        test/unit/test_scheduler.cpp
        test/integration/test_http.cpp
        test/integration/test_two_runners.cpp
        test/integration/test_runner_slots.cpp)
    if(ORDO_ENABLE_SQLITE)
        list(APPEND ORDO_TEST_SOURCES test/unit/test_sqlite_store.cpp)
    endif()

    add_executable(ordo_tests ${ORDO_TEST_SOURCES})
    target_link_libraries(ordo_tests
        PRIVATE ordo_agent ordo_http ordo_runner ordo_controller_lib
                gtest_main)
    if(ORDO_ENABLE_SQLITE)
        target_link_libraries(ordo_tests PRIVATE ordo_store_sqlite)
        target_compile_definitions(ordo_tests PRIVATE ORDO_HAS_SQLITE=1)
    endif()
    target_compile_options(ordo_tests PRIVATE -Wall -Wextra -Wpedantic)
    add_dependencies(ordo_tests ordo_job_worker)
    target_compile_definitions(ordo_tests PRIVATE
        ORDO_JOB_WORKER_PATH="$<TARGET_FILE:ordo_job_worker>")

    add_test(NAME ordo_tests COMMAND ordo_tests)
endif()