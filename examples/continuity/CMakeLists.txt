add_library(takt_continuity_core STATIC
    app_store.cpp
    metering_query.cpp
    handoff.cpp
    continuity_runtime.cpp
    harness_env.cpp
    scenarios.cpp
    scenario_w17.cpp
    scenario_resume.cpp
    scenario_dependency.cpp
    scenario_matrix.cpp
    scenario_revocation.cpp
    scenario_handoff.cpp)
target_include_directories(takt_continuity_core PUBLIC ${CMAKE_CURRENT_SOURCE_DIR})
target_link_libraries(takt_continuity_core PUBLIC
    takt_agent takt_client takt_http takt_runner takt_controller_lib
    takt_store_sqlite capsule)
target_compile_options(takt_continuity_core PRIVATE -Wall -Wextra -Wpedantic)

add_executable(takt_continuity main.cpp)
target_link_libraries(takt_continuity PRIVATE takt_continuity_core takt_store_sqlite)
target_compile_options(takt_continuity PRIVATE -Wall -Wextra -Wpedantic)
set_target_properties(takt_continuity PROPERTIES
    RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}")

if(TARGET gtest_main)
    add_executable(takt_continuity_tests
        tests/continuity_tests.cpp
        tests/round_mid_tests.cpp
        tests/t4_t5_tests.cpp
        tests/handoff_tests.cpp
        tests/dual_review_tests.cpp)
    target_link_libraries(takt_continuity_tests PRIVATE takt_continuity_core gtest_main)
    add_dependencies(takt_continuity_tests takt_continuity)
    target_compile_definitions(takt_continuity_tests PRIVATE
        TAKT_CONTINUITY_BIN="$<TARGET_FILE:takt_continuity>")
    target_compile_options(takt_continuity_tests PRIVATE -Wall -Wextra -Wpedantic)
    set_target_properties(takt_continuity_tests PROPERTIES
        RUNTIME_OUTPUT_DIRECTORY "${CMAKE_BINARY_DIR}")
    add_test(NAME takt_continuity_tests COMMAND takt_continuity_tests)
endif()
