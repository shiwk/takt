cmake_minimum_required(VERSION 3.16)
project(takt_sdk VERSION 0.1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

find_package(Boost 1.70 REQUIRED)
find_package(Threads REQUIRED)

add_library(takt_client src/client.cpp)

target_include_directories(takt_client
    PUBLIC ${CMAKE_CURRENT_SOURCE_DIR}/include
           ${CMAKE_CURRENT_SOURCE_DIR}/../api/include
    PRIVATE ${CMAKE_CURRENT_SOURCE_DIR}/../3rd_party/rapidjson/include)

# When the SDK is built inside the Takt tree, reuse the server's HTTP target.
# Standalone consumers get the HTTP client compiled into the SDK.
if(TARGET takt_http)
    target_link_libraries(takt_client PUBLIC takt_http Boost::headers Threads::Threads)
else()
    target_sources(takt_client PRIVATE
        ../api/src/http_client.cpp
        ../api/src/async_http_client.cpp
        ../api/src/http_identity.cpp)
    target_link_libraries(takt_client PUBLIC Boost::headers Threads::Threads)
endif()
target_compile_definitions(takt_client PRIVATE TAKT_VERSION="${PROJECT_VERSION}")
target_compile_options(takt_client PRIVATE -Wall -Wextra -Wpedantic)