set(CMAKE_MODULE_PATH ${CMAKE_MODULE_PATH} "${CMAKE_CURRENT_SOURCE_DIR}/cmake")

cmake_minimum_required(VERSION 3.16)

project(ton-indexer LANGUAGES CXX Go)

# One root call: a subdirectory-only enable_testing() registers tests just for that
# subdirectory, where `ctest --test-dir build` does not look.
enable_testing()

include(cmake/golang.cmake)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

add_subdirectory(ton-index-worker)
add_subdirectory(ton-emulate-go)
add_subdirectory(ton-index-go)
add_subdirectory(ton-streaming-go)
add_subdirectory(ton-webhooks)
add_subdirectory(ton-metadata-fetcher)
