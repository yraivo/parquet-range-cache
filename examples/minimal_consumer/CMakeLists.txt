cmake_minimum_required(VERSION 3.24)

project(prc_minimal_consumer LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_MSVC_RUNTIME_LIBRARY "MultiThreadedDLL")

# Consume parquet-range-cache as a clean library without test hooks or test targets.
set(PRC_ENABLE_TEST_HOOKS OFF CACHE BOOL "" FORCE)
set(PRC_BUILD_M4_TESTS OFF CACHE BOOL "" FORCE)
set(PRC_BUILD_GCS_VERIFY OFF CACHE BOOL "" FORCE)

get_filename_component(PRC_ROOT "${CMAKE_CURRENT_SOURCE_DIR}/../.." ABSOLUTE)
add_subdirectory("${PRC_ROOT}" "${CMAKE_CURRENT_BINARY_DIR}/parquet_range_cache" EXCLUDE_FROM_ALL)

add_executable(minimal_consumer main.cpp)
target_link_libraries(minimal_consumer PRIVATE prc_cache_core)

if(MSVC)
  target_compile_options(minimal_consumer PRIVATE /utf-8 /W4 /EHsc)
endif()

if(NOT WIN32 AND PYARROW_UNPACK_DIR)
  set_target_properties(minimal_consumer PROPERTIES
    BUILD_RPATH "${PYARROW_UNPACK_DIR}/pyarrow")
endif()
