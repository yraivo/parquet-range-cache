cmake_minimum_required(VERSION 3.24)

if(POLICY CMP0091)
  cmake_policy(SET CMP0091 NEW)
endif()

project(parquet_range_cache LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_MSVC_RUNTIME_LIBRARY "MultiThreadedDLL")

set(PYARROW_UNPACK_DIR
    "${CMAKE_CURRENT_SOURCE_DIR}/third_party/pyarrow-26.0.1-cp311-win_amd64"
    CACHE PATH "Path to unpacked pyarrow wheel root")

set(PYARROW_DIR "${PYARROW_UNPACK_DIR}/pyarrow")
set(PYARROW_INCLUDE_DIR "${PYARROW_DIR}/include")
set(ARROW_IMPORT_LIB "${PYARROW_DIR}/arrow.lib")
set(PARQUET_IMPORT_LIB "${PYARROW_DIR}/parquet.lib")

foreach(req_path IN ITEMS "${PYARROW_INCLUDE_DIR}" "${ARROW_IMPORT_LIB}" "${PARQUET_IMPORT_LIB}")
  if(NOT EXISTS "${req_path}")
    message(FATAL_ERROR "Missing required Arrow/Parquet artifact: ${req_path}. Run scripts/setup_m1_inputs.py first.")
  endif()
endforeach()

add_library(arrow_wheel_sdk INTERFACE)
target_include_directories(arrow_wheel_sdk SYSTEM INTERFACE "${PYARROW_INCLUDE_DIR}")
target_link_libraries(arrow_wheel_sdk INTERFACE "${ARROW_IMPORT_LIB}" "${PARQUET_IMPORT_LIB}")
target_compile_definitions(arrow_wheel_sdk INTERFACE NOMINMAX WIN32_LEAN_AND_MEAN)

if(MSVC)
  add_compile_options(/utf-8 /W4 /EHsc)
endif()

add_library(prc_cache_core STATIC
  src/simulated_file.cpp
  src/versioned_block_cache.cpp
)
target_link_libraries(prc_cache_core PUBLIC arrow_wheel_sdk)

add_executable(prc_footer_probe src/probe_main.cpp)
target_link_libraries(prc_footer_probe PRIVATE arrow_wheel_sdk)

add_executable(prc_m1_bench src/m1_bench_main.cpp)
target_link_libraries(prc_m1_bench PRIVATE prc_cache_core bcrypt)

add_executable(prc_m2_tests src/m2_cache_test.cpp)
target_link_libraries(prc_m2_tests PRIVATE prc_cache_core)

add_executable(prc_m2_bench src/m2_bench_main.cpp)
target_link_libraries(prc_m2_bench PRIVATE prc_cache_core bcrypt)

add_executable(prc_m3_bench src/m3_bench_main.cpp)
target_link_libraries(prc_m3_bench PRIVATE prc_cache_core bcrypt psapi)
