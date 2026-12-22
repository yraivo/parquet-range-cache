cmake_minimum_required(VERSION 3.24)

project(parquet_range_cache LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 20)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_MSVC_RUNTIME_LIBRARY "MultiThreadedDLL")

if(WIN32)
  set(default_wheel "${CMAKE_CURRENT_SOURCE_DIR}/third_party/pyarrow-26.0.1-cp311-win_amd64")
else()
  set(default_wheel "")
endif()
set(PYARROW_UNPACK_DIR "${default_wheel}" CACHE PATH "Unpacked pyarrow wheel root")

add_library(arrow_wheel_sdk INTERFACE)
if(PYARROW_UNPACK_DIR)
  set(PYARROW_DIR "${PYARROW_UNPACK_DIR}/pyarrow")
  set(PYARROW_INCLUDE_DIR "${PYARROW_DIR}/include")
  if(WIN32)
    set(ARROW_WHEEL_LIB "${PYARROW_DIR}/arrow.lib")
    set(PARQUET_WHEEL_LIB "${PYARROW_DIR}/parquet.lib")
  else()
    foreach(name IN ITEMS arrow parquet)
      file(GLOB wheel_libs "${PYARROW_DIR}/lib${name}.so" "${PYARROW_DIR}/lib${name}.so.*")
      if(NOT wheel_libs)
        message(FATAL_ERROR "Unpacked pyarrow wheel is missing lib${name}.so")
      endif()
      list(SORT wheel_libs COMPARE NATURAL)
      list(GET wheel_libs 0 wheel_lib)
      string(TOUPPER "${name}" name_upper)
      set(${name_upper}_WHEEL_LIB "${wheel_lib}")
    endforeach()
    list(APPEND CMAKE_BUILD_RPATH "${PYARROW_DIR}")
  endif()
  foreach(path IN ITEMS "${PYARROW_INCLUDE_DIR}" "${ARROW_WHEEL_LIB}" "${PARQUET_WHEEL_LIB}")
    if(NOT EXISTS "${path}")
      message(FATAL_ERROR "Missing Arrow wheel artifact. Check PYARROW_UNPACK_DIR.")
    endif()
  endforeach()
  target_include_directories(arrow_wheel_sdk SYSTEM INTERFACE "${PYARROW_INCLUDE_DIR}")
  target_link_libraries(arrow_wheel_sdk INTERFACE "${ARROW_WHEEL_LIB}" "${PARQUET_WHEEL_LIB}")

  if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    include(CheckCXXSourceCompiles)
    include(CMakePushCheckState)
    cmake_push_check_state(RESET)
    set(CMAKE_REQUIRED_INCLUDES "${PYARROW_INCLUDE_DIR}")
    set(CMAKE_REQUIRED_LIBRARIES "${ARROW_WHEEL_LIB}")
    set(abi_probe [=[
      #include <arrow/status.h>
      int main() { return arrow::Status::Invalid("test").ToString().empty(); }
    ]=])
    unset(PRC_ARROW_DEFAULT_ABI CACHE)
    check_cxx_source_compiles("${abi_probe}" PRC_ARROW_DEFAULT_ABI)
    if(NOT PRC_ARROW_DEFAULT_ABI)
      foreach(abi IN ITEMS 0 1)
        set(CMAKE_REQUIRED_DEFINITIONS "-D_GLIBCXX_USE_CXX11_ABI=${abi}")
        unset(PRC_ARROW_ABI_${abi} CACHE)
        check_cxx_source_compiles("${abi_probe}" PRC_ARROW_ABI_${abi})
        if(PRC_ARROW_ABI_${abi})
          # All C++ targets, including GoogleTest, must use the wheel ABI.
          add_compile_definitions(_GLIBCXX_USE_CXX11_ABI=${abi})
          target_compile_definitions(arrow_wheel_sdk INTERFACE _GLIBCXX_USE_CXX11_ABI=${abi})
          set(arrow_abi_found TRUE)
          break()
        endif()
      endforeach()
      if(NOT arrow_abi_found)
        message(FATAL_ERROR "Could not link Arrow with either libstdc++ ABI.")
      endif()
    endif()
    cmake_pop_check_state()
  endif()
else()
  find_package(Arrow CONFIG REQUIRED)
  find_package(Parquet CONFIG REQUIRED)
  if(TARGET Arrow::arrow_shared)
    target_link_libraries(arrow_wheel_sdk INTERFACE Arrow::arrow_shared)
  else()
    target_link_libraries(arrow_wheel_sdk INTERFACE Arrow::arrow_static)
  endif()
  if(TARGET Parquet::parquet_shared)
    target_link_libraries(arrow_wheel_sdk INTERFACE Parquet::parquet_shared)
  else()
    target_link_libraries(arrow_wheel_sdk INTERFACE Parquet::parquet_static)
  endif()
endif()

if(WIN32)
  target_compile_definitions(arrow_wheel_sdk INTERFACE NOMINMAX WIN32_LEAN_AND_MEAN)
endif()
if(MSVC)
  add_compile_options(/utf-8 /W4 /EHsc)
endif()

find_package(Threads REQUIRED)
option(PRC_ENABLE_TEST_HOOKS "Compile internal fault-injection hooks into cache core" ON)

add_library(prc_cache_core STATIC
  src/versioned_block_cache.cpp
  src/caching_file_system.cpp
  src/gcs_versioned_handle.cpp
)
target_include_directories(prc_cache_core PUBLIC "${CMAKE_CURRENT_SOURCE_DIR}/include")
target_link_libraries(prc_cache_core PUBLIC arrow_wheel_sdk Threads::Threads)
target_compile_definitions(prc_cache_core PUBLIC
  $<$<BOOL:${PRC_ENABLE_TEST_HOOKS}>:PRC_ENABLE_TEST_HOOKS=1>
)

add_library(prc_test_support STATIC
  src/simulated_file.cpp
  src/cache_test_support.cpp
)
target_link_libraries(prc_test_support PUBLIC prc_cache_core)

if(WIN32)
  add_executable(prc_footer_probe src/probe_main.cpp)
  target_link_libraries(prc_footer_probe PRIVATE arrow_wheel_sdk psapi)

  add_executable(prc_m1_bench src/m1_bench_main.cpp)
  target_link_libraries(prc_m1_bench PRIVATE prc_test_support bcrypt)

  add_executable(prc_m2_bench src/m2_bench_main.cpp)
  target_link_libraries(prc_m2_bench PRIVATE prc_test_support bcrypt)

  add_executable(prc_m3_bench src/m3_bench_main.cpp)
  target_link_libraries(prc_m3_bench PRIVATE prc_test_support bcrypt psapi)
endif()

enable_testing()
add_library(prc_cache_test_cases OBJECT src/m2_cache_test.cpp)
target_link_libraries(prc_cache_test_cases PUBLIC prc_test_support)
add_executable(prc_m2_tests src/m2_cache_test_main.cpp)
target_link_libraries(prc_m2_tests PRIVATE prc_cache_test_cases)
add_test(NAME prc_m2_tests COMMAND prc_m2_tests)

option(PRC_BUILD_M4_TESTS "Build the M4 GoogleTest suite" ON)
if(PRC_BUILD_M4_TESTS)
  include(FetchContent)
  set(gtest_force_shared_crt ON CACHE BOOL "Use the shared MSVC CRT")
  set(INSTALL_GTEST OFF CACHE BOOL "Skip GoogleTest installation")
  set(gtest_archive "https://codeload.github.com/google/googletest/tar.gz/refs/tags/v1.15.2")
  if(EXISTS "${CMAKE_CURRENT_SOURCE_DIR}/third_party/googletest-1.15.2.tar.gz")
    set(gtest_archive "${CMAKE_CURRENT_SOURCE_DIR}/third_party/googletest-1.15.2.tar.gz")
  endif()
  FetchContent_Declare(googletest
    URL "${gtest_archive}"
    URL_HASH SHA256=7b42b4d6ed48810c5362c265a17faebe90dc2373c885e5216439d37927f02926
    DOWNLOAD_EXTRACT_TIMESTAMP TRUE
  )
  FetchContent_MakeAvailable(googletest)
  add_executable(prc_m4_gtest src/m4_cache_test.cpp)
  target_link_libraries(prc_m4_gtest PRIVATE prc_cache_test_cases GTest::gtest_main)
  add_test(NAME prc_m4_gtest COMMAND prc_m4_gtest)
endif()

option(PRC_BUILD_GCS_VERIFY "Build the opt-in GCS verification program" ON)
if(PRC_BUILD_GCS_VERIFY)
  add_executable(prc_m4_gcs_race_verify src/m4_gcs_race_verify.cpp)
  target_link_libraries(prc_m4_gcs_race_verify PRIVATE prc_cache_core)
endif()

get_property(prc_tests DIRECTORY PROPERTY TESTS)
set_tests_properties(${prc_tests} PROPERTIES TIMEOUT 120)
if(WIN32 AND PYARROW_UNPACK_DIR)
  set_tests_properties(${prc_tests} PROPERTIES
    ENVIRONMENT_MODIFICATION
      "PATH=path_list_prepend:${PYARROW_UNPACK_DIR}/pyarrow.libs;PATH=path_list_prepend:${PYARROW_DIR}")
endif()
