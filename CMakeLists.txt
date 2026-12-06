# librpc: RPC over WebSocket on top of libhttp and libbufs, with a protocol compiler (rpcc) that writes
# header-only C++ server and client stubs and TypeScript clients from a schema with rpc_service blocks.
# See README.md.
#
#   add_subdirectory(librpc)
#   rpc_generate(my_target SCHEMAS api.bufs [TS] [SKELETONS] [INCLUDE_DIRS dir...])
#   target_link_libraries(my_target PRIVATE rpc::rpc)

# The range turns on the newer policies where CMake has them: CMP0116, for the
# DEPFILEs of the generators (the paths in them are absolute, so either reading
# agrees).
cmake_minimum_required(VERSION 3.16...3.28)
project(librpc VERSION 0.1.0 LANGUAGES CXX)

# A build configured without a type gets Release: optimized code, and smaller binaries.
if(NOT CMAKE_BUILD_TYPE AND NOT CMAKE_CONFIGURATION_TYPES)
    set(CMAKE_BUILD_TYPE Release CACHE STRING "" FORCE)
endif()

if(NOT CMAKE_SIZEOF_VOID_P EQUAL 8)
    message(FATAL_ERROR "librpc requires a 64-bit target")
endif()

option(RPC_BUILD_TESTS "Build the test suite" ON)
option(RPC_BUILD_EXAMPLES "Build the examples" ON)
option(RPC_BUILD_BENCHMARKS "Build the benchmark (bench/)" OFF)
option(RPC_WITH_TLS "wss:// (needs OpenSSL; libhttp is built with HTTP_WITH_SSL)" OFF)

# The git submodules in deps/ by default. Their own deps/ stay empty: each gets its directories from here.
set(RPC_BUFS_DIR "${CMAKE_CURRENT_SOURCE_DIR}/deps/libbufs" CACHE PATH "Source directory of libbufs")
set(RPC_HTTP_DIR "${CMAKE_CURRENT_SOURCE_DIR}/deps/libhttp" CACHE PATH "Source directory of libhttp")
set(RPC_LIBCORE_DIR "${CMAKE_CURRENT_SOURCE_DIR}/deps/libcore" CACHE PATH "Source directory of libcore")

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)

if(CMAKE_CURRENT_SOURCE_DIR STREQUAL CMAKE_SOURCE_DIR)
    enable_testing()
endif()

find_package(Threads REQUIRED)

# --- dependencies -------------------------------------------------------------------------------------------
if(NOT TARGET bufs::bufs)
    if(NOT EXISTS "${RPC_BUFS_DIR}/CMakeLists.txt")
        message(FATAL_ERROR "libbufs not found. Run: git submodule update --init (or set RPC_BUFS_DIR).")
    endif()
    set(BUFS_BUILD_TESTS OFF CACHE BOOL "" FORCE)
    set(BUFS_BUILD_BENCHMARKS OFF CACHE BOOL "" FORCE)
    set(BUFS_LIBCORE_DIR "${RPC_LIBCORE_DIR}" CACHE PATH "" FORCE)
    add_subdirectory("${RPC_BUFS_DIR}" "${CMAKE_CURRENT_BINARY_DIR}/bufs")
endif()
if(NOT TARGET http)
    if(NOT EXISTS "${RPC_HTTP_DIR}/CMakeLists.txt")
        message(FATAL_ERROR "libhttp not found. Run: git submodule update --init (or set RPC_HTTP_DIR).")
    endif()
    set(HTTP_BUILD_EXAMPLES OFF CACHE BOOL "" FORCE)
    set(HTTP_BUILD_TESTS OFF CACHE BOOL "" FORCE)
    set(HTTP_BUILD_BENCHMARKS OFF CACHE BOOL "" FORCE)
    set(HTTP_LIBCORE_DIR "${RPC_LIBCORE_DIR}" CACHE PATH "" FORCE)
    if(RPC_WITH_TLS)
        set(HTTP_WITH_SSL ON CACHE BOOL "" FORCE)
    endif()
    add_subdirectory("${RPC_HTTP_DIR}" "${CMAKE_CURRENT_BINARY_DIR}/http")
endif()

# libcore supplies libschema (the .bufs front end).
if(NOT TARGET core::schema)
    if(NOT EXISTS "${RPC_LIBCORE_DIR}/CMakeLists.txt")
        message(FATAL_ERROR "libcore not found. Run: git submodule update --init (or set RPC_LIBCORE_DIR).")
    endif()
    set(CORE_BUILD_TESTS OFF CACHE BOOL "")
    add_subdirectory("${RPC_LIBCORE_DIR}" libcore)
endif()

# --- the protocol compiler ----------------------------------------------------------------------------------
# rpcc is bufsc with services: it links bufsc's parser and C++ generator (libbufs/bufsc) rather than copying them.
set(RPCC_EXECUTABLE "" CACHE FILEPATH "A host rpcc to use when cross-compiling")
add_executable(rpcc
    rpcc/main.cpp rpcc/common.cpp rpcc/gen_cpp.cpp rpcc/gen_ts.cpp rpcc/gen_cs.cpp rpcc/gen_py.cpp
    ${RPC_BUFS_DIR}/bufsc/generate_cpp.cpp ${RPC_BUFS_DIR}/bufsc/generators.cpp)
target_link_libraries(rpcc PRIVATE core::schema)
target_include_directories(rpcc PRIVATE rpcc ${RPC_BUFS_DIR}/bufsc)
target_compile_options(rpcc PRIVATE $<$<CXX_COMPILER_ID:GNU,Clang>:-Wall -Wextra>)
if(NOT CMAKE_CROSSCOMPILING)
    add_executable(rpc::rpcc ALIAS rpcc)
endif()

include(cmake/RpcGenerate.cmake)

# --- the runtime --------------------------------------------------------------------------------------------
set(RPC_GENERATED_DIR "${CMAKE_CURRENT_BINARY_DIR}/generated")
add_library(rpc STATIC src/memory.cpp src/status.cpp src/arena.cpp src/server.cpp src/client.cpp)
if(WIN32)
    # The local transport on Windows is a length-prefixed stream on an AF_UNIX socket (no shared-memory rings).
    target_sources(rpc PRIVATE src/stream_socket.cpp src/stream_frame.cpp)
elseif(APPLE)
    # macOS has the same stream transport: no memfd and no SOCK_SEQPACKET on AF_UNIX there.
    target_sources(rpc PRIVATE src/stream_socket_posix.cpp src/stream_frame.cpp)
endif()
add_library(rpc::rpc ALIAS rpc)
target_include_directories(rpc PUBLIC
    $<BUILD_INTERFACE:${CMAKE_CURRENT_SOURCE_DIR}/include>
    $<BUILD_INTERFACE:${RPC_GENERATED_DIR}>)
target_link_libraries(rpc PUBLIC http bufs::bufs Threads::Threads $<BUILD_INTERFACE:core::mem>)
target_compile_options(rpc PRIVATE $<$<CXX_COMPILER_ID:GNU,Clang>:-Wall -Wextra>)
# The envelope of the wire protocol: rpc/wire/rpc.bufs.hpp.
bufs_generate(rpc SCHEMAS ${CMAKE_CURRENT_SOURCE_DIR}/include/rpc/wire/rpc.bufs
              OUTPUT_DIR ${RPC_GENERATED_DIR}/rpc/wire)
target_link_libraries(rpc PUBLIC bufs::bufs $<BUILD_INTERFACE:core::mem>)

if(RPC_BUILD_EXAMPLES)
    add_subdirectory(examples)
endif()

if(RPC_BUILD_TESTS)
    add_subdirectory(tests)
endif()

if(RPC_BUILD_BENCHMARKS)
    add_subdirectory(bench)
endif()

# Fuzz targets (fuzz/): libFuzzer executables with Clang, otherwise a small mutation driver that doubles as a ctest
# smoke test.
option(RPC_BUILD_FUZZ "Build the fuzz targets (fuzz/)" OFF)
if(RPC_BUILD_FUZZ)
    add_executable(fuzz_parse_frame fuzz/fuzz_parse_frame.cpp)
    target_link_libraries(fuzz_parse_frame PRIVATE rpc)
    if(CMAKE_CXX_COMPILER_ID MATCHES "Clang")
        target_compile_options(fuzz_parse_frame PRIVATE -fsanitize=fuzzer,address,undefined)
        target_link_options(fuzz_parse_frame PRIVATE -fsanitize=fuzzer,address,undefined)
    else()
        target_sources(fuzz_parse_frame PRIVATE fuzz/fuzz_driver.cpp)
        if(BUILD_TESTING)
            add_test(NAME rpc_fuzz_parse_frame COMMAND fuzz_parse_frame --iterations=20000 --seed=1)
            set_tests_properties(rpc_fuzz_parse_frame PROPERTIES TIMEOUT 300)
        endif()
    endif()
endif()
