set(examples ${CMAKE_CURRENT_SOURCE_DIR}/../examples)

if(WIN32 OR APPLE)
    # test_rpc.cpp needs memfds and the rings, which Windows and macOS do not have. The local transport here is a stream on an
    # AF_UNIX socket, which has its own test against the same Calc service.
    add_executable(rpc_test_local_stream test_local_stream.cpp)
    rpc_generate(rpc_test_local_stream SCHEMAS ${examples}/calc.bufs)
    target_include_directories(rpc_test_local_stream PRIVATE ${examples} ${CMAKE_CURRENT_SOURCE_DIR}/../src)
    add_test(NAME rpc_local_stream COMMAND rpc_test_local_stream)
    set_tests_properties(rpc_local_stream PROPERTIES TIMEOUT 120)
else()
    add_executable(rpc_test_rpc test_rpc.cpp)
    rpc_generate(rpc_test_rpc SCHEMAS ${examples}/calc.bufs ${CMAKE_CURRENT_SOURCE_DIR}/kitchen.bufs)
    target_include_directories(rpc_test_rpc PRIVATE ${examples} ${CMAKE_CURRENT_SOURCE_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/../src)
    add_test(NAME rpc_integration COMMAND rpc_test_rpc $<TARGET_FILE:rpc_interop_server>)
    set_tests_properties(rpc_integration PROPERTIES TIMEOUT 180)
endif()

# The server the TypeScript tests talk to, and the tests themselves (ts/tests).
add_executable(rpc_interop_server interop_server.cpp)
rpc_generate(rpc_interop_server SCHEMAS ${examples}/calc.bufs ${CMAKE_CURRENT_SOURCE_DIR}/kitchen.bufs)
target_include_directories(rpc_interop_server PRIVATE ${examples} ${CMAKE_CURRENT_SOURCE_DIR})

find_program(RPC_NODE node)
set(rpc_node_version "")
if(RPC_NODE)  # the client needs Node's global WebSocket, Node 22+ (README)
    execute_process(COMMAND ${RPC_NODE} --version OUTPUT_VARIABLE rpc_node_version OUTPUT_STRIP_TRAILING_WHITESPACE)
    string(REGEX REPLACE "^v" "" rpc_node_version "${rpc_node_version}")
endif()
if(RPC_NODE AND rpc_node_version VERSION_GREATER_EQUAL 22 AND EXISTS ${CMAKE_CURRENT_SOURCE_DIR}/../ts/node_modules/.bin/esbuild)
    add_test(NAME rpc_typescript
             COMMAND ${RPC_NODE} ${CMAKE_CURRENT_SOURCE_DIR}/../ts/tests/run.mjs
                     $<TARGET_FILE:rpc_interop_server> $<TARGET_FILE:rpcc>
                     ${CMAKE_CURRENT_BINARY_DIR}/ts)
    set_tests_properties(rpc_typescript PROPERTIES TIMEOUT 180)
else()
    message(STATUS "librpc: TypeScript tests skipped (node 22+, or `npm install` in ts/, is missing)")
endif()

# The generated TypeScript wire codec checked in at ts/src/rpc.bufs.ts must match rpc.bufs.
add_test(NAME rpc_ts_wire_current
         COMMAND ${CMAKE_COMMAND} -DRPCC=$<TARGET_FILE:rpcc> -DSCHEMA=${CMAKE_CURRENT_SOURCE_DIR}/../include/rpc/wire/rpc.bufs
                 -DCHECKED_IN=${CMAKE_CURRENT_SOURCE_DIR}/../ts/src/rpc.bufs.ts -DWORK=${CMAKE_CURRENT_BINARY_DIR}/wire_ts
                 -P ${CMAKE_CURRENT_SOURCE_DIR}/wire_current.cmake)

# rpcc rejects what it cannot serve.
add_test(NAME rpc_rcc_rejects_bidi
         COMMAND rpcc -o ${CMAKE_CURRENT_BINARY_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/bad/bidi.bufs)
set_tests_properties(rpc_rcc_rejects_bidi PROPERTIES
    PASS_REGULAR_EXPRESSION "rpcc: .*bidi.bufs:[0-9]+: .*streaming: \"bidi\" needs the signature form")
add_test(NAME rpc_rcc_rejects_unknown_type
         COMMAND rpcc -o ${CMAKE_CURRENT_BINARY_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/bad/not_a_table.bufs)
set_tests_properties(rpc_rcc_rejects_unknown_type PROPERTIES
    PASS_REGULAR_EXPRESSION "rpcc: .*not_a_table.bufs:[0-9]+: .*is not a table")

# A warm server and client allocate nothing per call.
# It replaces operator new to count, which cannot link under ThreadSanitizer (its runtime defines operator new itself).
if(NOT WIN32 AND NOT CMAKE_CXX_FLAGS MATCHES "sanitize=thread")
    add_executable(rpc_test_alloc test_alloc.cpp)
    rpc_generate(rpc_test_alloc SCHEMAS ${examples}/calc.bufs ${CMAKE_CURRENT_SOURCE_DIR}/kitchen.bufs)
    target_include_directories(rpc_test_alloc PRIVATE ${examples} ${CMAKE_CURRENT_SOURCE_DIR})
    add_test(NAME rpc_allocations COMMAND rpc_test_alloc)
    set_tests_properties(rpc_allocations PROPERTIES TIMEOUT 120)
endif()

# The C# client (cs/) against the same server.
find_program(RPC_DOTNET dotnet HINTS $ENV{DOTNET_ROOT} $ENV{HOME}/.dotnet)
if(RPC_DOTNET)
    add_test(NAME rpc_csharp
             COMMAND ${CMAKE_COMMAND} -DRPCC=$<TARGET_FILE:rpcc> -DSERVER=$<TARGET_FILE:rpc_interop_server>
                     -DDOTNET=${RPC_DOTNET} -DSOURCE=${CMAKE_CURRENT_SOURCE_DIR}/.. -P ${CMAKE_CURRENT_SOURCE_DIR}/csharp.cmake)
    set_tests_properties(rpc_csharp PROPERTIES TIMEOUT 300 ENVIRONMENT "DOTNET_ROOT=${RPC_DOTNET}/.."
                         RESOURCE_LOCK rpc_cs_build)  # dotnet builds cs/Librpc in place, like rpc_examples
else()
    message(STATUS "librpc: C# tests skipped (dotnet not found)")
endif()

# The checked-in wire codecs of the other runtimes match rpc.bufs too.
add_test(NAME rpc_py_wire_current
         COMMAND ${CMAKE_COMMAND} -DRPCC=$<TARGET_FILE:rpcc> -DSCHEMA=${CMAKE_CURRENT_SOURCE_DIR}/../include/rpc/wire/rpc.bufs
                 -DCHECKED_IN=${CMAKE_CURRENT_SOURCE_DIR}/../python/librpc/rpc_bufs.py -DWORK=${CMAKE_CURRENT_BINARY_DIR}/wire_py
                 "-DFLAGS=--py" -DPRODUCED=rpc_bufs.py -P ${CMAKE_CURRENT_SOURCE_DIR}/wire_current.cmake)
add_test(NAME rpc_cs_wire_current
         COMMAND ${CMAKE_COMMAND} -DRPCC=$<TARGET_FILE:rpcc> -DSCHEMA=${CMAKE_CURRENT_SOURCE_DIR}/../include/rpc/wire/rpc.bufs
                 -DCHECKED_IN=${CMAKE_CURRENT_SOURCE_DIR}/../cs/Librpc/rpc.bufs.cs -DWORK=${CMAKE_CURRENT_BINARY_DIR}/wire_cs
                 "-DFLAGS=--cs" -DPRODUCED=rpc.bufs.cs -P ${CMAKE_CURRENT_SOURCE_DIR}/wire_current.cmake)

# The Python client against the same server.
find_program(RPC_PYTHON NAMES python3 python)
if(RPC_PYTHON)
    add_test(NAME rpc_python
             COMMAND ${CMAKE_COMMAND} -DRPCC=$<TARGET_FILE:rpcc> -DSERVER=$<TARGET_FILE:rpc_interop_server> -DPYTHON=${RPC_PYTHON}
                     -DSOURCE=${CMAKE_CURRENT_SOURCE_DIR}/.. -DWORK=${CMAKE_CURRENT_BINARY_DIR}/python -P ${CMAKE_CURRENT_SOURCE_DIR}/python.cmake)
    set_tests_properties(rpc_python PROPERTIES TIMEOUT 300)
else()
    message(STATUS "librpc: Python tests skipped (python3 not found)")
endif()

# parseFrame rejects short tails without reading past the frame (run under ASan to see the difference).
add_executable(rpc_test_frame test_frame.cpp)
target_link_libraries(rpc_test_frame PRIVATE rpc)
add_test(NAME rpc_parse_frame COMMAND rpc_test_frame)
