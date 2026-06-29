cmake_minimum_required(VERSION 3.10)
project(TShard-RAFT C CXX)

# ==============================================================================
# TShard-RAFT: TEE-based BFT Sharding Protocol with Modified braft Consensus Core
#
# Build:
#   # One-time setup (see setup.sh or README.md)
#   sudo apt-get install -y build-essential cmake libssl-dev libprotobuf-dev \
#     protobuf-compiler libgflags-dev libgoogle-glog-dev libleveldb-dev
#   # brpc must be built from source (15 min):
#   git clone https://github.com/apache/brpc.git /tmp/brpc && cd /tmp/brpc
#   cmake -B build && cmake --build build -j$(nproc) && sudo cmake --install build
#
#   # Then build TShard-RAFT:
#   cmake -B build -DCMAKE_BUILD_TYPE=Release
#   cmake --build build -j$(nproc)
# ==============================================================================

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
set(CMAKE_MODULE_PATH ${PROJECT_SOURCE_DIR}/cmake)

# ---- Dependencies (portable: works with apt, brew, vcpkg, or manual) -----------
find_package(Protobuf REQUIRED)
find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)

# gflags — many distributions ship libgflags without CMake config
find_path(gflags_INCLUDE_DIR NAMES gflags/gflags.h)
find_library(gflags_LIBRARY NAMES gflags)
if(NOT gflags_INCLUDE_DIR OR NOT gflags_LIBRARY)
    message(FATAL_ERROR "gflags not found. Install: sudo apt-get install libgflags-dev")
endif()
message(STATUS "gflags: ${gflags_LIBRARY}")

# glog — many distributions ship libglog without CMake config
find_path(glog_INCLUDE_DIR NAMES glog/logging.h)
find_library(glog_LIBRARY NAMES glog libglog)
if(NOT glog_INCLUDE_DIR OR NOT glog_LIBRARY)
    message(FATAL_ERROR "glog not found. Install: sudo apt-get install libgoogle-glog-dev")
endif()
message(STATUS "glog: ${glog_LIBRARY}")

# LevelDB
find_path(LEVELDB_INCLUDE_DIR NAMES leveldb/db.h)
find_library(LEVELDB_LIBRARY NAMES leveldb)
if(NOT LEVELDB_LIBRARY)
    message(FATAL_ERROR "leveldb not found. Install: sudo apt-get install libleveldb-dev")
endif()
message(STATUS "leveldb: ${LEVELDB_LIBRARY}")

# brpc — must be built from source, installed to /usr/local by default
find_path(BRPC_INCLUDE_DIR NAMES brpc/server.h)
find_library(BRPC_LIBRARY NAMES brpc)
if(NOT BRPC_LIBRARY)
    message(FATAL_ERROR "brpc not found. Build from source: https://github.com/apache/brpc")
endif()
message(STATUS "brpc: ${BRPC_LIBRARY}")

# liberasurecode — built by setup.sh to $HOME/.local/liberasurecode-install
set(EC_PREFIX "$ENV{HOME}/.local/liberasurecode-install")
find_path(ERASURECODE_INCLUDE_DIR NAMES erasurecode/erasurecode.h
    HINTS "${EC_PREFIX}/include/liberasurecode"
          "${EC_PREFIX}/include"
          /usr/local/include/liberasurecode
          /usr/local/include)
find_library(ERASURECODE_LIBRARY NAMES erasurecode
    HINTS "${EC_PREFIX}/lib" /usr/local/lib)
if(ERASURECODE_INCLUDE_DIR AND ERASURECODE_LIBRARY)
    message(STATUS "liberasurecode: ${ERASURECODE_LIBRARY} (include: ${ERASURECODE_INCLUDE_DIR}) — EC support enabled")
    add_definitions(-DBRAFT_WITH_EC)
else()
    message(FATAL_ERROR "liberasurecode not found.\n  Include: ${ERASURECODE_INCLUDE_DIR}\n  Library: ${ERASURECODE_LIBRARY}\n  Run: bash setup.sh deps")
endif()

# ---- Compile Flags ---------------------------------------------------------------
set(COMMON_FLAGS "-O2 -pipe -Wall -W -fPIC -fstrict-aliasing -Wno-invalid-offsetof -Wno-unused-parameter -Wno-reserved-user-defined-literal -fno-omit-frame-pointer")
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${COMMON_FLAGS} -std=c++17")
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} ${COMMON_FLAGS}")

execute_process(COMMAND bash -c "git rev-parse --short HEAD 2>/dev/null || echo unknown" OUTPUT_VARIABLE BRAFT_REVISION)
string(STRIP "${BRAFT_REVISION}" BRAFT_REVISION)
set(GLOBAL_DEFINES
    -DBRPC_WITH_GLOG=1
    -DGFLAGS_NS=gflags
    -DGLOG_USE_GLOG_EXPORT
    -DBTHREAD_USE_FAST_PTHREAD_MUTEX
    -D__const__=__unused__
    -D_GNU_SOURCE
    -DUSE_SYMBOLIZE
    -DNO_TCMALLOC
    -D__STDC_FORMAT_MACROS
    -D__STDC_LIMIT_MACROS
    -D__STDC_CONSTANT_MACROS
    -DBRAFT_REVISION=\\\"${BRAFT_REVISION}\\\"
    -D__STRICT_ANSI__
)
foreach(DEF ${GLOBAL_DEFINES})
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${DEF}")
endforeach()

# ---- Includes --------------------------------------------------------------------
include_directories(
    ${PROJECT_SOURCE_DIR}/src
    ${PROJECT_SOURCE_DIR}/src/braft
    ${CMAKE_CURRENT_BINARY_DIR}
    ${CMAKE_CURRENT_BINARY_DIR}/braft
    ${BRPC_INCLUDE_DIR}
    ${LEVELDB_INCLUDE_DIR}
    ${gflags_INCLUDE_DIR}
    ${glog_INCLUDE_DIR}
)
if(ERASURECODE_INCLUDE_DIR)
    include_directories(${ERASURECODE_INCLUDE_DIR})
endif()

# ---- Protobuf Generation ----------------------------------------------------------
# We generate into build/braft/ so that #include "braft/xxx.pb.h" resolves
# via the ${CMAKE_CURRENT_BINARY_DIR} include directory.
file(MAKE_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/braft")

file(GLOB BRAFT_PROTOS "${PROJECT_SOURCE_DIR}/src/braft/*.proto")
foreach(PROTO ${BRAFT_PROTOS})
    get_filename_component(PROTO_WE ${PROTO} NAME_WE)
    set(PROTO_SRC "${CMAKE_CURRENT_BINARY_DIR}/braft/${PROTO_WE}.pb.cc")
    set(PROTO_HDR "${CMAKE_CURRENT_BINARY_DIR}/braft/${PROTO_WE}.pb.h")
    list(APPEND PROTO_SRCS ${PROTO_SRC})
    add_custom_command(
        OUTPUT ${PROTO_SRC} ${PROTO_HDR}
        COMMAND ${Protobuf_PROTOC_EXECUTABLE}
        --cpp_out=${CMAKE_CURRENT_BINARY_DIR}
        -I${PROJECT_SOURCE_DIR}/src
        ${PROTO}
        DEPENDS ${PROTO} ${Protobuf_PROTOC_EXECUTABLE}
        COMMENT "Generating C++ code from ${PROTO}"
    )
endforeach()

# ---- braft Library ----------------------------------------------------------------
file(GLOB BRAFT_SOURCES "${PROJECT_SOURCE_DIR}/src/braft/*.cpp")
set(SOURCES ${BRAFT_SOURCES} ${PROTO_SRCS})

set(LINK_LIBS
    ${BRPC_LIBRARY}
    ${gflags_LIBRARY}
    ${glog_LIBRARY}
    protobuf::libprotobuf
    ${LEVELDB_LIBRARY}
    ${CMAKE_THREAD_LIBS_INIT}
    OpenSSL::SSL
    OpenSSL::Crypto
    dl
    z
)
if(ERASURECODE_LIBRARY)
    list(APPEND LINK_LIBS ${ERASURECODE_LIBRARY})
endif()
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    list(APPEND LINK_LIBS rt)
endif()

add_library(braft-static STATIC ${SOURCES})
set_target_properties(braft-static PROPERTIES OUTPUT_NAME braft CLEAN_DIRECT_OUTPUT 1)

# ---- Subdirectories --------------------------------------------------------------
option(BUILD_UNIT_TESTS "Build unit tests (requires GoogleTest)" OFF)
if(BUILD_UNIT_TESTS)
    add_subdirectory(test)
endif()
add_subdirectory(tools)
add_subdirectory(benchmark)

# ---- Install ----------------------------------------------------------------------
install(TARGETS braft-static
        ARCHIVE DESTINATION lib)
install(DIRECTORY ${PROJECT_SOURCE_DIR}/src/braft/
        DESTINATION include/braft
        FILES_MATCHING PATTERN "*.h")
