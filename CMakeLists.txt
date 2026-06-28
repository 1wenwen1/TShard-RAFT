cmake_minimum_required(VERSION 3.10)
project(TShard-RAFT C CXX)

# ==============================================================================
# TShard-RAFT: TEE-based BFT Sharding Protocol with Modified braft Consensus Core
#
# Build:
#   cmake -B build -DCMAKE_BUILD_TYPE=Release
#   cmake --build build -j$(nproc)
#
# All dependencies are resolved through vcpkg at the path below.
# ==============================================================================

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
set(CMAKE_MODULE_PATH ${PROJECT_SOURCE_DIR}/cmake)

# ---- vcpkg dependency root (same as original /root/braft build) -----------------
set(VCPKG_PREFIX "/root/vcpkg/installed/x64-linux")
list(APPEND CMAKE_PREFIX_PATH "${VCPKG_PREFIX}")
include_directories("${VCPKG_PREFIX}/include")
link_directories("${VCPKG_PREFIX}/lib")
set(Protobuf_PROTOC_EXECUTABLE "${VCPKG_PREFIX}/tools/protobuf/protoc")

# ---- Dependencies ----------------------------------------------------------------
find_package(Protobuf REQUIRED)
find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)
find_path(gflags_INCLUDE_DIR NAMES gflags/gflags.h)
find_library(gflags_LIBRARY NAMES gflags)
if(NOT gflags_INCLUDE_DIR OR NOT gflags_LIBRARY)
    message(FATAL_ERROR "gflags not found. Install: sudo apt-get install libgflags-dev")
endif()
message(STATUS "gflags: ${gflags_LIBRARY}")
find_path(glog_INCLUDE_DIR NAMES glog/logging.h)
find_library(glog_LIBRARY NAMES glog libglog)
if(NOT glog_INCLUDE_DIR OR NOT glog_LIBRARY)
    message(FATAL_ERROR "glog not found. Install: sudo apt-get install libgoogle-glog-dev")
endif()
message(STATUS "glog: ${glog_LIBRARY}")

# LevelDB
find_path(LEVELDB_INCLUDE_PATH NAMES leveldb/db.h)
find_library(LEVELDB_LIB NAMES leveldb)
if(NOT LEVELDB_LIB)
    message(FATAL_ERROR "leveldb not found. Install: sudo apt-get install libleveldb-dev")
endif()

# brpc
find_path(BRPC_INCLUDE_PATH NAMES brpc/server.h)
find_library(BRPC_LIBRARY NAMES brpc)
if(NOT BRPC_LIBRARY)
    message(FATAL_ERROR "brpc not found. Install from: https://github.com/apache/brpc")
endif()

# liberasurecode (optional)
find_path(ERASURECODE_INCLUDE_PATH NAMES erasurecode/erasurecode.h)
find_library(ERASURECODE_LIB NAMES erasurecode)
if(ERASURECODE_LIB)
    message(STATUS "liberasurecode: ${ERASURECODE_LIB} -- EC support enabled")
    add_definitions(-DBRAFT_WITH_EC)
else()
    message(STATUS "liberasurecode not found -- EC support disabled")
endif()

# ---- Compile Flags ---------------------------------------------------------------
set(COMMON_FLAGS "-O2 -pipe -Wall -W -fPIC -fstrict-aliasing -Wno-invalid-offsetof -Wno-unused-parameter -Wno-reserved-user-defined-literal -fno-omit-frame-pointer")
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${COMMON_FLAGS} -std=c++17")
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} ${COMMON_FLAGS}")

execute_process(COMMAND bash -c "git rev-parse --short HEAD | tr -d '\n'" OUTPUT_VARIABLE BRAFT_REVISION)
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
    ${BRPC_INCLUDE_PATH}
    ${LEVELDB_INCLUDE_PATH}
    ${gflags_INCLUDE_DIR}
    ${glog_INCLUDE_DIR}
)
if(ERASURECODE_LIB)
    include_directories(${ERASURECODE_INCLUDE_PATH})
endif()

# ---- Protobuf Generation ----------------------------------------------------------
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
        -I${PROJECT_SOURCE_DIR}/src/braft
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
    ${LEVELDB_LIB}
    ${CMAKE_THREAD_LIBS_INIT}
    OpenSSL::SSL
    OpenSSL::Crypto
    dl
    z
)
if(ERASURECODE_LIB)
    list(APPEND LINK_LIBS ${ERASURECODE_LIB})
endif()
if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    list(APPEND LINK_LIBS rt)
endif()

add_library(braft-static STATIC ${SOURCES})
set_target_properties(braft-static PROPERTIES OUTPUT_NAME braft CLEAN_DIRECT_OUTPUT 1)

# ---- Subdirectories --------------------------------------------------------------
add_subdirectory(test)
add_subdirectory(tools)
add_subdirectory(benchmark)

# ---- Install ----------------------------------------------------------------------
install(TARGETS braft-static
        ARCHIVE DESTINATION lib)
install(DIRECTORY ${PROJECT_SOURCE_DIR}/src/braft/
        DESTINATION include/braft
        FILES_MATCHING PATTERN "*.h")
