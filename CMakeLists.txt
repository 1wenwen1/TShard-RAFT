cmake_minimum_required(VERSION 3.10)
project(TShard-RAFT C CXX)

# ==============================================================================
# TShard-RAFT: TEE-based BFT Sharding Protocol with Modified braft Consensus Core
#
# Build Requirements (Ubuntu 22.04):
#   sudo apt-get install -y build-essential cmake libssl-dev libprotobuf-dev \
#     protobuf-compiler libgflags-dev libgoogle-glog-dev libleveldb-dev
#
#   # Install brpc from source (brpc is not typically in apt):
#   git clone https://github.com/apache/brpc.git && cd brpc
#   cmake -B build && cmake --build build -j && sudo cmake --install build
#
#   # liberasurecode (optional, for Erasure Coding experiments):
#   git clone https://github.com/openstack/liberasurecode.git && cd liberasurecode
#   ./autogen.sh && ./configure && make -j && sudo make install
# ==============================================================================

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)
set(CMAKE_MODULE_PATH ${PROJECT_SOURCE_DIR}/cmake)

# ---- Dependencies ------------------------------------------------------------
find_package(Protobuf REQUIRED)
find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)

# gflags — try CMake config first, then fall back to pkg-config / manual search
find_package(gflags QUIET)
if(NOT gflags_FOUND)
    find_package(PkgConfig QUIET)
    if(PkgConfig_FOUND)
        pkg_check_modules(GFLAGS_PC QUIET gflags)
    endif()
    find_path(gflags_INCLUDE_DIR NAMES gflags/gflags.h PATHS ${GFLAGS_PC_INCLUDE_DIRS})
    find_library(gflags_LIBRARY NAMES gflags PATHS ${GFLAGS_PC_LIBRARY_DIRS})
    if(gflags_INCLUDE_DIR AND gflags_LIBRARY)
        message(STATUS "gflags found via pkg-config/manual: ${gflags_LIBRARY}")
        set(gflags_FOUND TRUE)
        add_library(gflags UNKNOWN IMPORTED)
        set_target_properties(gflags PROPERTIES
            IMPORTED_LOCATION "${gflags_LIBRARY}"
            INTERFACE_INCLUDE_DIRECTORIES "${gflags_INCLUDE_DIR}")
    else()
        message(FATAL_ERROR "gflags not found. Install: sudo apt-get install libgflags-dev")
    endif()
endif()

# glog — same strategy (try config, then manual)
find_package(glog QUIET)
if(NOT glog_FOUND)
    find_package(PkgConfig QUIET)
    if(PkgConfig_FOUND)
        pkg_check_modules(GLOG_PC QUIET libglog)
    endif()
    find_path(glog_INCLUDE_DIR NAMES glog/logging.h PATHS ${GLOG_PC_INCLUDE_DIRS})
    find_library(glog_LIBRARY NAMES glog libglog PATHS ${GLOG_PC_LIBRARY_DIRS})
    if(glog_INCLUDE_DIR AND glog_LIBRARY)
        message(STATUS "glog found via pkg-config/manual: ${glog_LIBRARY}")
        set(glog_FOUND TRUE)
        add_library(glog::glog UNKNOWN IMPORTED)
        set_target_properties(glog::glog PROPERTIES
            IMPORTED_LOCATION "${glog_LIBRARY}"
            INTERFACE_INCLUDE_DIRECTORIES "${glog_INCLUDE_DIR}")
    else()
        message(FATAL_ERROR "glog not found. Install: sudo apt-get install libgoogle-glog-dev")
    endif()
endif()

# LevelDB
find_path(LEVELDB_INCLUDE_PATH NAMES leveldb/db.h)
find_library(LEVELDB_LIB NAMES leveldb)
if(NOT LEVELDB_LIB)
    message(FATAL_ERROR "leveldb not found. Install: sudo apt-get install libleveldb-dev")
endif()

# brpc
find_path(BRPC_INCLUDE_PATH NAMES brpc/server.h)
find_library(BRPC_LIB NAMES brpc)
if(NOT BRPC_LIB)
    message(FATAL_ERROR "brpc not found. Install from: https://github.com/apache/brpc")
endif()

# liberasurecode (optional)
find_path(ERASURECODE_INCLUDE_PATH NAMES erasurecode/erasurecode.h)
find_library(ERASURECODE_LIB NAMES erasurecode)
if(ERASURECODE_LIB)
    message(STATUS "liberasurecode found — EC support enabled")
    add_definitions(-DBRAFT_WITH_EC)
else()
    message(STATUS "liberasurecode not found — EC support disabled")
endif()

# ---- Compile Flags -----------------------------------------------------------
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

# ---- Includes -----------------------------------------------------------------
include_directories(
    ${PROJECT_SOURCE_DIR}/src
    ${PROJECT_SOURCE_DIR}/src/braft
    ${CMAKE_CURRENT_BINARY_DIR}
    ${CMAKE_CURRENT_BINARY_DIR}/braft
    ${BRPC_INCLUDE_PATH}
    ${LEVELDB_INCLUDE_PATH}
)
if(ERASURECODE_LIB)
    include_directories(${ERASURECODE_INCLUDE_PATH})
endif()

# ---- Protobuf Generation ------------------------------------------------------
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

# ---- braft Library ------------------------------------------------------------
file(GLOB BRAFT_SOURCES "${PROJECT_SOURCE_DIR}/src/braft/*.cpp")
set(SOURCES ${BRAFT_SOURCES} ${PROTO_SRCS})

set(LINK_LIBS
    ${BRPC_LIB}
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

# ---- Subdirectories ----------------------------------------------------------
add_subdirectory(test)
add_subdirectory(tools)
add_subdirectory(benchmark)

# ---- Install ------------------------------------------------------------------
install(TARGETS braft-static
        ARCHIVE DESTINATION lib)
install(DIRECTORY ${PROJECT_SOURCE_DIR}/src/braft/
        DESTINATION include/braft
        FILES_MATCHING PATTERN "*.h")
