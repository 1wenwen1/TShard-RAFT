cmake_minimum_required(VERSION 3.10)
project(counter LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

# --- 1. 查找系统库 ---
find_package(Protobuf CONFIG REQUIRED)
find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)
find_package(ZLIB REQUIRED)
find_package(gflags CONFIG REQUIRED)
find_package(glog CONFIG REQUIRED)
find_package(Thrift CONFIG REQUIRED)

# --- 2. 手动指定 braft (必须是我们自己编译的那个) ---
# 如果没有通过 -DBRAFT_PATH 传入，则尝试默认路径
if(NOT DEFINED BRAFT_PATH)
    set(BRAFT_PATH "${CMAKE_CURRENT_SOURCE_DIR}/../../bld/output")
endif()

message(STATUS "Using BRAFT_PATH: ${BRAFT_PATH}")

find_library(BRAFT_LIB NAMES braft
    PATHS ${BRAFT_PATH}/lib
    NO_DEFAULT_PATH
    REQUIRED)

include_directories(${BRAFT_PATH}/include)

# --- 3. 手动指定 brpc ---
# 如果 brpc 安装在标准路径 /usr/local，find_library 能找到
# 如果是自定义路径，请 cmake -DBRPC_PATH=/path/to/brpc ...
find_library(BRPC_LIB NAMES brpc REQUIRED)
find_path(BRPC_INCLUDE_DIR NAMES brpc/server.h REQUIRED)
include_directories(${BRPC_INCLUDE_DIR})

# --- 5. 手动指定 LevelDB ---
find_library(LEVELDB_LIB NAMES leveldb REQUIRED)
find_path(LEVELDB_INCLUDE_DIR NAMES leveldb/db.h REQUIRED)
include_directories(${LEVELDB_INCLUDE_DIR})

# --- Protobuf 生成 ---
protobuf_generate_cpp(PROTO_SRC PROTO_HEADER counter.proto)
include_directories(${CMAKE_CURRENT_BINARY_DIR})

# --- 可执行文件 ---
add_executable(counter_client client.cpp ${PROTO_SRC} ${PROTO_HEADER})
add_executable(counter_server server.cpp ${PROTO_SRC} ${PROTO_HEADER})

# --- 链接库 (顺序很重要: braft -> brpc -> 基础库) ---
set(COMMON_LIBS
    ${BRAFT_LIB}
    ${BRPC_LIB}
    protobuf::libprotobuf
    gflags::gflags
    glog::glog
    thrift::thrift
    ${LEVELDB_LIB}
    Threads::Threads
    OpenSSL::SSL
    OpenSSL::Crypto
    ZLIB::ZLIB
    dl
)

target_link_libraries(counter_client PRIVATE ${COMMON_LIBS})
target_link_libraries(counter_server PRIVATE ${COMMON_LIBS})

target_include_directories(counter_client PRIVATE ${CMAKE_CURRENT_BINARY_DIR})
target_include_directories(counter_server PRIVATE ${CMAKE_CURRENT_BINARY_DIR})

message(STATUS "✅ Configuration done. Ready to build.")