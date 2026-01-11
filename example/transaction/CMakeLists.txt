cmake_minimum_required(VERSION 3.10)
project(transaction LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

# Set vcpkg path
set(CMAKE_PREFIX_PATH "/home/megafeet/dev/RL/vcpkg/installed/x64-linux" ${CMAKE_PREFIX_PATH})
set(Thrift_DIR "/home/megafeet/dev/RL/vcpkg/installed/x64-linux/share/thrift")
set(gflags_DIR "/home/megafeet/dev/RL/vcpkg/installed/x64-linux/share/gflags")
set(glog_DIR "/home/megafeet/dev/RL/vcpkg/installed/x64-linux/share/glog")

set(GFLAGS_USE_TARGET_NAMESPACE TRUE)
# --- 1. Find System Libraries ---
set(protobuf_MODULE_COMPATIBLE ON)
find_package(Protobuf CONFIG REQUIRED)
find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)
find_package(ZLIB REQUIRED)
find_package(gflags CONFIG REQUIRED)
find_package(glog CONFIG REQUIRED)
# find_package(Thrift CONFIG REQUIRED)
find_package(leveldb CONFIG REQUIRED)

# --- 2. Manually specify braft ---
if(NOT DEFINED BRAFT_PATH)
    set(BRAFT_PATH "${CMAKE_CURRENT_SOURCE_DIR}/../../build/output")
endif()

message(STATUS "Using BRAFT_PATH: ${BRAFT_PATH}")

set(BRAFT_LIB "${BRAFT_PATH}/lib/libbraft.a")
# find_library(BRAFT_LIB NAMES libbraft.a braft
#     PATHS ${BRAFT_PATH}/lib
#     NO_DEFAULT_PATH
#     REQUIRED)

include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../../src)
include_directories(${BRAFT_PATH}/include)
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../../../isa-l)

# --- 3. Manually specify brpc ---
find_package(unofficial-brpc CONFIG REQUIRED)

# --- Find ISA-L ---
find_library(ISAL_LIB NAMES isal PATHS ${CMAKE_CURRENT_SOURCE_DIR}/../../../isa-l/.libs NO_DEFAULT_PATH)
if (NOT ISAL_LIB)
    find_library(ISAL_LIB NAMES isal)
endif()
if (NOT ISAL_LIB)
    message(FATAL_ERROR "ISA-L library not found")
endif()
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../../../isa-l)

# --- Protobuf Generation ---
# protobuf_generate_cpp(PROTO_SRC PROTO_HEADER ${CMAKE_CURRENT_SOURCE_DIR}/transaction.proto)
find_program(PROTOC_EXECUTABLE protoc PATHS "/home/megafeet/dev/RL/vcpkg/installed/x64-linux/tools/protobuf" NO_DEFAULT_PATH)
if (NOT PROTOC_EXECUTABLE)
    message(STATUS "vcpkg protoc not found, falling back to system protoc")
    set(PROTOC_EXECUTABLE /usr/bin/protoc)
endif()
message(STATUS "Using protoc: ${PROTOC_EXECUTABLE}")

add_custom_command(
    OUTPUT transaction.pb.cc transaction.pb.h
    COMMAND ${PROTOC_EXECUTABLE}
    ARGS --cpp_out=${CMAKE_CURRENT_BINARY_DIR} -I${CMAKE_CURRENT_SOURCE_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/transaction.proto
    DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/transaction.proto
    COMMENT "Running C++ protocol buffer compiler on transaction.proto"
    VERBATIM
)
set(PROTO_SRC transaction.pb.cc)
set(PROTO_HEADER transaction.pb.h)

include_directories(${CMAKE_CURRENT_BINARY_DIR})

# --- Executables ---
add_executable(transaction_client client.cpp ${PROTO_SRC} ${PROTO_HEADER})
add_executable(transaction_server server.cpp ${PROTO_SRC} ${PROTO_HEADER})

# --- Link Libraries ---
set(COMMON_LIBS
    ${BRAFT_LIB}
    ${ISAL_LIB}
    unofficial::brpc::brpc
    protobuf::libprotobuf
    # gflags::gflags
    # glog::glog
    # thrift::thrift
    leveldb::leveldb
    Threads::Threads
    OpenSSL::SSL
    OpenSSL::Crypto
    ZLIB::ZLIB
    dl
)

target_link_libraries(transaction_client PRIVATE ${COMMON_LIBS})
target_link_libraries(transaction_server PRIVATE ${COMMON_LIBS})

target_include_directories(transaction_client PRIVATE ${CMAKE_CURRENT_BINARY_DIR})
target_include_directories(transaction_server PRIVATE ${CMAKE_CURRENT_BINARY_DIR})

# Fix for Protobuf 5.x compatibility with braft built against older protobuf
target_compile_definitions(transaction_server PRIVATE
    "PROTOBUF_NAMESPACE_OPEN=namespace google { namespace protobuf {"
    "PROTOBUF_NAMESPACE_CLOSE=} }"
    "PROTOBUF_NAMESPACE_ID=google::protobuf"
)
target_compile_definitions(transaction_client PRIVATE
    "PROTOBUF_NAMESPACE_OPEN=namespace google { namespace protobuf {"
    "PROTOBUF_NAMESPACE_CLOSE=} }"
    "PROTOBUF_NAMESPACE_ID=google::protobuf"
)

message(STATUS "Configuration done. Ready to build.")
