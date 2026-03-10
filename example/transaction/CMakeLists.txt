cmake_minimum_required(VERSION 3.10)
project(transaction LANGUAGES C CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_POSITION_INDEPENDENT_CODE ON)

# Set vcpkg path
set(VCPKG_ROOT "/home/xiaoqing_wen/vcpkg/installed/x64-linux")
set(CMAKE_PREFIX_PATH "${VCPKG_ROOT}" ${CMAKE_PREFIX_PATH})
set(Thrift_DIR "${VCPKG_ROOT}/share/thrift")
set(gflags_DIR "${VCPKG_ROOT}/share/gflags")
set(glog_DIR "${VCPKG_ROOT}/share/glog")

set(GFLAGS_USE_TARGET_NAMESPACE TRUE)
# --- 1. Find System Libraries ---
set(protobuf_MODULE_COMPATIBLE ON)
find_package(Protobuf CONFIG REQUIRED)
find_package(Threads REQUIRED)
find_package(OpenSSL REQUIRED)
find_package(ZLIB REQUIRED)
find_package(gflags CONFIG REQUIRED)
find_package(glog CONFIG REQUIRED)
find_package(leveldb CONFIG REQUIRED)

# Need absl and utf8_range for protobuf 22+ linkage
find_package(absl CONFIG REQUIRED)
find_package(utf8_range CONFIG REQUIRED)

# --- 2. Manually specify braft ---
if(NOT DEFINED BRAFT_PATH)
    set(BRAFT_PATH "${CMAKE_CURRENT_SOURCE_DIR}/../../output")
endif()

message(STATUS "Using BRAFT_PATH: ${BRAFT_PATH}")

set(BRAFT_LIB "${BRAFT_PATH}/lib/libbraft.a")

include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../../src)
include_directories(${BRAFT_PATH}/include)
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../../../isa-l)

# --- 3. Manually specify brpc ---
find_package(unofficial-brpc CONFIG REQUIRED)

# --- Find STATIC liberasurecode ---
set(ERASURECODE_LIB "${CMAKE_CURRENT_SOURCE_DIR}/../../../liberasurecode/src/.libs/liberasurecode.a")
if(NOT EXISTS ${ERASURECODE_LIB})
    message(FATAL_ERROR "Static liberasurecode library not found at ${ERASURECODE_LIB}")
endif()

# We also need to link Xorcode and liberasurecode_rs_vand which are dependencies
set(XORCODE_LIB "${CMAKE_CURRENT_SOURCE_DIR}/../../../liberasurecode/src/builtin/xor_codes/.libs/libXorcode.a")
set(RSVAND_LIB "${CMAKE_CURRENT_SOURCE_DIR}/../../../liberasurecode/src/builtin/rs_vand/.libs/liberasurecode_rs_vand.a")

set(ERASURECODE_LIBS ${ERASURECODE_LIB} ${XORCODE_LIB} ${RSVAND_LIB})

include_directories(${CMAKE_CURRENT_SOURCE_DIR}/../../../liberasurecode/include)

# --- Protobuf Generation ---
find_program(PROTOC_EXECUTABLE protoc PATHS "${VCPKG_ROOT}/tools/protobuf" NO_DEFAULT_PATH)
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
    ${ERASURECODE_LIBS}
    unofficial::brpc::brpc
    protobuf::libprotobuf
    leveldb::leveldb
    Threads::Threads
    OpenSSL::SSL
    OpenSSL::Crypto
    ZLIB::ZLIB
    dl
    absl::str_format_internal
    absl::check
    absl::log_internal_message
    absl::status
    absl::synchronization
    absl::strings
    absl::base
    absl::bits
    absl::statusor
    absl::flat_hash_set
    absl::flat_hash_map
    absl::node_hash_set
    absl::node_hash_map
    absl::hash
    absl::utility
    utf8_range::utf8_range
    utf8_range::utf8_validity
)

target_link_libraries(transaction_client PRIVATE ${COMMON_LIBS})
target_link_libraries(transaction_server PRIVATE ${COMMON_LIBS})

target_include_directories(transaction_client PRIVATE ${CMAKE_CURRENT_BINARY_DIR})
target_include_directories(transaction_server PRIVATE ${CMAKE_CURRENT_BINARY_DIR})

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
