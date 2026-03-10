cmake_minimum_required(VERSION 3.5)
project(braft C CXX)

SET(CPACK_GENERATOR "DEB")
SET(CPACK_DEBIAN_PACKAGE_MAINTAINER "braft authors")

INCLUDE(CPack)

# 基础选项
option(BRPC_WITH_GLOG "With glog" OFF)
option(WITH_DEBUG_SYMBOLS "With debug symbols" ON)

# 强制开启 GLOG 支持
set(WITH_GLOG_VAL "1")

if(WITH_DEBUG_SYMBOLS)
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -g")
endif()

set(CMAKE_MODULE_PATH ${PROJECT_SOURCE_DIR}/cmake)

include(FindThreads)

# ==========================================================
# 0. Set VCPKG environment
# ==========================================================
include_directories("${CMAKE_CURRENT_BINARY_DIR}")
include_directories("${CMAKE_CURRENT_SOURCE_DIR}/src")
set(VCPKG_PREFIX "${CMAKE_CURRENT_SOURCE_DIR}/../vcpkg/installed/x64-linux")
list(APPEND CMAKE_PREFIX_PATH "${VCPKG_PREFIX}")
include_directories("${VCPKG_PREFIX}/include")
link_directories("${VCPKG_PREFIX}/lib")
link_directories("${CMAKE_CURRENT_SOURCE_DIR}/../liberasurecode/src/.libs")



set(Protobuf_PROTOC_EXECUTABLE "${VCPKG_PREFIX}/tools/protobuf/protoc")
# ==========================================================
# 1. 依赖查找
# ==========================================================
find_package(Protobuf REQUIRED)
find_package(gflags REQUIRED)

if(TARGET gflags AND NOT TARGET gflags::gflags)
    add_library(gflags::gflags ALIAS gflags)
endif()

find_package(glog REQUIRED)
find_package(OpenSSL REQUIRED)

# --- LevelDB 手动查找 ---
find_path(LEVELDB_INCLUDE_PATH NAMES leveldb/db.h HINTS "${VCPKG_PREFIX}/include")
find_library(LEVELDB_LIB NAMES leveldb HINTS "${VCPKG_PREFIX}/lib")
if(NOT LEVELDB_LIB)
    message(FATAL_ERROR "Fail to find leveldb. Please install it: ./vcpkg install leveldb")
endif()

# --- BRPC 手动查找 ---
find_path(BRPC_INCLUDE_PATH NAMES brpc/server.h HINTS "${VCPKG_PREFIX}/include")
find_library(BRPC_LIB NAMES brpc HINTS "${VCPKG_PREFIX}/lib")
if(NOT BRPC_LIB)
    message(FATAL_ERROR "brpc library not found. Ensure it is installed via vcpkg.")
endif()

# --- Thrift 手动查找 (修复链接错误) ---
find_path(THRIFT_INCLUDE_PATH NAMES thrift/Thrift.h HINTS "${VCPKG_PREFIX}/include")
find_library(THRIFT_LIB NAMES thrift HINTS "${VCPKG_PREFIX}/lib")
if(NOT THRIFT_LIB)
    message(FATAL_ERROR "Thrift library not found. Please install it: ./vcpkg install thrift")
endif()

# ==========================================================
# 2. 编译器设置
# ==========================================================
if(CMAKE_CXX_COMPILER_ID STREQUAL "GNU")
    if(CMAKE_CXX_COMPILER_VERSION VERSION_LESS 4.8)
        message(FATAL_ERROR "GCC is too old")
    endif()
    if(CMAKE_CXX_COMPILER_VERSION VERSION_GREATER 7.0)
        set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -Wno-aligned-new")
    endif()
elseif(CMAKE_CXX_COMPILER_ID STREQUAL "Clang")
    if(CMAKE_CXX_COMPILER_VERSION VERSION_LESS 3.3)
        message(FATAL_ERROR "Clang is too old")
    endif()
endif()

# ==========================================================
# 3. 包含路径
# ==========================================================
include_directories(
    ${CMAKE_CURRENT_SOURCE_DIR}/src
    ${CMAKE_CURRENT_BINARY_DIR}
    ${BRPC_INCLUDE_PATH}
    ${LEVELDB_INCLUDE_PATH}
    ${THRIFT_INCLUDE_PATH}  # 添加 Thrift 头文件路径
    ${PROJECT_SOURCE_DIR}/../liberasurecode/include
    ${PROJECT_SOURCE_DIR}/../liberasurecode
)

# ==========================================================
# 4. 链接库列表
# ==========================================================
set(DYNAMIC_LIB
    ${BRPC_LIB}
    gflags
    glog::glog
    protobuf::libprotobuf
    ${THRIFT_LIB}           # <--- 使用找到的库文件路径，而不是 Target 名称
    ${LEVELDB_LIB}
    ${CMAKE_THREAD_LIBS_INIT}
    OpenSSL::SSL
    OpenSSL::Crypto
    dl
    z
    erasurecode
)

if(CMAKE_SYSTEM_NAME STREQUAL "Linux")
    list(APPEND DYNAMIC_LIB rt)
endif()

if(CMAKE_SYSTEM_NAME STREQUAL "Darwin")
    list(APPEND DYNAMIC_LIB
        "-framework CoreFoundation"
        "-framework CoreGraphics"
        "-framework CoreData"
        "-framework CoreText"
        "-framework Security"
        "-framework Foundation"
    )
endif()

set(CMAKE_LIBRARY_OUTPUT_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}/output/lib)
set(CMAKE_ARCHIVE_OUTPUT_DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}/output/lib)

# ==========================================================
# 5. Protobuf 代码生成
# ==========================================================
file(MAKE_DIRECTORY "${CMAKE_CURRENT_BINARY_DIR}/braft")

file(GLOB BRAFT_PROTOS "${CMAKE_CURRENT_SOURCE_DIR}/src/braft/*.proto")
foreach(PROTO ${BRAFT_PROTOS})
    get_filename_component(PROTO_WE ${PROTO} NAME_WE)
    set(PROTO_SRC "${CMAKE_CURRENT_BINARY_DIR}/braft/${PROTO_WE}.pb.cc")
    set(PROTO_HDR "${CMAKE_CURRENT_BINARY_DIR}/braft/${PROTO_WE}.pb.h")
    
    list(APPEND PROTO_SRCS ${PROTO_SRC})
    
    set_source_files_properties(${PROTO_SRC} ${PROTO_HDR} PROPERTIES GENERATED TRUE)

    add_custom_command(
        OUTPUT ${PROTO_SRC} ${PROTO_HDR}
        COMMAND ${Protobuf_PROTOC_EXECUTABLE} 
        --cpp_out=${CMAKE_CURRENT_BINARY_DIR}
        -I${CMAKE_CURRENT_SOURCE_DIR}/src
        -I${PROJECT_SOURCE_DIR}/src
        ${PROTO}
        DEPENDS ${PROTO} ${Protobuf_PROTOC_EXECUTABLE}
        COMMENT "Generating C++ code from ${PROTO}"
    )
endforeach()

file(GLOB_RECURSE BRAFT_SOURCES "${CMAKE_CURRENT_SOURCE_DIR}/src/braft/*.cpp")
set(SOURCES ${BRAFT_SOURCES} ${PROTO_SRCS})

# ==========================================================
# 6. 宏定义与 Flags
# ==========================================================
execute_process(COMMAND bash -c "git rev-parse --short HEAD | tr -d '\n'" OUTPUT_VARIABLE BRAFT_REVISION)

set(GLOBAL_DEFINES
    -DBRPC_WITH_GLOG=${WITH_GLOG_VAL}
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

if(CMAKE_SYSTEM_NAME STREQUAL "Darwin")
    include(CheckFunctionExists)
    CHECK_FUNCTION_EXISTS(clock_gettime HAVE_CLOCK_GETTIME)
    if(NOT HAVE_CLOCK_GETTIME)
        list(APPEND GLOBAL_DEFINES -DNO_CLOCK_GETTIME_IN_MAC)
    endif()
endif()

if(CMAKE_SYSTEM_PROCESSOR MATCHES "(x86)|(X86)|(amd64)|(AMD64)")
    list(APPEND GLOBAL_DEFINES -msse4 -msse4.2)
endif()

foreach(DEF ${GLOBAL_DEFINES})
    set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${DEF}")
endforeach()

set(COMMON_FLAGS "-O2 -pipe -Wall -W -fPIC -fstrict-aliasing -Wno-invalid-offsetof -Wno-unused-parameter -Wno-reserved-user-defined-literal -fno-omit-frame-pointer -std=c++17")
set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} ${COMMON_FLAGS}")
set(CMAKE_C_FLAGS "${CMAKE_C_FLAGS} ${COMMON_FLAGS}")

# ==========================================================
# 7. 构建目标
# ==========================================================
add_library(OBJ_LIB OBJECT ${SOURCES})
set_property(TARGET OBJ_LIB PROPERTY POSITION_INDEPENDENT_CODE 1)

# 动态库
add_library(braft-shared SHARED $<TARGET_OBJECTS:OBJ_LIB>)
set_target_properties(braft-shared PROPERTIES OUTPUT_NAME braft CLEAN_DIRECT_OUTPUT 1)
target_link_libraries(braft-shared PUBLIC ${DYNAMIC_LIB})

# 静态库
add_library(braft-static STATIC $<TARGET_OBJECTS:OBJ_LIB>)
set_target_properties(braft-static PROPERTIES OUTPUT_NAME braft CLEAN_DIRECT_OUTPUT 1)
# 静态库不需要 target_link_libraries，依赖由使用者负责，或者 cmake export

install(TARGETS braft-shared braft-static
        LIBRARY DESTINATION lib
        ARCHIVE DESTINATION lib
        RUNTIME DESTINATION bin)

set(BRAFT_LIB braft-shared)

file(COPY ${CMAKE_CURRENT_BINARY_DIR}/braft/ DESTINATION ${CMAKE_CURRENT_BINARY_DIR}/output/include/braft/ FILES_MATCHING PATTERN "*.h" PATTERN "*.hpp")
file(COPY ${CMAKE_CURRENT_SOURCE_DIR}/src/ DESTINATION ${CMAKE_CURRENT_BINARY_DIR}/output/include/ FILES_MATCHING PATTERN "*.h" PATTERN "*.hpp")
install(DIRECTORY ${CMAKE_CURRENT_BINARY_DIR}/output/include/ DESTINATION include FILES_MATCHING PATTERN "*.h" PATTERN "*.hpp")

# ==========================================================
# 8. 子目录
# ==========================================================
if(BUILD_UNIT_TESTS)
    add_subdirectory(test)
endif()
add_subdirectory(tools)
