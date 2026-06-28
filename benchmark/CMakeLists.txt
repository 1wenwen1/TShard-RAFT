cmake_minimum_required(VERSION 3.10)

# ---- Benchmark Protobuf Generation -------------------------------------------
add_custom_command(
    OUTPUT transaction.pb.cc transaction.pb.h
    COMMAND ${Protobuf_PROTOC_EXECUTABLE}
    ARGS --cpp_out=${CMAKE_CURRENT_BINARY_DIR} -I${CMAKE_CURRENT_SOURCE_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/transaction.proto
    DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/transaction.proto
    COMMENT "Generating C++ from transaction.proto"
)

set(PROTO_SRC transaction.pb.cc)
set(PROTO_HEADER transaction.pb.h)

include_directories(${CMAKE_CURRENT_BINARY_DIR})

# ---- Executables --------------------------------------------------------------
add_executable(transaction_client client.cpp ${PROTO_SRC} ${PROTO_HEADER})
add_executable(transaction_server server.cpp ${PROTO_SRC} ${PROTO_HEADER})
add_executable(transaction_server_gearbox server.cpp ${PROTO_SRC} ${PROTO_HEADER})
add_executable(transaction_server_ahl server_ahl.cpp ${PROTO_SRC} ${PROTO_HEADER})

# ---- Link --------------------------------------------------------------------
target_link_libraries(transaction_client PRIVATE braft-static ${LINK_LIBS})
target_link_libraries(transaction_server PRIVATE braft-static ${LINK_LIBS})
target_link_libraries(transaction_server_gearbox PRIVATE braft-static ${LINK_LIBS})
target_link_libraries(transaction_server_ahl PRIVATE braft-static ${LINK_LIBS})

# ---- Defines -----------------------------------------------------------------
foreach(TARGET_NAME transaction_client transaction_server transaction_server_gearbox transaction_server_ahl)
    target_compile_definitions(${TARGET_NAME} PRIVATE
        PROTOBUF_NAMESPACE_OPEN=namespace\ google\ {\ namespace\ protobuf\ {
        PROTOBUF_NAMESPACE_CLOSE=}\ }
        PROTOBUF_NAMESPACE_ID=google::protobuf
    )
    target_include_directories(${TARGET_NAME} PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_BINARY_DIR}
        ${PROJECT_SOURCE_DIR}/src
        ${gflags_INCLUDE_DIR}
        ${glog_INCLUDE_DIR}
        ${LEVELDB_INCLUDE_PATH}
    )
endforeach()

# Gearbox #define (quorum ratio variant built from same server.cpp)
target_compile_definitions(transaction_server_gearbox PRIVATE GEARBOX_ENABLED)
