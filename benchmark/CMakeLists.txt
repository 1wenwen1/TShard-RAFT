cmake_minimum_required(VERSION 3.10)

# ---- Benchmark Protobuf Generation -------------------------------------------
add_custom_command(
    OUTPUT transaction.pb.cc transaction.pb.h
    COMMAND ${BRAFT_PROTOC}
    ARGS --cpp_out=${CMAKE_CURRENT_BINARY_DIR} -I${CMAKE_CURRENT_SOURCE_DIR} ${CMAKE_CURRENT_SOURCE_DIR}/transaction.proto
    DEPENDS ${CMAKE_CURRENT_SOURCE_DIR}/transaction.proto
    COMMENT "Generating C++ from transaction.proto"
)

set(PROTO_SRC transaction.pb.cc)
set(PROTO_HEADER transaction.pb.h)

include_directories(${CMAKE_CURRENT_BINARY_DIR})

# ---- Executables --------------------------------------------------------------
# All protocol variants (TEEShard, Gearbox, AHL) use this one transaction_server.
# Gearbox and AHL are committee-size variants (shard count x replicas per shard),
# not separate code paths or binaries.
add_executable(transaction_client client.cpp ${PROTO_SRC} ${PROTO_HEADER})
add_executable(transaction_server server.cpp ${PROTO_SRC} ${PROTO_HEADER})
add_executable(transaction_server_ahlref server_ahlref.cpp ref_committee.cpp ${PROTO_SRC} ${PROTO_HEADER})

# ---- Link --------------------------------------------------------------------
target_link_libraries(transaction_client PRIVATE braft-static ${LINK_LIBS})
target_link_libraries(transaction_server PRIVATE braft-static ${LINK_LIBS})
target_link_libraries(transaction_server_ahlref PRIVATE braft-static ${LINK_LIBS})

# ---- Defines -----------------------------------------------------------------
foreach(TARGET_NAME transaction_client transaction_server transaction_server_ahlref)
    add_dependencies(${TARGET_NAME} braft-static)
    target_include_directories(${TARGET_NAME} PRIVATE
        ${CMAKE_CURRENT_SOURCE_DIR}
        ${CMAKE_CURRENT_BINARY_DIR}
        ${PROJECT_SOURCE_DIR}/src
        ${gflags_INCLUDE_DIR}
        ${glog_INCLUDE_DIR}
        ${LEVELDB_INCLUDE_DIR}
    )
endforeach()
