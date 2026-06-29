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