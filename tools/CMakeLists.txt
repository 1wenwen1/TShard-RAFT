cmake_minimum_required(VERSION 3.10)

add_executable(braft_cli braft_cli.cpp)
target_link_libraries(braft_cli PRIVATE braft-static ${LINK_LIBS})
target_include_directories(braft_cli PRIVATE ${PROJECT_SOURCE_DIR}/src)
