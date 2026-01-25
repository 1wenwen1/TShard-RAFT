set(CMAKE_CXX_FLAGS "${CMAKE_CXX_FLAGS} -DNDEBUG -O2 -D__const__=__unused__ -pipe -W -Wall -Wno-unused-parameter -fPIC -fno-omit-frame-pointer")

set(EXECUTABLE_OUTPUT_PATH ${CMAKE_CURRENT_BINARY_DIR}/output/bin)
find_package(utf8_range CONFIG REQUIRED)
find_package(absl CONFIG REQUIRED)

include_directories(${CMAKE_CURRENT_BINARY_DIR})
add_executable(braft_cli braft_cli.cpp)
if(CMAKE_SYSTEM_NAME STREQUAL "Darwin")
target_link_libraries(braft_cli 
                      braft-static
                      ${DYNAMIC_LIB} absl::str_format_internal absl::check absl::log_internal_message absl::status absl::synchronization absl::strings absl::base absl::bits absl::statusor absl::flat_hash_set absl::flat_hash_map absl::node_hash_set absl::node_hash_map absl::hash absl::utility utf8_range::utf8_range utf8_range::utf8_validity
                      )
else()
target_link_libraries(braft_cli 
                      braft-static
                      ${DYNAMIC_LIB} absl::str_format_internal absl::check absl::log_internal_message absl::status absl::synchronization absl::strings absl::base absl::bits absl::statusor absl::flat_hash_set absl::flat_hash_map absl::node_hash_set absl::node_hash_map absl::hash absl::utility utf8_range::utf8_range utf8_range::utf8_validity
                      )
endif()