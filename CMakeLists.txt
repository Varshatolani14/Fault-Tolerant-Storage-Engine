cmake_minimum_required(VERSION 3.16)
project(FaultTolerantStorageEngine CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

if(NOT MSVC)
    add_compile_options(-Wall -Wextra)
endif()

find_package(Threads REQUIRED)

add_executable(primary_node primary_node.cpp)
add_executable(backup_node backup_node.cpp)
add_executable(benchmark benchmark.cpp)

target_link_libraries(primary_node PRIVATE Threads::Threads)
target_link_libraries(backup_node PRIVATE Threads::Threads)
target_link_libraries(benchmark PRIVATE Threads::Threads)

install(TARGETS primary_node backup_node benchmark
        RUNTIME DESTINATION bin)

if(WIN32)
    target_link_libraries(primary_node PRIVATE ws2_32)
    target_link_libraries(backup_node PRIVATE ws2_32)
    target_link_libraries(benchmark PRIVATE ws2_32)
endif()
