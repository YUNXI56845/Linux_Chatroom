cmake_minimum_required(VERSION 3.16)

project(chatroom LANGUAGES C)

set(CMAKE_C_STANDARD 11)
set(CMAKE_C_STANDARD_REQUIRED ON)
set(CMAKE_C_EXTENSIONS OFF)

if(NOT CMAKE_BUILD_TYPE)
    set(CMAKE_BUILD_TYPE Debug CACHE STRING "Build type" FORCE)
endif()

# 统一输出目录：build/bin、build/lib
set(CMAKE_RUNTIME_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/bin)
set(CMAKE_ARCHIVE_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/lib)
set(CMAKE_LIBRARY_OUTPUT_DIRECTORY ${CMAKE_BINARY_DIR}/lib)

# 启用 POSIX / GNU 接口：epoll、eventfd、accept4、getaddrinfo、
# localtime_r、clock_gettime 等
add_compile_definitions(_GNU_SOURCE)

find_package(Threads REQUIRED)

if(MSVC)
    add_compile_options(/W4)
else()
    add_compile_options(-Wall -Wextra -Wpedantic)
endif()

# 公共工具与协议库
add_subdirectory(common)
# 客户端
add_subdirectory(client)
# 服务端
add_subdirectory(server)
