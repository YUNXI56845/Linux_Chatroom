add_executable(chatroom_server
    src/main.c
    src/tcp_server.c
)

target_include_directories(chatroom_server PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_link_libraries(chatroom_server PRIVATE chatroom_common)
