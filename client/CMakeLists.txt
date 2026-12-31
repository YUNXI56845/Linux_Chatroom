add_executable(chatroom_client
    src/main.c
    src/tcp_client.c
)

target_include_directories(chatroom_client PRIVATE
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_link_libraries(chatroom_client PRIVATE chatroom_common)
