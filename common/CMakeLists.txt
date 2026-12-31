add_library(chatroom_common STATIC
    src/protocol.c
    src/log.c
)

target_include_directories(chatroom_common PUBLIC
    ${CMAKE_CURRENT_SOURCE_DIR}/include
)

target_link_libraries(chatroom_common PUBLIC Threads::Threads)
