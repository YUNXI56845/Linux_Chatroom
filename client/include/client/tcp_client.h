#pragma once

#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "common/protocol.h"

/// 接收缓冲区大小（需容纳转义后的最长行）
#define CHATROOM_CLIENT_BUFFER_SIZE CHATROOM_MAX_LINE_LENGTH

/// TCP 客户端状态（按行收发文本）
typedef struct {
    atomic_int fd; ///< 连接 fd；主线程关闭与接收线程并发访问，故用原子类型
    char buffer[CHATROOM_CLIENT_BUFFER_SIZE];
    size_t buffer_len; ///< 仅接收线程（或连接前的初始化流程）访问
    pthread_mutex_t send_lock; ///< 主线程与心跳线程并发发送时串行化
} chatroom_client;

/// 初始化（fd 置为未连接）
void chatroom_client_init(chatroom_client *client);

/// 关闭连接并释放缓冲区状态
void chatroom_client_destroy(chatroom_client *client);

/// 连接服务器，成功返回 true
bool chatroom_client_connect(chatroom_client *client, const char *host, uint16_t port);

/// 主动断开连接
void chatroom_client_close(chatroom_client *client);

/// 是否处于已连接状态
bool chatroom_client_is_connected(const chatroom_client *client);

/// 发送一行文本（自动追加 '\n'），成功返回 true；内部加发送锁
bool chatroom_client_send_line(chatroom_client *client, const char *line);

/// 阻塞读取一行文本（去掉行尾 \r\n），连接关闭或出错返回 false
bool chatroom_client_read_line(chatroom_client *client, char *line, size_t cap);
