#pragma once

#include <stdbool.h>
#include <stddef.h>

/// 单条消息正文的最大长度（字节，转义前）
#define CHATROOM_MAX_MESSAGE_LENGTH 4096

/// 昵称最大长度（含结尾 '\0'）
#define CHATROOM_MAX_SENDER_LENGTH 64

/// 消息正文最大长度（含结尾 '\0'）
#define CHATROOM_MAX_PAYLOAD_LENGTH 4096

/// 线上一行的最大长度（含结尾 '\0'）。
/// 转义会把 '\'、'|'、换行等字符膨胀为 2 字节，因此按两个字段的最坏情况估算，
/// 另加类型头、分隔符与换行余量。
#define CHATROOM_MAX_LINE_LENGTH                                                           \
    (32 + 2 * (CHATROOM_MAX_SENDER_LENGTH + CHATROOM_MAX_PAYLOAD_LENGTH) + 4)

/// 消息类型
typedef enum {
    CHATROOM_MSG_JOIN = 1,         ///< 加入房间
    CHATROOM_MSG_LEAVE = 2,        ///< 离开房间
    CHATROOM_MSG_CHAT = 3,         ///< 聊天内容
    CHATROOM_MSG_SYSTEM = 4,       ///< 系统提示
    CHATROOM_MSG_PING = 5,   ///< 心跳请求
    CHATROOM_MSG_PONG = 6,   ///< 心跳响应
} chatroom_msg_type;

/// 协议消息
typedef struct {
    chatroom_msg_type type;
    char sender[CHATROOM_MAX_SENDER_LENGTH];   ///< 发送者昵称
    char payload[CHATROOM_MAX_PAYLOAD_LENGTH]; ///< 正文
} chatroom_message;

/// 序列化为一行文本（不含换行符）。
/// 成功返回写入长度（不含 '\0'），缓冲区不足或参数非法返回 -1。
int chatroom_message_serialize(const chatroom_message *msg, char *out, size_t cap);

/// 从一行文本反序列化，成功返回 true。
bool chatroom_message_deserialize(const char *line, chatroom_message *out);
