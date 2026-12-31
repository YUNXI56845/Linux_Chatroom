#include <errno.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

#include "client/tcp_client.h"
#include "common/log.h"
#include "common/protocol.h"

/// 心跳发送间隔（秒）
#define CLIENT_HEARTBEAT_INTERVAL_SEC 10

/// 解析端口参数（1..65535）
static bool parse_port(const char *text, uint16_t *out) {
    char *end = NULL;
    errno = 0;
    const long value = strtol(text, &end, 10);
    if (end == text || *end != '\0' || errno != 0 || value <= 0 || value > 65535) {
        return false;
    }
    *out = (uint16_t)value;
    return true;
}

/// 组装并发送一条消息；消息过长时仅告警不中断
static bool send_message(chatroom_client *client, const chatroom_message *msg) {
    char serialized[CHATROOM_MAX_LINE_LENGTH];
    if (chatroom_message_serialize(msg, serialized, sizeof serialized) < 0) {
        CHATROOM_LOG_WARN("message too long, skipped");
        return true;
    }
    return chatroom_client_send_line(client, serialized);
}

/// 后台接收线程：读取服务端消息并打印聊天内容。
static void *reader_thread(void *arg) {
    chatroom_client *client = arg;
    char line[CHATROOM_MAX_LINE_LENGTH];

    while (chatroom_client_read_line(client, line, sizeof line)) {
        chatroom_message msg;
        if (!chatroom_message_deserialize(line, &msg)) {
            CHATROOM_LOG_WARN("invalid message received, dropped");
            continue;
        }

        if (msg.type == CHATROOM_MSG_PING || msg.type == CHATROOM_MSG_PONG) {
            continue; // 心跳报文不展示
        }

        if (msg.type == CHATROOM_MSG_SYSTEM) {
            printf("* %s\n", msg.payload);
        } else {
            printf("[%s] %s\n", msg.sender, msg.payload);
        }
        fflush(stdout);
    }
    return NULL;
}

typedef struct {
    chatroom_client *client;
    const char *nickname;
    _Atomic bool *stop;
} heartbeat_arg;

/// 心跳线程：周期性发送 PING，连接关闭或停止标志置位后退出。
static void *heartbeat_thread(void *arg) {
    const heartbeat_arg *hb = arg;

    while (!atomic_load(hb->stop)) {
        for (int i = 0; i < CLIENT_HEARTBEAT_INTERVAL_SEC; ++i) {
            if (atomic_load(hb->stop)) {
                return NULL;
            }
            sleep(1);
        }

        chatroom_message ping;
        memset(&ping, 0, sizeof ping);
        ping.type = CHATROOM_MSG_PING;
        snprintf(ping.sender, sizeof ping.sender, "%s", hb->nickname);
        snprintf(ping.payload, sizeof ping.payload, "ping");

        if (!send_message(hb->client, &ping)) {
            break;
        }
    }
    return NULL;
}

int main(int argc, char **argv) {
    const char *host = "127.0.0.1";
    uint16_t port = 9000;
    const char *nickname = "guest";
    const char *log_path = "chatroom_client.log";

    if (argc > 1) {
        host = argv[1];
    }
    if (argc > 2 && !parse_port(argv[2], &port)) {
        fprintf(stderr, "invalid port: %s\nusage: %s [host] [port] [nickname] [log_file]\n",
                argv[2], argv[0]);
        return 1;
    }
    if (argc > 3) {
        nickname = argv[3];
    }
    if (argc > 4) {
        log_path = argv[4];
    }

    if (!chatroom_log_init(log_path, CHATROOM_LOG_LEVEL_DEBUG)) {
        fprintf(stderr, "open log file failed: %s\n", log_path);
        return 1;
    }

    CHATROOM_LOG_INFO("client starting, target=%s:%u, nickname=%s", host, (unsigned)port,
                      nickname);

    chatroom_client client;
    chatroom_client_init(&client);

    if (!chatroom_client_connect(&client, host, port)) {
        CHATROOM_LOG_ERROR("connect to %s:%u failed", host, (unsigned)port);
        fprintf(stderr, "connect to %s:%u failed (details in %s)\n", host, (unsigned)port,
                log_path);
        chatroom_client_destroy(&client);
        chatroom_log_shutdown();
        return 1;
    }

    printf("connected as %s; commands: /quit\n", nickname);
    fflush(stdout);

    // 通知服务端：我加入了
    chatroom_message join_msg;
    memset(&join_msg, 0, sizeof join_msg);
    join_msg.type = CHATROOM_MSG_JOIN;
    snprintf(join_msg.sender, sizeof join_msg.sender, "%s", nickname);
    snprintf(join_msg.payload, sizeof join_msg.payload, "joined");
    if (!send_message(&client, &join_msg)) {
        CHATROOM_LOG_WARN("send join message failed");
    }

    _Atomic bool heartbeat_stop = false;
    heartbeat_arg hb_arg = {&client, nickname, &heartbeat_stop};

    pthread_t reader;
    pthread_t heartbeat;
    if (pthread_create(&reader, NULL, reader_thread, &client) != 0) {
        CHATROOM_LOG_ERROR("create reader thread failed");
        chatroom_client_destroy(&client);
        chatroom_log_shutdown();
        return 1;
    }
    if (pthread_create(&heartbeat, NULL, heartbeat_thread, &hb_arg) != 0) {
        CHATROOM_LOG_ERROR("create heartbeat thread failed");
        chatroom_client_close(&client);
        pthread_join(reader, NULL);
        chatroom_client_destroy(&client);
        chatroom_log_shutdown();
        return 1;
    }

    char input[CHATROOM_MAX_PAYLOAD_LENGTH + 2];
    while (fgets(input, sizeof input, stdin) != NULL) {
        size_t len = strlen(input);
        while (len > 0 && (input[len - 1] == '\n' || input[len - 1] == '\r')) {
            input[--len] = '\0';
        }
        if (len == 0) {
            continue;
        }

        if (strcmp(input, "/quit") == 0) {
            chatroom_message leave;
            memset(&leave, 0, sizeof leave);
            leave.type = CHATROOM_MSG_LEAVE;
            snprintf(leave.sender, sizeof leave.sender, "%s", nickname);
            snprintf(leave.payload, sizeof leave.payload, "leave");
            send_message(&client, &leave);
            break;
        }

        if (len >= CHATROOM_MAX_PAYLOAD_LENGTH) {
            CHATROOM_LOG_WARN("message too long (%zu bytes), skipped", len);
            continue;
        }

        chatroom_message msg;
        memset(&msg, 0, sizeof msg);
        msg.type = CHATROOM_MSG_CHAT;
        snprintf(msg.sender, sizeof msg.sender, "%s", nickname);
        memcpy(msg.payload, input, len + 1);

        if (!send_message(&client, &msg)) {
            CHATROOM_LOG_ERROR("send failed, disconnecting");
            break;
        }
    }

    atomic_store(&heartbeat_stop, true);
    chatroom_client_close(&client); // 唤醒阻塞在 recv 上的接收/心跳线程
    pthread_join(reader, NULL);
    pthread_join(heartbeat, NULL);
    chatroom_client_destroy(&client);

    CHATROOM_LOG_INFO("client exited");
    chatroom_log_shutdown();
    return 0;
}
