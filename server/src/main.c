#include <errno.h>
#include <signal.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

#include "common/log.h"
#include "server/tcp_server.h"

static chatroom_server *g_server = NULL;

/// 信号处理函数只置停止标志并唤醒 epoll，不调用锁/close 等非异步信号安全函数。
static void signal_handler(int signo) {
    (void)signo;
    if (g_server != NULL) {
        chatroom_server_request_stop(g_server);
    }
}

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

int main(int argc, char **argv) {
    uint16_t port = 9000;
    const char *log_path = "chatroom_server.log";

    if (argc > 1 && !parse_port(argv[1], &port)) {
        fprintf(stderr, "invalid port: %s\nusage: %s [port] [log_file]\n", argv[1], argv[0]);
        return 1;
    }
    if (argc > 2) {
        log_path = argv[2];
    }

    if (!chatroom_log_init(log_path, CHATROOM_LOG_LEVEL_DEBUG)) {
        fprintf(stderr, "open log file failed: %s\n", log_path);
        return 1;
    }

    CHATROOM_LOG_INFO("chatroom server starting, port=%u, log=%s", (unsigned)port, log_path);

    signal(SIGPIPE, SIG_IGN);

    struct sigaction sa;
    memset(&sa, 0, sizeof sa);
    sa.sa_handler = signal_handler;
    sigemptyset(&sa.sa_mask);
    sa.sa_flags = 0;
    sigaction(SIGINT, &sa, NULL);
    sigaction(SIGTERM, &sa, NULL);

    // 连接池/任务队列体积较大，使用静态存储避免占用主线程栈。
    static chatroom_server server;
    g_server = &server;

    if (!chatroom_server_init(&server, port)) {
        CHATROOM_LOG_ERROR("init server failed");
        chatroom_log_shutdown();
        return 1;
    }

    chatroom_server_run(&server);
    chatroom_server_destroy(&server);

    g_server = NULL;
    CHATROOM_LOG_INFO("chatroom server exited");
    chatroom_log_shutdown();
    return 0;
}
