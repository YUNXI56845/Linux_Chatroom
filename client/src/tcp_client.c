#include "client/tcp_client.h"

#include <errno.h>
#include <netdb.h>
#include <netinet/in.h>
#include <stdio.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "common/log.h"

static bool send_all(int fd, const char *data, size_t len) {
    size_t sent = 0;
    while (sent < len) {
        const ssize_t n = send(fd, data + sent, len - sent, MSG_NOSIGNAL);
        if (n <= 0) {
            if (n < 0 && errno == EINTR) {
                continue;
            }
            CHATROOM_LOG_ERROR("send failed: %s", strerror(errno));
            return false;
        }
        sent += (size_t)n;
    }
    return true;
}

void chatroom_client_init(chatroom_client *client) {
    atomic_init(&client->fd, -1);
    client->buffer_len = 0;
    pthread_mutex_init(&client->send_lock, NULL);
}

void chatroom_client_close(chatroom_client *client) {
    pthread_mutex_lock(&client->send_lock);
    const int fd = atomic_load(&client->fd);
    if (fd >= 0) {
        shutdown(fd, SHUT_RDWR);
        close(fd);
        atomic_store(&client->fd, -1);
    }
    // 不在此处清空 buffer/buffer_len：接收线程可能仍在使用它们，
    // 由调用方在 join 接收线程后通过 destroy 或下次 connect 前的流程重置。
    pthread_mutex_unlock(&client->send_lock);
}

void chatroom_client_destroy(chatroom_client *client) {
    chatroom_client_close(client);
    pthread_mutex_destroy(&client->send_lock);
}

bool chatroom_client_is_connected(const chatroom_client *client) {
    return atomic_load(&client->fd) >= 0;
}

bool chatroom_client_connect(chatroom_client *client, const char *host, uint16_t port) {
    chatroom_client_close(client);

    struct addrinfo hints;
    memset(&hints, 0, sizeof hints);
    hints.ai_family = AF_UNSPEC;
    hints.ai_socktype = SOCK_STREAM;

    char service[16];
    snprintf(service, sizeof service, "%u", (unsigned)port);

    struct addrinfo *result = NULL;
    const int rc = getaddrinfo(host, service, &hints, &result);
    if (rc != 0) {
        CHATROOM_LOG_ERROR("resolve %s:%u failed: %s", host, (unsigned)port, gai_strerror(rc));
        return false;
    }

    for (const struct addrinfo *it = result; it != NULL; it = it->ai_next) {
        const int fd = socket(it->ai_family, it->ai_socktype, it->ai_protocol);
        if (fd < 0) {
            CHATROOM_LOG_DEBUG("socket() failed: %s", strerror(errno));
            continue;
        }
        if (connect(fd, it->ai_addr, it->ai_addrlen) == 0) {
            atomic_store(&client->fd, fd);
            break;
        }
        CHATROOM_LOG_DEBUG("connect() failed: %s", strerror(errno));
        close(fd);
    }
    freeaddrinfo(result);

    client->buffer_len = 0;
    const int connected_fd = atomic_load(&client->fd);
    if (connected_fd < 0) {
        CHATROOM_LOG_ERROR("connect to %s:%u failed: no reachable address", host,
                           (unsigned)port);
        return false;
    }

    CHATROOM_LOG_INFO("connected to %s:%u (fd=%d)", host, (unsigned)port, connected_fd);
    return true;
}

bool chatroom_client_send_line(chatroom_client *client, const char *line) {
    if (!chatroom_client_is_connected(client)) {
        CHATROOM_LOG_WARN("send on a closed connection");
        return false;
    }

    char data[CHATROOM_MAX_LINE_LENGTH + 1];
    const size_t len = strlen(line);
    if (len + 1 >= sizeof data) {
        CHATROOM_LOG_WARN("message too long to send (%zu bytes)", len);
        return false;
    }

    memcpy(data, line, len);
    data[len] = '\n';

    pthread_mutex_lock(&client->send_lock);
    const int fd = atomic_load(&client->fd);
    const bool ok = (fd >= 0) && send_all(fd, data, len + 1);
    pthread_mutex_unlock(&client->send_lock);
    return ok;
}

bool chatroom_client_read_line(chatroom_client *client, char *line, size_t cap) {
    if (cap == 0) {
        return false;
    }

    for (;;) {
        const char *newline = memchr(client->buffer, '\n', client->buffer_len);
        if (newline != NULL) {
            const size_t line_len = (size_t)(newline - client->buffer);
            const size_t copy_len = (line_len < cap) ? line_len : cap - 1;
            memcpy(line, client->buffer, copy_len);
            line[copy_len] = '\0';
            if (copy_len > 0 && line[copy_len - 1] == '\r') {
                line[copy_len - 1] = '\0';
            }

            const size_t consumed = line_len + 1;
            memmove(client->buffer, client->buffer + consumed,
                    client->buffer_len - consumed);
            client->buffer_len -= consumed;
            return true;
        }

        const int fd = atomic_load(&client->fd);
        if (fd < 0) {
            return false;
        }
        if (client->buffer_len == sizeof client->buffer) {
            CHATROOM_LOG_ERROR("receive buffer overflow, line too long");
            return false;
        }

        const ssize_t n = recv(fd, client->buffer + client->buffer_len,
                               sizeof client->buffer - client->buffer_len, 0);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            CHATROOM_LOG_ERROR("recv failed: %s", strerror(errno));
            return false;
        }
        if (n == 0) {
            CHATROOM_LOG_INFO("connection closed");
            return false;
        }
        client->buffer_len += (size_t)n;
    }
}
