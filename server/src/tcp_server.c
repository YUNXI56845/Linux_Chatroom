#include "server/tcp_server.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/epoll.h>
#include <sys/eventfd.h>
#include <sys/socket.h>
#include <time.h>
#include <unistd.h>

#include "common/log.h"
#include "common/protocol.h"

/// 广播目标快照
typedef struct {
    int idx;
    uint64_t generation;
} slot_ref;

static time_t now_seconds(void) {
    struct timespec ts;
    clock_gettime(CLOCK_MONOTONIC, &ts);
    return (time_t)ts.tv_sec;
}

/* ============================ 发送队列节点 ============================ */

static void out_node_destroy(out_node *node) {
    if (node == NULL) {
        return;
    }
    free(node->data);
    free(node);
}

/// 调用者必须持有 slot->lock：清空待发队列并释放节点
static void slot_clear_locked(client_slot *slot) {
    out_node *node = slot->out_head;
    while (node != NULL) {
        out_node *next = node->next;
        out_node_destroy(node);
        node = next;
    }
    slot->out_head = NULL;
    slot->out_tail = NULL;
    slot->out_bytes = 0;
}

/// 把一段内存数据追加到连接发送队列；校验代际与关闭标志。
static bool slot_enqueue_data(client_slot *slot, uint64_t generation, const void *data,
                              size_t len) {
    if (slot == NULL || data == NULL || len == 0) {
        return false;
    }

    char *copy = malloc(len);
    if (copy == NULL) {
        return false;
    }
    memcpy(copy, data, len);

    out_node *node = calloc(1, sizeof *node);
    if (node == NULL) {
        free(copy);
        return false;
    }
    node->data = copy;
    node->len = len;

    pthread_mutex_lock(&slot->lock);
    if (slot->closing || slot->fd < 0 ||
        atomic_load(&slot->generation) != generation ||
        slot->out_bytes + len > CHATROOM_SERVER_OUT_QUEUE_MAX) {
        pthread_mutex_unlock(&slot->lock);
        out_node_destroy(node);
        return false;
    }

    node->next = NULL;
    if (slot->out_tail != NULL) {
        slot->out_tail->next = node;
    } else {
        slot->out_head = node;
    }
    slot->out_tail = node;
    slot->out_bytes += len;
    pthread_mutex_unlock(&slot->lock);
    return true;
}

/* ============================ 连接池 ============================ */

bool conn_pool_init(conn_pool *pool) {
    if (pool == NULL) {
        return false;
    }
    memset(pool, 0, sizeof *pool);
    for (int i = 0; i < CHATROOM_SERVER_MAX_CLIENTS; ++i) {
        pool->free_stack[i] = i;
        atomic_init(&pool->slots[i].generation, 0);
        if (pthread_mutex_init(&pool->slots[i].lock, NULL) != 0) {
            for (int j = 0; j < i; ++j) {
                pthread_mutex_destroy(&pool->slots[j].lock);
            }
            return false;
        }
    }
    pool->free_top = CHATROOM_SERVER_MAX_CLIENTS;
    if (pthread_mutex_init(&pool->lock, NULL) != 0) {
        for (int i = 0; i < CHATROOM_SERVER_MAX_CLIENTS; ++i) {
            pthread_mutex_destroy(&pool->slots[i].lock);
        }
        return false;
    }
    return true;
}

void conn_pool_destroy(conn_pool *pool) {
    if (pool == NULL) {
        return;
    }
    for (int i = 0; i < CHATROOM_SERVER_MAX_CLIENTS; ++i) {
        pthread_mutex_destroy(&pool->slots[i].lock);
    }
    pthread_mutex_destroy(&pool->lock);
}

int conn_pool_acquire(conn_pool *pool) {
    if (pool == NULL) {
        return -1;
    }
    pthread_mutex_lock(&pool->lock);
    if (pool->free_top == 0) {
        pthread_mutex_unlock(&pool->lock);
        return -1;
    }
    const int idx = pool->free_stack[--pool->free_top];
    pool->slots[idx].in_use = true;
    pthread_mutex_unlock(&pool->lock);
    return idx;
}

client_slot *conn_pool_get(conn_pool *pool, int idx) {
    if (pool == NULL || idx < 0 || idx >= CHATROOM_SERVER_MAX_CLIENTS) {
        return NULL;
    }
    return &pool->slots[idx];
}

void conn_pool_release(conn_pool *pool, int idx) {
    if (pool == NULL || idx < 0 || idx >= CHATROOM_SERVER_MAX_CLIENTS) {
        return;
    }
    client_slot *slot = &pool->slots[idx];
    // 调用方需先在 slot->lock 下关闭 fd 并置 slot->fd = -1，此处不再触碰 fd，
    // 避免与 worker 线程在 slot 锁内读取 fd 产生数据竞争。
    pthread_mutex_lock(&pool->lock);
    slot->in_use = false;
    slot->in_len = 0;
    atomic_store(&slot->generation, atomic_load(&slot->generation) + 1);
    pool->free_stack[pool->free_top++] = idx;
    pthread_mutex_unlock(&pool->lock);
}

int conn_pool_find_fd(conn_pool *pool, int fd, uint64_t *generation) {
    if (pool == NULL || fd < 0) {
        return -1;
    }
    int idx = -1;
    pthread_mutex_lock(&pool->lock);
    for (int i = 0; i < CHATROOM_SERVER_MAX_CLIENTS; ++i) {
        if (pool->slots[i].in_use && pool->slots[i].fd == fd) {
            idx = i;
            if (generation != NULL) {
                *generation = atomic_load(&pool->slots[i].generation);
            }
            break;
        }
    }
    pthread_mutex_unlock(&pool->lock);
    return idx;
}

/// 复制当前所有在用连接的 (idx, generation) 快照，返回数量。
static size_t conn_pool_snapshot(conn_pool *pool, slot_ref *out, size_t cap, int except_idx,
                                 uint64_t except_gen) {
    size_t count = 0;
    pthread_mutex_lock(&pool->lock);
    for (int i = 0; i < CHATROOM_SERVER_MAX_CLIENTS && count < cap; ++i) {
        client_slot *slot = &pool->slots[i];
        if (!slot->in_use) {
            continue;
        }
        const uint64_t gen = atomic_load(&slot->generation);
        if (i == except_idx && gen == except_gen) {
            continue;
        }
        out[count].idx = i;
        out[count].generation = gen;
        ++count;
    }
    pthread_mutex_unlock(&pool->lock);
    return count;
}

/* ============================ 帧构造与广播 ============================ */

static int build_system_frame(const char *text, char *out, size_t cap) {
    chatroom_message msg;
    memset(&msg, 0, sizeof msg);
    msg.type = CHATROOM_MSG_SYSTEM;
    snprintf(msg.sender, sizeof msg.sender, "server");
    snprintf(msg.payload, sizeof msg.payload, "%s", text != NULL ? text : "");
    return chatroom_message_serialize(&msg, out, cap);
}

/// 把一帧（不含换行）追加到指定连接发送队列。
static bool enqueue_frame(chatroom_server *server, int idx, uint64_t generation,
                          const char *frame) {
    if (server == NULL || frame == NULL || frame[0] == '\0') {
        return false;
    }
    client_slot *slot = conn_pool_get(&server->conns, idx);
    if (slot == NULL) {
        return false;
    }

    const size_t frame_len = strlen(frame);
    if (frame_len + 2 > CHATROOM_MAX_LINE_LENGTH) {
        return false;
    }

    char lined[CHATROOM_MAX_LINE_LENGTH + 2];
    memcpy(lined, frame, frame_len);
    lined[frame_len] = '\n';
    return slot_enqueue_data(slot, generation, lined, frame_len + 1);
}

/// 广播给除 (except_idx, except_gen) 外的所有连接；except_idx 传 -1 表示全员。
static void broadcast_frame(chatroom_server *server, const char *frame, int except_idx,
                            uint64_t except_gen) {
    slot_ref refs[CHATROOM_SERVER_MAX_CLIENTS];
    const size_t count = conn_pool_snapshot(&server->conns, refs, CHATROOM_SERVER_MAX_CLIENTS,
                                            except_idx, except_gen);
    bool notified = false;
    for (size_t i = 0; i < count; ++i) {
        if (enqueue_frame(server, refs[i].idx, refs[i].generation, frame)) {
            notified = true;
        }
    }
    if (notified) {
        chatroom_server_wake(server);
    }
}

/* ============================ 业务处理（worker 线程） ============================ */

/// 首次入房时记录昵称。需校验代际与关闭状态，避免池化槽位复用后旧任务污染新连接。
static bool ensure_nickname(client_slot *slot, uint64_t generation,
                            const chatroom_message *msg) {
    pthread_mutex_lock(&slot->lock);
    if (slot->closing || slot->fd < 0 || atomic_load(&slot->generation) != generation) {
        pthread_mutex_unlock(&slot->lock);
        return false;
    }
    if (slot->nickname[0] == '\0') {
        snprintf(slot->nickname, sizeof slot->nickname, "%s", msg->sender);
    }
    pthread_mutex_unlock(&slot->lock);
    return true;
}

static void process_message(chatroom_server *server, int idx, uint64_t generation,
                            const char *line) {
    client_slot *slot = conn_pool_get(&server->conns, idx);
    if (slot == NULL || atomic_load(&slot->generation) != generation) {
        return;
    }

    chatroom_message msg;
    if (!chatroom_message_deserialize(line, &msg)) {
        CHATROOM_LOG_WARN("invalid message from slot=%d, dropped", idx);
        return;
    }

    char frame[CHATROOM_MAX_LINE_LENGTH];

    switch (msg.type) {
    case CHATROOM_MSG_PING: {
        chatroom_message pong;
        memset(&pong, 0, sizeof pong);
        pong.type = CHATROOM_MSG_PONG;
        snprintf(pong.sender, sizeof pong.sender, "server");
        snprintf(pong.payload, sizeof pong.payload, "pong");
        if (chatroom_message_serialize(&pong, frame, sizeof frame) >= 0 &&
            enqueue_frame(server, idx, generation, frame)) {
            chatroom_server_wake(server);
        }
        break;
    }

    case CHATROOM_MSG_JOIN: {
        if (!ensure_nickname(slot, generation, &msg)) {
            return;
        }
        char text[CHATROOM_MAX_PAYLOAD_LENGTH];
        snprintf(text, sizeof text, "%s joined the room", msg.sender);
        if (build_system_frame(text, frame, sizeof frame) >= 0) {
            broadcast_frame(server, frame, idx, generation);
        }
        CHATROOM_LOG_INFO("slot=%d joined as '%s'", idx, msg.sender);
        break;
    }

    case CHATROOM_MSG_CHAT: {
        if (!ensure_nickname(slot, generation, &msg)) {
            return;
        }
        if (chatroom_message_serialize(&msg, frame, sizeof frame) >= 0) {
            broadcast_frame(server, frame, idx, generation);
        }
        break;
    }

    case CHATROOM_MSG_LEAVE: {
        bool marked = false;
        pthread_mutex_lock(&slot->lock);
        if (!slot->closing && slot->fd >= 0 &&
            atomic_load(&slot->generation) == generation) {
            slot->closing = true; // 交由主线程统一回收，避免跨线程操作 fd
            marked = true;
        }
        pthread_mutex_unlock(&slot->lock);
        if (marked) {
            chatroom_server_wake(server);
        }
        break;
    }

    case CHATROOM_MSG_PONG:
    case CHATROOM_MSG_SYSTEM:
    default:
        // 客户端不应主动发送这些类型，忽略即可。
        break;
    }
}

/* ============================ 线程池 ============================ */

static void *worker_main(void *arg) {
    thread_pool *pool = arg;

    for (;;) {
        pthread_mutex_lock(&pool->lock);
        while (pool->size == 0 && !atomic_load(&pool->shutdown)) {
            pthread_cond_wait(&pool->not_empty, &pool->lock);
        }
        if (pool->size == 0 && atomic_load(&pool->shutdown)) {
            pthread_mutex_unlock(&pool->lock);
            break;
        }

        task_item task = pool->queue[pool->head];
        pool->head = (pool->head + 1) % pool->cap;
        --pool->size;
        pthread_cond_signal(&pool->not_full);
        pthread_mutex_unlock(&pool->lock);

        process_message(pool->server, task.idx, task.generation, task.line);
    }
    return NULL;
}

bool thread_pool_init(thread_pool *pool, chatroom_server *server, size_t worker_count,
                      size_t queue_cap) {
    if (pool == NULL || server == NULL || worker_count == 0 || queue_cap == 0) {
        return false;
    }

    memset(pool, 0, sizeof *pool);
    pool->server = server;
    pool->worker_count = 0; // 随 pthread_create 成功逐个递增
    pool->cap = queue_cap;
    atomic_init(&pool->shutdown, false);

    pool->queue = calloc(queue_cap, sizeof(task_item));
    if (pool->queue == NULL) {
        return false;
    }
    if (pthread_mutex_init(&pool->lock, NULL) != 0 ||
        pthread_cond_init(&pool->not_empty, NULL) != 0 ||
        pthread_cond_init(&pool->not_full, NULL) != 0) {
        free(pool->queue);
        pool->queue = NULL;
        return false;
    }

    for (size_t i = 0; i < worker_count; ++i) {
        if (pthread_create(&pool->workers[i], NULL, worker_main, pool) != 0) {
            pool->worker_count = i;
            atomic_store(&pool->shutdown, true);
            pthread_cond_broadcast(&pool->not_empty);
            for (size_t j = 0; j < i; ++j) {
                pthread_join(pool->workers[j], NULL);
            }
            pthread_cond_destroy(&pool->not_empty);
            pthread_cond_destroy(&pool->not_full);
            pthread_mutex_destroy(&pool->lock);
            free(pool->queue);
            pool->queue = NULL;
            return false;
        }
        ++pool->worker_count;
    }
    return true;
}

void thread_pool_destroy(thread_pool *pool) {
    if (pool == NULL || pool->queue == NULL) {
        return;
    }

    pthread_mutex_lock(&pool->lock);
    atomic_store(&pool->shutdown, true);
    pthread_cond_broadcast(&pool->not_empty);
    pthread_cond_broadcast(&pool->not_full);
    pthread_mutex_unlock(&pool->lock);

    for (size_t i = 0; i < pool->worker_count; ++i) {
        pthread_join(pool->workers[i], NULL);
    }

    pthread_cond_destroy(&pool->not_empty);
    pthread_cond_destroy(&pool->not_full);
    pthread_mutex_destroy(&pool->lock);
    free(pool->queue);
    pool->queue = NULL;
}

bool thread_pool_submit(thread_pool *pool, int idx, uint64_t generation, const char *line) {
    if (pool == NULL || line == NULL) {
        return false;
    }

    const size_t line_len = strlen(line);

    pthread_mutex_lock(&pool->lock);
    while (pool->size == pool->cap && !atomic_load(&pool->shutdown)) {
        pthread_cond_wait(&pool->not_full, &pool->lock); // 背压：主线程在此等待 worker
    }
    if (atomic_load(&pool->shutdown)) {
        pthread_mutex_unlock(&pool->lock);
        return false;
    }

    task_item *task = &pool->queue[pool->tail];
    task->idx = idx;
    task->generation = generation;
    const size_t copy_len =
        (line_len < sizeof task->line - 1) ? line_len : sizeof task->line - 1;
    memcpy(task->line, line, copy_len);
    task->line[copy_len] = '\0';

    pool->tail = (pool->tail + 1) % pool->cap;
    ++pool->size;
    pthread_cond_signal(&pool->not_empty);
    pthread_mutex_unlock(&pool->lock);
    return true;
}

/* ============================ 连接回收（仅主线程） ============================ */

/// 从 epoll 摘除、关闭 fd、释放发送队列并归还槽位。notice 为房间广播文案，NULL 不广播。
static void server_reclaim_slot(chatroom_server *server, int idx, const char *reason,
                                const char *notice) {
    client_slot *slot = conn_pool_get(&server->conns, idx);
    if (slot == NULL) {
        return;
    }

    char nickname[CHATROOM_MAX_SENDER_LENGTH] = {0};
    int fd = -1;

    pthread_mutex_lock(&slot->lock);
    if (slot->fd < 0) {
        pthread_mutex_unlock(&slot->lock);
        return; // 已回收，保证幂等
    }
    slot->closing = true;
    fd = slot->fd;
    slot->fd = -1;
    snprintf(nickname, sizeof nickname, "%s", slot->nickname);
    slot_clear_locked(slot);
    pthread_mutex_unlock(&slot->lock);

    if (server->epfd >= 0) {
        epoll_ctl(server->epfd, EPOLL_CTL_DEL, fd, NULL);
    }
    if (fd >= 0) {
        close(fd);
    }

    conn_pool_release(&server->conns, idx);
    CHATROOM_LOG_INFO("client disconnected: slot=%d fd=%d reason=%s", idx, fd,
                      reason != NULL ? reason : "unspecified");

    if (nickname[0] != '\0' && notice != NULL) {
        char text[CHATROOM_MAX_PAYLOAD_LENGTH];
        snprintf(text, sizeof text, "%s %s", nickname, notice);
        char frame[CHATROOM_MAX_LINE_LENGTH];
        if (build_system_frame(text, frame, sizeof frame) >= 0) {
            broadcast_frame(server, frame, -1, 0);
        }
    }
}

/* ============================ 主线程 IO：读 / 发 / 超时 ============================ */

static void handle_readable(chatroom_server *server, int idx, uint64_t generation) {
    client_slot *slot = conn_pool_get(&server->conns, idx);
    if (slot == NULL) {
        return;
    }

    for (;;) {
        if (atomic_load(&slot->generation) != generation) {
            return;
        }

        const size_t space = sizeof slot->in_buf - slot->in_len;
        const ssize_t n = recv(slot->fd, slot->in_buf + slot->in_len, space, 0);

        if (n > 0) {
            slot->last_active = now_seconds();
            slot->in_len += (size_t)n;

            for (;;) {
                const char *newline = memchr(slot->in_buf, '\n', slot->in_len);
                if (newline == NULL) {
                    break;
                }

                const size_t line_len = (size_t)(newline - slot->in_buf);
                char line[CHATROOM_MAX_LINE_LENGTH];
                const size_t copy_len =
                    (line_len < sizeof line - 1) ? line_len : sizeof line - 1;
                memcpy(line, slot->in_buf, copy_len);
                line[copy_len] = '\0';
                if (copy_len > 0 && line[copy_len - 1] == '\r') {
                    line[copy_len - 1] = '\0';
                }

                const size_t consumed = line_len + 1;
                memmove(slot->in_buf, slot->in_buf + consumed, slot->in_len - consumed);
                slot->in_len -= consumed;

                if (!thread_pool_submit(&server->threads, idx, generation, line) &&
                    atomic_load(&server->running)) {
                    // 线程池关闭异常时的兜底：在当前线程直接处理，避免丢消息。
                    process_message(server, idx, generation, line);
                }
            }

            if (slot->in_len >= sizeof slot->in_buf) {
                server_reclaim_slot(server, idx, "line too long",
                                    "was disconnected (protocol error)");
                return;
            }
            continue;
        }

        if (n == 0) {
            server_reclaim_slot(server, idx, "peer closed", "left the room");
            return;
        }

        if (errno == EINTR) {
            continue;
        }
        if (errno == EAGAIN || errno == EWOULDBLOCK) {
            return; // 数据已读尽，等待下次 EPOLLIN
        }
        server_reclaim_slot(server, idx, "recv error", "disconnected unexpectedly");
        return;
    }
}

/// 尽量发送完整个队列；EAGAIN 时保留节点并注册 EPOLLOUT。
static void flush_slot(chatroom_server *server, int idx) {
    client_slot *slot = conn_pool_get(&server->conns, idx);
    if (slot == NULL) {
        return;
    }

    int fd = -1;
    bool io_error = false;

    pthread_mutex_lock(&slot->lock);
    if (slot->closing || slot->fd < 0) {
        pthread_mutex_unlock(&slot->lock);
        return;
    }
    fd = slot->fd;

    while (slot->out_head != NULL) {
        out_node *node = slot->out_head;

        const ssize_t n =
            send(fd, node->data + node->sent, node->len - node->sent, MSG_NOSIGNAL);
        if (n > 0) {
            node->sent += (size_t)n;
            slot->out_bytes -= (size_t)n;
            if (node->sent == node->len) {
                slot->out_head = node->next;
                if (slot->out_head == NULL) {
                    slot->out_tail = NULL;
                }
                out_node_destroy(node);
            }
            continue;
        }
        if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK)) {
            break;
        }
        io_error = true;
        break;
    }

    const bool has_pending = slot->out_head != NULL;
    const bool was_armed = slot->out_armed;
    slot->out_armed = has_pending;
    pthread_mutex_unlock(&slot->lock);

    if (io_error) {
        server_reclaim_slot(server, idx, "send error", "disconnected unexpectedly");
        return;
    }

    if (has_pending != was_armed && server->epfd >= 0) {
        struct epoll_event ev;
        memset(&ev, 0, sizeof ev);
        ev.events = EPOLLIN | EPOLLRDHUP | (has_pending ? EPOLLOUT : 0);
        ev.data.fd = fd;
        if (epoll_ctl(server->epfd, EPOLL_CTL_MOD, fd, &ev) < 0) {
            CHATROOM_LOG_WARN("epoll MOD fd=%d failed: %s", fd, strerror(errno));
        }
    }
}

static void flush_all(chatroom_server *server) {
    slot_ref refs[CHATROOM_SERVER_MAX_CLIENTS];
    const size_t count = conn_pool_snapshot(&server->conns, refs, CHATROOM_SERVER_MAX_CLIENTS,
                                            -1, 0);
    for (size_t i = 0; i < count; ++i) {
        flush_slot(server, refs[i].idx);
    }
}

/// 回收 worker 通过 closing 标志请求关闭的连接（LEAVE、积压超限等）。
static void sweep_closing(chatroom_server *server) {
    slot_ref refs[CHATROOM_SERVER_MAX_CLIENTS];
    const size_t count = conn_pool_snapshot(&server->conns, refs, CHATROOM_SERVER_MAX_CLIENTS,
                                            -1, 0);
    for (size_t i = 0; i < count; ++i) {
        client_slot *slot = conn_pool_get(&server->conns, refs[i].idx);
        bool need_close = false;
        pthread_mutex_lock(&slot->lock);
        need_close = slot->closing && slot->fd >= 0;
        pthread_mutex_unlock(&slot->lock);
        if (need_close) {
            server_reclaim_slot(server, refs[i].idx, "client requested leave",
                                "left the room");
        }
    }
}

/// 心跳超时扫描与 listen fd 耗尽后的定时恢复。
static void tick(chatroom_server *server) {
    const time_t now = now_seconds();
    if (now - server->last_tick < CHATROOM_SERVER_TICK_SEC) {
        return;
    }
    server->last_tick = now;

    if (server->listen_paused && server->listen_fd >= 0 && now >= server->relisten_at) {
        struct epoll_event ev;
        memset(&ev, 0, sizeof ev);
        ev.events = EPOLLIN;
        ev.data.fd = server->listen_fd;
        if (epoll_ctl(server->epfd, EPOLL_CTL_ADD, server->listen_fd, &ev) == 0) {
            server->listen_paused = false;
            CHATROOM_LOG_INFO("listen fd resumed after fd exhaustion");
        }
    }

    slot_ref refs[CHATROOM_SERVER_MAX_CLIENTS];
    const size_t count = conn_pool_snapshot(&server->conns, refs, CHATROOM_SERVER_MAX_CLIENTS,
                                            -1, 0);
    for (size_t i = 0; i < count; ++i) {
        client_slot *slot = conn_pool_get(&server->conns, refs[i].idx);
        bool timed_out = false;
        pthread_mutex_lock(&slot->lock);
        timed_out = !slot->closing && slot->fd >= 0 &&
                    now - slot->last_active >= server->idle_timeout_sec;
        pthread_mutex_unlock(&slot->lock);
        if (timed_out) {
            CHATROOM_LOG_INFO("slot=%d idle for %ds, closing", refs[i].idx,
                              server->idle_timeout_sec);
            server_reclaim_slot(server, refs[i].idx, "idle timeout", "timed out");
        }
    }
}

static void accept_new_connections(chatroom_server *server) {
    for (;;) {
        struct sockaddr_in peer;
        socklen_t peer_len = sizeof peer;
        const int cfd = accept4(server->listen_fd, (struct sockaddr *)&peer, &peer_len,
                                SOCK_NONBLOCK | SOCK_CLOEXEC);
        if (cfd < 0) {
            if (errno == EAGAIN || errno == EWOULDBLOCK) {
                return;
            }
            if (errno == EMFILE || errno == ENFILE) {
                CHATROOM_LOG_ERROR("fd table exhausted, pausing listen for 1s");
                if (!server->listen_paused && server->epfd >= 0) {
                    epoll_ctl(server->epfd, EPOLL_CTL_DEL, server->listen_fd, NULL);
                    server->listen_paused = true;
                    server->relisten_at = now_seconds() + 1;
                }
                return;
            }
            CHATROOM_LOG_ERROR("accept failed: %s", strerror(errno));
            return;
        }

        const int idx = conn_pool_acquire(&server->conns);
        if (idx < 0) {
            CHATROOM_LOG_ERROR("connection pool full, rejecting fd=%d", cfd);
            close(cfd);
            continue;
        }

        client_slot *slot = conn_pool_get(&server->conns, idx);
        pthread_mutex_lock(&slot->lock);
        slot_clear_locked(slot);
        slot->fd = cfd;
        slot->closing = false;
        slot->out_armed = false;
        slot->in_len = 0;
        slot->nickname[0] = '\0';
        slot->last_active = now_seconds();
        pthread_mutex_unlock(&slot->lock);

        struct epoll_event ev;
        memset(&ev, 0, sizeof ev);
        ev.events = EPOLLIN | EPOLLRDHUP;
        ev.data.fd = cfd;
        if (epoll_ctl(server->epfd, EPOLL_CTL_ADD, cfd, &ev) < 0) {
            CHATROOM_LOG_ERROR("epoll ADD fd=%d failed: %s", cfd, strerror(errno));
            pthread_mutex_lock(&slot->lock);
            slot->closing = true;
            slot->fd = -1;
            pthread_mutex_unlock(&slot->lock);
            close(cfd);
            conn_pool_release(&server->conns, idx);
            continue;
        }

        char peer_ip[INET_ADDRSTRLEN] = {0};
        inet_ntop(AF_INET, &peer.sin_addr, peer_ip, sizeof peer_ip);
        CHATROOM_LOG_INFO("client connected: %s:%u (fd=%d slot=%d)", peer_ip,
                          (unsigned)ntohs(peer.sin_port), cfd, idx);
    }
}

/* ============================ 生命周期 ============================ */

bool chatroom_server_init(chatroom_server *server, uint16_t port) {
    if (server == NULL) {
        return false;
    }

    memset(server, 0, sizeof *server);
    server->port = port;
    server->listen_fd = -1;
    server->epfd = -1;
    server->wake_fd = -1;
    server->idle_timeout_sec = CHATROOM_SERVER_IDLE_TIMEOUT_SEC;
    atomic_init(&server->running, false);

    const char *env_timeout = getenv("CHATROOM_IDLE_TIMEOUT_SEC");
    if (env_timeout != NULL && env_timeout[0] != '\0') {
        char *end = NULL;
        errno = 0;
        const long value = strtol(env_timeout, &end, 10);
        if (errno == 0 && end != env_timeout && *end == '\0' && value > 0 && value < 86400) {
            server->idle_timeout_sec = (int)value;
        }
    }

    if (!conn_pool_init(&server->conns)) {
        return false;
    }
    if (!thread_pool_init(&server->threads, server, CHATROOM_SERVER_WORKER_COUNT,
                          CHATROOM_SERVER_TASK_QUEUE_CAP)) {
        conn_pool_destroy(&server->conns);
        return false;
    }
    return true;
}

void chatroom_server_wake(chatroom_server *server) {
    if (server == NULL || server->wake_fd < 0) {
        return;
    }
    const uint64_t one = 1;
    ssize_t written;
    do {
        written = write(server->wake_fd, &one, sizeof one);
    } while (written < 0 && errno == EINTR);
}

void chatroom_server_request_stop(chatroom_server *server) {
    if (server == NULL) {
        return;
    }
    atomic_store(&server->running, false);
    chatroom_server_wake(server);
}

void chatroom_server_stop(chatroom_server *server) {
    if (server == NULL) {
        return;
    }
    atomic_store(&server->running, false);
    if (server->listen_fd >= 0) {
        const int fd = server->listen_fd;
        server->listen_fd = -1;
        close(fd);
    }
    chatroom_server_wake(server);
}

void chatroom_server_run(chatroom_server *server) {
    if (server == NULL) {
        return;
    }

    server->listen_fd = socket(AF_INET, SOCK_STREAM | SOCK_NONBLOCK | SOCK_CLOEXEC, 0);
    if (server->listen_fd < 0) {
        CHATROOM_LOG_ERROR("create socket failed: %s", strerror(errno));
        return;
    }

    const int reuse = 1;
    setsockopt(server->listen_fd, SOL_SOCKET, SO_REUSEADDR, &reuse, sizeof reuse);

    struct sockaddr_in addr;
    memset(&addr, 0, sizeof addr);
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = htonl(INADDR_ANY);
    addr.sin_port = htons(server->port);

    if (bind(server->listen_fd, (const struct sockaddr *)&addr, sizeof addr) < 0 ||
        listen(server->listen_fd, 16) < 0) {
        CHATROOM_LOG_ERROR("bind/listen failed on port %u: %s", (unsigned)server->port,
                           strerror(errno));
        close(server->listen_fd);
        server->listen_fd = -1;
        return;
    }

    server->epfd = epoll_create1(EPOLL_CLOEXEC);
    if (server->epfd < 0) {
        CHATROOM_LOG_ERROR("epoll_create1 failed: %s", strerror(errno));
        close(server->listen_fd);
        server->listen_fd = -1;
        return;
    }

    server->wake_fd = eventfd(0, EFD_NONBLOCK | EFD_CLOEXEC);
    if (server->wake_fd < 0) {
        CHATROOM_LOG_ERROR("eventfd failed: %s", strerror(errno));
        close(server->epfd);
        server->epfd = -1;
        close(server->listen_fd);
        server->listen_fd = -1;
        return;
    }

    struct epoll_event ev;
    memset(&ev, 0, sizeof ev);
    ev.events = EPOLLIN;
    ev.data.fd = server->listen_fd;
    if (epoll_ctl(server->epfd, EPOLL_CTL_ADD, server->listen_fd, &ev) < 0) {
        CHATROOM_LOG_ERROR("epoll ADD listen failed: %s", strerror(errno));
        close(server->wake_fd);
        server->wake_fd = -1;
        close(server->epfd);
        server->epfd = -1;
        close(server->listen_fd);
        server->listen_fd = -1;
        return;
    }

    memset(&ev, 0, sizeof ev);
    ev.events = EPOLLIN;
    ev.data.fd = server->wake_fd;
    if (epoll_ctl(server->epfd, EPOLL_CTL_ADD, server->wake_fd, &ev) < 0) {
        CHATROOM_LOG_ERROR("epoll ADD wake_fd failed: %s", strerror(errno));
        chatroom_server_stop(server);
        return;
    }

    atomic_store(&server->running, true);
    server->last_tick = now_seconds();
    CHATROOM_LOG_INFO("server listening on port %u (idle timeout %ds, workers %d)",
                      (unsigned)server->port, server->idle_timeout_sec,
                      CHATROOM_SERVER_WORKER_COUNT);

    struct epoll_event events[CHATROOM_SERVER_MAX_EVENTS];

    while (atomic_load(&server->running)) {
        const int n = epoll_wait(server->epfd, events, CHATROOM_SERVER_MAX_EVENTS, 1000);
        if (n < 0) {
            if (errno == EINTR) {
                continue;
            }
            CHATROOM_LOG_ERROR("epoll_wait failed: %s", strerror(errno));
            break;
        }

        for (int i = 0; i < n; ++i) {
            const int fd = events[i].data.fd;
            const uint32_t revents = events[i].events;

            if (fd == server->listen_fd) {
                accept_new_connections(server);
                continue;
            }
            if (fd == server->wake_fd) {
                uint64_t value;
                while (read(server->wake_fd, &value, sizeof value) > 0) {
                }
                continue;
            }

            uint64_t generation = 0;
            const int idx = conn_pool_find_fd(&server->conns, fd, &generation);
            if (idx < 0) {
                continue;
            }

            if (revents & EPOLLERR) {
                server_reclaim_slot(server, idx, "epoll error", "disconnected unexpectedly");
                continue;
            }
            if (revents & (EPOLLIN | EPOLLRDHUP)) {
                handle_readable(server, idx, generation);
                continue;
            }
            if (revents & EPOLLHUP) {
                server_reclaim_slot(server, idx, "hangup", "left the room");
            }
        }

        // worker 入队后通过 eventfd 唤醒；这里统一回收关闭请求、发送数据并做定时检查。
        uint64_t value;
        while (read(server->wake_fd, &value, sizeof value) > 0) {
        }
        sweep_closing(server);
        flush_all(server);
        tick(server);
    }

    chatroom_server_stop(server);
    CHATROOM_LOG_INFO("event loop stopped");
}

void chatroom_server_destroy(chatroom_server *server) {
    if (server == NULL) {
        return;
    }

    chatroom_server_stop(server);

    // 先 join worker，确保没有线程再访问连接槽，然后统一关闭 fd 与发送队列。
    thread_pool_destroy(&server->threads);

    for (int i = 0; i < CHATROOM_SERVER_MAX_CLIENTS; ++i) {
        client_slot *slot = &server->conns.slots[i];
        pthread_mutex_lock(&slot->lock);
        if (slot->fd >= 0) {
            close(slot->fd);
            slot->fd = -1;
        }
        slot_clear_locked(slot);
        pthread_mutex_unlock(&slot->lock);
    }

    conn_pool_destroy(&server->conns);

    if (server->epfd >= 0) {
        close(server->epfd);
        server->epfd = -1;
    }
    if (server->wake_fd >= 0) {
        close(server->wake_fd);
        server->wake_fd = -1;
    }
}
