#pragma once

#include <pthread.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <time.h>

#include "common/protocol.h"

/// 同时可处理的客户端连接上限
#define CHATROOM_SERVER_MAX_CLIENTS 64
/// 单次 epoll_wait 返回的事件数上限
#define CHATROOM_SERVER_MAX_EVENTS 64
/// 工作线程数量
#define CHATROOM_SERVER_WORKER_COUNT 4
/// 消息任务队列容量（每条任务携带一整行，约 8KB）
#define CHATROOM_SERVER_TASK_QUEUE_CAP 256
/// 空闲连接超时（秒）：超过该时间没有收到任何字节则断开
#define CHATROOM_SERVER_IDLE_TIMEOUT_SEC 45
/// 定时扫描周期（秒）
#define CHATROOM_SERVER_TICK_SEC 1
/// 单连接发送队列积压上限（字节），超限时新帧会被丢弃
#define CHATROOM_SERVER_OUT_QUEUE_MAX (4u * 1024u * 1024u)

typedef struct chatroom_server chatroom_server;

/// 发送队列节点：一段待发送的内存数据
typedef struct out_node {
    char *data;              ///< 待发字节
    size_t len;              ///< 总长度
    size_t sent;             ///< 已发送偏移
    struct out_node *next;
} out_node;

/// 单个客户端连接槽
typedef struct {
    int fd;
    _Atomic uint64_t generation; ///< 槽位代际，防止 fd/槽位复用后的旧任务误写
    bool in_use;
    bool closing;               ///< 已请求关闭，等待主线程统一回收
    bool out_armed;             ///< 当前是否已注册 EPOLLOUT
    char nickname[CHATROOM_MAX_SENDER_LENGTH];
    char in_buf[CHATROOM_MAX_LINE_LENGTH]; ///< 主线程读缓冲（半包/粘包）
    size_t in_len;
    out_node *out_head;         ///< 待发队列（主线程发送，worker 入队）
    out_node *out_tail;
    size_t out_bytes;
    time_t last_active;        ///< 最近收到字节的单调时间（秒）
    pthread_mutex_t lock;      ///< 保护 closing、nickname、out 队列、fd 生命周期
} client_slot;

/// 定长连接池：slots + 空闲栈
typedef struct {
    client_slot slots[CHATROOM_SERVER_MAX_CLIENTS];
    int free_stack[CHATROOM_SERVER_MAX_CLIENTS];
    size_t free_top;
    pthread_mutex_t lock; ///< 保护 in_use、free_stack 与 fd 反查
} conn_pool;

/// 线程池任务：一整行已拆出的协议报文
typedef struct {
    int idx;
    uint64_t generation;
    char line[CHATROOM_MAX_LINE_LENGTH];
} task_item;

/// 生产者-消费者线程池
typedef struct {
    pthread_t workers[CHATROOM_SERVER_WORKER_COUNT];
    size_t worker_count;
    task_item *queue;
    size_t cap;
    size_t head;
    size_t tail;
    size_t size;
    pthread_mutex_t lock;
    pthread_cond_t not_empty;
    pthread_cond_t not_full;
    atomic_bool shutdown;
    chatroom_server *server;
} thread_pool;

/// epoll 主线程 + 业务线程池的聊天服务端
struct chatroom_server {
    uint16_t port;
    int listen_fd;
    int epfd;
    int wake_fd; ///< eventfd：唤醒 epoll（新待发数据 / 停止）
    atomic_bool running;
    int idle_timeout_sec;
    bool listen_paused;  ///< fd 耗尽时临时摘除 listen fd
    time_t relisten_at;  ///< 重新注册 listen fd 的时间
    time_t last_tick;
    conn_pool conns;
    thread_pool threads;
};

/* ---------------- 连接池 ---------------- */

bool conn_pool_init(conn_pool *pool);
void conn_pool_destroy(conn_pool *pool);
int conn_pool_acquire(conn_pool *pool);
client_slot *conn_pool_get(conn_pool *pool, int idx);
void conn_pool_release(conn_pool *pool, int idx);
int conn_pool_find_fd(conn_pool *pool, int fd, uint64_t *generation);

/* ---------------- 线程池 ---------------- */

bool thread_pool_init(thread_pool *pool, chatroom_server *server, size_t worker_count,
                      size_t queue_cap);
void thread_pool_destroy(thread_pool *pool);
bool thread_pool_submit(thread_pool *pool, int idx, uint64_t generation, const char *line);

/* ---------------- 服务端生命周期 ---------------- */

bool chatroom_server_init(chatroom_server *server, uint16_t port);
void chatroom_server_destroy(chatroom_server *server);
void chatroom_server_run(chatroom_server *server);
void chatroom_server_stop(chatroom_server *server);

/// 异步请求停止（只置标志并唤醒 epoll，可在信号处理函数中调用）
void chatroom_server_request_stop(chatroom_server *server);

/// 唤醒 epoll_wait（eventfd 写入）
void chatroom_server_wake(chatroom_server *server);
