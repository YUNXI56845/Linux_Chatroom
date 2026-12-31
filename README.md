# chatroom

C11 实现的 TCP 聊天室：**epoll 事件驱动 + 业务线程池 + 连接池**，支持心跳超时、
半包/粘包处理与信号优雅退出，无第三方依赖。

## 目录结构

```
chatroom/
├── CMakeLists.txt          # 顶层构建脚本
├── build/                  # 构建输出（已被 .gitignore 忽略）
├── common/                 # 客户端与服务端共用代码
│   ├── include/common/     # protocol.h、log.h
│   └── src/                # protocol.c、log.c
├── client/                 # 客户端
│   ├── include/client/     # tcp_client.h
│   └── src/                # tcp_client.c、main.c（接收/心跳线程）
└── server/                 # 服务端
    ├── include/server/     # tcp_server.h
    └── src/                # tcp_server.c、main.c（epoll + 线程池 + 连接池）
```

## 构建

```bash
cmake -S . -B build
cmake --build build -j
```

产物位于 `build/bin/`：`chatroom_server`、`chatroom_client`。

依赖：支持 C11 的编译器（gcc / clang）、CMake ≥ 3.16、POSIX/Linux 环境（WSL 可用）。

## 服务端

```bash
chatroom_server [port] [log_file]
```

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `port` | `9000` | 监听端口（1..65535），绑定 `0.0.0.0` |
| `log_file` | `chatroom_server.log` | 日志文件，追加写入 |

| 环境变量 | 默认值 | 说明 |
| --- | --- | --- |
| `CHATROOM_IDLE_TIMEOUT_SEC` | `45` | 连接空闲超时秒数（无任何字节到达则断开），便于演示可调小 |

示例：

```bash
./build/bin/chatroom_server                 # 默认端口 9000
CHATROOM_IDLE_TIMEOUT_SEC=10 ./build/bin/chatroom_server 9000 logs/server.log
```

启动成功后日志出现 `server listening on port 9000`；按 `Ctrl+C`（SIGINT/SIGTERM）
会停止接收新连接、等待 worker 结束、关闭全部客户端 fd 后退出。

### 服务端模型

- **IO 主线程**：`accept4` 接入、非阻塞 `recv` 并按行拆包（半包缓存在连接槽）、
  刷新发送队列（`send` 非阻塞发送）、心跳超时扫描与连接回收。
- **业务线程池**（默认 4 个 worker）：从有界任务队列取完整报文，完成协议解析、
  JOIN/CHAT/LEAVE/PING 处理与广播组帧。
- **连接池**：定长 `slots[]` + 空闲栈；池锁保护分配/fd 反查，槽锁保护发送队列与昵称，
  槽位带代际计数防止 fd 复用后的旧任务误写。
- **流量控制**：任务队列满时主线程在 `not_full` 条件变量上背压等待；单连接发送队列
  积压上限 4 MB，超限时新帧会被丢弃；fd 耗尽（`EMFILE`）时临时摘除监听 fd 并定时恢复。
- **eventfd**：worker 入队后唤醒 epoll 发送，同时用于停止唤醒。

## 客户端

```bash
chatroom_client [host] [port] [nickname] [log_file]
```

| 参数 | 默认值 | 说明 |
| --- | --- | --- |
| `host` | `127.0.0.1` | 服务端地址，支持域名 / IPv4 / IPv6 |
| `port` | `9000` | 服务端端口 |
| `nickname` | `guest` | 昵称，随每条消息发送 |
| `log_file` | `chatroom_client.log` | 日志文件，追加写入 |

交互命令：

- 直接输入文本回车发送（进入房间自动发送 JOIN）；
- `/quit` 发送 LEAVE 后退出；
- 客户端每 10 秒发送一次 PING 保活，PING/PONG 不在界面显示。

示例：

```bash
./build/bin/chatroom_client 127.0.0.1 9000 alice
./build/bin/chatroom_client 127.0.0.1 9000 bob
```

### 多客户端联调

```bash
# 终端 1
./build/bin/chatroom_server 9000

# 终端 2
./build/bin/chatroom_client 127.0.0.1 9000 alice
# alice> hello everyone

# 终端 3
./build/bin/chatroom_client 127.0.0.1 9000 bob
```

## 日志

`common/log.h` 提供线程安全的 C 日志接口，服务端与客户端均已接入，
格式为 `[时间戳] [级别] [文件:行号] 消息`：

```c
chatroom_log_init("server.log", CHATROOM_LOG_LEVEL_INFO);
CHATROOM_LOG_INFO("listen on port %u", port);
CHATROOM_LOG_WARN("client %d disconnected", fd);
CHATROOM_LOG_ERROR("accept failed: %s", strerror(errno));
chatroom_log_shutdown();
```

## 协议

每条文本消息占一行：`type|sender|payload`，`|`、`\`、换行/回车会被转义。

| type | 含义 | 方向 |
| ---- | ---- | ---- |
| 1 | JOIN 加入房间 | C→S |
| 2 | LEAVE 离开房间 | C→S |
| 3 | CHAT 聊天内容 | C→S |
| 4 | SYSTEM 系统提示（加入/离开/超时/错误） | S→C |
| 5 | PING 心跳请求 | C→S |
| 6 | PONG 心跳响应 | S→C |

正文与昵称上限分别为 4096、63 字节；考虑转义膨胀，单行接收/发送缓冲约 8 KB。
服务端最多保持 64 个连接。
