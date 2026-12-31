#pragma once

#include <stdbool.h>

/// 日志级别，数值越大越严重
typedef enum {
    CHATROOM_LOG_LEVEL_DEBUG = 0,
    CHATROOM_LOG_LEVEL_INFO = 1,
    CHATROOM_LOG_LEVEL_WARN = 2,
    CHATROOM_LOG_LEVEL_ERROR = 3,
} chatroom_log_level;

/// 级别名称，如 "INFO"
const char *chatroom_log_level_name(chatroom_log_level level);

/// 初始化日志：以追加方式打开日志文件，成功返回 true。
bool chatroom_log_init(const char *file_path, chatroom_log_level level);

/// 关闭日志文件，之后日志回落到 stderr。
void chatroom_log_shutdown(void);

/// 读取 / 设置当前最低输出级别
chatroom_log_level chatroom_log_level_get(void);
void chatroom_log_level_set(chatroom_log_level level);

/// 底层写入接口（供宏使用），format 支持 printf 风格。
void chatroom_log_write(chatroom_log_level level, const char *file, int line,
                        const char *format, ...)
#if defined(__GNUC__) || defined(__clang__)
    __attribute__((format(printf, 4, 5)))
#endif
    ;

#define CHATROOM_LOG_DEBUG(...)                                                                   \
    chatroom_log_write(CHATROOM_LOG_LEVEL_DEBUG, __FILE__, __LINE__, __VA_ARGS__)
#define CHATROOM_LOG_INFO(...)                                                                    \
    chatroom_log_write(CHATROOM_LOG_LEVEL_INFO, __FILE__, __LINE__, __VA_ARGS__)
#define CHATROOM_LOG_WARN(...)                                                                    \
    chatroom_log_write(CHATROOM_LOG_LEVEL_WARN, __FILE__, __LINE__, __VA_ARGS__)
#define CHATROOM_LOG_ERROR(...)                                                                   \
    chatroom_log_write(CHATROOM_LOG_LEVEL_ERROR, __FILE__, __LINE__, __VA_ARGS__)
