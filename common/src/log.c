#include "common/log.h"

#include <pthread.h>
#include <stdarg.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <time.h>

/// 栈上格式化缓冲区大小，超出时改用堆分配
#define CHATROOM_LOG_STACK_BUFFER 512

static pthread_mutex_t g_mutex = PTHREAD_MUTEX_INITIALIZER;
static FILE *g_file = NULL;
static atomic_int g_level = CHATROOM_LOG_LEVEL_DEBUG;

const char *chatroom_log_level_name(chatroom_log_level level) {
    switch (level) {
    case CHATROOM_LOG_LEVEL_DEBUG:
        return "DEBUG";
    case CHATROOM_LOG_LEVEL_INFO:
        return "INFO";
    case CHATROOM_LOG_LEVEL_WARN:
        return "WARN";
    case CHATROOM_LOG_LEVEL_ERROR:
        return "ERROR";
    }
    return "UNKNOWN";
}

/// 生成 "YYYY-MM-DD HH:MM:SS.mmm"
static void format_timestamp(char *out, size_t cap) {
    struct timespec now;
    clock_gettime(CLOCK_REALTIME, &now);

    struct tm local;
    localtime_r(&now.tv_sec, &local);

    snprintf(out, cap, "%04d-%02d-%02d %02d:%02d:%02d.%03ld", local.tm_year + 1900,
             local.tm_mon + 1, local.tm_mday, local.tm_hour, local.tm_min, local.tm_sec,
             now.tv_nsec / 1000000L);
}

bool chatroom_log_init(const char *file_path, chatroom_log_level level) {
    if (file_path == NULL) {
        return false;
    }

    pthread_mutex_lock(&g_mutex);
    FILE *file = fopen(file_path, "a");
    if (file == NULL) {
        pthread_mutex_unlock(&g_mutex);
        return false;
    }
    if (g_file != NULL) {
        fclose(g_file);
    }
    g_file = file;
    atomic_store(&g_level, (int)level);
    pthread_mutex_unlock(&g_mutex);
    return true;
}

void chatroom_log_shutdown(void) {
    pthread_mutex_lock(&g_mutex);
    if (g_file != NULL) {
        fflush(g_file);
        fclose(g_file);
        g_file = NULL;
    }
    pthread_mutex_unlock(&g_mutex);
}

chatroom_log_level chatroom_log_level_get(void) {
    return (chatroom_log_level)atomic_load(&g_level);
}

void chatroom_log_level_set(chatroom_log_level level) { atomic_store(&g_level, (int)level); }

void chatroom_log_write(chatroom_log_level level, const char *file, int line, const char *format,
                        ...) {
    if (format == NULL || level < chatroom_log_level_get()) {
        return;
    }

    char stack_message[CHATROOM_LOG_STACK_BUFFER];
    char *message = stack_message;
    char *heap_message = NULL;

    va_list args;
    va_start(args, format);
    va_list probe;
    va_copy(probe, args);
    const int length = vsnprintf(stack_message, sizeof stack_message, format, probe);
    va_end(probe);
    if (length < 0) {
        va_end(args);
        return;
    }
    if ((size_t)length >= sizeof stack_message) {
        heap_message = malloc((size_t)length + 1);
        if (heap_message == NULL) {
            va_end(args);
            return;
        }
        vsnprintf(heap_message, (size_t)length + 1, format, args);
        message = heap_message;
    }
    va_end(args);

    // 仅保留文件名，避免日志行过长
    const char *slash = strrchr(file, '/');
    const char *backslash = strrchr(file, '\\');
    if (backslash != NULL && (slash == NULL || backslash > slash)) {
        slash = backslash;
    }
    const char *name = (slash != NULL) ? slash + 1 : file;

    char timestamp[32];
    format_timestamp(timestamp, sizeof timestamp);

    pthread_mutex_lock(&g_mutex);
    FILE *out = (g_file != NULL) ? g_file : stderr;
    fprintf(out, "[%s] [%s] [%s:%d] %s\n", timestamp, chatroom_log_level_name(level), name, line,
            message);
    fflush(out);
    pthread_mutex_unlock(&g_mutex);

    free(heap_message);
}
