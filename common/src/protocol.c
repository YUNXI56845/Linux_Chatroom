#include "common/protocol.h"

#include <stdio.h>
#include <string.h>

/// 把文本按规则转义后追加到 out[*pos]，始终为结尾 '\0' 预留 1 字节
static bool append_escaped(char *out, size_t cap, size_t *pos, const char *text) {
    for (const char *p = text; *p != '\0'; ++p) {
        const char *replacement = p;
        size_t replacement_len = 1;

        switch (*p) {
        case '\\':
            replacement = "\\\\";
            replacement_len = 2;
            break;
        case '|':
            replacement = "\\|";
            replacement_len = 2;
            break;
        case '\n':
            replacement = "\\n";
            replacement_len = 2;
            break;
        case '\r':
            replacement = "\\r";
            replacement_len = 2;
            break;
        default:
            break;
        }

        if (*pos + replacement_len + 1 > cap) {
            return false;
        }
        memcpy(out + *pos, replacement, replacement_len);
        *pos += replacement_len;
    }
    return true;
}

/// 从 line[*pos] 开始解码一个字段，遇到未转义的 '|' 或行尾停止
static bool decode_field(const char *line, size_t len, size_t *pos, char *out, size_t out_cap) {
    size_t written = 0;

    while (*pos < len) {
        char c = line[*pos];
        if (c == '\\') {
            if (*pos + 1 >= len) {
                return false;
            }
            const char next = line[*pos + 1];
            *pos += 2;
            if (next == 'n') {
                c = '\n';
            } else if (next == 'r') {
                c = '\r';
            } else {
                c = next;
            }
        } else if (c == '|') {
            break;
        } else {
            (*pos)++;
        }

        if (written + 1 >= out_cap) {
            return false;
        }
        out[written++] = c;
    }

    out[written] = '\0';
    return true;
}

int chatroom_message_serialize(const chatroom_message *msg, char *out, size_t cap) {
    if (msg == NULL || out == NULL || cap == 0) {
        return -1;
    }

    const int head = snprintf(out, cap, "%d|", (int)msg->type);
    if (head < 0 || (size_t)head >= cap) {
        return -1;
    }

    size_t pos = (size_t)head;
    if (!append_escaped(out, cap, &pos, msg->sender)) {
        return -1;
    }
    if (pos + 1 >= cap) {
        return -1;
    }
    out[pos++] = '|';
    if (!append_escaped(out, cap, &pos, msg->payload)) {
        return -1;
    }

    out[pos] = '\0';
    return (int)pos;
}

bool chatroom_message_deserialize(const char *line, chatroom_message *out) {
    if (line == NULL || out == NULL) {
        return false;
    }

    const size_t len = strlen(line);
    if (len == 0 || len > CHATROOM_MAX_LINE_LENGTH) {
        return false;
    }

    memset(out, 0, sizeof *out);

    // 解析消息类型，直到第一个 '|'
    size_t pos = 0;
    int type = 0;
    bool has_digit = false;
    while (pos < len && line[pos] != '|') {
        if (line[pos] < '0' || line[pos] > '9') {
            return false;
        }
        type = type * 10 + (line[pos] - '0');
        if (type > 99) {
            return false;
        }
        has_digit = true;
        pos++;
    }
    if (!has_digit || pos >= len || line[pos] != '|') {
        return false;
    }
    if (type < CHATROOM_MSG_JOIN || type > CHATROOM_MSG_PONG) {
        return false;
    }
    pos++;

    // sender 字段
    if (!decode_field(line, len, &pos, out->sender, sizeof out->sender)) {
        return false;
    }
    if (pos >= len || line[pos] != '|') {
        return false;
    }
    pos++;

    // payload 字段
    if (!decode_field(line, len, &pos, out->payload, sizeof out->payload)) {
        return false;
    }
    if (pos != len) {
        return false; // 存在多余字段
    }

    out->type = (chatroom_msg_type)type;
    return true;
}
