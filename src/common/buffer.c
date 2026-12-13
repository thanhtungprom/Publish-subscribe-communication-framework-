#include "buffer.h"
#include <stdlib.h>
#include <string.h>

#define BUFFER_DEFAULT_INITIAL_CAPACITY 4096

byte_buffer_t *buffer_create(size_t initial_capacity) {
    if (initial_capacity == 0) {
        initial_capacity = BUFFER_DEFAULT_INITIAL_CAPACITY;
    }
    byte_buffer_t *buf = (byte_buffer_t *)malloc(sizeof(byte_buffer_t));
    if (!buf) return NULL;

    buf->data = (uint8_t *)malloc(initial_capacity);
    if (!buf->data) {
        free(buf);
        return NULL;
    }
    buf->capacity = initial_capacity;
    buf->read_pos = 0;
    buf->write_pos = 0;
    return buf;
}

void buffer_free(byte_buffer_t *buf) {
    if (!buf) return;
    if (buf->data) {
        free(buf->data);
        buf->data = NULL;
    }
    free(buf);
}

void buffer_reset(byte_buffer_t *buf) {
    if (!buf) return;
    buf->read_pos = 0;
    buf->write_pos = 0;
}

size_t buffer_readable_bytes(const byte_buffer_t *buf) {
    if (!buf) return 0;
    return buf->write_pos - buf->read_pos;
}

size_t buffer_writable_bytes(const byte_buffer_t *buf) {
    if (!buf) return 0;
    return buf->capacity - buf->write_pos;
}

const uint8_t *buffer_read_ptr(const byte_buffer_t *buf) {
    if (!buf) return NULL;
    return buf->data + buf->read_pos;
}

uint8_t *buffer_write_ptr(byte_buffer_t *buf) {
    if (!buf) return NULL;
    return buf->data + buf->write_pos;
}

void buffer_compact(byte_buffer_t *buf) {
    if (!buf) return;
    if (buf->read_pos == 0) return;

    size_t readable = buffer_readable_bytes(buf);
    if (readable > 0) {
        memmove(buf->data, buf->data + buf->read_pos, readable);
    }
    buf->read_pos = 0;
    buf->write_pos = readable;
}

bool buffer_ensure_writable(byte_buffer_t *buf, size_t len) {
    if (!buf) return false;

    if (buffer_writable_bytes(buf) >= len) {
        return true;
    }

    /* Try compacting first */
    buffer_compact(buf);
    if (buffer_writable_bytes(buf) >= len) {
        return true;
    }

    /* Expand capacity */
    size_t needed = buf->write_pos + len;
    size_t new_cap = buf->capacity * 2;
    while (new_cap < needed) {
        new_cap *= 2;
    }

    uint8_t *new_data = (uint8_t *)realloc(buf->data, new_cap);
    if (!new_data) return false;

    buf->data = new_data;
    buf->capacity = new_cap;
    return true;
}

bool buffer_append(byte_buffer_t *buf, const void *src, size_t len) {
    if (!buf || !src || len == 0) return false;

    if (!buffer_ensure_writable(buf, len)) {
        return false;
    }

    memcpy(buf->data + buf->write_pos, src, len);
    buf->write_pos += len;
    return true;
}

void buffer_commit_write(byte_buffer_t *buf, size_t len) {
    if (!buf) return;
    buf->write_pos += len;
    if (buf->write_pos > buf->capacity) {
        buf->write_pos = buf->capacity;
    }
}

void buffer_consume(byte_buffer_t *buf, size_t len) {
    if (!buf) return;
    if (len >= buffer_readable_bytes(buf)) {
        buffer_reset(buf);
    } else {
        buf->read_pos += len;
        /* Auto-compact if consumed large portion to avoid unbounded shifting */
        if (buf->read_pos >= 4096 && buf->read_pos > (buf->capacity / 2)) {
            buffer_compact(buf);
        }
    }
}
