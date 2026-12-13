#include "protocol.h"
#include <arpa/inet.h>
#include <string.h>

void frame_header_init(frame_header_t *hdr, msg_type_t type, uint16_t topic_len, 
                       uint16_t status_code, uint32_t payload_len) {
    if (!hdr) return;
    hdr->magic = PROTOCOL_MAGIC;
    hdr->version = PROTOCOL_VERSION;
    hdr->msg_type = (uint8_t)type;
    hdr->topic_len = topic_len;
    hdr->status_code = status_code;
    hdr->payload_len = payload_len;
}

void frame_header_to_network(const frame_header_t *src, frame_header_t *dst) {
    if (!src || !dst) return;
    dst->magic = htons(src->magic);
    dst->version = src->version;
    dst->msg_type = src->msg_type;
    dst->topic_len = htons(src->topic_len);
    dst->status_code = htons(src->status_code);
    dst->payload_len = htonl(src->payload_len);
}

void frame_header_to_host(const frame_header_t *src, frame_header_t *dst) {
    if (!src || !dst) return;
    dst->magic = ntohs(src->magic);
    dst->version = src->version;
    dst->msg_type = src->msg_type;
    dst->topic_len = ntohs(src->topic_len);
    dst->status_code = ntohs(src->status_code);
    dst->payload_len = ntohl(src->payload_len);
}

bool frame_header_validate(const frame_header_t *hdr) {
    if (!hdr) return false;
    if (hdr->magic != PROTOCOL_MAGIC) return false;
    if (hdr->version != PROTOCOL_VERSION) return false;
    if (hdr->topic_len > MAX_TOPIC_LEN) return false;
    if (hdr->payload_len > MAX_PAYLOAD_LEN) return false;
    return true;
}

const char *msg_type_to_str(msg_type_t type) {
    switch (type) {
        case MSG_CONNECT:     return "CONNECT";
        case MSG_CONNACK:     return "CONNACK";
        case MSG_SUBSCRIBE:   return "SUBSCRIBE";
        case MSG_SUBACK:      return "SUBACK";
        case MSG_UNSUBSCRIBE: return "UNSUBSCRIBE";
        case MSG_UNSUBACK:    return "UNSUBACK";
        case MSG_PUBLISH:     return "PUBLISH";
        case MSG_DELIVER:     return "DELIVER";
        case MSG_LIST_TOPICS: return "LIST_TOPICS";
        case MSG_TOPIC_LIST:  return "TOPIC_LIST";
        case MSG_PING:        return "PING";
        case MSG_PONG:        return "PONG";
        case MSG_DISCONNECT:  return "DISCONNECT";
        case MSG_ERROR:       return "ERROR";
        default:              return "UNKNOWN";
    }
}

const char *status_code_to_str(status_code_t status) {
    switch (status) {
        case STATUS_OK:                return "200 OK";
        case STATUS_CREATED:           return "201 Created";
        case STATUS_BAD_REQUEST:       return "400 Bad Request";
        case STATUS_INVALID_MAGIC:     return "401 Invalid Magic";
        case STATUS_INVALID_VERSION:   return "402 Invalid Version";
        case STATUS_TOPIC_NOT_FOUND:   return "404 Topic Not Found";
        case STATUS_PAYLOAD_TOO_LARGE: return "413 Payload Too Large";
        case STATUS_SLOW_CONSUMER:     return "429 Slow Consumer / Dropped";
        case STATUS_SERVER_ERROR:      return "500 Server Error";
        default:                       return "Status Unknown";
    }
}
