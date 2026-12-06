"""
Binary protocol encoder/decoder matching include/protocol.h (12-byte fixed header).
"""

from __future__ import annotations

import struct
from dataclasses import dataclass
from enum import IntEnum

PROTOCOL_MAGIC = 0x5053
PROTOCOL_VERSION = 0x01
HEADER_FORMAT = "!HBBHHI"  # magic(u16), version(u8), msg_type(u8), topic_len(u16), status_code(u16), payload_len(u32)
HEADER_SIZE = 12
MAX_TOPIC_LEN = 256
MAX_PAYLOAD_LEN = 1024 * 1024  # 1MB


class MsgType(IntEnum):
    CONNECT = 0x01
    CONNACK = 0x02
    SUBSCRIBE = 0x03
    SUBACK = 0x04
    UNSUBSCRIBE = 0x05
    UNSUBACK = 0x06
    PUBLISH = 0x07
    DELIVER = 0x08
    LIST_TOPICS = 0x09
    TOPIC_LIST = 0x0A
    PING = 0x0B
    PONG = 0x0C
    DISCONNECT = 0x0D
    ERROR = 0x0E


class StatusCode(IntEnum):
    OK = 200
    CREATED = 201
    BAD_REQUEST = 400
    INVALID_MAGIC = 401
    INVALID_VERSION = 402
    TOPIC_NOT_FOUND = 404
    PAYLOAD_TOO_LARGE = 413
    SLOW_CONSUMER = 429
    SERVER_ERROR = 500


@dataclass
class Frame:
    msg_type: int
    status_code: int
    topic: str
    payload: bytes

    @property
    def msg_type_name(self) -> str:
        try:
            return MsgType(self.msg_type).name
        except ValueError:
            return f"UNKNOWN_0x{self.msg_type:02X}"

    @property
    def payload_text(self) -> str:
        return self.payload.decode("utf-8", errors="replace")


def pack_frame(
    msg_type: int,
    topic: str = "",
    status_code: int = StatusCode.OK,
    payload: bytes | str = b"",
) -> bytes:
    topic_bytes = topic.encode("utf-8") if topic else b""
    if len(topic_bytes) > MAX_TOPIC_LEN:
        raise ValueError(f"Topic length exceeds {MAX_TOPIC_LEN} bytes")

    payload_bytes = payload.encode("utf-8") if isinstance(payload, str) else payload
    if len(payload_bytes) > MAX_PAYLOAD_LEN:
        raise ValueError(f"Payload length exceeds {MAX_PAYLOAD_LEN} bytes")

    header = struct.pack(
        HEADER_FORMAT,
        PROTOCOL_MAGIC,
        PROTOCOL_VERSION,
        int(msg_type),
        len(topic_bytes),
        int(status_code),
        len(payload_bytes),
    )
    return header + topic_bytes + payload_bytes


def parse_header(raw_header: bytes) -> tuple[int, int, int, int, int, int]:
    if len(raw_header) != HEADER_SIZE:
        raise ValueError(f"Expected {HEADER_SIZE} header bytes, got {len(raw_header)}")
    magic, version, msg_type, topic_len, status_code, payload_len = struct.unpack(
        HEADER_FORMAT, raw_header
    )
    if magic != PROTOCOL_MAGIC:
        raise ValueError(f"Invalid magic: 0x{magic:04X}")
    if version != PROTOCOL_VERSION:
        raise ValueError(f"Unsupported protocol version: {version}")
    if topic_len > MAX_TOPIC_LEN:
        raise ValueError(f"Topic too long: {topic_len}")
    if payload_len > MAX_PAYLOAD_LEN:
        raise ValueError(f"Payload too large: {payload_len}")
    return magic, version, msg_type, topic_len, status_code, payload_len


def parse_topic_list(raw_text: str) -> list[dict[str, int | str]]:
    """
    Parse lines formatted by topic_manager.c:
    'Topic: <name> | Subscribers: <n> | Total Published: <m>'
    """
    topics: list[dict[str, int | str]] = []
    for line in raw_text.splitlines():
        line = line.strip()
        if not line:
            continue
        parts = [p.strip() for p in line.split("|")]
        if len(parts) == 3 and parts[0].startswith("Topic:"):
            try:
                name = parts[0].split("Topic:", 1)[1].strip()
                subs = int(parts[1].split("Subscribers:", 1)[1].strip())
                published = int(parts[2].split("Total Published:", 1)[1].strip())
                topics.append(
                    {
                        "name": name,
                        "subscribers": subs,
                        "total_published": published,
                    }
                )
            except (ValueError, IndexError):
                continue
    return topics
