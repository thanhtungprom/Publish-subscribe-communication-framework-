# -*- coding: utf-8 -*-
"""
Core binary protocol client, broker process controller, resilience test suite,
and benchmark runner for IT4062 Network Programming Project 16 (Pub/Sub Framework).

Uses Python standard library only so it runs cleanly on Windows, macOS, and Linux.
Wire format matches include/protocol.h (12-byte big-endian header, Magic 0x5053, v0x01).
"""

from collections import deque
import os
import re
import socket
import struct
import subprocess
import threading
import time
from typing import Callable, Deque, Dict, List, Optional, Tuple

MAGIC = 0x5053
VERSION = 0x01
MAX_TOPIC_LEN = 256
MAX_PAYLOAD_LEN = 1024 * 1024
FRAME_HEADER_SIZE = 12

# Message Types (include/protocol.h)
MSG_CONNECT = 0x01
MSG_CONNACK = 0x02
MSG_SUBSCRIBE = 0x03
MSG_SUBACK = 0x04
MSG_UNSUBSCRIBE = 0x05
MSG_UNSUBACK = 0x06
MSG_PUBLISH = 0x07
MSG_DELIVER = 0x08
MSG_LIST_TOPICS = 0x09
MSG_TOPIC_LIST = 0x0A
MSG_PING = 0x0B
MSG_PONG = 0x0C
MSG_DISCONNECT = 0x0D
MSG_ERROR = 0x0E

# Status Codes
STATUS_OK = 200
STATUS_CREATED = 201
STATUS_BAD_REQUEST = 400
STATUS_INVALID_MAGIC = 401
STATUS_INVALID_VERSION = 402
STATUS_TOPIC_NOT_FOUND = 404
STATUS_PAYLOAD_TOO_LARGE = 413
STATUS_SLOW_CONSUMER = 429
STATUS_SERVER_ERROR = 500

MSG_TYPE_NAMES: Dict[int, str] = {
    MSG_CONNECT: "CONNECT",
    MSG_CONNACK: "CONNACK",
    MSG_SUBSCRIBE: "SUBSCRIBE",
    MSG_SUBACK: "SUBACK",
    MSG_UNSUBSCRIBE: "UNSUBSCRIBE",
    MSG_UNSUBACK: "UNSUBACK",
    MSG_PUBLISH: "PUBLISH",
    MSG_DELIVER: "DELIVER",
    MSG_LIST_TOPICS: "LIST_TOPICS",
    MSG_TOPIC_LIST: "TOPIC_LIST",
    MSG_PING: "PING",
    MSG_PONG: "PONG",
    MSG_DISCONNECT: "DISCONNECT",
    MSG_ERROR: "ERROR",
}

STATUS_NAMES: Dict[int, str] = {
    STATUS_OK: "200 OK",
    STATUS_CREATED: "201 Created",
    STATUS_BAD_REQUEST: "400 Bad Request",
    STATUS_INVALID_MAGIC: "401 Invalid Magic",
    STATUS_INVALID_VERSION: "402 Invalid Version",
    STATUS_TOPIC_NOT_FOUND: "404 Topic Not Found",
    STATUS_PAYLOAD_TOO_LARGE: "413 Payload Too Large",
    STATUS_SLOW_CONSUMER: "429 Slow Consumer",
    STATUS_SERVER_ERROR: "500 Server Error",
}

TOPIC_LINE_RE = re.compile(
    r"^Topic:\s*(?P<topic>.+?)\s*\|\s*Subscribers:\s*(?P<subs>\d+)\s*\|\s*Total Published:\s*(?P<pubs>\d+)\s*$"
)


def now_hms() -> str:
    return time.strftime("%H:%M:%S")


def format_hex_dump(raw: bytes, max_bytes: int = 96) -> str:
    """Format wire bytes as readable hex + ASCII preview for protocol inspection."""
    shown = raw[:max_bytes]
    hex_str = " ".join(f"{b:02X}" for b in shown)
    if len(raw) > max_bytes:
        hex_str += f" ... (+{len(raw) - max_bytes} bytes)"
    hdr_hex = " ".join(f"{b:02X}" for b in raw[:FRAME_HEADER_SIZE])
    return f"Header(12B): [{hdr_hex}] | Full({len(raw)}B): {hex_str}"


def pack_frame(msg_type: int, topic: str = "", payload: bytes | str = b"", status: int = STATUS_OK) -> bytes:
    """Serialize a complete wire frame matching frame_header_init + frame_header_to_network."""
    top_bytes = topic.encode("utf-8") if topic else b""
    if len(top_bytes) > MAX_TOPIC_LEN:
        raise ValueError(f"Topic exceeds MAX_TOPIC_LEN ({MAX_TOPIC_LEN} bytes)")
    pay_bytes = payload.encode("utf-8") if isinstance(payload, str) else (payload or b"")
    if len(pay_bytes) > MAX_PAYLOAD_LEN:
        raise ValueError(f"Payload exceeds MAX_PAYLOAD_LEN ({MAX_PAYLOAD_LEN} bytes)")
    hdr = struct.pack("!HBBHHI", MAGIC, VERSION, msg_type, len(top_bytes), status, len(pay_bytes))
    return hdr + top_bytes + pay_bytes


def recv_exact(sock: socket.socket, count: int) -> Optional[bytes]:
    """Read exact byte count from TCP stream (handles TCP fragmentation)."""
    buf = bytearray()
    while len(buf) < count:
        chunk = sock.recv(count - len(buf))
        if not chunk:
            return None
        buf.extend(chunk)
    return bytes(buf)


def recv_frame(sock: socket.socket) -> Tuple[Optional[int], Optional[int], str, bytes, bytes]:
    """
    Read one complete frame from TCP socket.
    Returns (msg_type, status_code, topic_str, payload_bytes, raw_frame_bytes).
    Returns (None, None, "", b"", b"") on EOF.
    """
    hdr_raw = recv_exact(sock, FRAME_HEADER_SIZE)
    if not hdr_raw:
        return None, None, "", b"", b""
    magic, ver, mtype, top_len, status, pay_len = struct.unpack("!HBBHHI", hdr_raw)
    if magic != MAGIC or ver != VERSION:
        raise ValueError(f"Invalid header magic=0x{magic:04X}, ver={ver}")
    if top_len > MAX_TOPIC_LEN or pay_len > MAX_PAYLOAD_LEN:
        raise ValueError(f"Frame length out of bounds: topic={top_len}, payload={pay_len}")
    top_raw = recv_exact(sock, top_len) if top_len > 0 else b""
    if top_raw is None:
        return None, None, "", b"", b""
    pay_raw = recv_exact(sock, pay_len) if pay_len > 0 else b""
    if pay_raw is None:
        return None, None, "", b"", b""
    topic_str = top_raw.decode("utf-8", errors="replace") if top_raw else ""
    return mtype, status, topic_str, pay_raw, (hdr_raw + top_raw + pay_raw)


def parse_topic_list(text: str) -> List[Dict[str, object]]:
    """Parse server MSG_TOPIC_LIST text produced by topic_format_list()."""
    items: List[Dict[str, object]] = []
    for line in (text or "").splitlines():
        line = line.strip()
        if not line:
            continue
        m = TOPIC_LINE_RE.match(line)
        if m:
            items.append({
                "topic": m.group("topic"),
                "subscribers": int(m.group("subs")),
                "published": int(m.group("pubs")),
            })
        else:
            items.append({"topic": line, "subscribers": 0, "published": 0})
    return items


class PubSubSession:
    """
    Thread-safe Pub/Sub client session supporting:
    - Control / Publisher mode (synchronous request/ACK via send_and_wait)
    - Subscriber stream mode (background listener thread with optional slow-consumer delay_ms & rcvbuf)
    """

    def __init__(
        self,
        role_name: str,
        is_subscriber: bool = False,
        max_logs: int = 300,
    ):
        self.role_name = role_name
        self.is_subscriber = is_subscriber
        self._lock = threading.RLock()
        self._io_lock = threading.Lock()
        self._sock: Optional[socket.socket] = None
        self._listener_thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()

        self.connected = False
        self.host = "127.0.0.1"
        self.port = 9000
        self.client_id = ""
        self.delay_ms = 0
        self.rcvbuf_bytes = 0
        self.topics: List[str] = []

        self.msgs_sent = 0
        self.msgs_received = 0
        self.bytes_received = 0
        self.estimated_drops = 0
        self.last_ack = ""
        self.last_error = ""
        self.last_rtt_ms: Optional[float] = None
        self.last_hex_frame = ""
        self.last_seq_by_topic: Dict[str, int] = {}

        self.logs: Deque[Dict[str, object]] = deque(maxlen=max_logs)
        self._event_id = 0
        self._pending_ack_queue: Deque[Tuple[int, int, str, bytes, bytes]] = deque()
        self._ack_cv = threading.Condition()

    def _append_log(self, level: str, message: str, topic: str = "", raw_len: int = 0) -> None:
        with self._lock:
            self._event_id += 1
            self.logs.append({
                "id": self._event_id,
                "time": now_hms(),
                "level": level,
                "topic": topic,
                "bytes": raw_len,
                "message": message,
            })

    def set_delay_ms(self, delay_ms: int) -> None:
        with self._lock:
            self.delay_ms = max(0, int(delay_ms))

    def connect(
        self,
        host: str,
        port: int,
        client_id: str,
        delay_ms: int = 0,
        rcvbuf_bytes: int = 0,
        timeout: float = 5.0,
    ) -> Tuple[bool, str]:
        self.disconnect()
        host = (host or "127.0.0.1").strip()
        port = int(port)
        client_id = (client_id or self.role_name).strip()[:63]

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(timeout)
        try:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        except OSError:
            pass
        if rcvbuf_bytes and int(rcvbuf_bytes) > 0:
            try:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, int(rcvbuf_bytes))
            except OSError:
                pass

        try:
            sock.connect((host, port))
            frame = pack_frame(MSG_CONNECT, "", client_id)
            sock.sendall(frame)
            mtype, status, topic, payload, raw = recv_frame(sock)
            if mtype != MSG_CONNACK:
                raise RuntimeError(f"Expected CONNACK, got {MSG_TYPE_NAMES.get(mtype or 0, mtype)}")
        except Exception as exc:
            try:
                sock.close()
            except OSError:
                pass
            with self._lock:
                self.last_error = str(exc)
            self._append_log("ERROR", f"Kết nối {host}:{port} thất bại: {exc}")
            return False, str(exc)

        ack_text = payload.decode("utf-8", errors="replace")
        with self._lock:
            self._sock = sock
            self.connected = True
            self.host = host
            self.port = port
            self.client_id = client_id
            self.delay_ms = max(0, int(delay_ms))
            self.rcvbuf_bytes = max(0, int(rcvbuf_bytes))
            self.topics = []
            self.last_error = ""
            self.last_ack = ack_text
            self.last_hex_frame = format_hex_dump(frame)
            self.msgs_sent = 0
            self.msgs_received = 0
            self.bytes_received = 0
            self.estimated_drops = 0
            self.last_seq_by_topic.clear()
            self._pending_ack_queue.clear()
            self._stop_event.clear()

        self._append_log("INFO", f"Đã kết nối {host}:{port} với ID '{client_id}' -> {ack_text}", raw_len=len(raw))

        if self.is_subscriber:
            self._sock.settimeout(0.5)
            self._listener_thread = threading.Thread(
                target=self._subscriber_loop,
                name=f"SubListener-{self.role_name}",
                daemon=True,
            )
            self._listener_thread.start()

        return True, ack_text

    def disconnect(self) -> None:
        self._stop_event.set()
        sock = None
        with self._lock:
            sock = self._sock
            was_connected = self.connected
            self._sock = None
            self.connected = False
            self.topics = []

        if sock is not None:
            try:
                if was_connected:
                    sock.sendall(pack_frame(MSG_DISCONNECT, "", b""))
            except OSError:
                pass
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

        th = self._listener_thread
        if th is not None and th.is_alive() and threading.current_thread() != th:
            th.join(timeout=1.5)
        self._listener_thread = None

        with self._ack_cv:
            self._ack_cv.notify_all()

        if was_connected:
            self._append_log("WARN", "Đã ngắt kết nối khỏi Broker.")

    def _subscriber_loop(self) -> None:
        while not self._stop_event.is_set():
            with self._lock:
                sock = self._sock
            if sock is None:
                break

            try:
                mtype, status, topic, payload, raw = recv_frame(sock)
            except socket.timeout:
                continue
            except Exception as exc:
                if not self._stop_event.is_set():
                    with self._lock:
                        self.connected = False
                        self.last_error = str(exc)
                    self._append_log("ERROR", f"Mất kết nối từ Server: {exc}")
                break

            if mtype is None:
                if not self._stop_event.is_set():
                    with self._lock:
                        self.connected = False
                    self._append_log("WARN", "Server đã đóng kết nối TCP.")
                break

            if mtype in (MSG_CONNACK, MSG_SUBACK, MSG_UNSUBACK, MSG_PONG, MSG_TOPIC_LIST):
                with self._ack_cv:
                    self._pending_ack_queue.append((mtype, status or 0, topic, payload, raw))
                    self._ack_cv.notify_all()
                text = payload.decode("utf-8", errors="replace")
                self._append_log(
                    "ACK",
                    f"[{MSG_TYPE_NAMES.get(mtype, mtype)}] ({STATUS_NAMES.get(status or 0, status)}) {text}",
                    topic=topic,
                    raw_len=len(raw),
                )
            elif mtype == MSG_DELIVER:
                text = payload.decode("utf-8", errors="replace")
                with self._lock:
                    self.msgs_received += 1
                    self.bytes_received += len(payload)
                    self.last_hex_frame = format_hex_dump(raw)
                    seq_match = re.search(r"\[seq=(\d+)\]", text)
                    if seq_match:
                        seq_num = int(seq_match.group(1))
                        prev_seq = self.last_seq_by_topic.get(topic)
                        if prev_seq is not None and seq_num > prev_seq + 1:
                            self.estimated_drops += (seq_num - prev_seq - 1)
                        self.last_seq_by_topic[topic] = seq_num
                    idx = self.msgs_received
                    delay = self.delay_ms
                self._append_log("DATA", f"#{idx} | {text}", topic=topic, raw_len=len(payload))
                if delay > 0:
                    # Simulate slow consumer processing pause after reading each message
                    end_t = time.monotonic() + (delay / 1000.0)
                    while not self._stop_event.is_set():
                        rem = end_t - time.monotonic()
                        if rem <= 0:
                            break
                        time.sleep(min(rem, 0.05))
            elif mtype == MSG_ERROR:
                text = payload.decode("utf-8", errors="replace")
                with self._lock:
                    self.last_error = text
                self._append_log("ERROR", f"[SERVER ERROR {status}] {text}", topic=topic, raw_len=len(raw))

    def _wait_sub_ack(self, expected_types: Tuple[int, ...], timeout: float = 3.0) -> Optional[Tuple[int, int, str, bytes, bytes]]:
        deadline = time.monotonic() + timeout
        with self._ack_cv:
            while not self._stop_event.is_set() and self.connected:
                for i, item in enumerate(self._pending_ack_queue):
                    if item[0] in expected_types:
                        del self._pending_ack_queue[i]
                        return item
                rem = deadline - time.monotonic()
                if rem <= 0:
                    return None
                self._ack_cv.wait(timeout=rem)
        return None

    def rename(self, new_client_id: str, timeout: float = 3.0) -> Tuple[bool, str]:
        """Update client_id live by re-sending MSG_CONNECT without disconnecting."""
        new_id = (new_client_id or "").strip()[:63]
        if not new_id:
            return False, "Tên không được để trống."
        frame = pack_frame(MSG_CONNECT, "", new_id)
        with self._io_lock:
            with self._lock:
                sock = self._sock
                self.last_hex_frame = format_hex_dump(frame)
            if not sock or not self.connected:
                return False, "Chưa kết nối tới Broker."
            try:
                sock.sendall(frame)
                if not self.is_subscriber:
                    sock.settimeout(timeout)
                    mtype, status, _, payload, _ = recv_frame(sock)
                    if mtype != MSG_CONNACK or status != STATUS_OK:
                        return False, payload.decode("utf-8", errors="replace")
            except Exception as exc:
                return False, str(exc)

        if self.is_subscriber:
            ack = self._wait_sub_ack((MSG_CONNACK,), timeout=timeout)
            if ack is not None and ack[1] != STATUS_OK:
                return False, ack[3].decode("utf-8", errors="replace")

        with self._lock:
            self.client_id = new_id
        self._append_log("INFO", f"Đã đổi tên Client ID thành '{new_id}' (không ngắt kết nối).")
        return True, f"Đã đổi tên thành '{new_id}'!"

    def subscribe(self, topic: str) -> Tuple[bool, str]:
        topic = (topic or "").strip()
        if not topic:
            return False, "Topic không được để trống."
        frame = pack_frame(MSG_SUBSCRIBE, topic, b"")
        with self._io_lock:
            with self._lock:
                sock = self._sock
                self.last_hex_frame = format_hex_dump(frame)
            if not sock or not self.connected:
                return False, "Chưa kết nối tới Broker."
            try:
                sock.sendall(frame)
            except OSError as exc:
                return False, str(exc)

        if self.is_subscriber:
            ack = self._wait_sub_ack((MSG_SUBACK,), timeout=3.0)
            if ack is None:
                with self._lock:
                    if topic not in self.topics:
                        self.topics.append(topic)
                return True, f"Đã gửi SUBSCRIBE '{topic}' (đang xử lý qua Slow Delay)"
            _, status, _, payload, _ = ack
            msg = payload.decode("utf-8", errors="replace")
            if status == STATUS_OK:
                with self._lock:
                    if topic not in self.topics:
                        self.topics.append(topic)
                return True, msg
            return False, msg

        return True, "Sent SUBSCRIBE"

    def unsubscribe(self, topic: str) -> Tuple[bool, str]:
        topic = (topic or "").strip()
        if not topic:
            return False, "Topic không được để trống."
        frame = pack_frame(MSG_UNSUBSCRIBE, topic, b"")
        with self._io_lock:
            with self._lock:
                sock = self._sock
                self.last_hex_frame = format_hex_dump(frame)
            if not sock or not self.connected:
                return False, "Chưa kết nối tới Broker."
            try:
                sock.sendall(frame)
            except OSError as exc:
                return False, str(exc)

        with self._lock:
            if topic in self.topics:
                self.topics.remove(topic)
        if self.is_subscriber:
            ack = self._wait_sub_ack((MSG_UNSUBACK,), timeout=2.0)
            if ack is not None:
                return ack[1] == STATUS_OK, ack[3].decode("utf-8", errors="replace")
        return True, f"Đã hủy theo dõi '{topic}'"

    def publish(self, topic: str, payload: str, timeout: float = 5.0) -> Tuple[bool, str, bytes]:
        """Publish one message from control/publisher session and read DELIVER ACK."""
        topic = (topic or "").strip()
        if not topic:
            return False, "Topic không được để trống.", b""
        frame = pack_frame(MSG_PUBLISH, topic, payload)
        with self._io_lock:
            with self._lock:
                sock = self._sock
                self.last_hex_frame = format_hex_dump(frame)
            if not sock or not self.connected:
                return False, "Publisher chưa kết nối Broker.", frame
            try:
                sock.settimeout(timeout)
                sock.sendall(frame)
                mtype, status, _, resp_payload, _ = recv_frame(sock)
            except Exception as exc:
                with self._lock:
                    self.connected = False
                    self.last_error = str(exc)
                self._append_log("ERROR", f"Lỗi gửi Publish: {exc}", topic=topic)
                return False, str(exc), frame

        resp_text = resp_payload.decode("utf-8", errors="replace")
        ok = (mtype == MSG_DELIVER and status == STATUS_OK)
        with self._lock:
            if ok:
                self.msgs_sent += 1
                self.last_ack = resp_text
            else:
                self.last_error = resp_text
        self._append_log("PUB" if ok else "ERROR", f"[{topic}] {payload[:80]} -> {resp_text}", topic=topic, raw_len=len(frame))
        return ok, resp_text, frame

    def ping(self) -> Tuple[bool, float, str]:
        """Send MSG_PING from control/publisher connection and measure RTT in ms."""
        frame = pack_frame(MSG_PING, "", b"")
        t0 = time.perf_counter()
        with self._io_lock:
            with self._lock:
                sock = self._sock
                self.last_hex_frame = format_hex_dump(frame)
            if not sock or not self.connected:
                return False, 0.0, "Chưa kết nối Broker."
            try:
                sock.settimeout(3.0)
                sock.sendall(frame)
                mtype, status, _, payload, _ = recv_frame(sock)
                rtt_ms = (time.perf_counter() - t0) * 1000.0
            except Exception as exc:
                return False, 0.0, str(exc)

        text = payload.decode("utf-8", errors="replace")
        if mtype == MSG_PONG and status == STATUS_OK:
            with self._lock:
                self.last_rtt_ms = round(rtt_ms, 2)
            self._append_log("INFO", f"PING -> PONG ({rtt_ms:.2f} ms)")
            return True, rtt_ms, text
        return False, 0.0, text

    def list_topics(self) -> Tuple[bool, List[Dict[str, object]], str]:
        """Request active topics list from server."""
        frame = pack_frame(MSG_LIST_TOPICS, "", b"")
        with self._io_lock:
            with self._lock:
                sock = self._sock
                self.last_hex_frame = format_hex_dump(frame)
            if not sock or not self.connected:
                return False, [], "Chưa kết nối Broker."
            try:
                sock.settimeout(3.0)
                sock.sendall(frame)
                mtype, status, _, payload, _ = recv_frame(sock)
            except Exception as exc:
                return False, [], str(exc)

        text = payload.decode("utf-8", errors="replace")
        if mtype == MSG_TOPIC_LIST:
            parsed = parse_topic_list(text)
            return True, parsed, text
        return False, [], text

    def snapshot(self) -> Dict[str, object]:
        with self._lock:
            return {
                "role": self.role_name,
                "connected": self.connected,
                "host": self.host,
                "port": self.port,
                "client_id": self.client_id,
                "delay_ms": self.delay_ms,
                "rcvbuf_bytes": self.rcvbuf_bytes,
                "topics": list(self.topics),
                "msgs_sent": self.msgs_sent,
                "msgs_received": self.msgs_received,
                "bytes_received": self.bytes_received,
                "estimated_drops": self.estimated_drops,
                "last_ack": self.last_ack,
                "last_error": self.last_error,
                "last_rtt_ms": self.last_rtt_ms,
                "last_hex_frame": self.last_hex_frame,
                "logs": list(self.logs),
            }


def _probe_malformed_rejection(host: str, port: int, packet: bytes, name: str, default_detail: str) -> Dict[str, object]:
    """Send a malformed packet and verify the broker rejects/closes rather than hanging."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(3.0)
    try:
        sock.connect((host, port))
        sock.sendall(packet)
        try:
            resp = sock.recv(1024)
        except (ConnectionResetError, BrokenPipeError):
            return {"name": name, "passed": True, "detail": f"{default_detail} (Server đã ngắt kết nối ngay lập tức)."}
        if len(resp) >= FRAME_HEADER_SIZE:
            _, _, mtype, _, status, _ = struct.unpack("!HBBHHI", resp[:FRAME_HEADER_SIZE])
            return {
                "name": name,
                "passed": True,
                "detail": f"Server trả mã {STATUS_NAMES.get(status, status)} ({MSG_TYPE_NAMES.get(mtype, mtype)}) và đóng socket.",
            }
        return {"name": name, "passed": True, "detail": f"{default_detail} (Server đóng kết nối an toàn)."}
    except Exception as exc:
        return {"name": name, "passed": False, "detail": str(exc)}
    finally:
        try:
            sock.close()
        except OSError:
            pass


def run_resilience_checks(host: str, port: int) -> List[Dict[str, object]]:
    """
    Run the 4 malformed input & resilience checks from tests/test_malformed.py
    against any reachable broker and return structured results for GUI display.
    """
    port = int(port)
    bad_hdr = struct.pack("!HBBHHI", 0xDEAD, VERSION, MSG_CONNECT, 0, STATUS_OK, 4) + b"test"
    giant_hdr = struct.pack("!HBBHHI", MAGIC, VERSION, MSG_PUBLISH, 4, STATUS_OK, 50 * 1024 * 1024) + b"test"
    results: List[Dict[str, object]] = [
        _probe_malformed_rejection(host, port, bad_hdr, "1. Invalid Magic (0xDEAD)", "Server từ chối Magic sai 0xDEAD"),
        _probe_malformed_rejection(host, port, giant_hdr, "2. Oversized Payload (50 MB Header)", "Server chặn gói tin quá khổ (> 1 MB)"),
    ]

    # 3. Abrupt TCP RST
    s3 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s3.settimeout(3.0)
    try:
        s3.connect((host, port))
        s3.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        s3.sendall(b"partial-garba")
        results.append({
            "name": "3. Abrupt TCP RST (Ngắt đột ngột giữa khung)",
            "passed": True,
            "detail": "Đã gửi 13 byte rác + TCP RST. Chuyển sang bước 4 kiểm tra Server...",
        })
    except Exception as exc:
        results.append({"name": "3. Abrupt TCP RST (Ngắt đột ngột giữa khung)", "passed": False, "detail": str(exc)})
    finally:
        try:
            s3.close()
        except OSError:
            pass

    # 4. Health check legitimate client
    time.sleep(0.25)
    s4 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s4.settimeout(3.0)
    try:
        s4.connect((host, port))
        s4.sendall(pack_frame(MSG_CONNECT, "", "gui_resilience_verifier"))
        mtype4, status4, _, pay4, _ = recv_frame(s4)
        s4.sendall(pack_frame(MSG_DISCONNECT, "", b""))
        ok4 = (mtype4 == MSG_CONNACK and status4 == STATUS_OK)
        results.append({
            "name": "4. Legitimate Client Health Check",
            "passed": ok4,
            "detail": f"Server sống khỏe & phục vụ bình thường: {pay4.decode('utf-8', errors='replace')}",
        })
    except Exception as exc:
        results.append({"name": "4. Legitimate Client Health Check", "passed": False, "detail": str(exc)})
    finally:
        try:
            s4.close()
        except OSError:
            pass

    return results


class BenchmarkRunner:
    """Concurrent multi-bot Load / Fan-out benchmark controller with live GUI progress."""

    def __init__(self):
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self.state: Dict[str, object] = {
            "running": False,
            "phase": "Sẵn sàng",
            "host": "127.0.0.1",
            "port": 9000,
            "topic": "bench/gui",
            "subs": 20,
            "pubs": 5,
            "msgs_per_pub": 100,
            "pub_delay_ms": 0,
            "payload_size": 64,
            "connected_subs": 0,
            "connected_pubs": 0,
            "published": 0,
            "expected_publishes": 0,
            "delivered": 0,
            "expected_deliveries": 0,
            "errors": 0,
            "elapsed_sec": 0.0,
            "pub_rate": 0.0,
            "deliv_rate": 0.0,
            "bandwidth_mb_s": 0.0,
            "delivery_pct": 0.0,
            "summary": "",
        }

    def start(
        self,
        host: str,
        port: int,
        topic: str = "bench/gui",
        subs: int = 20,
        pubs: int = 5,
        msgs_per_pub: int = 100,
        pub_delay_ms: int = 0,
        payload_size: int = 64,
    ) -> Tuple[bool, str]:
        with self._lock:
            if self.state["running"]:
                return False, "Benchmark đang chạy rồi."
            subs = max(1, min(300, int(subs)))
            pubs = max(1, min(150, int(pubs)))
            msgs_per_pub = max(1, min(5000, int(msgs_per_pub)))
            pub_delay_ms = max(0, min(1000, int(pub_delay_ms)))
            payload_size = max(16, min(65536, int(payload_size)))
            topic = (topic or "bench/gui").strip()[:120]

            self._stop_event.clear()
            self.state.update({
                "running": True,
                "phase": f"Đang kết nối {subs} Subscribers & {pubs} Publishers...",
                "host": host,
                "port": int(port),
                "topic": topic,
                "subs": subs,
                "pubs": pubs,
                "msgs_per_pub": msgs_per_pub,
                "pub_delay_ms": pub_delay_ms,
                "payload_size": payload_size,
                "connected_subs": 0,
                "connected_pubs": 0,
                "published": 0,
                "expected_publishes": pubs * msgs_per_pub,
                "delivered": 0,
                "expected_deliveries": pubs * msgs_per_pub * subs,
                "errors": 0,
                "elapsed_sec": 0.0,
                "pub_rate": 0.0,
                "deliv_rate": 0.0,
                "bandwidth_mb_s": 0.0,
                "delivery_pct": 0.0,
                "summary": "",
            })

            self._thread = threading.Thread(
                target=self._run_worker,
                args=(host, int(port), topic, subs, pubs, msgs_per_pub, pub_delay_ms, payload_size),
                daemon=True,
            )
            self._thread.start()
            return True, "Đã khởi chạy Benchmark."

    def stop(self) -> None:
        self._stop_event.set()

    def snapshot(self) -> Dict[str, object]:
        with self._lock:
            return dict(self.state)

    def _run_worker(
        self,
        host: str,
        port: int,
        topic: str,
        subs: int,
        pubs: int,
        msgs_per_pub: int,
        pub_delay_ms: int,
        payload_size: int,
    ) -> None:
        sub_ready_barrier = threading.Barrier(subs + 1)
        start_fire_event = threading.Event()
        sub_done_event = threading.Event()
        sub_threads: List[threading.Thread] = []
        pub_threads: List[threading.Thread] = []

        frame_wire_bytes = FRAME_HEADER_SIZE + len(topic.encode("utf-8")) + payload_size

        def sub_worker(idx: int) -> None:
            sock = None
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(5.0)
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                sock.connect((host, port))
                sock.sendall(pack_frame(MSG_CONNECT, "", f"gui_sub_{idx}"))
                recv_frame(sock)
                sock.sendall(pack_frame(MSG_SUBSCRIBE, topic, b""))
                recv_frame(sock)
                with self._lock:
                    self.state["connected_subs"] += 1
            except Exception:
                with self._lock:
                    self.state["errors"] += 1
                try:
                    sub_ready_barrier.wait(timeout=3.0)
                except Exception:
                    pass
                if sock:
                    try:
                        sock.close()
                    except OSError:
                        pass
                return

            try:
                sub_ready_barrier.wait(timeout=15.0)
            except Exception:
                pass

            sock.settimeout(0.3)
            local_batch = 0
            while not self._stop_event.is_set() and not sub_done_event.is_set():
                try:
                    mtype, _, _, _, _ = recv_frame(sock)
                    if mtype is None:
                        break
                    if mtype == MSG_DELIVER:
                        local_batch += 1
                        if local_batch >= 10:
                            with self._lock:
                                self.state["delivered"] += local_batch
                            local_batch = 0
                except socket.timeout:
                    if local_batch > 0:
                        with self._lock:
                            self.state["delivered"] += local_batch
                        local_batch = 0
                    continue
                except Exception:
                    with self._lock:
                        self.state["errors"] += 1
                    break

            if local_batch > 0:
                with self._lock:
                    self.state["delivered"] += local_batch

            try:
                sock.sendall(pack_frame(MSG_DISCONNECT, "", b""))
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

        for i in range(1, subs + 1):
            t = threading.Thread(target=sub_worker, args=(i,), daemon=True)
            sub_threads.append(t)
            t.start()

        try:
            sub_ready_barrier.wait(timeout=15.0)
        except Exception:
            pass

        payload_pad = ("X" * max(0, payload_size - 14))
        pub_barrier = threading.Barrier(pubs + 1)

        def pub_worker(idx: int) -> None:
            sock = None
            try:
                sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
                sock.settimeout(5.0)
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                sock.connect((host, port))
                sock.sendall(pack_frame(MSG_CONNECT, "", f"gui_pub_{idx}"))
                recv_frame(sock)
                with self._lock:
                    self.state["connected_pubs"] += 1
            except Exception:
                with self._lock:
                    self.state["errors"] += 1
                try:
                    pub_barrier.wait(timeout=3.0)
                except Exception:
                    pass
                if sock:
                    try:
                        sock.close()
                    except OSError:
                        pass
                return

            try:
                pub_barrier.wait(timeout=15.0)
            except Exception:
                pass

            start_fire_event.wait(timeout=15.0)
            for m in range(1, msgs_per_pub + 1):
                if self._stop_event.is_set():
                    break
                body = f"P{idx:03d}#{m:05d}:{payload_pad}"[:payload_size]
                try:
                    sock.sendall(pack_frame(MSG_PUBLISH, topic, body))
                    mtype, status, _, _, _ = recv_frame(sock)
                    if mtype == MSG_DELIVER and status == STATUS_OK:
                        with self._lock:
                            self.state["published"] += 1
                    else:
                        with self._lock:
                            self.state["errors"] += 1
                except Exception:
                    with self._lock:
                        self.state["errors"] += 1
                    break
                if pub_delay_ms > 0:
                    time.sleep(pub_delay_ms / 1000.0)

            try:
                sock.sendall(pack_frame(MSG_DISCONNECT, "", b""))
            except OSError:
                pass
            try:
                sock.close()
            except OSError:
                pass

        for j in range(1, pubs + 1):
            t = threading.Thread(target=pub_worker, args=(j,), daemon=True)
            pub_threads.append(t)
            t.start()

        try:
            pub_barrier.wait(timeout=15.0)
        except Exception:
            pass

        with self._lock:
            self.state["phase"] = "Đang đồng loạt bắn tải (Fan-out)..."

        t0 = time.perf_counter()
        start_fire_event.set()

        # Live stats updater while publishers run
        while any(t.is_alive() for t in pub_threads):
            if self._stop_event.is_set():
                break
            elapsed = max(0.001, time.perf_counter() - t0)
            with self._lock:
                pub_n = self.state["published"]
                deliv_n = self.state["delivered"]
                exp_deliv = max(1, self.state["expected_deliveries"])
                self.state["elapsed_sec"] = round(elapsed, 2)
                self.state["pub_rate"] = round(pub_n / elapsed, 1)
                self.state["deliv_rate"] = round(deliv_n / elapsed, 1)
                self.state["bandwidth_mb_s"] = round((deliv_n * frame_wire_bytes) / (1024 * 1024 * elapsed), 2)
                self.state["delivery_pct"] = round((deliv_n / exp_deliv) * 100.0, 2)
            time.sleep(0.15)

        for t in pub_threads:
            t.join(timeout=2.0)

        if not self._stop_event.is_set():
            with self._lock:
                self.state["phase"] = "Đang rút cạn hàng đợi từ Broker..."
            # Wait briefly until subscribers drain remaining frames or timeout
            drain_deadline = time.monotonic() + 1.2
            while time.monotonic() < drain_deadline:
                with self._lock:
                    if self.state["delivered"] >= self.state["expected_deliveries"]:
                        break
                time.sleep(0.1)

        sub_done_event.set()
        for t in sub_threads:
            t.join(timeout=2.0)

        elapsed = max(0.001, time.perf_counter() - t0)
        with self._lock:
            pub_n = self.state["published"]
            deliv_n = self.state["delivered"]
            exp_pub = self.state["expected_publishes"]
            exp_deliv = max(1, self.state["expected_deliveries"])
            pct = (deliv_n / exp_deliv) * 100.0
            self.state["elapsed_sec"] = round(elapsed, 3)
            self.state["pub_rate"] = round(pub_n / elapsed, 1)
            self.state["deliv_rate"] = round(deliv_n / elapsed, 1)
            self.state["bandwidth_mb_s"] = round((deliv_n * frame_wire_bytes) / (1024 * 1024 * elapsed), 2)
            self.state["delivery_pct"] = round(pct, 2)
            self.state["running"] = False
            self.state["phase"] = "Đã dừng" if self._stop_event.is_set() else "Hoàn tất Benchmark"
            self.state["summary"] = (
                f"Publish {pub_n:,}/{exp_pub:,} ({self.state['pub_rate']} msg/s) | "
                f"Fan-out {deliv_n:,}/{exp_deliv:,} ({pct:.2f}%) | "
                f"Thông lượng {self.state['deliv_rate']} deliveries/s ({self.state['bandwidth_mb_s']} MB/s) | "
                f"Lỗi: {self.state['errors']}"
            )


class LocalBrokerController:
    """Manages an optional local `./bin/server` process on Linux/macOS/WSL."""

    def __init__(self, project_root: str):
        self.project_root = project_root
        self.server_bin = os.path.join(project_root, "bin", "server")
        self._proc: Optional[subprocess.Popen] = None
        self._lock = threading.Lock()
        self.logs: Deque[str] = deque(maxlen=250)

    def can_run_locally(self) -> bool:
        return os.name != "nt" and os.path.exists(self.server_bin)

    def is_running(self) -> bool:
        with self._lock:
            return self._proc is not None and self._proc.poll() is None

    def start(self, port: int = 9000, bind_ip: str = "0.0.0.0") -> Tuple[bool, str]:
        if os.name == "nt":
            return False, "Broker ./bin/server chạy trên Linux (Ubuntu/WSL/VPS); trên Windows hãy nhập IP của Ubuntu/VPS để kết nối."
        if not os.path.exists(self.server_bin):
            return False, f"Không tìm thấy {self.server_bin}. Hãy chạy 'make all' trước."
        with self._lock:
            if self._proc is not None and self._proc.poll() is None:
                return False, "Broker cục bộ đang chạy rồi."
            self.logs.clear()
            try:
                self._proc = subprocess.Popen(
                    ["stdbuf", "-oL", "-eL", self.server_bin, str(port), bind_ip],
                    cwd=self.project_root,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                )
            except FileNotFoundError:
                self._proc = subprocess.Popen(
                    [self.server_bin, str(port), bind_ip],
                    cwd=self.project_root,
                    stdout=subprocess.PIPE,
                    stderr=subprocess.STDOUT,
                    text=True,
                    encoding="utf-8",
                    errors="replace",
                )

            threading.Thread(target=self._reader, args=(self._proc,), daemon=True).start()
            return True, f"Đã khởi động ./bin/server trên {bind_ip}:{port}"

    def _reader(self, proc: subprocess.Popen) -> None:
        if not proc.stdout:
            return
        for line in proc.stdout:
            with self._lock:
                self.logs.append(line.rstrip("\r\n"))

    def stop(self) -> Tuple[bool, str]:
        with self._lock:
            proc = self._proc
        if proc is None or proc.poll() is not None:
            return False, "Broker cục bộ không đang chạy."
        proc.terminate()
        try:
            proc.wait(timeout=3.0)
        except subprocess.TimeoutExpired:
            proc.kill()
        return True, "Đã dừng Broker cục bộ."

    def snapshot(self) -> Dict[str, object]:
        with self._lock:
            return {
                "supported": self.can_run_locally(),
                "running": self._proc is not None and self._proc.poll() is None,
                "logs": list(self.logs),
            }
