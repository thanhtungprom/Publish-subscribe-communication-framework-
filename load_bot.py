#!/usr/bin/env python3
"""
Bot kiểm thử chịu tải qua mạng (Multi-threaded Load & Stress Test Bot)
Dành cho Project Pub/Sub (Giao thức nhị phân 12-byte header trong include/protocol.h)
Chạy trực tiếp được trên cả macOS, Linux và Windows (chỉ dùng thư viện chuẩn Python).
"""

import argparse
import socket
import struct
import threading
import time
import sys

# Hằng số giao thức (khớp với include/protocol.h)
PROTOCOL_MAGIC = 0x5053
PROTOCOL_VERSION = 0x01
HEADER_FORMAT = "!HBBHHI"  # 12 bytes: uint16, uint8, uint8, uint16, uint16, uint32
HEADER_SIZE = 12

MSG_CONNECT     = 0x01
MSG_CONNACK     = 0x02
MSG_SUBSCRIBE   = 0x03
MSG_SUBACK      = 0x04
MSG_UNSUBSCRIBE = 0x05
MSG_PUBLISH     = 0x07
MSG_DELIVER     = 0x08
MSG_DISCONNECT  = 0x0D
MSG_ERROR       = 0x0E

STATUS_OK = 200


def pack_frame(msg_type: int, topic: str = "", status_code: int = STATUS_OK, payload: bytes = b"") -> bytes:
    topic_bytes = topic.encode("utf-8") if topic else b""
    hdr = struct.pack(
        HEADER_FORMAT,
        PROTOCOL_MAGIC,
        PROTOCOL_VERSION,
        msg_type,
        len(topic_bytes),
        status_code,
        len(payload),
    )
    return hdr + topic_bytes + payload


def recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("Server closed connection")
        buf.extend(chunk)
    return bytes(buf)


def recv_frame(sock: socket.socket):
    raw_hdr = recv_exact(sock, HEADER_SIZE)
    magic, version, msg_type, topic_len, status_code, payload_len = struct.unpack(HEADER_FORMAT, raw_hdr)
    if magic != PROTOCOL_MAGIC or version != PROTOCOL_VERSION:
        raise ValueError(f"Invalid frame header: magic={hex(magic)}, version={version}")
    topic = recv_exact(sock, topic_len).decode("utf-8", errors="replace") if topic_len > 0 else ""
    payload = recv_exact(sock, payload_len) if payload_len > 0 else b""
    return msg_type, status_code, topic, payload


class LoadStats:
    def __init__(self):
        self.lock = threading.Lock()
        self.sub_connected = 0
        self.sub_failed = 0
        self.pub_connected = 0
        self.pub_failed = 0
        self.messages_published = 0
        self.messages_delivered = 0
        self.errors = 0
        self.error_samples = []

    def record_error(self, msg: str, sub_fail: bool = False, pub_fail: bool = False):
        with self.lock:
            self.errors += 1
            if sub_fail:
                self.sub_failed += 1
            if pub_fail:
                self.pub_failed += 1
            if msg and msg not in self.error_samples and len(self.error_samples) < 5:
                self.error_samples.append(msg)


def subscriber_bot(bot_id: int, host: str, port: int, topic: str, expected_msgs: int,
                   slow_delay_ms: int, connect_timeout: float,
                   ready_event: threading.Event, stop_event: threading.Event,
                   stats: LoadStats):
    client_id = f"bot_sub_{bot_id}"
    sock = None
    connected_ok = False
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.settimeout(connect_timeout)
        sock.connect((host, port))

        # 1. Gửi CONNECT
        sock.sendall(pack_frame(MSG_CONNECT, "", STATUS_OK, client_id.encode("utf-8")))
        msg_type, status, _, _ = recv_frame(sock)
        if msg_type != MSG_CONNACK or status != STATUS_OK:
            raise RuntimeError(f"CONNACK failed for {client_id}")

        # 2. Gửi SUBSCRIBE
        sock.sendall(pack_frame(MSG_SUBSCRIBE, topic, STATUS_OK, b""))
        msg_type, status, _, _ = recv_frame(sock)
        if msg_type != MSG_SUBACK or status != STATUS_OK:
            raise RuntimeError(f"SUBACK failed for {client_id}")

        with stats.lock:
            stats.sub_connected += 1
        connected_ok = True

        sock.settimeout(0.5)
        received = 0
        while not stop_event.is_set() and received < expected_msgs:
            if slow_delay_ms > 0:
                time.sleep(slow_delay_ms / 1000.0)
            try:
                msg_type, status, _, _ = recv_frame(sock)
                if msg_type == MSG_DELIVER:
                    received += 1
                    with stats.lock:
                        stats.messages_delivered += 1
                elif msg_type == MSG_ERROR:
                    stats.record_error(f"Sub MSG_ERROR (status={status})")
                    break
            except socket.timeout:
                continue
            except ConnectionError:
                # Server ngắt kết nối (ví dụ: Slow Consumer bị drop)
                break

        try:
            sock.sendall(pack_frame(MSG_DISCONNECT))
        except Exception:
            pass
    except Exception as exc:
        stats.record_error(f"Sub connect/io: {type(exc).__name__}: {exc}", sub_fail=(not connected_ok))
    finally:
        if sock is not None:
            try:
                sock.close()
            except Exception:
                pass


def publisher_bot(bot_id: int, host: str, port: int, topic: str, msg_count: int,
                  payload_size: int, delay_ms: int, connect_timeout: float,
                  start_event: threading.Event, stats: LoadStats):
    client_id = f"bot_pub_{bot_id}"
    payload_body = ("X" * max(1, payload_size)).encode("utf-8")
    sock = None
    connected_ok = False
    try:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        sock.settimeout(connect_timeout)
        sock.connect((host, port))

        # 1. Gửi CONNECT
        sock.sendall(pack_frame(MSG_CONNECT, "", STATUS_OK, client_id.encode("utf-8")))
        msg_type, status, _, _ = recv_frame(sock)
        if msg_type != MSG_CONNACK or status != STATUS_OK:
            raise RuntimeError(f"CONNACK failed for {client_id}")

        with stats.lock:
            stats.pub_connected += 1
        connected_ok = True

        # Đợi tất cả Subscriber đăng ký xong mới đồng loạt bắn tải
        start_event.wait()

        frame = pack_frame(MSG_PUBLISH, topic, STATUS_OK, payload_body)
        for _ in range(msg_count):
            sock.sendall(frame)
            msg_type, status, _, _ = recv_frame(sock)
            if status == STATUS_OK:
                with stats.lock:
                    stats.messages_published += 1
            else:
                stats.record_error(f"Pub status={status}")
            if delay_ms > 0:
                time.sleep(delay_ms / 1000.0)

        try:
            sock.sendall(pack_frame(MSG_DISCONNECT))
        except Exception:
            pass
    except Exception as exc:
        stats.record_error(f"Pub connect/io: {type(exc).__name__}: {exc}", pub_fail=(not connected_ok))
    finally:
        if sock is not None:
            try:
                sock.close()
            except Exception:
                pass


def main():
    parser = argparse.ArgumentParser(description="Pub/Sub Network Load & Stress Testing Bot")
    parser.add_argument("--host", default="127.0.0.1", help="Địa chỉ IP của Broker Server (mặc định: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=9000, help="Cổng TCP của Broker Server (mặc định: 9000)")
    parser.add_argument("--subs", type=int, default=10, help="Số lượng bot Subscriber đồng thời (mặc định: 10)")
    parser.add_argument("--pubs", type=int, default=5, help="Số lượng bot Publisher đồng thời (mặc định: 5)")
    parser.add_argument("--msgs", type=int, default=100, help="Số tin nhắn mỗi Publisher gửi (mặc định: 100)")
    parser.add_argument("--size", type=int, default=64, help="Kích thước Payload mỗi tin tính bằng byte (mặc định: 64)")
    parser.add_argument("--topic", default="load/test", help="Tên topic kiểm thử (mặc định: load/test)")
    parser.add_argument("--pub-delay-ms", type=int, default=0, help="Độ trễ giữa các lần gửi của Publisher (ms)")
    parser.add_argument("--sub-delay-ms", type=int, default=0, help="Giả lập Slow Subscriber đọc chậm (ms)")
    parser.add_argument("--connect-timeout", type=float, default=15.0,
                        help="Timeout cho mỗi kết nối TCP & bắt tay (giây, mặc định: 15.0)")
    parser.add_argument("--connect-delay-ms", type=int, default=20,
                        help="Giãn nhịp giữa mỗi bot khi mở kết nối (ms, mặc định: 20 để tránh Router chặn SYN Flood; dùng 0 cho localhost)")
    parser.add_argument("--drain-timeout", type=float, default=10.0,
                        help="Thời gian chờ tối đa sau khi publish xong để Subscriber xả hết buffer (giây, mặc định: 10.0)")
    args = parser.parse_args()

    total_expected_pub = args.pubs * args.msgs
    total_expected_deliveries = total_expected_pub * args.subs
    ramp_sec = max(0, args.connect_delay_ms) / 1000.0

    print("=" * 65)
    print("🚀 BẮT ĐẦU KIỂM THỬ CHỊU TẢI QUA MẠNG (PUB/SUB LOAD TEST BOT)")
    print("=" * 65)
    print(f"• Mục tiêu Server     : {args.host}:{args.port}")
    print(f"• Topic               : {args.topic}")
    print(f"• Số Bot Subscriber   : {args.subs} kết nối đồng thời (delay: {args.sub_delay_ms} ms)")
    print(f"• Số Bot Publisher    : {args.pubs} kết nối đồng thời (delay: {args.pub_delay_ms} ms)")
    print(f"• Số tin / Publisher  : {args.msgs} tin (Payload: {args.size} bytes/tin)")
    print(f"• Timeout / Giãn nhịp : {args.connect_timeout:.1f}s / {args.connect_delay_ms} ms/bot (drain: {args.drain_timeout:.1f}s)")
    print(f"• Tổng tin Publish    : {total_expected_pub:,} tin")
    print(f"• Tổng tin Fan-out    : {total_expected_deliveries:,} tin đẩy xuống các Subscriber")
    print("-" * 65)

    stats = LoadStats()
    ready_event = threading.Event()
    start_event = threading.Event()
    stop_event = threading.Event()

    # 1. Khởi tạo dàn Bot Subscriber (có giãn nhịp tránh Router chặn SYN Flood)
    sub_threads = []
    for i in range(1, args.subs + 1):
        t = threading.Thread(
            target=subscriber_bot,
            args=(i, args.host, args.port, args.topic, total_expected_pub,
                  args.sub_delay_ms, args.connect_timeout, ready_event, stop_event, stats),
            daemon=True,
        )
        t.start()
        sub_threads.append(t)
        if ramp_sec > 0:
            time.sleep(ramp_sec)

    # Đợi Subscriber kết nối và subscribe xong (tự động co giãn theo số bot)
    sub_wait_budget = max(args.connect_timeout, args.subs * 0.05 + 10.0)
    deadline = time.time() + sub_wait_budget
    while time.time() < deadline:
        with stats.lock:
            if stats.sub_connected + stats.sub_failed >= args.subs:
                break
        time.sleep(0.05)

    print(f"[+] Đã kết nối {stats.sub_connected}/{args.subs} Subscriber Bots.")
    if stats.sub_connected == 0 and args.subs > 0:
        print("[!] Không thể kết nối tới Server. Hãy kiểm tra xem Server đã chạy và mở cổng `-p 9000:9000` chưa!")
        if stats.error_samples:
            print("    Chi tiết lỗi:", " | ".join(stats.error_samples))
        sys.exit(1)

    # 2. Khởi tạo dàn Bot Publisher (có giãn nhịp)
    pub_threads = []
    for i in range(1, args.pubs + 1):
        t = threading.Thread(
            target=publisher_bot,
            args=(i, args.host, args.port, args.topic, args.msgs,
                  args.size, args.pub_delay_ms, args.connect_timeout, start_event, stats),
            daemon=True,
        )
        t.start()
        pub_threads.append(t)
        if ramp_sec > 0:
            time.sleep(ramp_sec)

    pub_wait_budget = max(args.connect_timeout, args.pubs * 0.05 + 10.0)
    deadline = time.time() + pub_wait_budget
    while time.time() < deadline:
        with stats.lock:
            if stats.pub_connected + stats.pub_failed >= args.pubs:
                break
        time.sleep(0.05)

    print(f"[+] Đã kết nối {stats.pub_connected}/{args.pubs} Publisher Bots.")
    print("[*] Đồng loạt bắn tải...")

    t0 = time.perf_counter()
    start_event.set()

    for t in pub_threads:
        t.join()
    t_pub_done = time.perf_counter()

    # Chờ Subscriber xả nốt buffer (thoát ngay khi nhận đủ cho các bot đã kết nối)
    actual_expected_deliveries = stats.messages_published * stats.sub_connected
    wait_deadline = time.time() + args.drain_timeout
    while time.time() < wait_deadline:
        with stats.lock:
            if actual_expected_deliveries > 0 and stats.messages_delivered >= actual_expected_deliveries:
                break
        time.sleep(0.02)

    stop_event.set()
    for t in sub_threads:
        t.join(timeout=1.0)
    t_end = time.perf_counter()

    elapsed = t_end - t0
    pub_rate = stats.messages_published / (t_pub_done - t0) if (t_pub_done - t0) > 0 else 0
    deliver_rate = stats.messages_delivered / elapsed if elapsed > 0 else 0
    total_bytes = (stats.messages_published + stats.messages_delivered) * (HEADER_SIZE + len(args.topic) + args.size)
    mb_per_sec = (total_bytes / (1024 * 1024)) / elapsed if elapsed > 0 else 0
    actual_pct = (100.0 * stats.messages_delivered / actual_expected_deliveries) if actual_expected_deliveries > 0 else 0.0

    print("-" * 65)
    print("📊 KẾT QUẢ ĐO KIỂM CHỊU TẢI (BENCHMARK SUMMARY)")
    print("-" * 65)
    print(f"• Thời gian hoàn thành       : {elapsed:.3f} giây")
    print(f"• Số tin Publish thành công  : {stats.messages_published:,} / {total_expected_pub:,} tin ({pub_rate:,.1f} msg/s)")
    print(f"• Số tin Subscriber nhận được: {stats.messages_delivered:,} / {total_expected_deliveries:,} tin ({deliver_rate:,.1f} deliveries/s)")
    if actual_expected_deliveries > 0:
        print(f"• Tỷ lệ nhận (bot đã kết nối): {stats.messages_delivered:,} / {actual_expected_deliveries:,} ({actual_pct:.2f}%)")
    print(f"• Băng thông ứng dụng ước tính: {mb_per_sec:.2f} MB/s")
    print(f"• Số lỗi / Ngắt kết nối      : {stats.errors}")
    if stats.error_samples:
        print("• Mẫu lỗi ghi nhận           :")
        for err in stats.error_samples:
            print(f"    - {err}")
    print("=" * 65)


if __name__ == "__main__":
    main()
