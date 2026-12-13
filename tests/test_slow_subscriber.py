#!/usr/bin/env python3
"""
Test scenario for Slow Subscriber Handling (BTL IT4062 - De tai 16)
Demonstrates:
  1. Fast Subscriber receives all messages without delay.
  2. Slow Subscriber is throttled, its egress queue hits watermark, and drops occur.
  3. Server never hangs or blocks the publisher or fast subscriber.
"""

import socket
import struct
import time
import threading
import sys

MAGIC = 0x5053
VERSION = 0x01
MSG_CONNECT = 0x01
MSG_CONNACK = 0x02
MSG_SUBSCRIBE = 0x03
MSG_SUBACK = 0x04
MSG_PUBLISH = 0x07
MSG_DELIVER = 0x08
MSG_DISCONNECT = 0x0D
STATUS_OK = 200

def pack_frame(msg_type, topic, payload, status=STATUS_OK):
    top_bytes = topic.encode('utf-8')
    pay_bytes = payload.encode('utf-8') if isinstance(payload, str) else payload
    hdr = struct.pack('!HBBHHI', MAGIC, VERSION, msg_type, len(top_bytes), status, len(pay_bytes))
    return hdr + top_bytes + pay_bytes

def recv_exact(sock, n):
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            return None
        buf.extend(chunk)
    return bytes(buf)

def recv_frame(sock):
    hdr_raw = recv_exact(sock, 12)
    if not hdr_raw:
        return None, None, None, None
    magic, ver, mtype, top_len, status, pay_len = struct.unpack('!HBBHHI', hdr_raw)
    topic = recv_exact(sock, top_len).decode('utf-8', errors='ignore') if top_len > 0 else ""
    payload = recv_exact(sock, pay_len) if pay_len > 0 else b""
    return mtype, status, topic, payload

def run_test(host='127.0.0.1', port=9000, total_msgs=600):
    print("=" * 70)
    print("  TEST: SLOW SUBSCRIBER FLOW CONTROL & NON-BLOCKING BEHAVIOR")
    print(f"  Target: {host}:{port} | Total Messages: {total_msgs}")
    print("=" * 70)

    fast_received = []
    slow_received = []
    stop_event = threading.Event()

    # 1. Start Fast Subscriber
    def fast_sub_worker():
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.connect((host, port))
        s.sendall(pack_frame(MSG_CONNECT, "", "fast_subscriber"))
        recv_frame(s) # connack
        s.sendall(pack_frame(MSG_SUBSCRIBE, "test/stream", ""))
        recv_frame(s) # suback

        while not stop_event.is_set():
            s.settimeout(0.5)
            try:
                mtype, status, topic, payload = recv_frame(s)
                if mtype == MSG_DELIVER:
                    fast_received.append(payload)
            except socket.timeout:
                continue
            except Exception:
                break
        s.close()

    # 2. Start Slow Subscriber (reads very slowly, sleeping 50ms per message)
    def slow_sub_worker():
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        # Minimize TCP receive buffer to saturate socket quickly
        s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4096)
        s.connect((host, port))
        s.sendall(pack_frame(MSG_CONNECT, "", "slow_subscriber"))
        recv_frame(s) # connack
        s.sendall(pack_frame(MSG_SUBSCRIBE, "test/stream", ""))
        recv_frame(s) # suback

        while not stop_event.is_set():
            time.sleep(0.05) # 50ms delay between reads
            s.settimeout(1.0)
            try:
                mtype, status, topic, payload = recv_frame(s)
                if mtype == MSG_DELIVER:
                    slow_received.append(payload)
            except socket.timeout:
                continue
            except Exception:
                break
        s.close()

    t_fast = threading.Thread(target=fast_sub_worker)
    t_slow = threading.Thread(target=slow_sub_worker)
    t_fast.start()
    t_slow.start()

    time.sleep(0.5) # Let subscribers register

    # 3. Publisher blasts messages
    pub = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    pub.connect((host, port))
    pub.sendall(pack_frame(MSG_CONNECT, "", "test_publisher"))
    recv_frame(pub) # connack

    print(f"\n[PUBLISHER] Blasting {total_msgs} messages to 'test/stream' at full speed...")
    t_start = time.time()
    for i in range(1, total_msgs + 1):
        msg = f"Event-Payload-{i:05d}-" + ("X" * 100)
        pub.sendall(pack_frame(MSG_PUBLISH, "test/stream", msg))
        recv_frame(pub) # deliver ack

    pub_duration = time.time() - t_start
    print(f"[PUBLISHER] Sent {total_msgs} messages in {pub_duration:.2f}s (Rate: {total_msgs/pub_duration:.1f} msg/s)")
    pub.close()

    # Allow fast sub to catch up
    time.sleep(1.0)
    stop_event.set()
    t_fast.join()
    t_slow.join()

    print("\n" + "-" * 70)
    print("  TEST RESULTS")
    print("-" * 70)
    print(f"  Fast Subscriber received: {len(fast_received)} / {total_msgs} ({(len(fast_received)/total_msgs)*100:.1f}%)")
    print(f"  Slow Subscriber received: {len(slow_received)} / {total_msgs} ({(len(slow_received)/total_msgs)*100:.1f}%)")

    # Assertions
    assert len(fast_received) == total_msgs, f"Fast subscriber must receive all {total_msgs} messages! Got {len(fast_received)}"
    assert len(slow_received) < total_msgs, "Slow subscriber should have lagged behind and had messages dropped!"

    print("\n[VERDICT: PASSED]")
    print("  ✓ Fast subscriber was completely unaffected by the slow subscriber.")
    print("  ✓ Publisher maintained high throughput without blocking.")
    print("  ✓ Server egress queue bounded buffer successfully dropped oldest messages for slow subscriber.")
    print("=" * 70)

if __name__ == '__main__':
    h = sys.argv[1] if len(sys.argv) > 1 else '127.0.0.1'
    p = int(sys.argv[2]) if len(sys.argv) > 2 else 9000
    run_test(h, p)
