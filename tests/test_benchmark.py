#!/usr/bin/env python3
"""
Multi-client Load & Benchmark Test for IT4062 Pub/Sub Broker
Tests:
  - High concurrency (multiple publishers + multiple subscribers)
  - Topic fan-out routing
  - Server throughput & latency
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

def run_benchmark(host='127.0.0.1', port=9000, num_topics=3, subs_per_topic=5, msgs_per_topic=200):
    print("=" * 70)
    print("  PUBSUB BROKER BENCHMARK & LOAD TEST")
    print(f"  Target: {host}:{port}")
    print(f"  Topics: {num_topics} | Subscribers per topic: {subs_per_topic}")
    print(f"  Messages per topic: {msgs_per_topic} | Total expected deliveries: {num_topics * subs_per_topic * msgs_per_topic}")
    print("=" * 70)

    topics = [f"benchmark/topic_{i}" for i in range(num_topics)]
    sub_received_counts = {}
    threads = []
    stop_event = threading.Event()

    def subscriber_worker(sub_id, topic):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.connect((host, port))
        s.sendall(pack_frame(MSG_CONNECT, "", f"sub_{sub_id}"))
        recv_frame(s)
        s.sendall(pack_frame(MSG_SUBSCRIBE, topic, ""))
        recv_frame(s)

        count = 0
        while not stop_event.is_set():
            s.settimeout(0.5)
            try:
                mtype, status, t, p = recv_frame(s)
                if mtype == MSG_DELIVER:
                    count += 1
            except socket.timeout:
                continue
            except Exception:
                break
        s.close()
        sub_received_counts[sub_id] = count

    # Start all subscribers
    sub_id_counter = 0
    for t in topics:
        for _ in range(subs_per_topic):
            sub_id_counter += 1
            th = threading.Thread(target=subscriber_worker, args=(sub_id_counter, t))
            threads.append(th)
            th.start()

    time.sleep(0.5) # Wait for all subscribers to establish and register

    # Start publishers
    print(f"[LOAD] Publishing {msgs_per_topic} messages per topic across {num_topics} topics...")
    t_start = time.time()

    total_published = 0
    for t in topics:
        pub = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        pub.connect((host, port))
        pub.sendall(pack_frame(MSG_CONNECT, "", f"pub_for_{t}"))
        recv_frame(pub)

        for m_idx in range(msgs_per_topic):
            msg = f"Benchmark message {m_idx} on {t}"
            pub.sendall(pack_frame(MSG_PUBLISH, t, msg))
            recv_frame(pub)
            total_published += 1

        pub.sendall(pack_frame(MSG_DISCONNECT, "", ""))
        pub.close()

    publish_time = time.time() - t_start
    print(f"[LOAD] Published {total_published} messages in {publish_time:.3f}s ({total_published/publish_time:.1f} msg/s)")

    time.sleep(1.0) # Drain remaining delivery events
    stop_event.set()
    for th in threads:
        th.join()

    total_delivered = sum(sub_received_counts.values())
    expected_deliveries = num_topics * subs_per_topic * msgs_per_topic

    print("\n" + "-" * 70)
    print("  BENCHMARK SUMMARY")
    print("-" * 70)
    print(f"  Total Publishers:          {num_topics}")
    print(f"  Total Active Subscribers:  {sub_id_counter}")
    print(f"  Total Messages Published:  {total_published}")
    print(f"  Total Deliveries Fan-Out:  {total_delivered} / {expected_deliveries} ({(total_delivered/expected_deliveries)*100:.2f}%)")
    print(f"  Throughput:                {total_delivered / (publish_time + 1.0):.1f} deliveries/sec")
    print("=" * 70)

    assert total_delivered == expected_deliveries, f"Delivery mismatch! Expected {expected_deliveries}, got {total_delivered}"
    print("[VERDICT: PASSED 100% FAN-OUT DELIVERY]")

if __name__ == '__main__':
    h = sys.argv[1] if len(sys.argv) > 1 else '127.0.0.1'
    p = int(sys.argv[2]) if len(sys.argv) > 2 else 9000
    run_benchmark(h, p)
