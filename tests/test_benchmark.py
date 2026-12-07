#!/usr/bin/env python3
"""
Multi-client Concurrent Load & Benchmark Test for IT4062 Pub/Sub Broker
Tests:
  - High concurrency (multiple concurrent publishers + multiple subscribers)
  - Topic fan-out routing
  - Accurate server throughput & 100% delivery verification
"""

import socket
import struct
import sys
import threading
import time

MAGIC = 0x5053
VERSION = 0x01
MSG_CONNECT = 0x01
MSG_SUBSCRIBE = 0x03
MSG_PUBLISH = 0x07
MSG_DELIVER = 0x08
MSG_DISCONNECT = 0x0D
STATUS_OK = 200


def pack_frame(msg_type, topic, payload, status=STATUS_OK):
    top_bytes = topic.encode("utf-8")
    pay_bytes = payload.encode("utf-8") if isinstance(payload, str) else payload
    hdr = struct.pack("!HBBHHI", MAGIC, VERSION, msg_type, len(top_bytes), status, len(pay_bytes))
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
    _, _, mtype, top_len, status, pay_len = struct.unpack("!HBBHHI", hdr_raw)
    topic = recv_exact(sock, top_len).decode("utf-8", errors="ignore") if top_len > 0 else ""
    payload = recv_exact(sock, pay_len) if pay_len > 0 else b""
    return mtype, status, topic, payload


def run_benchmark(host="127.0.0.1", port=9000, num_topics=4, subs_per_topic=5, msgs_per_topic=250):
    expected_deliveries = num_topics * subs_per_topic * msgs_per_topic
    print("=" * 70)
    print("  PUBSUB BROKER CONCURRENT BENCHMARK & FAN-OUT TEST")
    print(f"  Target: {host}:{port}")
    print(f"  Topics: {num_topics} | Subscribers/topic: {subs_per_topic} | Msgs/topic: {msgs_per_topic}")
    print(f"  Expected total deliveries: {expected_deliveries}")
    print("=" * 70)

    topics = [f"benchmark/topic_{i}" for i in range(num_topics)]
    lock = threading.Lock()
    stats = {"subs_ready": 0, "pubs_ready": 0, "published": 0, "delivered": 0}
    start_event = threading.Event()
    stop_event = threading.Event()

    def subscriber_worker(sub_id, topic):
        s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        s.settimeout(5.0)
        try:
            s.connect((host, port))
            s.sendall(pack_frame(MSG_CONNECT, "", f"sub_{sub_id}"))
            recv_frame(s)
            s.sendall(pack_frame(MSG_SUBSCRIBE, topic, ""))
            recv_frame(s)

            with lock:
                stats["subs_ready"] += 1

            s.settimeout(0.2)
            received = 0
            while not stop_event.is_set() and received < msgs_per_topic:
                try:
                    mtype, _, _, _ = recv_frame(s)
                    if mtype == MSG_DELIVER:
                        received += 1
                        with lock:
                            stats["delivered"] += 1
                except socket.timeout:
                    continue
                except Exception:
                    break
        finally:
            s.close()

    def publisher_worker(topic):
        pub = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        pub.settimeout(5.0)
        try:
            pub.connect((host, port))
            pub.sendall(pack_frame(MSG_CONNECT, "", f"pub_for_{topic}"))
            recv_frame(pub)

            with lock:
                stats["pubs_ready"] += 1

            start_event.wait(timeout=10.0)
            for m_idx in range(msgs_per_topic):
                msg = f"Benchmark message {m_idx} on {topic}"
                pub.sendall(pack_frame(MSG_PUBLISH, topic, msg))
                mtype, status, _, _ = recv_frame(pub)
                if mtype == MSG_DELIVER and status == STATUS_OK:
                    with lock:
                        stats["published"] += 1

            pub.sendall(pack_frame(MSG_DISCONNECT, "", ""))
        finally:
            pub.close()

    # 1. Start all subscribers
    sub_threads = []
    sub_id_counter = 0
    for t in topics:
        for _ in range(subs_per_topic):
            sub_id_counter += 1
            th = threading.Thread(target=subscriber_worker, args=(sub_id_counter, t), daemon=True)
            sub_threads.append(th)
            th.start()

    deadline = time.time() + 5.0
    while time.time() < deadline:
        with lock:
            if stats["subs_ready"] >= sub_id_counter:
                break
        time.sleep(0.02)
    assert stats["subs_ready"] == sub_id_counter, f"Only {stats['subs_ready']}/{sub_id_counter} subscribers connected"

    # 2. Start all publishers concurrently
    pub_threads = [
        threading.Thread(target=publisher_worker, args=(t,), daemon=True)
        for t in topics
    ]
    for th in pub_threads:
        th.start()

    deadline = time.time() + 5.0
    while time.time() < deadline:
        with lock:
            if stats["pubs_ready"] >= num_topics:
                break
        time.sleep(0.02)

    print(f"[LOAD] {num_topics} concurrent publishers blasting {msgs_per_topic} msgs each...")
    t_start = time.perf_counter()
    start_event.set()

    for th in pub_threads:
        th.join()
    t_pub_done = time.perf_counter()

    # Wait until all deliveries arrive (max 3s drain)
    drain_deadline = time.time() + 3.0
    while time.time() < drain_deadline:
        with lock:
            if stats["delivered"] >= expected_deliveries:
                break
        time.sleep(0.01)

    t_end = time.perf_counter()
    stop_event.set()
    for th in sub_threads:
        th.join(timeout=1.0)

    pub_elapsed = max(t_pub_done - t_start, 1e-6)
    total_elapsed = max(t_end - t_start, 1e-6)
    total_published = stats["published"]
    total_delivered = stats["delivered"]

    print("\n" + "-" * 70)
    print("  BENCHMARK SUMMARY")
    print("-" * 70)
    print(f"  Concurrent Publishers:     {num_topics}")
    print(f"  Total Active Subscribers:  {sub_id_counter}")
    print(f"  Messages Published:        {total_published} ({total_published / pub_elapsed:.1f} msg/s)")
    print(f"  Deliveries Fan-Out:        {total_delivered} / {expected_deliveries} ({(total_delivered / expected_deliveries) * 100:.2f}%)")
    print(f"  Elapsed Time:              {total_elapsed:.3f}s")
    print(f"  Effective Throughput:      {total_delivered / total_elapsed:.1f} deliveries/sec")
    print("=" * 70)

    assert total_delivered == expected_deliveries, (
        f"Delivery mismatch! Expected {expected_deliveries}, got {total_delivered}"
    )
    print("[VERDICT: PASSED 100% CONCURRENT FAN-OUT DELIVERY]")


if __name__ == "__main__":
    h = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
    p = int(sys.argv[2]) if len(sys.argv) > 2 else 9000
    run_benchmark(h, p)
