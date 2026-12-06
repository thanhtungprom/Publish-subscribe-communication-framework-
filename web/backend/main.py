"""
Pub/Sub Web Backend (FastAPI + WebSocket Gateway)
Strictly separated from Frontend: serves ONLY JSON REST APIs and WebSocket bridge.
"""

from __future__ import annotations

import asyncio
import os
import socket
import threading
import time

from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field

from protocol import (
    HEADER_SIZE,
    MsgType,
    StatusCode,
    pack_frame,
    parse_header,
)
from tcp_bridge import BrokerBridge

DEFAULT_BROKER_HOST = os.getenv("BROKER_HOST", "127.0.0.1")
DEFAULT_BROKER_PORT = int(os.getenv("BROKER_PORT", "9000"))

app = FastAPI(
    title="Pub/Sub Broker Gateway API",
    version="1.0.0",
    description="Backend API & WebSocket bridge for the C epoll Publish/Subscribe Broker",
)

# Allow decoupled Frontend running on any origin/port to connect
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


class LoadTestRequest(BaseModel):
    host: str = Field(default=DEFAULT_BROKER_HOST, min_length=1, max_length=255)
    port: int = Field(default=DEFAULT_BROKER_PORT, ge=1, le=65535)
    topic: str = Field(default="load_test", min_length=1, max_length=256)
    subs: int = Field(default=20, ge=1, le=500)
    pubs: int = Field(default=5, ge=1, le=100)
    msgs: int = Field(default=200, ge=1, le=10000)
    payload_size: int = Field(default=256, ge=1, le=65536)


def _recv_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("Server closed connection")
        buf.extend(chunk)
    return bytes(buf)


def _recv_frame_sync(sock: socket.socket) -> tuple[int, int, str, bytes]:
    raw_hdr = _recv_exact(sock, HEADER_SIZE)
    _, _, msg_type, topic_len, status_code, payload_len = parse_header(raw_hdr)
    topic = _recv_exact(sock, topic_len).decode("utf-8", errors="replace") if topic_len > 0 else ""
    payload = _recv_exact(sock, payload_len) if payload_len > 0 else b""
    return msg_type, status_code, topic, payload


def _run_load_test_sync(req: LoadTestRequest) -> dict:
    lock = threading.Lock()
    stats = {
        "sub_connected": 0,
        "pub_connected": 0,
        "messages_published": 0,
        "messages_delivered": 0,
        "errors": 0,
    }

    expected_pub = req.pubs * req.msgs
    expected_deliveries = req.subs * expected_pub

    start_event = threading.Event()
    stop_event = threading.Event()

    def subscriber_worker(bot_id: int) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5.0)
        try:
            sock.connect((req.host, req.port))
            sock.sendall(pack_frame(MsgType.CONNECT, "", StatusCode.OK, f"web_sub_{bot_id}"))
            _recv_frame_sync(sock)
            sock.sendall(pack_frame(MsgType.SUBSCRIBE, req.topic))
            _recv_frame_sync(sock)

            with lock:
                stats["sub_connected"] += 1

            sock.settimeout(0.3)
            received = 0
            while not stop_event.is_set() and received < expected_pub:
                try:
                    msg_type, _, _, _ = _recv_frame_sync(sock)
                    if msg_type == MsgType.DELIVER:
                        received += 1
                        with lock:
                            stats["messages_delivered"] += 1
                except socket.timeout:
                    continue
                except Exception:
                    with lock:
                        stats["errors"] += 1
                    break

            try:
                sock.sendall(pack_frame(MsgType.DISCONNECT))
            except Exception:
                pass
        except Exception:
            with lock:
                stats["errors"] += 1
        finally:
            sock.close()

    def publisher_worker(bot_id: int) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5.0)
        try:
            sock.connect((req.host, req.port))
            sock.sendall(pack_frame(MsgType.CONNECT, "", StatusCode.OK, f"web_pub_{bot_id}"))
            _recv_frame_sync(sock)

            with lock:
                stats["pub_connected"] += 1

            start_event.wait(timeout=10.0)
            payload = (b"X" * req.payload_size)
            frame = pack_frame(MsgType.PUBLISH, req.topic, StatusCode.OK, payload)

            for _ in range(req.msgs):
                sock.sendall(frame)
                msg_type, status_code, _, _ = _recv_frame_sync(sock)
                if msg_type == MsgType.DELIVER and status_code == StatusCode.OK:
                    with lock:
                        stats["messages_published"] += 1
                else:
                    with lock:
                        stats["errors"] += 1

            try:
                sock.sendall(pack_frame(MsgType.DISCONNECT))
            except Exception:
                pass
        except Exception:
            with lock:
                stats["errors"] += 1
        finally:
            sock.close()

    sub_threads = [
        threading.Thread(target=subscriber_worker, args=(i + 1,), daemon=True)
        for i in range(req.subs)
    ]
    for t in sub_threads:
        t.start()

    deadline = time.time() + 6.0
    while time.time() < deadline:
        with lock:
            if stats["sub_connected"] >= req.subs:
                break
        time.sleep(0.05)

    if stats["sub_connected"] == 0:
        stop_event.set()
        for t in sub_threads:
            t.join(timeout=1.0)
        raise RuntimeError(f"Could not connect to broker at {req.host}:{req.port}")

    pub_threads = [
        threading.Thread(target=publisher_worker, args=(i + 1,), daemon=True)
        for i in range(req.pubs)
    ]
    for t in pub_threads:
        t.start()

    deadline = time.time() + 6.0
    while time.time() < deadline:
        with lock:
            if stats["pub_connected"] >= req.pubs:
                break
        time.sleep(0.05)

    t0 = time.perf_counter()
    start_event.set()

    for t in pub_threads:
        t.join()
    t_pub_done = time.perf_counter()

    wait_deadline = time.time() + 3.0
    while time.time() < wait_deadline:
        with lock:
            if stats["messages_delivered"] >= expected_deliveries:
                break
        time.sleep(0.02)

    stop_event.set()
    for t in sub_threads:
        t.join(timeout=1.0)
    t_end = time.perf_counter()

    elapsed = max(t_end - t0, 1e-6)
    pub_elapsed = max(t_pub_done - t0, 1e-6)
    frame_bytes = HEADER_SIZE + len(req.topic.encode("utf-8")) + req.payload_size
    total_bytes = (stats["messages_published"] + stats["messages_delivered"]) * frame_bytes
    mb_per_sec = (total_bytes / (1024 * 1024)) / elapsed

    return {
        "host": req.host,
        "port": req.port,
        "topic": req.topic,
        "sub_connected": stats["sub_connected"],
        "pub_connected": stats["pub_connected"],
        "elapsed_sec": round(elapsed, 3),
        "messages_published": stats["messages_published"],
        "expected_published": expected_pub,
        "messages_delivered": stats["messages_delivered"],
        "expected_deliveries": expected_deliveries,
        "pub_rate": round(stats["messages_published"] / pub_elapsed, 1),
        "deliver_rate": round(stats["messages_delivered"] / elapsed, 1),
        "mb_per_sec": round(mb_per_sec, 2),
        "errors": stats["errors"],
    }


@app.get("/api/health")
async def health() -> dict:
    return {
        "status": "ok",
        "default_broker_host": DEFAULT_BROKER_HOST,
        "default_broker_port": DEFAULT_BROKER_PORT,
    }


@app.post("/api/loadtest")
async def run_loadtest(req: LoadTestRequest) -> dict:
    try:
        return await asyncio.to_thread(_run_load_test_sync, req)
    except RuntimeError as exc:
        raise HTTPException(status_code=502, detail=str(exc)) from exc
    except Exception as exc:
        raise HTTPException(status_code=500, detail=f"Load test failed: {exc}") from exc


@app.websocket("/ws")
async def websocket_bridge(ws: WebSocket) -> None:
    await ws.accept()
    send_lock = asyncio.Lock()

    async def safe_send(data: dict) -> None:
        async with send_lock:
            try:
                await ws.send_json(data)
            except Exception:
                pass

    bridge = BrokerBridge(on_event=safe_send)

    try:
        while True:
            cmd = await ws.receive_json()
            action = cmd.get("action", "")

            try:
                if action == "connect":
                    host = str(cmd.get("host") or DEFAULT_BROKER_HOST).strip()
                    port = int(cmd.get("port") or DEFAULT_BROKER_PORT)
                    client_id = str(cmd.get("client_id") or "web-client").strip()
                    await bridge.connect(host, port, client_id)
                    await safe_send(
                        {
                            "event": "connected",
                            "host": host,
                            "port": port,
                            "client_id": client_id,
                            "timestamp": time.time(),
                        }
                    )
                elif action == "disconnect":
                    await bridge.disconnect()
                    await safe_send(
                        {
                            "event": "disconnected",
                            "reason": "Disconnected by user",
                            "timestamp": time.time(),
                        }
                    )
                elif action == "subscribe":
                    topic = str(cmd.get("topic") or "").strip()
                    if not topic:
                        raise ValueError("Topic cannot be empty")
                    await bridge.subscribe(topic)
                elif action == "unsubscribe":
                    topic = str(cmd.get("topic") or "").strip()
                    if not topic:
                        raise ValueError("Topic cannot be empty")
                    await bridge.unsubscribe(topic)
                elif action == "publish":
                    topic = str(cmd.get("topic") or "").strip()
                    payload = str(cmd.get("payload") or "")
                    if not topic:
                        raise ValueError("Topic cannot be empty")
                    await bridge.publish(topic, payload)
                elif action == "list_topics":
                    await bridge.list_topics()
                elif action == "ping":
                    await bridge.ping()
                else:
                    await safe_send(
                        {
                            "event": "error",
                            "message": f"Unknown action: {action}",
                            "timestamp": time.time(),
                        }
                    )
            except Exception as exc:
                await safe_send(
                    {
                        "event": "error",
                        "message": str(exc),
                        "timestamp": time.time(),
                    }
                )
    except WebSocketDisconnect:
        pass
    finally:
        await bridge.disconnect()
