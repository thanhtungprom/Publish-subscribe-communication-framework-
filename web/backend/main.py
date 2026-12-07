"""
Pub/Sub Web Backend (FastAPI + WebSocket Gateway)
Strictly separated from Frontend: serves ONLY JSON health check and WebSocket bridge.
Load testing is intentionally kept out of the user-facing web layer (use CLI tools).
"""

from __future__ import annotations

import asyncio
import os
import time

from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

from tcp_bridge import BrokerBridge

DEFAULT_BROKER_HOST = os.getenv("BROKER_HOST", "127.0.0.1")
DEFAULT_BROKER_PORT = int(os.getenv("BROKER_PORT", "9000"))

app = FastAPI(
    title="Pub/Sub Social Gateway API",
    version="1.0.0",
    description="Decoupled WebSocket Gateway bridging Frontend to the C epoll Pub/Sub Broker",
)

# Allow decoupled Frontend running on any origin/port to connect
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=False,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/health")
async def health() -> dict:
    return {
        "status": "ok",
        "default_broker_host": DEFAULT_BROKER_HOST,
        "default_broker_port": DEFAULT_BROKER_PORT,
    }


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
