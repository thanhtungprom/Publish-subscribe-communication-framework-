"""
Async TCP client bridge connecting a WebSocket session to the C Pub/Sub Broker.
"""

from __future__ import annotations

import asyncio
import time
from typing import Awaitable, Callable

from protocol import (
    HEADER_SIZE,
    Frame,
    MsgType,
    StatusCode,
    pack_frame,
    parse_header,
    parse_topic_list,
)


class BrokerBridge:
    """Manages a single async TCP connection to the C epoll Pub/Sub server."""

    def __init__(self, on_event: Callable[[dict], Awaitable[None]]) -> None:
        self._on_event = on_event
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._read_task: asyncio.Task | None = None
        self._connected = False
        self._host = ""
        self._port = 9000
        self._client_id = ""
        self._last_ping_sent_at: float | None = None

    @property
    def is_connected(self) -> bool:
        return self._connected and self._writer is not None

    async def connect(self, host: str, port: int, client_id: str) -> None:
        if self.is_connected:
            await self.disconnect()

        self._host = host
        self._port = port
        self._client_id = client_id

        self._reader, self._writer = await asyncio.wait_for(
            asyncio.open_connection(host, port),
            timeout=5.0,
        )
        self._connected = True

        # Send MSG_CONNECT handshake
        await self._send_frame(MsgType.CONNECT, "", StatusCode.OK, client_id)

        # Start background reader loop
        self._read_task = asyncio.create_task(self._read_loop())

    async def disconnect(self) -> None:
        if self._writer is not None:
            if self._connected:
                try:
                    await self._send_frame(MsgType.DISCONNECT)
                except Exception:
                    pass
            try:
                self._writer.close()
                await self._writer.wait_closed()
            except Exception:
                pass

        self._connected = False
        self._writer = None
        self._reader = None

        if self._read_task and not self._read_task.done():
            self._read_task.cancel()
            try:
                await self._read_task
            except asyncio.CancelledError:
                pass
        self._read_task = None

    async def subscribe(self, topic: str) -> None:
        self._ensure_connected()
        await self._send_frame(MsgType.SUBSCRIBE, topic)

    async def unsubscribe(self, topic: str) -> None:
        self._ensure_connected()
        await self._send_frame(MsgType.UNSUBSCRIBE, topic)

    async def publish(self, topic: str, payload: str) -> None:
        self._ensure_connected()
        await self._send_frame(MsgType.PUBLISH, topic, StatusCode.OK, payload)

    async def list_topics(self) -> None:
        self._ensure_connected()
        await self._send_frame(MsgType.LIST_TOPICS)

    async def ping(self) -> None:
        self._ensure_connected()
        self._last_ping_sent_at = time.perf_counter()
        await self._send_frame(MsgType.PING)

    def _ensure_connected(self) -> None:
        if not self.is_connected:
            raise RuntimeError("Not connected to Pub/Sub Broker")

    async def _send_frame(
        self,
        msg_type: int,
        topic: str = "",
        status_code: int = StatusCode.OK,
        payload: bytes | str = b"",
    ) -> None:
        assert self._writer is not None
        wire = pack_frame(msg_type, topic, status_code, payload)
        self._writer.write(wire)
        await self._writer.drain()

    async def _read_frame(self) -> Frame:
        assert self._reader is not None
        raw_hdr = await self._reader.readexactly(HEADER_SIZE)
        _, _, msg_type, topic_len, status_code, payload_len = parse_header(raw_hdr)

        topic_bytes = await self._reader.readexactly(topic_len) if topic_len > 0 else b""
        payload_bytes = await self._reader.readexactly(payload_len) if payload_len > 0 else b""

        return Frame(
            msg_type=msg_type,
            status_code=status_code,
            topic=topic_bytes.decode("utf-8", errors="replace"),
            payload=payload_bytes,
        )

    async def _read_loop(self) -> None:
        try:
            while self._connected and self._reader is not None:
                frame = await self._read_frame()
                event = {
                    "event": "frame",
                    "msg_type": frame.msg_type_name,
                    "status_code": frame.status_code,
                    "topic": frame.topic,
                    "payload": frame.payload_text,
                    "timestamp": time.time(),
                }

                if frame.msg_type == MsgType.TOPIC_LIST:
                    event["topics"] = parse_topic_list(frame.payload_text)
                elif frame.msg_type == MsgType.PONG and self._last_ping_sent_at is not None:
                    event["rtt_ms"] = round((time.perf_counter() - self._last_ping_sent_at) * 1000, 2)
                    self._last_ping_sent_at = None

                await self._on_event(event)
        except asyncio.CancelledError:
            raise
        except asyncio.IncompleteReadError:
            self._connected = False
            await self._on_event(
                {
                    "event": "disconnected",
                    "reason": "Broker closed the TCP connection",
                    "timestamp": time.time(),
                }
            )
        except Exception as exc:
            self._connected = False
            await self._on_event(
                {
                    "event": "error",
                    "message": f"TCP read error: {exc}",
                    "timestamp": time.time(),
                }
            )
