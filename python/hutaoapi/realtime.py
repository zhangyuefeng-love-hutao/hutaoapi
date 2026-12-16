"""HutaoAPI native realtime & AI multimodal communication ecosystem (`hutaoapi.realtime`).

Includes:
- `WebSocketHub`: Rust 1-encode N-fanout room engine with Presence (`meta`/`tags`),
  tag-filtered broadcast (`broadcast_where`), sender exclusion, and pluggable Pub/Sub bridge.
- `EventStream`: Industrial SSE stream manager with automatic keep-alive comments,
  bounded ring replay via `Last-Event-ID`, and instant client disconnect cancellation.
- `StreamPipeline`: Rust-accelerated PCM16 audio DSP pipeline (RMS VAD gate, linear resampler,
  fixed-size frame chunker).
"""

from __future__ import annotations

import asyncio
from collections import deque
from collections.abc import AsyncIterator, Callable
import json
import time

from .rust import _native
from .rust._responses import EventSourceResponse, ServerSentEvent
from .rust._request import WebSocket

__all__ = ["EventStream", "StreamPipeline", "WebSocketHub"]


class WebSocketHub:
    """Rust 1-encode N-fanout room hub with Presence, tag filtering, and Pub/Sub hooks."""

    __slots__ = ("_native", "_pubsub_publish")

    def __init__(self, *, pubsub_publish: Callable[[str, str, bytes | str], None] | None = None):
        hub_cls = getattr(_native, "WebSocketHub", None)
        if hub_cls is None:
            raise RuntimeError("WebSocketHub requires HutaoAPI built with 'ws' feature")
        self._native = hub_cls()
        self._pubsub_publish = pubsub_publish

    def join(
        self,
        room: str,
        websocket: WebSocket,
        *,
        meta: str | dict | None = None,
        tags: list[str] | tuple[str, ...] | None = None,
    ) -> bool:
        channel = websocket._connected()
        meta_str = json.dumps(meta, ensure_ascii=False, separators=(",", ":")) if isinstance(meta, dict) else meta
        tag_list = list(tags) if tags else None
        return bool(self._native.join(room, id(websocket), channel, meta_str, tag_list))

    def leave(self, room: str, websocket: WebSocket) -> None:
        self._native.leave(room, id(websocket))

    def leave_all(self, websocket: WebSocket) -> None:
        self._native.leave_all(id(websocket))

    def room_size(self, room: str) -> int:
        return int(self._native.room_size(room))

    def rooms(self) -> list[str]:
        return list(self._native.rooms())

    def members(self, room: str) -> list[dict]:
        """Return Presence descriptors for all connected members in `room`."""
        out = []
        for conn_id, meta, tags in self._native.members(room):
            parsed = meta
            if isinstance(meta, str) and meta.startswith("{"):
                try:
                    parsed = json.loads(meta)
                except Exception:
                    parsed = meta
            out.append({"id": conn_id, "meta": parsed, "tags": list(tags)})
        return out

    def broadcast_text(
        self,
        room: str,
        text: str,
        *,
        tag: str | None = None,
        exclude: WebSocket | None = None,
        publish_remote: bool = True,
    ) -> tuple[int, int]:
        ex_id = id(exclude) if exclude is not None else None
        res = self._native.broadcast_text(room, text, tag, ex_id)
        if publish_remote and self._pubsub_publish is not None:
            self._pubsub_publish(room, "text", text)
        return res

    def broadcast_bytes(
        self,
        room: str,
        data: bytes,
        *,
        tag: str | None = None,
        exclude: WebSocket | None = None,
        publish_remote: bool = True,
    ) -> tuple[int, int]:
        ex_id = id(exclude) if exclude is not None else None
        res = self._native.broadcast_bytes(room, data, tag, ex_id)
        if publish_remote and self._pubsub_publish is not None:
            self._pubsub_publish(room, "bytes", data)
        return res

    def broadcast_json(
        self,
        room: str,
        value,
        *,
        default=None,
        tag: str | None = None,
        exclude: WebSocket | None = None,
        publish_remote: bool = True,
    ) -> tuple[int, int]:
        ex_id = id(exclude) if exclude is not None else None
        res = self._native.broadcast_json(room, value, default, tag, ex_id)
        if publish_remote and self._pubsub_publish is not None:
            self._pubsub_publish(room, "json", json.dumps(value, ensure_ascii=False, separators=(",", ":")))
        return res

    def broadcast_where(self, room: str, tag: str, payload, *, exclude: WebSocket | None = None) -> tuple[int, int]:
        """Broadcast to room members matching `tag`."""
        if isinstance(payload, bytes):
            return self.broadcast_bytes(room, payload, tag=tag, exclude=exclude)
        if isinstance(payload, str):
            return self.broadcast_text(room, payload, tag=tag, exclude=exclude)
        return self.broadcast_json(room, payload, tag=tag, exclude=exclude)


class EventStream:
    """Industrial SSE channel with bounded ring replay (`Last-Event-ID`) & keep-alive heartbeats."""

    def __init__(self, *, history_size: int = 256, heartbeat_secs: float = 15.0):
        self._history: deque[tuple[int, str, str]] = deque(maxlen=max(1, int(history_size)))
        self._seq = 0
        self._subscribers: set[asyncio.Queue] = set()
        self._heartbeat_secs = max(0.5, float(heartbeat_secs))

    def publish(self, data, *, event: str = "message") -> int:
        """Publish an event to all live subscribers and store in the bounded replay ring."""
        self._seq += 1
        eid = self._seq
        payload = data if isinstance(data, str) else json.dumps(data, ensure_ascii=False, separators=(",", ":"))
        item = (eid, event, payload)
        self._history.append(item)
        for q in list(self._subscribers):
            if q.full():
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                q.put_nowait(item)
            except asyncio.QueueFull:
                pass
        return eid

    def subscriber_count(self) -> int:
        return len(self._subscribers)

    async def subscribe(
        self,
        *,
        last_event_id: str | int | None = None,
        queue_size: int = 128,
    ) -> AsyncIterator[ServerSentEvent | bytes]:
        q: asyncio.Queue = asyncio.Queue(maxsize=max(4, queue_size))
        self._subscribers.add(q)
        try:
            if last_event_id is not None:
                try:
                    after = int(str(last_event_id).strip())
                except ValueError:
                    after = None
                if after is not None:
                    for eid, ev, data in list(self._history):
                        if eid > after:
                            yield ServerSentEvent(data=data, event=ev, id=str(eid))
            while True:
                try:
                    eid, ev, data = await asyncio.wait_for(q.get(), timeout=self._heartbeat_secs)
                    yield ServerSentEvent(data=data, event=ev, id=str(eid))
                except asyncio.TimeoutError:
                    yield f": keep-alive {int(time.time())}\n\n".encode("ascii")
        finally:
            self._subscribers.discard(q)

    def response(self, request=None, *, last_event_id: str | int | None = None) -> EventSourceResponse:
        """Return an `EventSourceResponse` honoring `Last-Event-ID` header automatically."""
        if last_event_id is None and request is not None:
            last_event_id = request.headers.get("last-event-id")
        return EventSourceResponse(self.subscribe(last_event_id=last_event_id))


class StreamPipeline:
    """Rust-accelerated PCM16 audio DSP pipeline (VAD silence gate + linear resampler + chunker)."""

    def __init__(
        self,
        *,
        src_rate: int = 16000,
        dst_rate: int = 16000,
        silence_rms: float = 0.0,
        frame_bytes: int = 0,
    ):
        self.src_rate = int(src_rate)
        self.dst_rate = int(dst_rate)
        self.silence_rms = float(silence_rms)
        self.frame_bytes = int(frame_bytes)
        self._buf = bytearray()

    @staticmethod
    def rms(pcm16: bytes) -> float:
        return float(_native.pcm16_rms(pcm16))

    @staticmethod
    def resample(pcm16: bytes, src_rate: int, dst_rate: int) -> bytes:
        return bytes(_native.pcm16_resample_linear(pcm16, src_rate, dst_rate))

    def feed(self, pcm16: bytes) -> list[bytes]:
        """Process a raw PCM16 chunk -> optional VAD filter -> optional resample -> fixed frames."""
        if not pcm16:
            return []
        if self.silence_rms > 0.0 and _native.pcm16_rms(pcm16) < self.silence_rms:
            return []
        processed = (
            bytes(_native.pcm16_resample_linear(pcm16, self.src_rate, self.dst_rate))
            if self.src_rate != self.dst_rate
            else pcm16
        )
        if self.frame_bytes <= 0:
            return [processed]
        self._buf.extend(processed)
        frames: list[bytes] = []
        fb = self.frame_bytes
        while len(self._buf) >= fb:
            frames.append(bytes(self._buf[:fb]))
            del self._buf[:fb]
        return frames

    def flush(self) -> bytes:
        rem = bytes(self._buf)
        self._buf.clear()
        return rem
