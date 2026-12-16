"""Zero-overhead W3C TraceContext, Prometheus Histograms & async OTLP exporter (`hutaoapi.telemetry`)."""

from __future__ import annotations

import asyncio
from collections import deque
import secrets
import time

from .client import Client
from .rust import _native

__all__ = ["Histogram", "OTLPExporter", "TelemetryMiddleware", "parse_traceparent"]


def parse_traceparent(header: str | None) -> tuple[str, str]:
    """Parse W3C `traceparent` (`00-<32hex>-<16hex>-<2hex>`) or mint a fresh trace_id/span_id."""
    if header:
        parts = header.strip().split("-")
        if len(parts) == 4 and len(parts[1]) == 32 and len(parts[2]) == 16:
            return parts[1], secrets.token_hex(8)
    return secrets.token_hex(16), secrets.token_hex(8)


class Histogram:
    """Lock-free Rust Prometheus latency histogram."""

    def __init__(self, name: str = "hutaoapi_request_duration_ms"):
        self._native = _native.NativeHistogram(name)

    def observe_ms(self, ms: float) -> None:
        self._native.observe_ms(ms)

    def snapshot(self) -> dict:
        return dict(self._native.snapshot())

    def render_prometheus(self) -> str:
        return self._native.render_prometheus()


class OTLPExporter:
    """Bounded async OTLP/HTTP JSON span batch exporter using off-GIL `hutaoapi.Client`."""

    def __init__(
        self,
        endpoint: str,
        *,
        service_name: str = "hutaoapi",
        headers: dict[str, str] | None = None,
        max_queue: int = 4096,
        batch_size: int = 64,
        flush_interval: float = 2.0,
    ):
        self._endpoint = endpoint
        self._service_name = service_name
        self._headers = headers
        self._queue: deque[dict] = deque(maxlen=max(16, int(max_queue)))
        self._batch_size = max(1, int(batch_size))
        self._flush_interval = max(0.2, float(flush_interval))
        self._client = Client(headers=headers, timeout=5.0)
        self._task: asyncio.Task | None = None
        self._stop = asyncio.Event()
        self.exported_spans = 0
        self.export_errors = 0

    def record(self, *, trace_id: str, span_id: str, name: str, start_ns: int, end_ns: int, status: int) -> None:
        self._queue.append({
            "traceId": trace_id,
            "spanId": span_id,
            "name": name,
            "startTimeUnixNano": str(start_ns),
            "endTimeUnixNano": str(end_ns),
            "attributes": [{"key": "http.status_code", "value": {"intValue": status}}],
        })

    def flush_sync(self) -> int:
        if not self._queue:
            return 0
        batch = []
        while self._queue and len(batch) < self._batch_size:
            batch.append(self._queue.popleft())
        payload = {
            "resourceSpans": [{
                "resource": {"attributes": [{"key": "service.name", "value": {"stringValue": self._service_name}}]},
                "scopeSpans": [{"scope": {"name": "hutaoapi"}, "spans": batch}],
            }]
        }
        try:
            resp = self._client.post(self._endpoint, json=payload)
            if 200 <= resp.status_code < 300:
                self.exported_spans += len(batch)
                return len(batch)
            self.export_errors += 1
        except Exception:
            self.export_errors += 1
        return 0

    async def _loop(self):
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self._flush_interval)
                break
            except asyncio.TimeoutError:
                if self._queue:
                    await asyncio.to_thread(self.flush_sync)

    async def start(self) -> None:
        if self._task is None:
            self._stop.clear()
            self._task = asyncio.create_task(self._loop())

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        if self._queue:
            await asyncio.to_thread(self.flush_sync)
        self._client.close()


class TelemetryMiddleware:
    """Attach W3C `traceparent`, observe lock-free Rust `Histogram`, and feed optional `OTLPExporter`."""

    def __init__(self, app, *, histogram: Histogram | None = None, exporter: OTLPExporter | None = None):
        self.app = app
        self.histogram = histogram or Histogram()
        self.exporter = exporter

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope.get("headers", ())}
        trace_id, span_id = parse_traceparent(headers.get("traceparent"))
        traceparent_out = f"00-{trace_id}-{span_id}-01".encode("ascii")
        state = scope.setdefault("state", {})
        state["trace_id"] = trace_id
        state["span_id"] = span_id
        start_ns = time.time_ns()
        t0 = time.perf_counter()
        status_holder = [500]

        async def wrapped_send(message):
            if message["type"] == "http.response.start":
                status_holder[0] = message.get("status", 200)
                hdrs = list(message.get("headers", ()))
                hdrs.append((b"traceparent", traceparent_out))
                message = {**message, "headers": hdrs}
            await send(message)

        try:
            await self.app(scope, receive, wrapped_send)
        finally:
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            self.histogram.observe_ms(elapsed_ms)
            if self.exporter is not None:
                self.exporter.record(
                    trace_id=trace_id,
                    span_id=span_id,
                    name=f"{scope.get('method', 'GET')} {scope.get('path', '/')}",
                    start_ns=start_ns,
                    end_ns=time.time_ns(),
                    status=status_holder[0],
                )
