"""Microsecond-precision request/harness SpanRecorder backed by HutaoAPI Rust or pure-Python fallback."""

import time

try:
    from .rust import _native as _native_mod
    _NativeSpanRecorder = getattr(_native_mod, "SpanRecorder", None)
except Exception:
    _NativeSpanRecorder = None


class _PySpanRecorder:
    __slots__ = ("_origin_ns", "_spans")

    def __init__(self):
        self._origin_ns = time.perf_counter_ns()
        self._spans = []

    def begin(self, stage: str, engine: str, detail: str = "") -> int:
        span_id = len(self._spans) + 1
        self._spans.append({
            "id": span_id,
            "stage": str(stage),
            "engine": str(engine),
            "status": "running",
            "detail": str(detail),
            "_start_ns": time.perf_counter_ns(),
            "duration_us": 0,
            "_finished": False,
        })
        return span_id

    def end(self, span_id: int, status: str = "done", detail: str | None = None) -> float:
        for entry in self._spans:
            if entry["id"] == span_id:
                dur_us = max(0, (time.perf_counter_ns() - entry["_start_ns"]) // 1000)
                entry["duration_us"] = dur_us
                entry["status"] = str(status)
                entry["_finished"] = True
                if detail is not None:
                    entry["detail"] = str(detail)
                return round(dur_us / 1000.0, 2)
        return 0.0

    def record(self, stage: str, engine: str, duration_us: int, status: str = "done", detail: str = "") -> int:
        span_id = len(self._spans) + 1
        self._spans.append({
            "id": span_id,
            "stage": str(stage),
            "engine": str(engine),
            "status": str(status),
            "detail": str(detail),
            "_start_ns": time.perf_counter_ns(),
            "duration_us": int(duration_us),
            "_finished": True,
        })
        return span_id

    def total_ms(self) -> float:
        return round(max(0, (time.perf_counter_ns() - self._origin_ns) // 1000) / 1000.0, 2)

    def snapshot(self) -> list[dict]:
        out = []
        now = time.perf_counter_ns()
        for entry in self._spans:
            dur_us = entry["duration_us"] if entry["_finished"] else max(0, (now - entry["_start_ns"]) // 1000)
            out.append({
                "id": entry["id"],
                "stage": entry["stage"],
                "engine": entry["engine"],
                "status": entry["status"],
                "duration_us": dur_us,
                "duration_ms": round(dur_us / 1000.0, 2),
                "detail": entry["detail"],
            })
        return out


SpanRecorder = _NativeSpanRecorder or _PySpanRecorder

__all__ = ["SpanRecorder"]
