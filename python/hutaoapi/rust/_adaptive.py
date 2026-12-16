"""Bounded adaptive thread scheduling with lazy fast/slow isolation and GIL lag protection."""

from __future__ import annotations

import asyncio
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from time import monotonic, perf_counter_ns, thread_time_ns

from ._execution import _NO_DEPENDENCIES, _SyncRunner, _finish_worker

__all__ = ["_AdaptiveSyncRunner", "_DynamicGate"]


class _DynamicGate:
    """Async concurrency gate whose effective limit can contract/expand within a hard ceiling."""

    __slots__ = ("max_limit", "effective_limit", "_in_flight", "_waiters")

    def __init__(self, max_limit: int):
        self.max_limit = max(1, int(max_limit))
        self.effective_limit = self.max_limit
        self._in_flight = 0
        self._waiters: deque[asyncio.Future] = deque()

    def set_limit(self, new_limit: int) -> None:
        clamped = max(1, min(self.max_limit, int(new_limit)))
        if clamped == self.effective_limit:
            return
        self.effective_limit = clamped
        self._wake()

    def _wake(self) -> None:
        while self._waiters and self._in_flight < self.effective_limit:
            fut = self._waiters.popleft()
            if not fut.done():
                self._in_flight += 1
                fut.set_result(None)

    async def acquire(self) -> None:
        if self._in_flight < self.effective_limit and not self._waiters:
            self._in_flight += 1
            return
        fut = asyncio.get_running_loop().create_future()
        self._waiters.append(fut)
        try:
            await fut
        except BaseException:
            if not fut.done():
                fut.cancel()
            else:
                self.release()
            raise

    def release(self) -> None:
        self._in_flight -= 1
        self._wake()

    async def __aenter__(self):
        await self.acquire()
        return self

    async def __aexit__(self, exc_type, exc, tb):
        self.release()
        return False


class _RouteProfile:
    __slots__ = ("ewma_us", "min_us", "cpu_ratio", "samples", "slow")

    def __init__(self):
        self.ewma_us = 0.0
        self.min_us = 0.0
        self.cpu_ratio = 0.25
        self.samples = 0
        self.slow = False

    def observe(self, wall_us: float, cpu_ratio: float | None) -> bool:
        """Update EWMA and return True if this route just transitioned to slow."""
        self.samples += 1
        if self.ewma_us == 0.0:
            self.ewma_us = wall_us
            self.min_us = wall_us
        else:
            self.ewma_us = self.ewma_us * 0.8 + wall_us * 0.2
            if wall_us < self.min_us:
                self.min_us = wall_us
            else:
                self.min_us = self.min_us * 0.995 + wall_us * 0.005
        if cpu_ratio is not None:
            self.cpu_ratio = self.cpu_ratio * 0.75 + cpu_ratio * 0.25
        became_slow = False
        if not self.slow and self.ewma_us > 4000.0:
            self.slow = True
            became_slow = True
        elif self.slow and self.ewma_us < 2500.0:
            self.slow = False
        return became_slow


class _AdaptiveSyncRunner(_SyncRunner):
    """Adaptive sync runner strictly bounded by user sync_concurrency and OS thread budget.

    - Zero-overhead hot path when healthy: samples 1 in 16 requests; keeps full pool
      capacity until a slow route (>4 ms) is actually observed, then isolates fast routes
      onto a dedicated fast pool to prevent Head-of-Line Blocking.
    - Uses Gradient2/AIMD inside [min_limit, max_limit] when real contention (>1.5 ms RTT)
      is detected.
    - Monitors Rust Bridge event-loop lag (`bridge.lag_us()`) and worker `cpu_ratio`;
      only engages GIL throttling when event-loop lag exceeds 5 ms.
    """

    __slots__ = (
        "fast_executor",
        "gate",
        "gil_gate",
        "bridge",
        "min_limit",
        "max_limit",
        "_profiles",
        "_has_slow_routes",
        "_gil_throttling",
        "_dispatches",
        "_last_adjust",
        "_window_sum_us",
        "_window_count",
        "_long_rtt_us",
        "_fast_dispatches",
        "_slow_dispatches",
        "_gil_throttles",
    )

    def __init__(
        self,
        total_workers: int,
        concurrency_limit: int | None,
        bridge=None,
    ):
        total = max(1, int(total_workers))
        slow_exec = ThreadPoolExecutor(max_workers=total, thread_name_prefix="hutao-sync")
        if total >= 8:
            fast_workers = max(4, min(8, total // 4))
            self.fast_executor = ThreadPoolExecutor(max_workers=fast_workers, thread_name_prefix="hutao-fast")
        else:
            self.fast_executor = slow_exec
        self.max_limit = concurrency_limit if concurrency_limit is not None else total
        self.min_limit = max(2, min(4, self.max_limit))
        self.gate = _DynamicGate(concurrency_limit) if concurrency_limit is not None else None
        self.gil_gate = _DynamicGate(max(2, min(4, self.max_limit)))
        super().__init__(slow_exec, self.gate)
        self.bridge = bridge
        self._profiles: dict[int, _RouteProfile] = {}
        self._has_slow_routes = False
        self._gil_throttling = False
        self._dispatches = 0
        self._last_adjust = monotonic()
        self._window_sum_us = 0.0
        self._window_count = 0
        self._long_rtt_us = 0.0
        self._fast_dispatches = 0
        self._slow_dispatches = 0
        self._gil_throttles = 0

    def _profile(self, route_id: int) -> _RouteProfile:
        prof = self._profiles.get(route_id)
        if prof is None:
            prof = _RouteProfile()
            if len(self._profiles) < 1024:
                self._profiles[route_id] = prof
        return prof

    def _choose_executor(self, route_id: int | None) -> tuple[ThreadPoolExecutor, _RouteProfile | None]:
        if route_id is None:
            self._slow_dispatches += 1
            return self.executor, None
        prof = self._profile(route_id)
        if self._has_slow_routes and not prof.slow and self.fast_executor is not self.executor:
            self._fast_dispatches += 1
            return self.fast_executor, prof
        self._slow_dispatches += 1
        return self.executor, prof

    def _maybe_adjust(self, wall_us: float) -> None:
        self._window_sum_us += wall_us
        self._window_count += 1
        now = monotonic()
        if self._window_count < 16 and (now - self._last_adjust) < 0.2:
            return
        short_rtt = self._window_sum_us / max(1, self._window_count)
        self._window_sum_us = 0.0
        self._window_count = 0
        self._last_adjust = now

        if self._long_rtt_us == 0.0:
            self._long_rtt_us = short_rtt
        elif short_rtt < self._long_rtt_us:
            self._long_rtt_us = self._long_rtt_us * 0.7 + short_rtt * 0.3
        else:
            self._long_rtt_us = self._long_rtt_us * 0.95 + short_rtt * 0.05

        lag_us = self.bridge.lag_us() if self.bridge is not None and hasattr(self.bridge, "lag_us") else 0
        if lag_us > 5000:
            self._gil_throttling = True
            self._gil_throttles += 1
            self.gil_gate.set_limit(1 if lag_us > 12000 else 2)
        elif lag_us < 1500:
            self._gil_throttling = False
            if self.gil_gate.effective_limit < self.gil_gate.max_limit:
                self.gil_gate.set_limit(self.gil_gate.effective_limit + 1)

        if self.gate is None:
            return
        current = self.gate.effective_limit
        # Only contract on real contention (RTT >= 1.5 ms or severe event-loop lag), never micro-jitter.
        if lag_us > 6000:
            self.gate.set_limit(max(self.min_limit, int(current * 0.8)))
        elif short_rtt >= 1500.0:
            gradient = min(1.0, max(0.5, self._long_rtt_us / max(short_rtt, 1.0)))
            if gradient < 0.78:
                self.gate.set_limit(max(self.min_limit, int(current * gradient)))
            elif gradient >= 0.92 and lag_us < 2000 and current < self.max_limit:
                self.gate.set_limit(current + 1)
        elif lag_us < 2000 and current < self.max_limit:
            self.gate.set_limit(current + 1)

    def _run_timed(self, prof: _RouteProfile | None, sample_cpu: bool, function, args):
        t0 = perf_counter_ns()
        c0 = thread_time_ns() if sample_cpu else 0
        try:
            return function(*args)
        finally:
            wall_ns = max(1, perf_counter_ns() - t0)
            wall_us = wall_ns / 1000.0
            ratio = ((thread_time_ns() - c0) / wall_ns) if sample_cpu else None
            if prof is not None and prof.observe(wall_us, ratio):
                self._has_slow_routes = True
            self._maybe_adjust(wall_us)

    async def submit(self, function, args, *, keep_running=True, route_id: int | None = None):
        executor, prof = self._choose_executor(route_id)
        self._dispatches += 1
        should_sample = (self._dispatches & 15) == 1 or (prof is not None and prof.samples < 4)
        high_gil = self._gil_throttling and prof is not None and prof.cpu_ratio >= 0.6
        gate = self.gate if self.gate is not None else _NO_DEPENDENCIES
        gil_guard = self.gil_gate if high_gil else _NO_DEPENDENCIES
        async with gate, gil_guard:
            loop = asyncio.get_running_loop()
            if should_sample:
                sample_cpu = prof is not None and (prof.samples & 3) == 0
                future = loop.run_in_executor(executor, self._run_timed, prof, sample_cpu, function, args)
            else:
                future = loop.run_in_executor(executor, function, *args)
            return await (_finish_worker(future) if keep_running else future)

    async def managed(self, execution, function, args, *, cleanup=False, route_id: int | None = None):
        queued_at = perf_counter_ns() if execution.metrics else None
        if cleanup:
            return await super().managed(execution, function, args, cleanup=True)
        executor, prof = self._choose_executor(route_id)
        self._dispatches += 1
        should_sample = (self._dispatches & 15) == 1 or (prof is not None and prof.samples < 4)
        high_gil = self._gil_throttling and prof is not None and prof.cpu_ratio >= 0.6
        gate = self.gate if self.gate is not None else _NO_DEPENDENCIES
        gil_guard = self.gil_gate if high_gil else _NO_DEPENDENCIES
        async with gate, gil_guard:
            loop = asyncio.get_running_loop()
            execution.busy = True
            try:
                if should_sample:
                    sample_cpu = prof is not None and (prof.samples & 3) == 0
                    future = loop.run_in_executor(
                        executor,
                        self._run_timed,
                        prof,
                        sample_cpu,
                        execution.worker,
                        (queued_at, function, args),
                    )
                else:
                    future = loop.run_in_executor(executor, execution.worker, queued_at, function, args)
                return await _finish_worker(future)
            finally:
                execution.busy = False
                if execution.pending:
                    loop.call_soon(execution.deliver_pending)

    def shutdown(self) -> None:
        self.executor.shutdown(wait=False)
        if self.fast_executor is not self.executor:
            self.fast_executor.shutdown(wait=False)
        self.cleanup.shutdown(wait=False)

    def snapshot(self) -> dict:
        lag = self.bridge.lag_us() if self.bridge is not None and hasattr(self.bridge, "lag_us") else 0
        return {
            "enabled": True,
            "max_limit": self.max_limit,
            "effective_limit": self.gate.effective_limit if self.gate is not None else self.max_limit,
            "gil_limit": self.gil_gate.effective_limit,
            "gil_throttling": self._gil_throttling,
            "has_slow_routes": self._has_slow_routes,
            "bridge_lag_us": lag,
            "fast_dispatches": self._fast_dispatches,
            "slow_dispatches": self._slow_dispatches,
            "gil_throttles": self._gil_throttles,
            "tracked_routes": len(self._profiles),
        }
