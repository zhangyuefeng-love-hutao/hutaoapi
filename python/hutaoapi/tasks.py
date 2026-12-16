"""HutaoAPI native Rust-Cron Scheduler & Persistent Async TaskQueue (`hutaoapi.tasks`).

Replaces heavy Celery/APScheduler setups for single-node & edge deployments:
- `Scheduler`: 5-field Rust Cron (`_native.cron_next_timestamp`) & fixed-interval jobs
  with zero idle CPU polling, `max_instances`, `jitter`, and graceful shutdown.
- `TaskQueue`: Memory or SQLite WAL persistent async queue with exponential backoff retries,
  Dead Letter Queue (DLQ), lease recovery, progress reporting, and cancellation.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
import inspect
import json
import random
import sqlite3
import time
import uuid

from .rust import _native

__all__ = ["Scheduler", "TaskQueue"]


@dataclass
class _ScheduledJob:
    name: str
    func: object
    cron: str | None = None
    interval_secs: float | None = None
    max_instances: int = 1
    jitter_secs: float = 0.0
    running: int = 0
    runs: int = 0
    errors: int = 0
    last_run_at: float | None = None
    next_run_at: float | None = None


class Scheduler:
    """Zero-idle-spin Cron & Interval scheduler powered by Rust `cron_next_timestamp`."""

    def __init__(self):
        self._jobs: dict[str, _ScheduledJob] = {}
        self._tasks: list[asyncio.Task] = []
        self._stop = asyncio.Event()
        self._started = False

    def cron(self, expr: str, *, name: str | None = None, max_instances: int = 1, jitter: float = 0.0):
        # Validate expression immediately at registration time
        _native.cron_next_timestamp(expr, int(time.time()))

        def decorator(fn):
            job_name = name or fn.__name__
            self._jobs[job_name] = _ScheduledJob(
                name=job_name, func=fn, cron=expr, max_instances=max(1, max_instances), jitter_secs=max(0.0, jitter)
            )
            return fn

        return decorator

    def every(self, seconds: float, *, name: str | None = None, max_instances: int = 1, jitter: float = 0.0):
        if seconds <= 0:
            raise ValueError("interval seconds must be positive")

        def decorator(fn):
            job_name = name or fn.__name__
            self._jobs[job_name] = _ScheduledJob(
                name=job_name,
                func=fn,
                interval_secs=float(seconds),
                max_instances=max(1, max_instances),
                jitter_secs=max(0.0, jitter),
            )
            return fn

        return decorator

    async def _run_job_loop(self, job: _ScheduledJob):
        while not self._stop.is_set():
            now = time.time()
            if job.cron is not None:
                target = float(_native.cron_next_timestamp(job.cron, int(now)))
                delay = max(0.0, target - now)
            else:
                delay = job.interval_secs or 1.0
            if job.jitter_secs > 0:
                delay += random.uniform(0.0, job.jitter_secs)
            job.next_run_at = time.time() + delay
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=delay)
                break
            except asyncio.TimeoutError:
                pass
            if job.running >= job.max_instances:
                continue
            asyncio.create_task(self._invoke(job))

    async def _invoke(self, job: _ScheduledJob):
        job.running += 1
        job.last_run_at = time.time()
        try:
            res = job.func()
            if inspect.isawaitable(res):
                await res
            job.runs += 1
        except Exception:
            job.errors += 1
        finally:
            job.running -= 1

    async def start(self) -> None:
        if self._started:
            return
        self._stop.clear()
        self._started = True
        for job in self._jobs.values():
            self._tasks.append(asyncio.create_task(self._run_job_loop(job)))

    async def stop(self) -> None:
        self._stop.set()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
            self._tasks.clear()
        self._started = False

    def status(self) -> list[dict]:
        return [
            {
                "name": j.name,
                "cron": j.cron,
                "interval_secs": j.interval_secs,
                "running": j.running,
                "runs": j.runs,
                "errors": j.errors,
                "last_run_at": j.last_run_at,
                "next_run_at": j.next_run_at,
            }
            for j in self._jobs.values()
        ]


class TaskQueue:
    """Memory or SQLite WAL persistent async task queue with retries, backoff, DLQ & lease recovery."""

    def __init__(
        self,
        *,
        db_path: str | None = None,
        concurrency: int = 4,
        lease_secs: float = 60.0,
        poll_interval: float = 0.05,
    ):
        self._db_path = db_path or ":memory:"
        self._conn = sqlite3.connect(self._db_path, check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        if self._db_path != ":memory:":
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.execute(
            """
            CREATE TABLE IF NOT EXISTS hutao_tasks (
                id TEXT PRIMARY KEY,
                name TEXT NOT NULL,
                payload TEXT NOT NULL,
                status TEXT NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 0,
                max_retries INTEGER NOT NULL DEFAULT 3,
                available_at REAL NOT NULL,
                lease_until REAL NOT NULL DEFAULT 0,
                progress REAL NOT NULL DEFAULT 0,
                result TEXT,
                error TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            )
            """
        )
        self._conn.commit()
        self._handlers: dict[str, object] = {}
        self._concurrency = max(1, int(concurrency))
        self._lease_secs = max(1.0, float(lease_secs))
        self._poll_interval = max(0.01, float(poll_interval))
        self._workers: list[asyncio.Task] = []
        self._stop = asyncio.Event()
        self._wake = asyncio.Event()

    def task(self, name: str | None = None):
        def decorator(fn):
            key = name or fn.__name__
            self._handlers[key] = fn
            return fn

        return decorator

    def enqueue(self, name: str, payload: dict | None = None, *, max_retries: int = 3, delay_secs: float = 0.0) -> str:
        if name not in self._handlers:
            raise KeyError(f"Task handler {name!r} is not registered")
        tid = uuid.uuid4().hex
        now = time.time()
        self._conn.execute(
            """
            INSERT INTO hutao_tasks
            (id, name, payload, status, attempts, max_retries, available_at, created_at, updated_at)
            VALUES (?, ?, ?, 'pending', 0, ?, ?, ?, ?)
            """,
            (tid, name, json.dumps(payload or {}, ensure_ascii=False), max_retries, now + max(0.0, delay_secs), now, now),
        )
        self._conn.commit()
        self._wake.set()
        return tid

    def get(self, task_id: str) -> dict | None:
        row = self._conn.execute("SELECT * FROM hutao_tasks WHERE id = ?", (task_id,)).fetchone()
        if row is None:
            return None
        d = dict(row)
        d["payload"] = json.loads(d["payload"])
        if d["result"] is not None:
            try:
                d["result"] = json.loads(d["result"])
            except Exception:
                pass
        return d

    def cancel(self, task_id: str) -> bool:
        cur = self._conn.execute(
            "UPDATE hutao_tasks SET status='cancelled', updated_at=? WHERE id=? AND status='pending'",
            (time.time(), task_id),
        )
        self._conn.commit()
        return cur.rowcount > 0

    def dead_letters(self, limit: int = 50) -> list[dict]:
        rows = self._conn.execute(
            "SELECT * FROM hutao_tasks WHERE status='dead' ORDER BY updated_at DESC LIMIT ?", (limit,)
        ).fetchall()
        return [dict(r) for r in rows]

    def stats(self) -> dict:
        rows = self._conn.execute("SELECT status, COUNT(*) AS c FROM hutao_tasks GROUP BY status").fetchall()
        out = {"pending": 0, "running": 0, "completed": 0, "dead": 0, "cancelled": 0}
        for r in rows:
            out[r["status"]] = r["c"]
        return out

    def _claim_next(self):
        now = time.time()
        # Recover expired leases
        self._conn.execute(
            "UPDATE hutao_tasks SET status='pending', updated_at=? WHERE status='running' AND lease_until < ?",
            (now, now),
        )
        row = self._conn.execute(
            "SELECT * FROM hutao_tasks WHERE status='pending' AND available_at <= ? ORDER BY available_at ASC LIMIT 1",
            (now,),
        ).fetchone()
        if row is None:
            self._conn.commit()
            return None
        cur = self._conn.execute(
            "UPDATE hutao_tasks SET status='running', attempts=attempts+1, lease_until=?, updated_at=? WHERE id=? AND status='pending'",
            (now + self._lease_secs, now, row["id"]),
        )
        self._conn.commit()
        if cur.rowcount == 0:
            return None
        return dict(row)

    async def _worker_loop(self):
        while not self._stop.is_set():
            item = self._claim_next()
            if item is None:
                self._wake.clear()
                try:
                    await asyncio.wait_for(self._wake.wait(), timeout=self._poll_interval)
                except asyncio.TimeoutError:
                    pass
                continue
            tid = item["id"]
            fn = self._handlers.get(item["name"])
            payload = json.loads(item["payload"])
            attempts = item["attempts"] + 1
            max_retries = item["max_retries"]
            try:
                if inspect.iscoroutinefunction(fn):
                    res = await fn(payload)
                else:
                    res = await asyncio.to_thread(fn, payload)
                self._conn.execute(
                    "UPDATE hutao_tasks SET status='completed', progress=1.0, result=?, error=NULL, updated_at=? WHERE id=?",
                    (json.dumps(res, ensure_ascii=False, default=str), time.time(), tid),
                )
                self._conn.commit()
            except Exception as exc:
                now = time.time()
                if attempts <= max_retries:
                    backoff = min(60.0, 0.05 * (2 ** (attempts - 1)))
                    self._conn.execute(
                        "UPDATE hutao_tasks SET status='pending', available_at=?, error=?, updated_at=? WHERE id=?",
                        (now + backoff, str(exc), now, tid),
                    )
                else:
                    self._conn.execute(
                        "UPDATE hutao_tasks SET status='dead', error=?, updated_at=? WHERE id=?",
                        (str(exc), now, tid),
                    )
                self._conn.commit()

    async def start(self) -> None:
        if self._workers:
            return
        self._stop.clear()
        for _ in range(self._concurrency):
            self._workers.append(asyncio.create_task(self._worker_loop()))

    async def stop(self) -> None:
        self._stop.set()
        self._wake.set()
        if self._workers:
            await asyncio.gather(*self._workers, return_exceptions=True)
            self._workers.clear()

    def close(self) -> None:
        self._conn.close()
