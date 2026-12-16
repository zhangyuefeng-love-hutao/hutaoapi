"""Execution lifecycle, cancellation checkpoints, and sync/cleanup thread pools."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager, nullcontext
from contextvars import ContextVar, copy_context
from dataclasses import dataclass, field
from functools import partial
import sys
from time import perf_counter_ns

from ._responses import Response, _encode_json_bytes, json_default

__all__ = [
    "_CURRENT_EXECUTION",
    "_DIRECT_RESPONDED",
    "_Execution",
    "_NO_DEPENDENCIES",
    "_SyncRunner",
    "_Transports",
    "_call_in_context",
    "_call_sync_direct",
    "_close_uploads",
    "_execution_checkpoint",
    "_finish_worker",
    "_has_disk_uploads",
    "_run_cleanup",
    "_run_sync",
    "_run_sync_direct",
    "_threaded_context",
]

_NO_DEPENDENCIES = nullcontext()
_DIRECT_RESPONDED = object()
_CURRENT_EXECUTION = ContextVar("hutaoapi_execution", default=None)


@dataclass
class _Transports:
    tasks: set = field(default_factory=set)
    stopping: bool = False


class _Execution:
    __slots__ = ("job", "task", "busy", "pending", "metrics")

    def __init__(self, job, metrics):
        self.job = job
        self.task = None
        self.busy = self.pending = False
        self.metrics = metrics

    def cancel(self):
        if self.busy:
            self.pending = True
        elif self.task is not None and not self.task.done():
            self.pending = False
            self.task.cancel()

    def deliver_pending(self):
        if self.pending:
            self.cancel()

    def release(self):
        self.task = None
        if self.job is not None:
            self.job.finish_execution()
            self.job = None

    async def invoke(self, handler, job, sync_limit, active):
        token = _CURRENT_EXECUTION.set(self)
        try:
            await handler(job, sync_limit, active)
        finally:
            _CURRENT_EXECUTION.reset(token)
            self.release()

    def worker(self, queued_at, function, args):
        if queued_at is not None:
            self.job.observe_sync_wait((perf_counter_ns() - queued_at) // 1000)
        return function(*args)


def _execution_checkpoint():
    if (execution := _CURRENT_EXECUTION.get()) is not None and execution.pending:
        execution.pending = False
        raise asyncio.CancelledError


class _SyncRunner:
    """Dedicated per-server thread pool and optional concurrency semaphore for sync handlers."""

    __slots__ = ("executor", "limit", "cleanup")

    def __init__(self, executor: ThreadPoolExecutor, limit: asyncio.Semaphore | None):
        self.executor = executor
        self.limit = limit
        self.cleanup = ThreadPoolExecutor(max_workers=2, thread_name_prefix="hutao-cleanup")

    async def submit(self, function, args, *, keep_running=True):
        async with (self.limit if self.limit is not None else _NO_DEPENDENCIES):
            future = asyncio.get_running_loop().run_in_executor(self.executor, function, *args)
            return await (_finish_worker(future) if keep_running else future)

    async def managed(self, execution, function, args, *, cleanup=False):
        queued_at = perf_counter_ns() if execution.metrics else None
        async with (self.limit if not cleanup and self.limit is not None else _NO_DEPENDENCIES):
            loop = asyncio.get_running_loop()
            execution.busy = True
            try:
                executor = self.cleanup if cleanup else self.executor
                future = loop.run_in_executor(executor, execution.worker, queued_at, function, args)
                return await _finish_worker(future)
            finally:
                execution.busy = False
                if execution.pending:
                    # Resume the awaiting coroutine first, so a successful sync context
                    # entry installs its cleanup before cancellation is delivered.
                    loop.call_soon(execution.deliver_pending)


async def _finish_worker(future):
    try:
        return await asyncio.shield(future)
    except asyncio.CancelledError:
        while not future.done():
            try:
                await asyncio.shield(future)
            except asyncio.CancelledError:
                continue
            except Exception:
                break
        if not future.cancelled():
            future.exception()
        raise


async def _run_cleanup(control, func, *args):
    ctx = copy_context()
    executor = None
    if isinstance(control, _SyncRunner):
        if (execution := _CURRENT_EXECUTION.get()) is not None:
            return await control.managed(execution, _call_in_context, (ctx, func, args, {}), cleanup=True)
        executor = control.cleanup
    future = asyncio.get_running_loop().run_in_executor(executor, ctx.run, func, *args)
    return await _finish_worker(future)


def _close_uploads(job, uploads):
    if uploads:
        for upload in uploads:
            upload.file.close()
    job.close_files()


def _has_disk_uploads(job, uploads) -> bool:
    if uploads:
        for upload in uploads:
            if upload._is_disk():
                return True
    checker = getattr(job, "has_rolled_files", None)
    return bool(checker()) if checker is not None else False


def _call_in_context(ctx, func, args, kwargs):
    if kwargs:
        return ctx.run(partial(func, *args, **kwargs))
    if args:
        return ctx.run(func, *args)
    return ctx.run(func)


def _call_sync_direct(ctx, job, handler, values, status_code, uploads, form_route):
    result = ctx.run(partial(handler, **values)) if values else ctx.run(handler)
    if _CURRENT_EXECUTION.get() is not None and job.cancelled():
        return result
    rtype = type(result)
    if rtype is dict or rtype is list:
        if not form_route and hasattr(job, "respond_py_json"):
            job.respond_py_json(status_code, result, json_default, None)
            return _DIRECT_RESPONDED
        payload = _encode_json_bytes(result)
        if form_route and not _has_disk_uploads(job, uploads):
            _close_uploads(job, uploads)
            job.respond_json(status_code, payload, None)
        else:
            job.respond_json(status_code, payload, None)
            if form_route:
                _close_uploads(job, uploads)
        return _DIRECT_RESPONDED
    if rtype is Response and result.background is None:
        data = result.content or b""
        payload = data.encode() if isinstance(data, str) else data
        hdrs = list(result.headers.items()) if result.headers else None
        status = result.status_code or status_code
        if form_route and not _has_disk_uploads(job, uploads):
            _close_uploads(job, uploads)
            job.respond(status, result.media_type, payload, hdrs)
        else:
            job.respond(status, result.media_type, payload, hdrs)
            if form_route:
                _close_uploads(job, uploads)
        return _DIRECT_RESPONDED
    return result


async def _run_sync(sync_ctrl, func, /, *args, **kwargs):
    ctx = copy_context()
    if isinstance(sync_ctrl, _SyncRunner):
        if (execution := _CURRENT_EXECUTION.get()) is not None:
            return await sync_ctrl.managed(execution, _call_in_context, (ctx, func, args, kwargs))
        return await sync_ctrl.submit(_call_in_context, (ctx, func, args, kwargs))
    async with (sync_ctrl if sync_ctrl is not None else _NO_DEPENDENCIES):
        future = asyncio.get_running_loop().run_in_executor(None, _call_in_context, ctx, func, args, kwargs)
        return await _finish_worker(future)


async def _run_sync_direct(sync_ctrl, job, handler, values, status_code, uploads, form_route, *, keep_running):
    loop = asyncio.get_running_loop()
    ctx = copy_context()
    args = (ctx, job, handler, values, status_code, uploads, form_route)
    route_id = getattr(job, "route", None)
    if isinstance(sync_ctrl, _SyncRunner):
        if (execution := _CURRENT_EXECUTION.get()) is not None:
            if hasattr(sync_ctrl, "fast_executor"):
                return await sync_ctrl.managed(execution, _call_sync_direct, args, route_id=route_id)
            return await sync_ctrl.managed(execution, _call_sync_direct, args)
        if hasattr(sync_ctrl, "fast_executor"):
            return await sync_ctrl.submit(_call_sync_direct, args, keep_running=keep_running, route_id=route_id)
        return await sync_ctrl.submit(_call_sync_direct, args, keep_running=keep_running)
    async with (sync_ctrl if sync_ctrl is not None else _NO_DEPENDENCIES):
        future = loop.run_in_executor(None, _call_sync_direct, *args)
        return await (_finish_worker(future) if keep_running else future)


async def _run_coalesced(sync_ctrl, job, runner_fn, args, *, keep_running=True):
    """Execute a coalesced sync dependency + handler + teardown plan in a single worker hop."""
    loop = asyncio.get_running_loop()
    ctx = copy_context()
    call_args = (ctx, *args)
    route_id = getattr(job, "route", None)
    if isinstance(sync_ctrl, _SyncRunner):
        if (execution := _CURRENT_EXECUTION.get()) is not None:
            if hasattr(sync_ctrl, "fast_executor"):
                return await sync_ctrl.managed(execution, runner_fn, call_args, route_id=route_id)
            return await sync_ctrl.managed(execution, runner_fn, call_args)
        if hasattr(sync_ctrl, "fast_executor"):
            return await sync_ctrl.submit(runner_fn, call_args, keep_running=keep_running, route_id=route_id)
        return await sync_ctrl.submit(runner_fn, call_args, keep_running=keep_running)
    async with (sync_ctrl if sync_ctrl is not None else _NO_DEPENDENCIES):
        future = loop.run_in_executor(None, runner_fn, *call_args)
        return await (_finish_worker(future) if keep_running else future)


@asynccontextmanager
async def _threaded_context(manager, limit):
    if _CURRENT_EXECUTION.get() is not None:
        value = await _run_sync(limit, manager.__enter__)
    else:
        executor, slots = (limit.executor, limit.limit) if isinstance(limit, _SyncRunner) else (None, limit)
        async with (slots if slots is not None else _NO_DEPENDENCIES):
            pending = asyncio.get_running_loop().run_in_executor(executor, copy_context().run, manager.__enter__)
            try:
                value = await _finish_worker(pending)
            except asyncio.CancelledError as error:
                if not pending.cancelled() and pending.exception() is None:
                    await _run_cleanup(limit, manager.__exit__, type(error), error, error.__traceback__)
                raise
    try:
        yield value
    except BaseException:
        if not await _run_cleanup(limit, manager.__exit__, *sys.exc_info()):
            raise
    else:
        await _run_cleanup(limit, manager.__exit__, None, None, None)
