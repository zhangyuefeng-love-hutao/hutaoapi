"""Uvicorn-compatible native Rust+Python runner with import string loading and hot-reload."""

import importlib
import os
from pathlib import Path
import signal
import subprocess
import sys
import time

__all__ = ["check_app", "load_app", "run"]


def load_app(target, *, factory: bool = False, app_dir: str | None = None):
    """Resolve either a HutaoAPI instance or a 'module.path:attr' import string."""
    if app_dir:
        resolved = str(Path(app_dir).resolve())
        if resolved not in sys.path:
            sys.path.insert(0, resolved)
    elif os.getcwd() not in sys.path:
        sys.path.insert(0, os.getcwd())

    if isinstance(target, str):
        module_name, sep, attr_path = target.partition(":")
        if not sep or not module_name or not attr_path:
            raise ValueError(f"Import string must be in 'module:attribute' format, got {target!r}")
        module = importlib.import_module(module_name)
        obj = module
        for part in attr_path.split("."):
            obj = getattr(obj, part)
        target = obj

    if factory:
        if not callable(target):
            raise TypeError("factory=True requires a callable returning a HutaoAPI instance")
        target = target()

    from .native import HutaoAPI

    if not isinstance(target, HutaoAPI):
        raise TypeError("hutaoapi.run() requires a HutaoAPI instance or 'module:app' import string")
    return target


def _snapshot_py_files(dirs: list[Path]) -> dict[str, int]:
    state: dict[str, int] = {}
    skip = {"__pycache__", ".git", ".venv", "venv", "node_modules", "target", "build", "dist"}
    for root_dir in dirs:
        if not root_dir.exists():
            continue
        for current, subdirs, files in os.walk(root_dir):
            subdirs[:] = [d for d in subdirs if d not in skip]
            for name in files:
                if name.endswith(".py"):
                    full = os.path.join(current, name)
                    try:
                        state[full] = os.stat(full).st_mtime_ns
                    except OSError:
                        pass
    return state


def _run_with_reload(target: str, *, host: str, port: int, reload_dirs, factory: bool,
                     app_dir: str | None, loop: str, batch_size: int, log_level: str,
                     access_log: bool = True, log_format: str = "text",
                     env_file: str | None = None, proxy_headers: bool = False,
                     forwarded_allow_ips: str = "127.0.0.1,::1",
                     ssl_certfile: str | None = None, ssl_keyfile: str | None = None,
                     ssl_reload: bool = False, http2: bool = True):
    from . import _native

    dirs = [Path(d).resolve() for d in (reload_dirs or [app_dir or "."])]
    dir_strs = [str(d) for d in dirs]
    cmd = [
        sys.executable, "-m", "hutaoapi", target,
        "--host", str(host), "--port", str(port),
        "--loop", str(loop), "--batch-size", str(batch_size),
        "--log-level", str(log_level), "--log-format", str(log_format),
    ]
    if not access_log:
        cmd.append("--no-access-log")
    if factory:
        cmd.append("--factory")
    if app_dir:
        cmd.extend(["--app-dir", str(app_dir)])
    if env_file:
        cmd.extend(["--env-file", str(env_file)])
    if proxy_headers:
        cmd.append("--proxy-headers")
        cmd.extend(["--forwarded-allow-ips", str(forwarded_allow_ips)])
    if ssl_certfile:
        cmd.extend(["--ssl-certfile", str(ssl_certfile)])
    if ssl_keyfile:
        cmd.extend(["--ssl-keyfile", str(ssl_keyfile)])
    if ssl_reload:
        cmd.append("--ssl-reload")
    if not http2:
        cmd.append("--no-http2")

    rust_watch = getattr(_native, "watch_changes", None)
    if log_level.lower() not in ("warning", "error", "critical"):
        engine = "Rust watcher" if rust_watch is not None else "Python watcher"
        print(f"HutaoAPI reloader ({engine}) watching {', '.join(dir_strs)}", flush=True)

    snapshot = None if rust_watch is not None else _snapshot_py_files(dirs)
    proc = subprocess.Popen(cmd)
    try:
        while True:
            changed = False
            if rust_watch is not None:
                hits = rust_watch(dir_strs, ["py", "env"], None, 150, 500)
                changed = bool(hits)
            else:
                time.sleep(0.5)
                current = _snapshot_py_files(dirs)
                if current != snapshot:
                    snapshot = current
                    changed = True
            if changed:
                if log_level.lower() not in ("warning", "error", "critical"):
                    print("HutaoAPI detected code change, restarting server...", flush=True)
                proc.terminate()
                try:
                    proc.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
                proc = subprocess.Popen(cmd)
    except KeyboardInterrupt:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()


def _run_multi_workers(target: str, *, workers: int, host: str, port: int, factory: bool,
                       app_dir: str | None, loop: str, batch_size: int, log_level: str,
                       access_log: bool, log_format: str, env_file: str | None = None,
                       proxy_headers: bool = False, forwarded_allow_ips: str = "127.0.0.1,::1",
                       ssl_certfile: str | None = None, ssl_keyfile: str | None = None,
                       ssl_reload: bool = False, http2: bool = True):
    if os.name != "posix":
        print(
            f"WARNING:  Multi-process --workers={workers} uses SO_REUSEPORT on Linux/macOS; "
            "falling back to single-process multi-thread mode on Windows.",
            flush=True,
        )
        instance = load_app(target, factory=factory, app_dir=app_dir)
        instance.run(
            host=host, port=port, loop=loop, batch_size=batch_size,
            log_level=log_level, access_log=access_log, log_format=log_format,
            proxy_headers=proxy_headers, forwarded_allow_ips=forwarded_allow_ips,
            ssl_certfile=ssl_certfile, ssl_keyfile=ssl_keyfile, ssl_reload=ssl_reload, http2=http2,
        )
        return

    cmd = [
        sys.executable, "-m", "hutaoapi", target,
        "--host", str(host), "--port", str(port),
        "--loop", str(loop), "--batch-size", str(batch_size),
        "--log-level", str(log_level), "--log-format", str(log_format),
        "--reuse-port",
    ]
    if not access_log:
        cmd.append("--no-access-log")
    if factory:
        cmd.append("--factory")
    if app_dir:
        cmd.extend(["--app-dir", str(app_dir)])
    if env_file:
        cmd.extend(["--env-file", str(env_file)])
    if proxy_headers:
        cmd.append("--proxy-headers")
        cmd.extend(["--forwarded-allow-ips", str(forwarded_allow_ips)])
    if ssl_certfile:
        cmd.extend(["--ssl-certfile", str(ssl_certfile)])
    if ssl_keyfile:
        cmd.extend(["--ssl-keyfile", str(ssl_keyfile)])
    if ssl_reload:
        cmd.append("--ssl-reload")
    if not http2:
        cmd.append("--no-http2")

    quiet = log_level.lower() in ("warning", "error", "critical")
    if not quiet:
        print(f"INFO:     Starting HutaoAPI master with {workers} workers on http://{host}:{port}", flush=True)

    stopping = False
    procs: list[subprocess.Popen] = []

    def handle_stop(signum, _frame):
        nonlocal stopping
        stopping = True
        for proc in procs:
            if proc.poll() is None:
                proc.terminate()

    prev_term = signal.signal(signal.SIGTERM, handle_stop)
    prev_int = signal.signal(signal.SIGINT, handle_stop)
    try:
        for _ in range(workers):
            procs.append(subprocess.Popen(cmd))
        while not stopping:
            alive = 0
            for idx, proc in enumerate(procs):
                rc = proc.poll()
                if rc is None:
                    alive += 1
                elif not stopping:
                    if not quiet:
                        print(f"WARNING:  Worker pid={proc.pid} exited ({rc}), respawning...", flush=True)
                    procs[idx] = subprocess.Popen(cmd)
                    alive += 1
            if alive == 0:
                break
            time.sleep(0.25)
    finally:
        signal.signal(signal.SIGTERM, prev_term)
        signal.signal(signal.SIGINT, prev_int)
        for proc in procs:
            if proc.poll() is None:
                proc.terminate()
        for proc in procs:
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()


def check_app(target, *, factory: bool = False, app_dir: str | None = None) -> dict:
    """Validate application loading, native routes, middleware, OpenAPI 3.1, and external stack imports."""
    instance = load_app(target, factory=factory, app_dir=app_dir)
    native_routes, mounts, static_mounts = instance._native_routes(native_static=True)
    schema = instance.openapi()
    external_stacks = [
        name for name in ("fastapi", "starlette", "uvicorn", "pydantic")
        if name in sys.modules
    ]
    warnings = []
    if "fastapi" in external_stacks or "starlette" in external_stacks:
        warnings.append(
            "External ASGI framework imported alongside HutaoAPI "
            f"({', '.join(n for n in external_stacks if n in ('fastapi', 'starlette'))}); "
            "switch imports to `hutaoapi` to save ~10-20 MiB idle RSS."
        )
    if "pydantic" in external_stacks:
        warnings.append(
            "Pydantic v2 imported (~8.5-9.1 MiB disk); migrate DTOs to native `hutaoapi.BaseModel` "
            "for ~3 MiB zero-dependency footprint."
        )
    from . import _native
    compiled_features = _native.build_features() if hasattr(_native, "build_features") else []
    return {
        "title": instance._api_info.get("title", "HutaoAPI"),
        "version": instance._api_info.get("version", ""),
        "routes": len(native_routes),
        "mounts": len(mounts),
        "static_mounts": len(static_mounts),
        "openapi_paths": len(schema.get("paths", {})),
        "io_workers": instance._io_workers,
        "gzip": instance._gzip_options is not None,
        "cors": instance._cors_options is not None,
        "metrics_url": instance._metrics_url,
        "compiled_features": compiled_features,
        "loaded_external_stacks": external_stacks,
        "migration_warnings": warnings,
    }


def run(app, *, host: str = "127.0.0.1", port: int = 8000, reload: bool = False,
        reload_dirs: list[str] | tuple[str, ...] | None = None,
        factory: bool = False, app_dir: str | None = None,
        log_level: str = "info", access_log: bool = True, log_format: str = "text",
        loop: str = "asyncio", batch_size: int = 8, workers: int = 1, reuse_port: bool = False,
        env_file: str | None = None, proxy_headers: bool = False,
        forwarded_allow_ips: str = "127.0.0.1,::1",
        ssl_certfile: str | None = None, ssl_keyfile: str | None = None,
        ssl_reload: bool = False, http2: bool = True):
    """Run a HutaoAPI application using the native Rust HTTP server (uvicorn.run-compatible)."""
    if type(workers) is not int or workers < 1:
        raise ValueError("workers must be a positive integer")
    if env_file:
        from .env import load_dotenv
        load_dotenv(env_file, override=False)
    if reload:
        if not isinstance(app, str):
            raise ValueError("reload=True requires an import string such as 'main:app'")
        _run_with_reload(
            app, host=host, port=port, reload_dirs=reload_dirs, factory=factory,
            app_dir=app_dir, loop=loop, batch_size=batch_size, log_level=log_level,
            access_log=access_log, log_format=log_format, env_file=env_file,
            proxy_headers=proxy_headers, forwarded_allow_ips=forwarded_allow_ips,
            ssl_certfile=ssl_certfile, ssl_keyfile=ssl_keyfile, ssl_reload=ssl_reload, http2=http2,
        )
        return
    if workers > 1:
        if not isinstance(app, str):
            raise ValueError("workers > 1 requires an import string such as 'main:app'")
        _run_multi_workers(
            app, workers=workers, host=host, port=port, factory=factory,
            app_dir=app_dir, loop=loop, batch_size=batch_size, log_level=log_level,
            access_log=access_log, log_format=log_format, env_file=env_file,
            proxy_headers=proxy_headers, forwarded_allow_ips=forwarded_allow_ips,
            ssl_certfile=ssl_certfile, ssl_keyfile=ssl_keyfile, ssl_reload=ssl_reload, http2=http2,
        )
        return

    instance = load_app(app, factory=factory, app_dir=app_dir)
    instance.run(
        host=host, port=port, loop=loop, batch_size=batch_size,
        log_level=log_level, access_log=access_log, log_format=log_format,
        reuse_port=reuse_port, proxy_headers=proxy_headers,
        forwarded_allow_ips=forwarded_allow_ips,
        ssl_certfile=ssl_certfile, ssl_keyfile=ssl_keyfile, ssl_reload=ssl_reload, http2=http2,
    )
