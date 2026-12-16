"""Compare installed HutaoAPI and FastAPI packages over loopback HTTP/1.1."""

import argparse
import http.client
import inspect
import json
import os
import platform
import socket
import statistics
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from importlib import import_module
from importlib.metadata import PackageNotFoundError, version
from importlib.util import find_spec
from pathlib import Path


PAYLOAD = {"message": "胡桃", "values": list(range(40))}
CASES = {
    "health": ("GET", "/health", None, {"status": "ok"}),
    "params": ("GET", "/items/42?limit=20", None, {"item_id": 42, "limit": 20}),
    "multi_params": (
        "GET", "/items/42/filter?tag=blue&enabled=true&limit=20&offset=5&ratio=0.5",
        None, {"item_id": 42, "tag": "blue", "enabled": True, "limit": 20, "offset": 5, "ratio": 0.5},
    ),
    "echo": ("POST", "/echo", json.dumps(PAYLOAD).encode(), PAYLOAD),
    "sync": ("GET", "/sync", None, {"mode": "sync"}),
}


def pin_cpu(role):
    cores = os.environ.get(f"BENCH_{role.upper()}_CORES", "")
    if cores:
        cpu_ids = [int(cpu) for cpu in cores.split(",")]
        if sys.platform == "win32":
            import psutil

            psutil.Process().cpu_affinity(cpu_ids)
        else:
            os.sched_setaffinity(0, cpu_ids)


def affinity_arguments(parser):
    parser.add_argument("--client-cores", default="", help="Comma-separated client CPU IDs (Windows requires psutil)")
    parser.add_argument("--server-cores", default="", help="Comma-separated server CPU IDs (Windows requires psutil)")


def set_affinity(options):
    os.environ.update(BENCH_CLIENT_CORES=options.client_cores, BENCH_SERVER_CORES=options.server_cores)
    pin_cpu("client")


def environment():
    packages = {}
    for package in ("hutaoapi", "fastapi", "uvicorn", "uvloop", "httptools", "starlette", "pydantic"):
        try:
            packages[package] = version(package)
        except PackageNotFoundError:
            packages[package] = None
    return {
        "platform": platform.platform(),
        "python": platform.python_version(),
        "packages": packages,
        "client_cores": os.environ.get("BENCH_CLIENT_CORES", ""),
        "server_cores": os.environ.get("BENCH_SERVER_CORES", ""),
    }


def native_package():
    return import_module("hutaoapi.rust" if find_spec("hutaoapi.rust") else "hutaoapi")


def serve(framework, port):
    async def health():
        return {"status": "ok"}

    async def item(item_id: int, limit: int = 10):
        return {"item_id": item_id, "limit": limit}

    async def filter_items(item_id: int, tag: str, enabled: bool, limit: int, offset: int, ratio: float):
        return dict(item_id=item_id, tag=tag, enabled=enabled, limit=limit, offset=offset, ratio=ratio)

    def sync_route():
        return {"mode": "sync"}

    if framework == "hutaoapi":
        native = native_package()
        Request = native.Request
        app = native.HutaoAPI()

        if inspect.iscoroutinefunction(Request.json):
            async def echo(request: Request):
                return await request.json()
        else:
            async def echo(request: Request):
                return request.json()

    else:
        import uvicorn
        package = import_module("fastapi")
        Request = package.Request
        app = package.FastAPI()

        async def echo(request: Request):
            return await request.json()

    # Identical wire response, but a global call forces per-request Python dispatch.
    async def dynamic():
        return dict(status="ok")

    app.get("/dynamic")(dynamic)
    app.get("/health")(health)
    app.get("/items/{item_id}")(item)
    app.get("/items/{item_id}/filter")(filter_items)
    app.post("/echo")(echo)
    app.get("/sync")(sync_route)

    if framework == "hutaoapi":
        log_options = ({"log_level": "warning", "access_log": False}
                       if "access_log" in inspect.signature(app.run).parameters else {})
        app.run(port=port, **log_options)
    else:
        uvicorn.run(app, host="127.0.0.1", port=port, workers=1, http="httptools",
                    loop="asyncio" if sys.platform == "win32" else "uvloop",
                    access_log=False, log_level="warning", server_header=False,
                    date_header=False)


def exchange(connection, case):
    method, path, body, _ = case[:4]
    headers = {"Content-Type": "application/json"} if body is not None else {}
    if len(case) == 5:
        headers.update(case[4])
    connection.request(method, path, body=body, headers=headers)
    response = connection.getresponse()
    payload = response.read()
    if response.status != 200:
        raise RuntimeError(f"{method} {path} returned HTTP {response.status}")
    return payload


@contextmanager
def running(framework, *, script=__file__, cases=CASES, process_info=False, executable=sys.executable, keep_pythonpath=False):
    with socket.socket() as reservation:
        reservation.bind(("127.0.0.1", 0))
        port = reservation.getsockname()[1]
    command = [executable, str(script), "--serve", framework, "--port", str(port)]
    environment = None
    if executable != sys.executable and not keep_pythonpath:
        environment = os.environ.copy()
        environment.pop("PYTHONPATH", None)
    with subprocess.Popen(command, env=environment) as process:
        launcher = None
        if sys.platform == "win32":
            import psutil

            launcher = psutil.Process(process.pid)
        try:
            deadline = time.monotonic() + 10
            while True:
                if process.poll() is not None:
                    raise RuntimeError(f"{framework} server exited with code {process.returncode}")
                connection = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
                try:
                    if cases is None:
                        connection.connect()
                    else:
                        exchange(connection, cases["health"])
                    break
                except OSError:
                    if time.monotonic() >= deadline:
                        raise
                    time.sleep(0.05)
                finally:
                    connection.close()

            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
            try:
                for name, case in (cases or {}).items():
                    payload = exchange(connection, case)
                    actual = payload if isinstance(case[3], bytes) else json.loads(payload)
                    if actual != case[3]:
                        raise RuntimeError(f"{framework} returned a different body for {name}")
            finally:
                connection.close()
            pid = process.pid
            if process_info and launcher is not None:
                # A Windows virtual environment may launch the real interpreter as a child.
                interpreter = next((child for child in launcher.children() if child.name().lower() == "python.exe"), None)
                if interpreter is not None:
                    pid = interpreter.pid
            yield (port, pid) if process_info else port
        finally:
            if launcher is not None:
                children = launcher.children(recursive=True)
                for child in children:
                    try:
                        child.terminate()
                    except psutil.NoSuchProcess:
                        pass
                psutil.wait_procs(children, timeout=5)
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()


def measure(port, case, concurrency, requests, *, reconnect=False, warmup=10):
    warm = threading.Barrier(concurrency, timeout=20)

    def worker():
        connection = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
        try:
            def ensure_nodelay():
                if connection.sock is None:
                    connection.connect()
                try:
                    connection.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                except OSError:
                    pass

            for _ in range(warmup):
                ensure_nodelay()
                exchange(connection, case)
                if reconnect:
                    connection.close()
            if not reconnect and not warmup:
                ensure_nodelay()
            warm.wait()
            started = time.perf_counter_ns()
            timings = []
            for _ in range(requests):
                if reconnect:
                    ensure_nodelay()
                before = time.perf_counter_ns()
                exchange(connection, case)
                if reconnect:
                    connection.close()
                timings.append((time.perf_counter_ns() - before) / 1e6)
            return started, time.perf_counter_ns(), timings
        finally:
            connection.close()

    with ThreadPoolExecutor(max_workers=concurrency) as pool:
        workers = list(pool.map(lambda _: worker(), range(concurrency)))
    samples = [sample for _, _, timings in workers for sample in timings]
    duration = max(end for _, end, _ in workers) - min(start for start, _, _ in workers)
    percentiles = statistics.quantiles(samples, n=100)
    return {
        "p50_ms": statistics.median(samples),
        "p95_ms": percentiles[94],
        "p99_ms": percentiles[98],
        "requests_per_second": len(samples) * 1e9 / duration,
        "requests": len(samples),
        "errors": 0,
    }


def process_resources(pid):
    if sys.platform == "linux":
        status = Path(f"/proc/{pid}/status").read_text()
        memory = {key: int(value.split()[0]) / 1024 for line in status.splitlines()
                  for key, _, value in [line.partition(":")] if key in ("VmRSS", "VmHWM")}
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
        return {**memory, "cpu_seconds": (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")}
    import psutil

    process = psutil.Process(pid)
    memory, cpu = process.memory_info(), process.cpu_times()
    return {"VmRSS": memory.rss / 2**20, "VmHWM": getattr(memory, "peak_wset", memory.rss) / 2**20,
            "cpu_seconds": cpu.user + cpu.system}


def measure_process(port, pid, case, concurrency, requests, *, warmup=10):
    before = process_resources(pid)
    row = measure(port, case, concurrency, requests, warmup=warmup)
    used = process_resources(pid)["cpu_seconds"] - before["cpu_seconds"]
    return {**row, "server_cpu_ms_per_1000_requests": used * 1_000_000 / (row["requests"] + warmup * concurrency)}


def compare(rounds, requests, baseline_python=None, previous_python=None, reference_python=None, warmup=10,
            *, focused_cases=None, concurrency_levels=None):
    results = {}
    memory = {}
    for trial in range(rounds):
        profiles = {"fastapi": ("fastapi", sys.executable), "hutaoapi": ("hutaoapi", sys.executable)}
        cases, connections = CASES, (1, 16)
        if baseline_python:
            profiles = {"hutaoapi-0.4": ("hutaoapi", baseline_python), "hutaoapi": ("hutaoapi", sys.executable)}
            cases, connections = {"health": CASES["health"]}, (16,)
        if previous_python:
            profiles["hutaoapi-previous"] = ("hutaoapi", previous_python)
        if reference_python:
            profiles["hutaoapi-reference"] = ("hutaoapi", reference_python)
        if focused_cases is not None:
            cases = {name: CASES[name] for name in focused_cases}
        if concurrency_levels is not None:
            connections = concurrency_levels
        order = tuple(profiles) if trial % 2 == 0 else tuple(reversed(profiles))
        for framework in order:
            server, executable = profiles[framework]
            with running(server, cases={"health": CASES["health"], **cases},
                         process_info=True, executable=executable) as (port, pid):
                before = process_resources(pid)
                for name, case in cases.items():
                    for concurrency in connections:
                        samples = results.setdefault(f"{name}/{concurrency}", {})
                        samples.setdefault(framework, []).append(
                            measure_process(port, pid, case, concurrency, requests, warmup=warmup)
                        )
                memory.setdefault(framework, []).append(
                    {"warm_rss_mib": before["VmRSS"], "peak_rss_mib": process_resources(pid)["VmHWM"]})
            print(f"Round {trial + 1}/{rounds}: {framework} complete", file=sys.stderr)
    return {
        **environment(),
        "rounds": rounds,
        "requests_per_connection_per_round": requests,
        "warmup_requests_per_connection": warmup,
        "memory": {name: {"median": {key: statistics.median(row[key] for row in samples) for key in samples[0]},
                          "rounds": samples} for name, samples in memory.items()},
        "results": {
            case: {
                framework: {
                    "median": {metric: statistics.median(run[metric] for run in samples)
                               for metric in samples[0]},
                    "rounds": samples,
                }
                for framework, samples in frameworks.items()
            }
            for case, frameworks in results.items()
        },
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--serve", choices=("hutaoapi", "fastapi"), help=argparse.SUPPRESS)
    parser.add_argument("--port", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--requests", type=int, default=200)
    parser.add_argument("--warmup", type=int, default=10)
    parser.add_argument("--case", nargs="+", choices=tuple(CASES), help="Select routes for a targeted retest")
    parser.add_argument("--concurrency", nargs="+", type=int, help="Override the default concurrency levels")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--baseline-python", help="HutaoAPI 0.4 virtualenv executable for a same-client health test")
    parser.add_argument("--previous-python", help="Previous HutaoAPI virtualenv executable for the full comparison")
    parser.add_argument("--reference-python", help="Additional HutaoAPI virtualenv executable for the full comparison")
    affinity_arguments(parser)
    options = parser.parse_args()
    if options.serve:
        pin_cpu("server")
        serve(options.serve, options.port)
    else:
        if options.rounds < 1 or options.requests < 2 or options.warmup < 0:
            parser.error("Use at least one round, two requests per connection and a nonnegative warmup")
        if options.concurrency and (min(options.concurrency) < 1 or len(set(options.concurrency)) != len(options.concurrency)):
            parser.error("Use positive, unique concurrency levels")
        set_affinity(options)
        report = json.dumps(compare(options.rounds, options.requests, options.baseline_python, options.previous_python,
                                    options.reference_python, options.warmup, focused_cases=options.case,
                                    concurrency_levels=options.concurrency), indent=2)
        if options.output:
            options.output.write_text(report + "\n", encoding="utf-8")
        print(report)
