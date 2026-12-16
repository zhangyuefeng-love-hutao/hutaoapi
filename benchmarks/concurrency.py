"""Measure a Linux HutaoAPI listener with an independent async HTTP/1 client."""

import argparse
import asyncio
import http.client
import json
import os
import socket
import statistics
import subprocess
import sys
import time
from contextlib import contextmanager
from importlib.metadata import version
from pathlib import Path


BODY = b'{"status":"ok"}'
REQUEST = b"GET /health HTTP/1.1\r\nHost: localhost\r\n\r\n"


async def serve(mode, workers):
    from hutaoapi import HutaoAPI

    app = HutaoAPI(io_workers=workers) if workers != 1 else HutaoAPI()
    if mode == "rust":
        app.add_json_route("/health", {"status": "ok"})
    else:
        @app.get("/health")
        async def health():
            return {"status": "ok"}

    async with app.listen(port=0) as port:
        print(port, flush=True)
        await asyncio.Future()


async def serve_fastapi():
    import uvicorn
    from fastapi import FastAPI

    app = FastAPI()

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    with socket.socket(socket.AF_INET) as listener_socket:
        listener_socket.bind(("127.0.0.1", 0))
        server = uvicorn.Server(uvicorn.Config(
            app, http="httptools", lifespan="off", access_log=False,
            log_level="warning", server_header=False, date_header=False,
        ))
        serving = asyncio.create_task(server.serve(sockets=[listener_socket]))
        while not server.started:
            if serving.done():
                serving.result()
                raise RuntimeError("FastAPI HTTP listener failed to start")
            await asyncio.sleep(0.01)
        print(listener_socket.getsockname()[1], flush=True)
        await serving


async def request(reader, writer, request_bytes=REQUEST, expected_body=BODY):
    writer.write(request_bytes)
    await writer.drain()
    headers = (await reader.readuntil(b"\r\n\r\n")).lower()
    if not headers.startswith(b"http/1.1 200"):
        raise RuntimeError(headers)
    length = next(int(line.partition(b":")[2]) for line in headers.split(b"\r\n")
                  if line.startswith(b"content-length:"))
    if await reader.readexactly(length) != expected_body:
        raise RuntimeError("Response mismatch")


async def measure(port, concurrency, count, *, request_bytes=REQUEST, expected_body=BODY):
    ready = asyncio.Queue()
    start = asyncio.Event()

    async def run():
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        sock = writer.get_extra_info("socket")
        if sock is not None:
            try:
                sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            except OSError:
                pass
        try:
            for _ in range(10):
                await request(reader, writer, request_bytes, expected_body)
            ready.put_nowait(None)
            await start.wait()
            samples = []
            for _ in range(count):
                before = time.perf_counter_ns()
                await request(reader, writer, request_bytes, expected_body)
                samples.append((time.perf_counter_ns() - before) / 1e6)
            return samples
        finally:
            if sys.platform == "win32" and sock is not None:
                try:
                    import struct
                    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("hh", 1, 0))
                except OSError:
                    pass
            writer.close()
            await writer.wait_closed()

    tasks = [asyncio.create_task(run()) for _ in range(concurrency)]
    try:
        for _ in tasks:
            await asyncio.wait_for(ready.get(), timeout=10)
        before = time.perf_counter()
        start.set()
        samples = await asyncio.wait_for(asyncio.gather(*tasks), timeout=30)
        elapsed = time.perf_counter() - before
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    timings = sorted(value for connection in samples for value in connection)
    return {
        "requests_per_second": len(timings) / elapsed,
        "p50_ms": statistics.median(timings),
        "p95_ms": timings[(95 * len(timings) + 99) // 100 - 1],
        "p99_ms": timings[(99 * len(timings) + 99) // 100 - 1],
    }


@contextmanager
def listener(executable, mode, workers, batch_size, *, server_cores=""):
    command = [executable, __file__, "--serve", "--mode", mode, "--io-workers", str(workers)]
    if mode == "hutao-loop":
        command.extend(("--batch-size", str(batch_size)))
    if server_cores:
        command.extend(("--server-cores", server_cores))
    with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as server:
        try:
            port = int(server.stdout.readline().strip())
            client = http.client.HTTPConnection("127.0.0.1", port, timeout=2)
            try:
                client.request("GET", "/health")
                if client.getresponse().read() != BODY:
                    raise RuntimeError("Warmup response mismatch")
            finally:
                client.close()
            yield port, server.pid
        finally:
            server.terminate()


def aggregate(trials):
    return {"median": {key: statistics.median(row[key] for row in trials) for key in trials[0]},
            "rounds": trials}


def peak_rss(pid):
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmHWM:"):
            return int(line.split()[1]) / 1024
    raise RuntimeError("RSS peak unavailable")


def compare(args):
    if args.baseline_python:
        modes = {
            "previous-python": (args.baseline_python, "python", 1, None),
            "current-python": (sys.executable, "python", 1, None),
            "current-rust-1": (sys.executable, "rust", 1, None),
            "current-rust-2": (sys.executable, "rust", 2, None),
        }
        if args.compare_loops:
            modes = {name: modes[name] for name in ("previous-python", "current-python")}
            for batch in args.batch_sizes:
                modes[f"hutao-loop-{batch}"] = (sys.executable, "hutao-loop", 1, batch)
    elif args.compare_fastapi:
        modes = {
            "fastapi": (sys.executable, "fastapi", 1, None),
            "hutaoapi": (sys.executable, "python", 1, None),
        }
    else:
        modes = {"current": (sys.executable, args.mode, args.io_workers,
                             args.batch_size if args.mode == "hutao-loop" else None)}
    profiles = list(modes)
    counts = args.connections
    if args.baseline_python and args.compare_default:
        modes = {name: modes[name] for name in ("previous-python", "current-python")}
        profiles = list(modes)
    samples = {name: {concurrency: [] for concurrency in counts} for name in profiles}
    peaks = {name: [] for name in profiles}
    for trial in range(args.rounds):
        offset = trial % len(profiles)
        for name in profiles[offset:] + profiles[:offset]:
            with listener(*modes[name], server_cores=args.server_cores) as (port, pid):
                for concurrency in counts:
                    result = asyncio.run(measure(port, concurrency, args.requests))
                    samples[name][concurrency].append(result)
                peaks[name].append(peak_rss(pid))
        print(f"Round {trial + 1}/{args.rounds} complete", file=sys.stderr)
    dependencies = ("fastapi", "uvicorn", "uvloop", "httptools") if args.compare_fastapi else ()
    return {"version": version("hutaoapi"), "python": sys.version.split()[0],
            "comparison_packages": {package: version(package) for package in dependencies},
            "client_cores": args.client_cores, "server_cores": args.server_cores,
            "requests_per_connection": args.requests, "measurements": {
                name: {"peak_rss_mib": statistics.median(peaks[name]),
                       "io_workers": modes[name][2],
                       "batch_size": modes[name][3],
                       "results": {concurrency: aggregate(trials) for concurrency, trials in samples[name].items()}}
                for name in profiles
            }}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serve", action="store_true", help=argparse.SUPPRESS)
    parser.add_argument("--mode", choices=("python", "rust", "hutao-loop", "fastapi"), default="python")
    parser.add_argument("--io-workers", type=int, default=1)
    parser.add_argument("--batch-size", type=int, default=8)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--requests", type=int, default=200)
    baseline = parser.add_mutually_exclusive_group()
    baseline.add_argument("--baseline-python", help="Previous HutaoAPI installation; interleave all four profiles")
    baseline.add_argument("--compare-fastapi", action="store_true", help="Compare FastAPI and HutaoAPI default listeners")
    parser.add_argument("--compare-loops", action="store_true", help="Compare the previous and both current Python loops")
    parser.add_argument("--compare-default", action="store_true", help="Compare only the two default listeners")
    parser.add_argument("--connections", type=lambda text: tuple(map(int, text.split(","))), default=(1, 16, 64, 128))
    parser.add_argument("--batch-sizes", type=lambda text: tuple(map(int, text.split(","))), default=(8,))
    parser.add_argument("--client-cores", default="", help="Linux comma-separated CPU IDs")
    parser.add_argument("--server-cores", default="", help="Linux comma-separated CPU IDs")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if min(args.rounds, args.requests, args.io_workers, args.batch_size, *args.batch_sizes, *args.connections) < 1:
        parser.error("Round, request and worker counts must be positive")
    if args.serve:
        if args.server_cores:
            os.sched_setaffinity(0, {int(cpu) for cpu in args.server_cores.split(",")})
        if args.mode == "fastapi":
            import uvloop
            uvloop.run(serve_fastapi())
        elif args.mode == "hutao-loop":
            from hutaoapi import hutaoloop
            hutaoloop.run(serve(args.mode, args.io_workers), batch_size=args.batch_size)
        else:
            asyncio.run(serve(args.mode, args.io_workers))
    else:
        if args.client_cores:
            os.sched_setaffinity(0, {int(cpu) for cpu in args.client_cores.split(",")})
        report = json.dumps(compare(args), indent=2)
        if args.output:
            args.output.write_text(report + "\n", encoding="utf-8")
        print(report)
