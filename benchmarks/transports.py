"""Payload-checked transfers and long-lived connections over the native listener."""

import argparse
import asyncio
import http.client
import json
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from compare import CASES, affinity_arguments, pin_cpu, process_resources, running, set_affinity

DATA = bytes(range(256)) * 256
SSE = b"data: hutao\n\n"
UPLOAD = (b'--bench\r\nContent-Disposition: form-data; name="file"; filename="blob.bin"\r\n'
          b'Content-Type: application/octet-stream\r\n\r\n' + DATA + b"\r\n--bench--\r\n")


def serve(stack, port, path):
    if stack == "fastapi":
        from fastapi import FastAPI, File, UploadFile, WebSocket, WebSocketDisconnect
        from fastapi.responses import FileResponse, Response, StreamingResponse
        import uvicorn

        class Checked:
            def __init__(self, app):
                self.app = app

            async def __call__(self, scope, receive, send):
                async def checked(message):
                    if message["type"] == "http.response.start":
                        message["headers"].append((b"x-checked", b"yes"))
                    await send(message)

                await self.app(scope, receive, checked if scope["type"] == "http" else send)

        app = FastAPI()
        app.add_middleware(Checked)
    else:
        from hutaoapi import File, HutaoAPI, UploadFile, WebSocket, WebSocketDisconnect
        from hutaoapi.responses import FileResponse, Response, StreamingResponse
        app = HutaoAPI(sync_concurrency=64)

        # Keep both versions on the same filter when supported. The legacy
        # branch allows reproducing comparisons against pre-0.18 wheels.
        try:
            from hutaoapi.middleware import HTTPFilter
        except ImportError:
            @app.middleware("http")
            async def add_header(request, call_next):
                response = await call_next(request)
                response.headers["x-checked"] = "yes"
                return response
        else:

            async def prepare(request):
                def after(status, headers):
                    headers["x-checked"] = "yes"
                return after

            app.add_middleware(HTTPFilter, prepare=prepare)

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.get("/file")
    async def download():
        return FileResponse(str(path))

    @app.get("/bytes")
    async def buffered():
        return Response(content=DATA, media_type="application/octet-stream")

    @app.get("/large")
    async def large():
        return FileResponse(str(path.with_suffix(".large")))

    @app.post("/upload")
    async def upload(file: UploadFile = File(...)):
        return {"same": await file.read() == DATA}

    @app.get("/sse")
    async def events():
        async def chunks():
            for _ in range(16):
                yield SSE
        return StreamingResponse(chunks(), media_type="text/event-stream")

    @app.websocket("/ws")
    async def echo(socket: WebSocket):
        await socket.accept()
        try:
            while True:
                await socket.send_text(await socket.receive_text())
        except WebSocketDisconnect:
            pass

    if stack == "fastapi":
        uvicorn.run(app, host="127.0.0.1", port=port, loop="uvloop", http="httptools",
                    ws="websockets-sansio", log_level="warning", access_log=False,
                    date_header=False, server_header=False)
    else:
        app.run(port=port, log_level="warning", access_log=False)


def http_worker(port, case, count):
    expected = DATA * 16 if case == "large" else DATA
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    times = []
    first = []
    try:
        for _ in range(count):
            start = time.perf_counter()
            if case == "upload":
                conn.request("POST", "/upload", UPLOAD, {"Content-Type": "multipart/form-data; boundary=bench"})
            else:
                conn.request("GET", "/" + case)
            result = conn.getresponse()
            assert result.status == 200 and result.getheader("x-checked") == "yes"
            if case == "sse":
                assert result.read(len(SSE)) == SSE
                first.append((time.perf_counter() - start) * 1000)
                assert result.read() == SSE * 15
            elif case == "upload":
                assert json.loads(result.read()) == {"same": True}
            else:
                assert result.read() == expected
            times.append((time.perf_counter() - start) * 1000)
    finally:
        conn.close()
    return times, first


async def ws_workers(port, connections, count):
    from websockets.asyncio.client import connect

    async def worker():
        times = []
        async with connect(f"ws://127.0.0.1:{port}/ws", compression=None, proxy=None) as socket:
            for i in range(count):
                text = f"hutao-{i}"
                start = time.perf_counter()
                await socket.send(text)
                assert await asyncio.wait_for(socket.recv(), 5) == text
                times.append((time.perf_counter() - start) * 1000)
        return times, []

    return await asyncio.gather(*(worker() for _ in range(connections)))


def exercise(port, case, connections, count):
    if case == "ws":
        return asyncio.run(ws_workers(port, connections, count))
    with ThreadPoolExecutor(connections) as threads:
        return list(threads.map(lambda _: http_worker(port, case, count), range(connections)))


def measure(port, pid, case, connections, count):
    from compare_versions import cpu_ns
    exercise(port, case, connections, 3)
    before = cpu_ns(pid)
    start = time.monotonic()
    samples = exercise(port, case, connections, count)
    elapsed = time.monotonic() - start
    used = (cpu_ns(pid) - before) / 1e9
    times = sorted(t for group, _ in samples for t in group)
    first = sorted(t for _, group in samples for t in group)
    n = len(times)
    assert n == connections * count
    return dict(case=case, concurrency=connections, requests=n, errors=0, requests_per_second=n / elapsed,
                p50_ms=times[n // 2], p95_ms=times[n * 95 // 100], p99_ms=times[n * 99 // 100],
                first_p95_ms=first[n * 95 // 100] if first else None,
                cpu_ms_10k=used * 1e7 / n, cpu_pct=used * 100 / elapsed, **process_resources(pid))


def file_samples(driver, port, pid):
    from native_load import measure as native_measure
    for name, data, count in (("file", DATA, 4096), ("large", DATA * 16, 512)):
        for connections in (8, 64):
            case = ("GET", "/" + name, None, data)
            row = native_measure(driver, port, pid, case, connections, count // connections)
            yield dict(case=name, concurrency=connections, **row)


def benchmark(args):
    set_affinity(args)
    results = []
    stacks = ["previous", "current"] + (["fastapi"] if args.fastapi else [])
    for i in range(args.rounds):
        shift = i % len(stacks)
        for label in stacks[shift:] + stacks[:shift]:
            with running(label, cases={"health": CASES["health"]}, script=__file__, process_info=True,
                         executable=getattr(args, label)) as (port, pid):
                if args.sockets:
                    samples = (measure(port, pid, "ws", n, count)
                               for n, count in ((1, 1500), (8, 750), (64, 200)))
                elif args.driver:
                    samples = file_samples(args.driver, port, pid)
                else:
                    counts = {"ws": 500, "large": 24, "file": 400}
                    samples = (measure(port, pid, name, 8, counts.get(name, 150))
                               for name in ("bytes", "file", "large", "upload", "sse", "ws"))
                for row in samples:
                    print(i + 1, label, row["case"], row["concurrency"], round(row["requests_per_second"]), flush=True)
                    results.append(dict(stack=label, round=i + 1, **row))
            args.output.write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    affinity_arguments(parser)
    parser.add_argument("--serve")
    parser.add_argument("--port", type=int)
    parser.add_argument("--driver", help="Run binary file checks with the independent Rust client")
    parser.add_argument("--rounds", type=int, default=4)
    parser.add_argument("--previous")
    parser.add_argument("--current")
    parser.add_argument("--fastapi")
    parser.add_argument("--sockets", action="store_true")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.serve:
        pin_cpu("server")
        with tempfile.TemporaryDirectory() as temp:
            path = Path(temp) / "fixture.bin"
            path.write_bytes(DATA)
            path.with_suffix(".large").write_bytes(DATA * 16)
            serve(args.serve, args.port, path)
    else:
        benchmark(args)
