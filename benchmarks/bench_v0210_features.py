"""Focused benchmarks for HutaoAPI 0.21.0 breakthroughs:
1. Python 64-thread Client (http.client vs hutaoapi.Client off-GIL) against HutaoAPI 0.21.0 and FastAPI.
2. WebSocketHub 1->64 native broadcast vs Python loop broadcast.
3. Off-Python Rust WS heartbeat filter vs Python JSON heartbeat echo.
4. DirectSocket with default asyncio vs hutaoloop (NativeEpollSelector).
"""

import argparse
import asyncio
from concurrent.futures import ThreadPoolExecutor
import http.client
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
import time


def parse_cores(spec: str | None):
    if not spec:
        return None
    return [int(x) for x in spec.split(",") if x.strip()]


def pin(cores):
    if cores and hasattr(os, "sched_setaffinity"):
        os.sched_setaffinity(0, cores)


def cpu_ns(pid: int) -> int:
    stat = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    ticks = int(stat[11]) + int(stat[12])
    return int(ticks * 1e9 / os.sysconf("SC_CLK_TCK"))


def serve_target(mode: str, port: int):
    if mode == "fastapi":
        from fastapi import FastAPI, WebSocket, WebSocketDisconnect
        import uvicorn

        app = FastAPI()

        @app.get("/health")
        async def health():
            return {"status": "ok"}

        @app.get("/items/{item_id}")
        async def item(item_id: int, q: str = "x"):
            return {"id": item_id, "q": q}

        @app.websocket("/ws")
        async def ws_echo(ws: WebSocket):
            await ws.accept()
            try:
                while True:
                    await ws.send_text(await ws.receive_text())
            except WebSocketDisconnect:
                pass

        uvicorn.run(
            app,
            host="127.0.0.1",
            port=port,
            loop="uvloop",
            http="httptools",
            ws="websockets-sansio",
            log_level="warning",
            access_log=False,
            date_header=False,
            server_header=False,
        )
        return

    from hutaoapi import HutaoAPI, WebSocket, WebSocketDisconnect, WebSocketHub

    app = HutaoAPI(sync_concurrency=64)
    hub = WebSocketHub()
    py_room: list[WebSocket] = []

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.get("/items/{item_id}")
    async def item(item_id: int, q: str = "x"):
        return {"id": item_id, "q": q}

    @app.websocket("/ws")
    async def ws_echo(ws: WebSocket):
        await ws.accept()
        try:
            while True:
                await ws.send_text(await ws.receive_text())
        except WebSocketDisconnect:
            pass

    @app.websocket("/ws_hb_rust")
    async def ws_hb_rust(ws: WebSocket):
        await ws.accept()
        ws.configure_filters(heartbeat_ping='{"t":"ping"}', heartbeat_pong='{"t":"pong"}')
        try:
            while True:
                await ws.receive_text()
        except WebSocketDisconnect:
            pass

    @app.websocket("/ws_hb_py")
    async def ws_hb_py(ws: WebSocket):
        await ws.accept()
        try:
            while True:
                msg = await ws.receive_text()
                if msg == '{"t":"ping"}':
                    await ws.send_text('{"t":"pong"}')
        except WebSocketDisconnect:
            pass

    @app.websocket("/room_hub")
    async def room_hub(ws: WebSocket):
        await ws.accept()
        hub.join("bench", ws)
        try:
            while True:
                await ws.receive_text()
        except WebSocketDisconnect:
            pass
        finally:
            hub.leave("bench", ws)

    @app.websocket("/room_py")
    async def room_py(ws: WebSocket):
        await ws.accept()
        py_room.append(ws)
        try:
            while True:
                await ws.receive_text()
        except WebSocketDisconnect:
            pass
        finally:
            if ws in py_room:
                py_room.remove(ws)

    @app.post("/broadcast_hub")
    async def b_hub(n: int = 100):
        payload = {"event": "tick", "seq": 12345, "room": "bench", "ok": True}
        sent = 0
        for _ in range(n):
            s, _ = hub.broadcast_json("bench", payload)
            sent += s
        return {"sent": sent, "size": hub.room_size("bench")}

    @app.post("/broadcast_py")
    async def b_py(n: int = 100):
        payload = {"event": "tick", "seq": 12345, "room": "bench", "ok": True}
        sent = 0
        for _ in range(n):
            text = json.dumps(payload, separators=(",", ":"))
            await asyncio.gather(*(ws.send_text(text) for ws in list(py_room)))
            sent += len(py_room)
        return {"sent": sent, "size": len(py_room)}

    loop_name = "hutaoloop" if mode == "hutao_hutaoloop" else "asyncio"
    app.run(host="127.0.0.1", port=port, loop=loop_name, log_level="warning", access_log=False)


def start_server(executable: str, mode: str, port: int, server_cores: str | None):
    cmd = [executable, __file__, "--serve", mode, "--port", str(port)]
    if server_cores:
        cmd.extend(["--server-cores", server_cores])
    proc = subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    deadline = time.monotonic() + 15.0
    while time.monotonic() < deadline:
        try:
            c = http.client.HTTPConnection("127.0.0.1", port, timeout=1)
            c.request("GET", "/health")
            r = c.getresponse()
            r.read()
            c.close()
            if r.status == 200:
                return proc
        except Exception:
            if proc.poll() is not None:
                raise RuntimeError(proc.stderr.read().decode("utf-8", errors="replace"))
            time.sleep(0.05)
    proc.terminate()
    raise RuntimeError(f"Server {mode} failed to start")


def bench_64t_httpclient(port: int, pid: int, path: str, threads: int = 64, per_thread: int = 250):
    def worker(_):
        conn = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
        lats = []
        try:
            for _ in range(per_thread):
                t0 = time.perf_counter()
                conn.request("GET", path)
                r = conn.getresponse()
                body = r.read()
                assert r.status == 200 and body
                lats.append((time.perf_counter() - t0) * 1000)
        finally:
            conn.close()
        return lats

    # warmup
    with ThreadPoolExecutor(max_workers=threads) as ex:
        list(ex.map(lambda _: worker(0)[:1], range(min(8, threads))))

    c0 = cpu_ns(pid)
    t0 = time.monotonic()
    with ThreadPoolExecutor(max_workers=threads) as ex:
        all_lats = [x for sub in ex.map(worker, range(threads)) for x in sub]
    elapsed = time.monotonic() - t0
    used_s = (cpu_ns(pid) - c0) / 1e9
    all_lats.sort()
    n = len(all_lats)
    return dict(
        rps=n / elapsed,
        p50_ms=all_lats[n // 2],
        p95_ms=all_lats[n * 95 // 100],
        p99_ms=all_lats[n * 99 // 100],
        server_cpu_ms_10k=used_s * 1e7 / n,
    )


def bench_64t_hutao_client(port: int, pid: int, path: str, threads: int = 64, per_thread: int = 1000):
    from hutaoapi import Client

    cli = Client(base_url=f"http://127.0.0.1:{port}", max_idle_per_host=threads * 2)

    def worker(_):
        lats = []
        for _ in range(per_thread):
            t0 = time.perf_counter()
            r = cli.get(path)
            assert r.status_code == 200 and r.content
            lats.append((time.perf_counter() - t0) * 1000)
        return lats

    try:
        # warmup
        for _ in range(16):
            cli.get(path)
        c0 = cpu_ns(pid)
        t0 = time.monotonic()
        with ThreadPoolExecutor(max_workers=threads) as ex:
            all_lats = [x for sub in ex.map(worker, range(threads)) for x in sub]
        elapsed = time.monotonic() - t0
        used_s = (cpu_ns(pid) - c0) / 1e9
        all_lats.sort()
        n = len(all_lats)
        return dict(
            rps=n / elapsed,
            p50_ms=all_lats[n // 2],
            p95_ms=all_lats[n * 95 // 100],
            p99_ms=all_lats[n * 99 // 100],
            server_cpu_ms_10k=used_s * 1e7 / n,
        )
    finally:
        cli.close()


async def bench_ws_echo(port: int, pid: int, connections: int, count: int):
    from websockets.asyncio.client import connect

    async def worker():
        lats = []
        async with connect(f"ws://127.0.0.1:{port}/ws", compression=None, proxy=None) as ws:
            for i in range(count):
                msg = f"hutao-{i}"
                t0 = time.perf_counter()
                await ws.send(msg)
                assert await asyncio.wait_for(ws.recv(), 5) == msg
                lats.append((time.perf_counter() - t0) * 1000)
        return lats

    await asyncio.gather(*(worker() for _ in range(min(4, connections))))
    c0 = cpu_ns(pid)
    t0 = time.monotonic()
    groups = await asyncio.gather(*(worker() for _ in range(connections)))
    elapsed = time.monotonic() - t0
    used_s = (cpu_ns(pid) - c0) / 1e9
    all_lats = sorted(x for g in groups for x in g)
    n = len(all_lats)
    return dict(
        rps=n / elapsed,
        p50_ms=all_lats[n // 2],
        p95_ms=all_lats[n * 95 // 100],
        server_cpu_ms_10k=used_s * 1e7 / n,
    )


async def bench_ws_heartbeat(port: int, pid: int, path: str, connections: int = 32, count: int = 300):
    from websockets.asyncio.client import connect

    async def worker():
        lats = []
        async with connect(f"ws://127.0.0.1:{port}{path}", compression=None, proxy=None) as ws:
            for _ in range(count):
                t0 = time.perf_counter()
                await ws.send('{"t":"ping"}')
                assert await asyncio.wait_for(ws.recv(), 5) == '{"t":"pong"}'
                lats.append((time.perf_counter() - t0) * 1000)
        return lats

    c0 = cpu_ns(pid)
    t0 = time.monotonic()
    groups = await asyncio.gather(*(worker() for _ in range(connections)))
    elapsed = time.monotonic() - t0
    used_s = (cpu_ns(pid) - c0) / 1e9
    all_lats = sorted(x for g in groups for x in g)
    n = len(all_lats)
    return dict(
        rps=n / elapsed,
        p50_ms=all_lats[n // 2],
        p95_ms=all_lats[n * 95 // 100],
        server_cpu_ms_10k=used_s * 1e7 / n,
    )


async def bench_ws_broadcast(port: int, pid: int, room_path: str, trigger_path: str, clients: int = 64, rounds: int = 200):
    from websockets.asyncio.client import connect
    from hutaoapi import Client

    sockets = [
        await connect(f"ws://127.0.0.1:{port}{room_path}", compression=None, proxy=None)
        for _ in range(clients)
    ]
    try:
        await asyncio.sleep(0.1)

        async def drain(ws):
            for _ in range(rounds):
                await ws.recv()

        c0 = cpu_ns(pid)
        t0 = time.monotonic()
        readers = [asyncio.create_task(drain(ws)) for ws in sockets]

        def trigger():
            with Client(base_url=f"http://127.0.0.1:{port}") as cli:
                r = cli.post(f"{trigger_path}?n={rounds}")
                assert r.status_code == 200
                return r.json()

        meta = await asyncio.to_thread(trigger)
        await asyncio.wait_for(asyncio.gather(*readers), timeout=15)
        elapsed = time.monotonic() - t0
        used_s = (cpu_ns(pid) - c0) / 1e9
        total_msgs = clients * rounds
        return dict(
            clients=clients,
            rounds=rounds,
            total_deliveries=total_msgs,
            deliveries_per_sec=total_msgs / elapsed,
            elapsed_ms=elapsed * 1000,
            server_cpu_ms_10k=used_s * 1e7 / total_msgs,
            meta=meta,
        )
    finally:
        await asyncio.gather(*(ws.close() for ws in sockets), return_exceptions=True)


def run_all(args):
    pin(parse_cores(args.client_cores))
    report = {}

    # 1. Python 64-thread client comparison (http.client vs hutaoapi.Client off-GIL)
    client_results = {}
    for label, exe, mode, port in (
        ("hutao_021_asyncio", args.current, "hutao_asyncio", 19211),
        ("hutao_021_hutaoloop", args.current, "hutao_hutaoloop", 19212),
        ("fastapi_uvloop", args.fastapi, "fastapi", 19213),
    ):
        proc = start_server(exe, mode, port, args.server_cores)
        try:
            hc_health = [bench_64t_httpclient(port, proc.pid, "/health", 64, 250) for _ in range(3)]
            nt_health = [bench_64t_hutao_client(port, proc.pid, "/health", 64, 1000) for _ in range(3)]
            nt_param = [bench_64t_hutao_client(port, proc.pid, "/items/42?q=ok", 64, 1000) for _ in range(3)]
            client_results[label] = {
                "http_client_64t_health": {
                    "rps": round(statistics.median(r["rps"] for r in hc_health), 1),
                    "p95_ms": round(statistics.median(r["p95_ms"] for r in hc_health), 3),
                    "server_cpu_ms_10k": round(statistics.median(r["server_cpu_ms_10k"] for r in hc_health), 1),
                },
                "hutao_client_64t_health": {
                    "rps": round(statistics.median(r["rps"] for r in nt_health), 1),
                    "p95_ms": round(statistics.median(r["p95_ms"] for r in nt_health), 3),
                    "server_cpu_ms_10k": round(statistics.median(r["server_cpu_ms_10k"] for r in nt_health), 1),
                },
                "hutao_client_64t_param": {
                    "rps": round(statistics.median(r["rps"] for r in nt_param), 1),
                    "p95_ms": round(statistics.median(r["p95_ms"] for r in nt_param), 3),
                    "server_cpu_ms_10k": round(statistics.median(r["server_cpu_ms_10k"] for r in nt_param), 1),
                },
            }
            print("CLIENT64", label, json.dumps(client_results[label]), flush=True)
        finally:
            proc.terminate()
            proc.wait(timeout=5)
    report["client_64t"] = client_results

    # 2. hutaoloop (NativeEpoll) vs asyncio vs FastAPI+uvloop WebSocket echo
    ws_loop_results = {}
    for label, exe, mode, port in (
        ("hutao_021_asyncio", args.current, "hutao_asyncio", 19221),
        ("hutao_021_hutaoloop", args.current, "hutao_hutaoloop", 19222),
        ("fastapi_uvloop", args.fastapi, "fastapi", 19223),
    ):
        proc = start_server(exe, mode, port, args.server_cores)
        try:
            ws_loop_results[label] = {}
            for conns, cnt in ((1, 1500), (8, 750), (64, 200)):
                runs = [asyncio.run(bench_ws_echo(port, proc.pid, conns, cnt)) for _ in range(3)]
                ws_loop_results[label][f"ws@{conns}"] = {
                    "rps": round(statistics.median(r["rps"] for r in runs), 1),
                    "p50_ms": round(statistics.median(r["p50_ms"] for r in runs), 3),
                    "p95_ms": round(statistics.median(r["p95_ms"] for r in runs), 3),
                    "server_cpu_ms_10k": round(statistics.median(r["server_cpu_ms_10k"] for r in runs), 1),
                }
            print("WS_LOOP", label, json.dumps(ws_loop_results[label]), flush=True)
        finally:
            proc.terminate()
            proc.wait(timeout=5)
    report["ws_loop_compare"] = ws_loop_results

    # 3. WebSocketHub 1->64 broadcast & Rust off-Python Heartbeat filter
    proc = start_server(args.current, "hutao_hutaoloop", 19231, args.server_cores)
    try:
        hb_py = [asyncio.run(bench_ws_heartbeat(19231, proc.pid, "/ws_hb_py", 32, 300)) for _ in range(3)]
        hb_rs = [asyncio.run(bench_ws_heartbeat(19231, proc.pid, "/ws_hb_rust", 32, 300)) for _ in range(3)]
        bc_py = [asyncio.run(bench_ws_broadcast(19231, proc.pid, "/room_py", "/broadcast_py", 64, 200)) for _ in range(3)]
        bc_hub = [asyncio.run(bench_ws_broadcast(19231, proc.pid, "/room_hub", "/broadcast_hub", 64, 200)) for _ in range(3)]
        report["ws_plugins"] = {
            "heartbeat_python_32c": {
                "rps": round(statistics.median(r["rps"] for r in hb_py), 1),
                "p95_ms": round(statistics.median(r["p95_ms"] for r in hb_py), 3),
                "server_cpu_ms_10k": round(statistics.median(r["server_cpu_ms_10k"] for r in hb_py), 1),
            },
            "heartbeat_rust_filter_32c": {
                "rps": round(statistics.median(r["rps"] for r in hb_rs), 1),
                "p95_ms": round(statistics.median(r["p95_ms"] for r in hb_rs), 3),
                "server_cpu_ms_10k": round(statistics.median(r["server_cpu_ms_10k"] for r in hb_rs), 1),
            },
            "broadcast_python_loop_64c": {
                "deliveries_per_sec": round(statistics.median(r["deliveries_per_sec"] for r in bc_py), 1),
                "elapsed_ms": round(statistics.median(r["elapsed_ms"] for r in bc_py), 2),
                "server_cpu_ms_10k": round(statistics.median(r["server_cpu_ms_10k"] for r in bc_py), 1),
            },
            "broadcast_rust_hub_64c": {
                "deliveries_per_sec": round(statistics.median(r["deliveries_per_sec"] for r in bc_hub), 1),
                "elapsed_ms": round(statistics.median(r["elapsed_ms"] for r in bc_hub), 2),
                "server_cpu_ms_10k": round(statistics.median(r["server_cpu_ms_10k"] for r in bc_hub), 1),
            },
        }
        print("WS_PLUGINS", json.dumps(report["ws_plugins"]), flush=True)
    finally:
        proc.terminate()
        proc.wait(timeout=5)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(report, indent=2) + "\n")


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--serve")
    p.add_argument("--port", type=int)
    p.add_argument("--current")
    p.add_argument("--fastapi")
    p.add_argument("--server-cores")
    p.add_argument("--client-cores")
    p.add_argument("--output", type=Path)
    a = p.parse_args()
    if a.serve:
        pin(parse_cores(a.server_cores))
        serve_target(a.serve, a.port)
    else:
        run_all(a)
