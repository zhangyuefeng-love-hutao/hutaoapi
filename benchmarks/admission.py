"""Measure the cost of admitting a burst of raw bodies or disk-spooled uploads."""

import argparse
import asyncio
import http.client
import json
import os
from pathlib import Path
import statistics
import sys
import tempfile
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier
from unittest.mock import patch

from compare import affinity_arguments, environment, pin_cpu, process_resources, running, set_affinity


MIB = 1024 * 1024
PAYLOAD_BYTES = 2 * MIB
HEALTH = ("GET", "/health", None, {"status": "ok"})


def serve(port):
    from hutaoapi import File, HutaoAPI, Request, UploadFile

    policy = {"max_request_bytes_in_flight": 8 * MIB} if os.environ["BENCH_ADMISSION_CAPPED"] == "1" else {}
    app = HutaoAPI(max_body_bytes=4 * MIB, max_upload_bytes=4 * MIB, spool_threshold=32 * 1024, **policy)
    app.add_json_route("/health", HEALTH[3])

    @app.post("/raw")
    async def raw(request: Request):
        body = await request.body()
        await asyncio.sleep(0.45)
        return {"length": len(body)}

    @app.post("/upload")
    async def upload(file: UploadFile = File(...)):
        await asyncio.sleep(0.45)
        return {"length": file.size}

    app.run(port=port, log_level="warning", access_log=False)


def request(port, kind, barrier, payload):
    if kind == "raw":
        path, body, headers = "/raw", payload, {}
    else:
        path = "/upload"
        body = (b'--sample\r\nContent-Disposition: form-data; name="file"; filename="fixture.bin"\r\n'
                b'Content-Type: application/octet-stream\r\n\r\n' + payload + b"\r\n--sample--\r\n")
        headers = {"Content-Type": "multipart/form-data; boundary=sample"}
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=10)) as connection:
        barrier.wait()
        start = time.perf_counter()
        connection.putrequest("POST", path)
        connection.putheader("Content-Length", str(len(body)))
        connection.putheader("Expect", "100-continue")
        connection.putheader("Connection", "close")
        for key, value in headers.items():
            connection.putheader(key, value)
        connection.endheaders()
        with connection.sock.makefile("rb") as wire:
            status = int(wire.readline(8192).split()[1])
            response_headers = http.client.parse_headers(wire)
            sent = status == 100
            if sent:
                connection.send(body)
                status = int(wire.readline(8192).split()[1])
                response_headers = http.client.parse_headers(wire)
            length = response_headers.get("Content-Length")
            payload = wire.read(int(length)) if length is not None else wire.read()
        if status == 200:
            if json.loads(payload) != {"length": PAYLOAD_BYTES}:
                raise RuntimeError("Incorrect response length")
        elif status != 503 or response_headers.get("Retry-After") != "1" or sent:
            raise RuntimeError(f"Expected pre-body overload response, got {status} with sent={sent}")
        return status, (time.perf_counter() - start) * 1000


def temp_bytes(path):
    total = 0
    with os.scandir(path) as files:
        for file in files:
            try:
                if file.is_file():
                    total += win_file_size(file.path) if sys.platform == "win32" else file.stat().st_size
            except FileNotFoundError:
                pass
    return total


if sys.platform == "win32":
    import ctypes
    from ctypes import wintypes

    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    open_file = kernel.CreateFileW
    open_file.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
                          wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    open_file.restype = wintypes.HANDLE
    get_size = kernel.GetFileSizeEx
    get_size.argtypes = [wintypes.HANDLE, ctypes.POINTER(ctypes.c_longlong)]
    get_size.restype = wintypes.BOOL
    close_file = kernel.CloseHandle
    close_file.argtypes = [wintypes.HANDLE]
    close_file.restype = wintypes.BOOL
    invalid_handle = wintypes.HANDLE(-1).value

    def win_file_size(path):
        handle = open_file(path, 0x80, 7, None, 3, 0, None)
        if handle == invalid_handle:
            error = ctypes.get_last_error()
            if error in (2, 3, 303):
                return 0
            raise ctypes.WinError(error)
        try:
            size = ctypes.c_longlong()
            if not get_size(handle, ctypes.byref(size)):
                raise ctypes.WinError(ctypes.get_last_error())
            return size.value
        finally:
            close_file(handle)


def trial(port, pid, kind, concurrency, spool_path):
    payload = b"x" * PAYLOAD_BYTES
    barrier = Barrier(concurrency + 1, timeout=10)
    before = process_resources(pid)
    peak_spool = 0
    with ThreadPoolExecutor(max_workers=concurrency) as clients:
        futures = [clients.submit(request, port, kind, barrier, payload) for _ in range(concurrency)]
        barrier.wait()
        while not all(future.done() for future in futures):
            peak_spool = max(peak_spool, temp_bytes(spool_path))
            time.sleep(0.01)
        results = [future.result() for future in futures]
    after = process_resources(pid)
    admitted = [ms for status, ms in results if status == 200]
    cleanup_deadline = time.monotonic() + 2
    while temp_bytes(spool_path) and time.monotonic() < cleanup_deadline:
        time.sleep(0.01)
    if not admitted or temp_bytes(spool_path) != 0:
        raise RuntimeError("No completed request or stale upload data")
    return {"admitted": len(admitted), "rejected": concurrency - len(admitted), "errors": 0,
            "admitted_p50_ms": statistics.median(admitted), "rss_peak_mib": after["VmHWM"],
            "rss_before_mib": before["VmRSS"], "temp_peak_mib": peak_spool / MIB}


def benchmark(options):
    profiles = {"previous": (options.previous_python, False), "candidate": (sys.executable, False),
                "candidate_capped": (sys.executable, True)}
    facts = {kind: {name: [] for name in profiles} for kind in ("raw", "multipart")}
    for attempt in range(options.rounds):
        order = tuple(profiles) if attempt % 2 == 0 else tuple(reversed(profiles))
        for kind in facts:
            for name in order:
                executable, capped = profiles[name]
                with tempfile.TemporaryDirectory(prefix="hutaoapi-admission-") as path:
                    env = {"BENCH_ADMISSION_CAPPED": "1" if capped else "0",
                           "TMPDIR": path, "TMP": path, "TEMP": path}
                    with patch.dict(os.environ, env):
                        with running("hutaoapi", script=__file__, cases={"health": HEALTH},
                                     process_info=True, executable=executable) as (port, pid):
                            row = trial(port, pid, kind, options.concurrency, path)
                    if capped != bool(row["rejected"]):
                        raise RuntimeError("Observed admission differs from the configured policy")
                    facts[kind][name].append(row)
        print(f"Round {attempt + 1}/{options.rounds} complete", file=sys.stderr)
    return {**environment(), "bytes_per_request": PAYLOAD_BYTES, "concurrency": options.concurrency,
            "budget_bytes": 8 * MIB, "results": {kind: {name: {"rounds": rows, "median": {
                key: statistics.median(row[key] for row in rows) for key in rows[0]
            }} for name, rows in profiles.items()} for kind, profiles in facts.items()}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serve", choices=["hutaoapi"], help=argparse.SUPPRESS)
    parser.add_argument("--port", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--previous-python")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--concurrency", type=int, default=12)
    parser.add_argument("--output", type=Path)
    affinity_arguments(parser)
    options = parser.parse_args()
    if options.serve:
        pin_cpu("server")
        serve(options.port)
    else:
        if not options.previous_python or options.rounds < 1 or options.concurrency < 5:
            parser.error("Set a previous interpreter, positive rounds and at least five connections.")
        set_affinity(options)
        report = json.dumps(benchmark(options), indent=2) + "\n"
        if options.output:
            options.output.write_text(report, encoding="utf-8")
        print(report, end="")
