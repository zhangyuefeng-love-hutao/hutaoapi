"""A/B a local OCR app supporting OCR_HTTP_BACKEND inside one isolated Linux container."""

import argparse
import asyncio
import hashlib
import json
import os
from pathlib import Path
import statistics
import subprocess
import sys
import tempfile
import time

import aiohttp

from compare import process_resources


def digest(payload):
    payload = {key: value for key, value in payload.items() if key != "request_id"}
    return hashlib.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()


async def exchange(session, document):
    if document is None:
        async with session.get("/health") as response:
            response.raise_for_status()
            payload = await response.json()
            if payload != {"status": "ok"}:
                raise RuntimeError("Unexpected health response")
    else:
        filename, contents = document
        form = aiohttp.FormData()
        form.add_field("file", contents, filename=filename, content_type="application/pdf")
        async with session.post("/v1/ocr", data=form) as response:
            response.raise_for_status()
            payload = await response.json()
            if payload.get("event") != "invoice.ocr.completed" or payload.get("invoice_count", 0) < 1:
                raise RuntimeError("OCR did not recognize an invoice in the sample")
    return digest(payload)


async def profile(session, pid, document, concurrency, count, expected):
    async def worker(numbers):
        latencies = []
        for _ in numbers:
            started = time.perf_counter()
            if await exchange(session, document) != expected:
                raise RuntimeError("OCR response changed across requests or frameworks")
            latencies.append(time.perf_counter() - started)
        return latencies

    before = process_resources(pid)
    started = time.perf_counter()
    groups = await asyncio.gather(*(worker(range(i, count, concurrency)) for i in range(concurrency)))
    elapsed = time.perf_counter() - started
    after = process_resources(pid)
    times = sorted(value for group in groups for value in group)
    return {"requests": count, "concurrency": concurrency, "errors": 0, "rps": count / elapsed,
            "seconds": elapsed, "p50_ms": 1000 * statistics.median(times),
            "p95_ms": 1000 * times[(95 * len(times) - 1) // 100],
            "server_cpu_seconds": after["cpu_seconds"] - before["cpu_seconds"],
            "server_peak_rss_mib_so_far": after["VmHWM"]}


async def serve_and_measure(options, backend, samples, expected):
    executable = [
        options.python, "-m", "uvicorn", "app:app", "--host", "127.0.0.1",
        "--port", str(options.port), "--workers", "1", "--no-access-log", "--log-level", "warning",
    ] if backend == "fastapi" else [
        options.python, "-m", "hutaoapi", "run", "app:app", "--host", "127.0.0.1",
        "--port", str(options.port), "--workers", "1", "--no-access-log", "--log-level", "warning",
    ]
    os.sched_setaffinity(0, options.server_cores)
    env = {**os.environ, "OCR_HTTP_BACKEND": backend, "OCR_LOG_LEVEL": "WARNING"}
    started = time.perf_counter()
    with tempfile.TemporaryFile() as logs:
        try:
            process = subprocess.Popen(executable, cwd=options.ocr_dir, env=env, stdout=logs, stderr=logs)
        finally:
            os.sched_setaffinity(0, options.client_cores)
        try:
            async with aiohttp.ClientSession(
                base_url=f"http://127.0.0.1:{options.port}", timeout=aiohttp.ClientTimeout(total=90)
            ) as session:
                deadline = started + 90
                while True:
                    if process.poll() is not None:
                        raise RuntimeError(f"{backend} exited with status {process.returncode} during startup")
                    try:
                        await exchange(session, None)
                        break
                    except aiohttp.ClientConnectionError:
                        if time.perf_counter() > deadline:
                            raise TimeoutError(f"{backend} did not become ready")
                        await asyncio.sleep(.15)
                row = {
                    "backend": backend,
                    "ready_seconds": time.perf_counter() - started,
                    "ready_rss_mib": process_resources(process.pid)["VmRSS"],
                    "samples": {},
                }
                for label, document, concurrency, count in samples:
                    actual = await exchange(session, document)
                    if expected.setdefault(label, actual) != actual:
                        raise RuntimeError(f"{label} returned different recognition results")
                    row["samples"][label] = await profile(session, process.pid, document, concurrency, count, actual)
                return row
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=12)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


async def main(options):
    samples = [
        ("health", None, 16, 1600),
        ("electronic_pdf", ("electronic.pdf", options.electronic.read_bytes()), 8, 48),
        ("mixed_pdf", ("mixed.pdf", options.mixed.read_bytes()), 2, 4),
    ]
    expected, runs = {}, []
    for number in range(options.rounds):
        order = ("fastapi", "hutaoapi") if number % 2 == 0 else ("hutaoapi", "fastapi")
        for backend in order:
            print(f"Round {number + 1}/{options.rounds}: {backend}", flush=True)
            runs.append(await serve_and_measure(options, backend, samples, expected))
            options.output.write_text(json.dumps({
                "server_cores": options.server_cores, "client_cores": options.client_cores,
                "ocr_model": os.getenv("OCR_MODEL"), "ocr_cpu_threads": os.getenv("OCR_CPU_THREADS"),
                "ocr_det_max_side": os.getenv("OCR_DET_MAX_SIDE"),
                "document_bytes": {label: len(document[1]) for label, document, _, _ in samples if document},
                "response_sha256": expected, "runs": runs,
            }, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ocr-dir", type=Path, required=True)
    parser.add_argument("--electronic", type=Path, required=True)
    parser.add_argument("--mixed", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--python", default=sys.executable)
    parser.add_argument("--port", type=int, default=7088)
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--server-cores", type=int, nargs="+", required=True)
    parser.add_argument("--client-cores", type=int, nargs="+", required=True)
    asyncio.run(main(parser.parse_args()))
