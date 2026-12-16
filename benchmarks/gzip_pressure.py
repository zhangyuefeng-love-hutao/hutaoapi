"""Measure probe tail latency while serving concurrent gzip responses."""

import argparse
import base64
import gzip
import hashlib
import http.client
import json
from pathlib import Path
import random
import statistics
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from threading import Barrier, Event

from compare import affinity_arguments, environment, exchange, pin_cpu, process_resources, running, set_affinity


HEALTH = ("GET", "/health", None, {"status": "ok"})


def serve(port):
    from hutaoapi import GZipMiddleware, HutaoAPI

    app = HutaoAPI(io_workers=1)
    app.add_middleware(GZipMiddleware)
    app.add_json_route("/health", HEALTH[3])
    payload = base64.b64encode(random.Random(24).randbytes(3 * 1024 * 1024)).decode()
    app.add_json_route("/download", {"payload": payload})
    app.run(port=port, log_level="warning", access_log=False)


def download(connection, accept_gzip, expected_size=None, verify=False):
    headers = {"Accept-Encoding": "gzip"} if accept_gzip else {}
    connection.request("GET", "/download", headers=headers)
    response = connection.getresponse()
    body = response.read()
    if response.status != 200 or not body:
        raise RuntimeError("Download failed")
    encoding = response.getheader("Content-Encoding")
    if not verify:
        if encoding == "gzip" and len(body) >= expected_size or encoding is None and len(body) != expected_size:
            raise RuntimeError("Unexpected HTTP representation size")
        return
    payload = gzip.decompress(body) if encoding == "gzip" else body
    return len(payload), hashlib.sha256(payload).hexdigest()


def trial(port, pid, seconds, loaders):
    stopped = Event()
    ready = Barrier(loaders + 1, timeout=20)

    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=10)) as connection:
        expected = download(connection, False, verify=True)

    def load():
        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=10)) as connection:
            if download(connection, True, verify=True) != expected:
                raise RuntimeError("Gzip response body differs")
            ready.wait()
            count = 0
            while not stopped.is_set():
                download(connection, True, expected[0])
                count += 1
            return count

    with ThreadPoolExecutor(max_workers=loaders) as executor:
        jobs = [executor.submit(load) for _ in range(loaders)]
        latencies = []
        try:
            before = process_resources(pid)
            ready.wait()
            start = time.perf_counter()
            with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=10)) as connection:
                while time.perf_counter() - start < seconds:
                    sent = time.perf_counter()
                    if json.loads(exchange(connection, HEALTH)) != HEALTH[3]:
                        raise RuntimeError("Health response changed")
                    latencies.append((time.perf_counter() - sent) * 1000)
            elapsed = time.perf_counter() - start
        finally:
            stopped.set()
        counts = [job.result() for job in jobs]
    if len(latencies) < 2 or not all(counts):
        raise RuntimeError("Insufficient traffic during pressure test")
    latencies.sort()
    after = process_resources(pid)
    return {
        "p50_ms": statistics.median(latencies),
        "p95_ms": latencies[(len(latencies) * 95 - 1) // 100],
        "p99_ms": latencies[(len(latencies) * 99 - 1) // 100],
        "requests_per_second": len(latencies) / elapsed,
        "requests": len(latencies), "errors": 0, "seconds": elapsed, "downloads": sum(counts),
        "server_cpu_seconds": after["cpu_seconds"] - before["cpu_seconds"],
        "server_peak_memory_mib": after["VmHWM"], "response_sha256": expected[1],
    }


def compare(options):
    profiles = {"previous": options.previous_python, "candidate": sys.executable}
    rows = {name: [] for name in profiles}
    for round_index in range(options.rounds):
        order = tuple(profiles) if round_index % 2 == 0 else tuple(reversed(profiles))
        for name in order:
            with running("hutaoapi", script=__file__, cases={"health": HEALTH},
                         process_info=True, executable=profiles[name]) as (port, pid):
                row = trial(port, pid, options.seconds, options.loaders)
                if rows["previous"] and row["response_sha256"] != rows["previous"][0]["response_sha256"]:
                    raise RuntimeError("Response contract changed between versions")
                rows[name].append(row)
            print(f"Round {round_index + 1}/{options.rounds}: {name} complete", file=sys.stderr)
    return {**environment(), "loaders": options.loaders, "seconds_per_round": options.seconds,
            "results": {name: {"rounds": trials, "median": {
                key: statistics.median(row[key] for row in trials) for key in trials[0] if key != "response_sha256"
            }} for name, trials in rows.items()}}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--serve", choices=["hutaoapi"], help=argparse.SUPPRESS)
    parser.add_argument("--port", type=int, help=argparse.SUPPRESS)
    parser.add_argument("--previous-python")
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--seconds", type=float, default=4)
    parser.add_argument("--loaders", type=int, default=2)
    parser.add_argument("--output", type=Path)
    affinity_arguments(parser)
    options = parser.parse_args()
    if options.serve:
        pin_cpu("server")
        serve(options.port)
    else:
        if not options.previous_python or options.rounds < 1 or options.seconds < 1 or options.loaders < 1:
            parser.error("Specify a previous interpreter, positive rounds and loaders, and at least one second.")
        set_affinity(options)
        report = json.dumps(compare(options), indent=2) + "\n"
        if options.output:
            options.output.write_text(report, encoding="utf-8")
        print(report, end="")
