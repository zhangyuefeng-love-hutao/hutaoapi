"""Run cargo build --release --example http_driver before running this benchmark."""

import argparse
import http.client
import json
import subprocess
import tempfile
import time
from pathlib import Path

from compare import CASES, affinity_arguments, exchange, process_resources, running, set_affinity
from compare_versions import cpu_ns


def measure(driver, port, pid, case, n, count, *, threads=False):
    method, path, entity, expected = case
    data = entity or b""
    packet = (f"{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n"
              f"Content-Length: {len(data)}\r\n\r\n").encode() + data
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        reply = exchange(conn, case)
        assert (reply if isinstance(expected, bytes) else json.loads(reply)) == expected
    finally:
        conn.close()

    with tempfile.TemporaryDirectory() as root:
        request, response = Path(root) / "request", Path(root) / "expected"
        request.write_bytes(packet)
        response.write_bytes(reply)

        def launch(repeats):
            return json.loads(subprocess.check_output(
                [driver, str(port), str(n), str(repeats), request, response, *(["--threads"] if threads else [])], timeout=65))

        launch(5)
        before = cpu_ns(pid)
        start = time.monotonic()
        row = launch(count)
        cpu = (cpu_ns(pid) - before) / 1e9
        assert row["requests"] == n * count and cpu > 0
        row.update(cpu_pct=100 * cpu / (time.monotonic() - start),
                   cpu_ms_10k=cpu * 1e7 / row["requests"], **process_resources(pid))
        return row


def main():
    parser = argparse.ArgumentParser()
    affinity_arguments(parser)
    parser.add_argument("--driver", required=True)
    parser.add_argument("--previous", required=True)
    parser.add_argument("--current", required=True)
    parser.add_argument("--fastapi")
    parser.add_argument("--dynamic", action="store_true", help="Repeat scheduling matrix with per-request Python")
    parser.add_argument("--scheduling", action="store_true", help="Low concurrency and 64 OS threads")
    parser.add_argument("--focus", action="store_true", help="Longer multi-parameter and health samples")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    if args.dynamic and not args.scheduling:
        parser.error("--dynamic requires --scheduling")
    cases = {**CASES, "dynamic": ("GET", "/dynamic", None, {"status": "ok"})}
    set_affinity(args)
    results = []
    stacks = ["previous", "current"] + (["fastapi"] if args.fastapi else [])
    for i in range(args.rounds):
        shift = i % len(stacks)
        for stack in stacks[shift:] + stacks[:shift]:
            framework = "fastapi" if stack == "fastapi" else "hutaoapi"
            with running(framework, process_info=True, executable=getattr(args, stack)) as (port, pid):
                matrix = [(n, name, 16384 // n) for n in (64, 256) for name in CASES]
                if args.focus:
                    matrix = [(64, "multi_params", 1500), (256, "health", 600), (1000, "health", 80)]
                if args.scheduling:
                    matrix = [(1, "health", 4000), (16, "health", 750), (64, "health", 250),
                              (256, "health", 64), (1000, "health", 16)]
                    if args.dynamic:
                        matrix += [(n, "dynamic", count) for n, _, count in matrix]
                for n, name, count in matrix:
                    threaded = args.scheduling and n == 64
                    row = measure(args.driver, port, pid, cases[name], n, count, threads=threaded)
                    if threaded:
                        name = "threads" if name == "health" else "dynamic_threads"
                    results.append(dict(stack=stack, round=i + 1, case=name, concurrency=n, **row))
                    print(i + 1, stack, name, n, round(row["requests_per_second"]), flush=True)
            args.output.write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    main()
