"""Linux three-way loopback benchmark. Each server uses a separate venv."""

import argparse
import json
import platform
import subprocess
import time
from pathlib import Path

import uvloop

from compare import CASES, affinity_arguments, measure, process_resources, running, set_affinity
from high_concurrency import measure_async


def cpu_ns(pid):
    # CPU runtime for all live threads. Warm each route before sampling so workers exist.
    tasks = Path(f"/proc/{pid}/task")
    return sum(int(path.read_text().split()[0]) for path in tasks.glob("*/schedstat"))


def async_case(port, case, concurrency, count):
    method, path, body, _ = case
    return uvloop.run(measure_async(port, path, concurrency, count, method=method, body=body))


def sample(port, pid, case, mode, concurrency, count):
    if async_case(port, case, concurrency, 3 if concurrency >= 1000 else 10)["errors"]:
        raise RuntimeError("failed warmup")
    cpu = cpu_ns(pid)
    client_start = time.process_time()
    start = time.perf_counter()
    if mode == "async":
        row = async_case(port, case, concurrency, count)
    else:
        row = measure(port, case, concurrency, count, warmup=0)
    elapsed = time.perf_counter() - start
    client_seconds = time.process_time() - client_start
    seconds = (cpu_ns(pid) - cpu) / 1e9
    if row["errors"] or row["requests"] != concurrency * count or seconds <= 0:
        raise RuntimeError((row, seconds))
    memory = process_resources(pid)
    row.update(rss_mib=memory["VmRSS"], peak_mib=memory["VmHWM"],
               cpu_pct=100 * seconds / elapsed, cpu_ms_10k=seconds * 1e7 / row["requests"],
               client_cpu_pct=100 * client_seconds / elapsed,
               client_cpu_ms_10k=client_seconds * 1e7 / row["requests"])
    return row


def main():
    parser = argparse.ArgumentParser()
    affinity_arguments(parser)
    for key in ("previous", "current", "fastapi"):
        parser.add_argument("--" + key, required=key != "fastapi")
    mode_group = parser.add_mutually_exclusive_group()
    mode_group.add_argument("--threads-only", action="store_true", help="Compare literal and dynamic GETs")
    mode_group.add_argument("--focus", action="store_true", help="Long samples for GET tail latency and threads")
    mode_group.add_argument("--recheck", action="store_true", help="Longer 64 and 256 connection runs")
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--rounds", type=int, default=3)
    args = parser.parse_args()
    set_affinity(args)
    if args.rounds < 1:
        parser.error("rounds must be positive")
    profiles = ["previous", "current"] + (["fastapi"] if args.fastapi else [])
    matrix = (("async", 1, 1000), ("async", 16, 500), ("async", 64, 250), ("async", 256, 50),
              ("threads", 64, 100), ("async", 1000, 10), ("async", 2000, 8))
    if args.recheck:
        matrix = (("async", 64, 500), ("async", 256, 125), ("threads", 64, 100))
    if args.focus:
        matrix = (("async", 64, 1500), ("async", 256, 600), ("async", 1000, 80), ("threads", 64, 150))
    if args.threads_only:
        matrix = (("threads", 64, 100),)
    versions = {key: subprocess.check_output(
        [getattr(args, key), "-m", "pip", "freeze"], text=True).splitlines() for key in profiles}
    report = dict(python=platform.python_version(), platform=platform.platform(), versions=versions,
                  matrix=matrix, uvloop=uvloop.__version__, client=args.client_cores, server=args.server_cores, trials=[])
    for i in range(args.rounds):
        shift = i % len(profiles)
        for key in profiles[shift:] + profiles[:shift]:
            framework = "fastapi" if key == "fastapi" else "hutaoapi"
            rows = {}
            start = time.perf_counter()
            with running(framework, process_info=True, executable=getattr(args, key)) as (port, pid):
                trial = dict(stack=key, round=i + 1, ready_ms=(time.perf_counter() - start) * 1000,
                             warm_mib=process_resources(pid)["VmRSS"], rows=rows)
                for mode, concurrency, count in matrix:
                    names = list(CASES)
                    if args.focus:
                        names = ["multi_params" if mode == "async" and concurrency == 64 else "health"]
                    if args.threads_only:
                        names = ["health", "dynamic"]
                    for name in names:
                        case = ("GET", "/dynamic", None, {"status": "ok"}) if name == "dynamic" else CASES[name]
                        row = sample(port, pid, case, mode, concurrency, count)
                        rows[f"{mode}/{concurrency}/{name}"] = row
                    print(i + 1, key, mode, concurrency, [round(r["requests_per_second"]) for r in list(rows.values())[-len(names):]])
                trial["peak_mib"] = process_resources(pid)["VmHWM"]
                report["trials"].append(trial)
            args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf8")


if __name__ == "__main__":
    main()
