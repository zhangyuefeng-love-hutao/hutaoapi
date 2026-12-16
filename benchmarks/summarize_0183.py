"""Summarize alternating rounds from the 0.18.3 HTTP, socket and profile suites."""

import argparse
import csv
import json
from collections import defaultdict
from pathlib import Path
from statistics import median


def samples(root, suite):
    raw = json.loads((root / (suite + ".json")).read_text())
    if suite in ("focus", "threads", "cleanthreads"):
        for trial in raw["trials"]:
            for label, row in trial["rows"].items():
                mode, n, name = label.split("/")
                yield dict(row, case=mode + "/" + name, concurrency=int(n),
                           stack=trial["stack"], round=trial["round"],
                           VmRSS=row["rss_mib"], VmHWM=row["peak_mib"])
    else:
        yield from raw


def summarize(root, suites=None):
    groups = defaultdict(list)
    for suite in suites or ("focus", "scheduling", "sockets", "transfers", "idle", "app", "profile"):
        for row in samples(root, suite):
            name = row["case"]
            assert row["requests"] > 0 and row["errors"] == 0
            label = {"hutaoapi": "current"}.get(row["stack"], row["stack"])
            groups[suite, name, row["concurrency"], label].append(row)
    results = []
    for (suite, case, n, label), runs in groups.items():
        current = groups[suite, case, n, "current"]
        assert [r["round"] for r in runs] == [r["round"] for r in current]
        assert [r["requests"] for r in runs] == [r["requests"] for r in current]
        result = dict(suite=suite, case=case, concurrency=n, stack=label, rounds=len(runs),
                      operations=sum(r["requests"] for r in runs))
        for metric in ("requests_per_second", "p50_ms", "p95_ms", "p99_ms",
                       "cpu_pct", "cpu_ms_10k", "VmRSS", "VmHWM"):
            result[metric] = round(median(r[metric] for r in runs), 4)
        if runs is not current:
            rps = "requests_per_second"
            speed = median(r[rps] for r in current)
            result["current_vs_stack"] = round(speed / result[rps], 4)
            result["current_wins"] = sum(a[rps] > b[rps] for a, b in zip(current, runs))
        results.append(result)
    with (root / "summary.csv").open("w", newline="", encoding="utf8") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(results[0]), lineterminator="\n")
        writer.writeheader()
        writer.writerows(results)
    print(sum(r["operations"] for r in results), "operations")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("directory", type=Path)
    parser.add_argument("--suites", nargs="+", help="JSON stems, including optional reruns")
    args = parser.parse_args()
    summarize(args.directory, args.suites)
