"""Cross-check the same GET handlers with an asyncio client and persistent connections."""

import argparse
import asyncio
import json
from pathlib import Path

from compare import CASES, affinity_arguments, environment, running, set_affinity
from high_concurrency import measure_async


def main():
    parser = argparse.ArgumentParser()
    affinity_arguments(parser)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--requests", type=int, default=100)
    args = parser.parse_args()
    if args.requests < 1:
        parser.error("requests must be positive")
    set_affinity(args)
    results = {}
    order = ("fastapi", "hutaoapi")
    for trial in range(4):
        for framework in order if trial % 2 == 0 else reversed(order):
            with running(framework) as port:
                for name, (method, path, *_) in CASES.items():
                    if method != "GET":
                        continue
                    warm = asyncio.run(measure_async(port, path, 64, 10))
                    if warm["errors"]:
                        raise RuntimeError("failed warmup")
                    row = asyncio.run(measure_async(port, path, 64, args.requests))
                    results.setdefault(name, {}).setdefault(framework, []).append(row)
            print(trial + 1, framework, flush=True)
    report = dict(environment(), results=results, concurrency=64, rounds=4, requests_per_connection=args.requests)
    args.output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf8")


if __name__ == "__main__":
    main()
