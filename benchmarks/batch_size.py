"""Isolate the effect of bounding the Linux event-loop drain size."""

import argparse
import asyncio
import json
from pathlib import Path

from compare import CASES, affinity_arguments, pin_cpu, running, serve, set_affinity


def benchmark(args):
    from compare_versions import sample
    set_affinity(args)
    rows = []
    modes = ["all", "64", "128", "256"] if args.sweep else ["all", "128"]
    levels = [(256, 400), (1000, 50)] if args.sweep else [(64, 1200), (256, 600), (1000, 100)]
    for i in range(4 if args.sweep else 8):
        offset = i % len(modes)
        for mode in modes[offset:] + modes[:offset]:
            with running(mode, script=__file__, executable=args.current, process_info=True) as (port, pid):
                for n, count in levels:
                    row = sample(port, pid, CASES["health"], "async", n, count)
                    rows.append(dict(mode=mode, round=i + 1, concurrency=n, **row))
                    print(i + 1, mode, n, int(row["requests_per_second"]), flush=True)
    args.output.write_text(json.dumps(rows, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    affinity_arguments(parser)
    parser.add_argument("--serve")
    parser.add_argument("--port", type=int)
    parser.add_argument("--current")
    parser.add_argument("--sweep", action="store_true")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.serve:
        pin_cpu("server")
        asyncio.BaseEventLoop.hutaoapi_batch_size = None if args.serve == "all" else int(args.serve)
        serve("hutaoapi", args.port)
    else:
        benchmark(args)
