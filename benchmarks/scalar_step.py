"""Compare the compiled scalar handler without TCP, a client loop or queueing."""

import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path


def measure(count):
    from hutaoapi.rust import _native
    from hutaoapi.rust._routing import _scalar_handler

    async def endpoint():
        return {"ok": True}

    invoke = _scalar_handler(endpoint, (), 200, None, False)._hutao_fast_sync
    # A local job has no reply channel. Both paths still serialize the dict.
    job = _native.local_request("GET", "/", "", [], [], b"")
    for _ in range(10000):
        assert invoke(job, None, None) is None
    started = time.process_time_ns()
    for _ in range(count):
        if invoke(job, None, None) is not None:
            raise RuntimeError("unexpected suspension")
    print((time.process_time_ns() - started) / count)


def compare(args):
    os.sched_setaffinity(0, {args.core})
    rows = []
    for index in range(args.rounds):
        order = ["previous", "current"]
        if index % 2:
            order.reverse()
        for stack in order:
            value = subprocess.check_output([
                getattr(args, stack), __file__, "--worker", str(args.count)
            ], text=True)
            rows.append(dict(stack=stack, round=index + 1, count=args.count, cpu_ns=float(value)))
    args.output.write_text(json.dumps(rows, indent=2) + "\n", encoding="utf8")


if __name__ == "__main__":
    if sys.argv[1:2] == ["--worker"]:
        measure(int(sys.argv[2]))
    else:
        parser = argparse.ArgumentParser()
        parser.add_argument("--previous", required=True)
        parser.add_argument("--current", required=True)
        parser.add_argument("--core", required=True, type=int)
        parser.add_argument("--output", type=Path, required=True)
        parser.add_argument("--count", type=int, default=500000)
        parser.add_argument("--rounds", type=int, default=8)
        compare(parser.parse_args())
