"""Per-request middleware and dependency costs, with the production sync cap."""

import argparse
import json
from pathlib import Path

from compare import CASES, affinity_arguments, pin_cpu, running, set_affinity


def serve(kind, port):
    from hutaoapi import Depends, HutaoAPI

    app = HutaoAPI(sync_concurrency=64)
    mode, depth = kind.split("-")

    async def standard(request, call_next):
        return await call_next(request)

    async def prepare(request):
        return None

    for _ in range(int(depth)):
        if mode == "filter":
            from hutaoapi.middleware import HTTPFilter
            app.add_middleware(HTTPFilter, prepare=prepare)
        else:
            app.middleware("http")(standard)

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    async def first():
        return "ok"

    async def second(value=Depends(first)):
        return value

    async def third(value=Depends(second)):
        return value

    @app.get("/single")
    async def single(value=Depends(first)):
        return {"status": value}

    @app.get("/nested")
    async def nested(value=Depends(third)):
        return {"status": value}

    @app.get("/sync")
    def sync():
        return {"status": "ok"}

    app.run(port=port, log_level="warning")


def benchmark(args):
    from compare_versions import sample
    set_affinity(args)
    results = []
    cases = {name: ("GET", "/" + name, None, CASES["health"][3])
             for name in ("health", "single", "nested", "sync")}
    stacks = [("previous", "standard"), ("current", "standard"), ("current", "filter")]
    for i in range(args.rounds):
        for depth in (0, 1, 3, 5):
            offset = i % len(stacks)
            for label, mode in stacks[offset:] + stacks[:offset]:
                if not depth and mode == "filter":
                    continue
                with running(f"{mode}-{depth}", cases=cases, script=__file__, process_info=True,
                             executable=getattr(args, label)) as (port, pid):
                    for name, case in cases.items():
                        if depth and name != "health":
                            continue
                        row = sample(port, pid, case, "async", 64, 160)
                        results.append(dict(stack=label, round=i + 1, case=name, depth=depth,
                                            mode=mode, concurrency=64, **row))
                        print(i + 1, label, name, depth, mode, round(row["requests_per_second"]), flush=True)
            args.output.write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    affinity_arguments(parser)
    parser.add_argument("--serve")
    parser.add_argument("--port", type=int)
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--previous")
    parser.add_argument("--current")
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.serve:
        pin_cpu("server")
        serve(args.serve, args.port)
    else:
        benchmark(args)
