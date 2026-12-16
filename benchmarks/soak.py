"""Linux paced, persistent HTTP/1.1 soak. Check every response and sample once a minute."""

import argparse
import asyncio
import json
import os
import time
from pathlib import Path

from compare import CASES, process_resources, running


def serve(port, stack):
    from hutaoapi import HutaoAPI

    app = HutaoAPI(sync_concurrency=64)

    if stack == "previous":
        @app.middleware("http")
        async def check(request, call_next):
            response = await call_next(request)
            response.headers["x-checked"] = "1"
            return response
    else:
        from hutaoapi.middleware import HTTPFilter

        async def prepare(request):
            def checked(status, headers):
                headers["x-checked"] = "1"
            return checked

        app.add_middleware(HTTPFilter, prepare=prepare)

    from hutaoapi import Request

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.post("/echo")
    async def echo(request: Request):
        return await request.json()

    app.run(port=port, log_level="warning")


async def soak(port, pid, args):
    samples = []
    start = time.monotonic()
    stop = start + args.duration
    count = errors = 0

    async def client(case):
        nonlocal count, errors
        method, path, data, expected = case
        body = data or b""
        packet = (f"{method} {path} HTTP/1.1\r\nHost: localhost\r\nContent-Type: application/json\r\n"
                  f"Content-Length: {len(body)}\r\n\r\n").encode() + body
        reader, writer = await asyncio.open_connection("127.0.0.1", port)
        try:
            while time.monotonic() < stop:
                writer.write(packet)
                await writer.drain()
                headers = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), 5)
                size = int(headers.lower().split(b"content-length:")[1].split()[0])
                payload = await asyncio.wait_for(reader.readexactly(size), 5)
                count += 1
                if (not headers.startswith(b"HTTP/1.1 200 ") or b"x-checked: 1" not in headers.lower()
                        or json.loads(payload) != expected):
                    errors += 1
                await asyncio.sleep(.1)
        finally:
            writer.close()
            await writer.wait_closed()

    async def sample():
        while True:
            elapsed = time.monotonic() - start
            row = dict(elapsed=elapsed, requests=count, errors=errors, **process_resources(pid))
            samples.append(row)
            args.output.write_text(json.dumps(samples, indent=2) + "\n")
            print(row, flush=True)
            if elapsed >= args.duration:
                break
            await asyncio.sleep(min(60, args.duration - elapsed))

    await asyncio.gather(sample(), *(client(CASES["health" if i % 2 else "echo"]) for i in range(16)))
    if errors or not count:
        raise RuntimeError("soak validation failed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--serve")
    parser.add_argument("--port", type=int)
    parser.add_argument("--stack", choices=["previous", "current"])
    parser.add_argument("--python")
    parser.add_argument("--duration", type=int, default=1800)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if args.serve:
        serve(args.port, args.serve)
    else:
        with running(args.stack, cases={k: CASES[k] for k in ("health", "echo")}, executable=args.python, script=__file__, process_info=True) as (port, pid):
            asyncio.run(soak(port, pid, args))
