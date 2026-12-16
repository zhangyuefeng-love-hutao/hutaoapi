"""Comprehensive three-way Linux benchmark: HutaoAPI 0.19.0 vs HutaoAPI 0.20.0 vs FastAPI.

Covers baseline routes (health, dynamic, params, multi_params, echo, sync) plus
real-world scenarios: POST Model validation (valid & 422), non-yield Depends,
sync yield-generator Depends (Same-Thread Coalescing), scoped middleware,
off-GIL HS256 JWT auth, and bounded response caching.
"""

import argparse
import base64
import hashlib
import hmac
import http.client
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from compare import affinity_arguments, pin_cpu, process_resources, running, set_affinity
from compare_versions import cpu_ns

JWT_SECRET = b"bench-jwt-hs256-secret-key-2026"


def make_jwt(payload: dict) -> str:
    hdr = base64.urlsafe_b64encode(json.dumps({"alg": "HS256", "typ": "JWT"}).encode()).rstrip(b"=").decode()
    pay = base64.urlsafe_b64encode(json.dumps(payload).encode()).rstrip(b"=").decode()
    sig = base64.urlsafe_b64encode(
        hmac.new(JWT_SECRET, f"{hdr}.{pay}".encode(), hashlib.sha256).digest()
    ).rstrip(b"=").decode()
    return f"{hdr}.{pay}.{sig}"


VALID_JWT = make_jwt({"sub": "user-42", "role": "member", "exp": 4102444800})
ITEM_VALID = json.dumps({"name": "widget", "qty": 3, "price": 19.5}).encode()
ITEM_INVALID = json.dumps({"name": "a", "qty": 0, "price": -5}).encode()
ECHO_PAYLOAD = json.dumps({"message": "hutao", "values": list(range(24))}).encode()


def _verify_jwt_py(auth_header: str) -> dict | None:
    if not auth_header.startswith("Bearer "):
        return None
    token = auth_header[7:]
    parts = token.split(".")
    if len(parts) != 3:
        return None
    hdr_b, pay_b, sig_b = parts
    expected = hmac.new(JWT_SECRET, f"{hdr_b}.{pay_b}".encode(), hashlib.sha256).digest()
    pad = "=" * (-len(sig_b) % 4)
    try:
        provided = base64.urlsafe_b64decode(sig_b + pad)
    except Exception:
        return None
    if not hmac.compare_digest(expected, provided):
        return None
    ppad = "=" * (-len(pay_b) % 4)
    return json.loads(base64.urlsafe_b64decode(pay_b + ppad))


def serve(stack: str, port: int):
    if stack == "fastapi":
        from fastapi import Depends, FastAPI, HTTPException, Request
        from pydantic import BaseModel, ConfigDict, Field
        import uvicorn

        class ItemIn(BaseModel):
            model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
            name: str = Field(..., min_length=2, max_length=32)
            qty: int = Field(1, ge=1, le=100)
            price: float = Field(..., gt=0)

        class ScopedHeaderMiddleware:
            def __init__(self, app):
                self.app = app

            async def __call__(self, scope, receive, send):
                if scope["type"] == "http":
                    path = scope.get("path", "")
                    has_auth = any(k.lower() == b"authorization" for k, _ in scope.get("headers", ()))
                    if path.startswith("/mw/") and has_auth:
                        async def send_with_hdr(message):
                            if message["type"] == "http.response.start":
                                message["headers"].append((b"x-mw-checked", b"1"))
                            await send(message)
                        await self.app(scope, receive, send_with_hdr)
                        return
                await self.app(scope, receive, send)

        app = FastAPI()
        app.add_middleware(ScopedHeaderMiddleware)
    else:
        import hutaoapi
        from hutaoapi import ConfigDict, Depends, Field, HTTPException, HutaoAPI, Model, Request
        from hutaoapi.middleware import HTTPFilter

        class ItemIn(Model):
            model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
            name: str = Field(..., min_length=2, max_length=32)
            qty: int = Field(1, ge=1, le=100)
            price: float = Field(..., gt=0)

        app = HutaoAPI(sync_concurrency=64)

        async def prepare(request: Request):
            if request.path.startswith("/mw/") and request.headers.get("authorization"):
                def after(status, headers):
                    headers["x-mw-checked"] = "1"
                return after
            return None

        if stack == "current":
            from hutaoapi import NativeAuthMiddleware, ResponseCacheMiddleware
            app.add_middleware(
                HTTPFilter,
                prepare=prepare,
                when_any=({"prefixes": ("/mw/",), "headers": ("authorization",)},),
            )
            app.add_middleware(
                NativeAuthMiddleware,
                rules=[{"prefix": "/auth/me", "kind": "jwt_hs256", "secret": JWT_SECRET, "required": True}],
            )
            app.add_middleware(
                ResponseCacheMiddleware,
                rules=[{"prefix": "/catalog", "ttl_ms": 10000}],
            )
        else:
            app.add_middleware(HTTPFilter, prepare=prepare)

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    @app.get("/dynamic")
    async def dynamic():
        return dict(status="ok")

    @app.get("/items/{item_id}")
    async def get_item(item_id: int, limit: int = 10):
        return {"item_id": item_id, "limit": limit}

    @app.get("/items/{item_id}/filter")
    async def filter_items(item_id: int, tag: str, enabled: bool, limit: int, offset: int, ratio: float):
        return dict(item_id=item_id, tag=tag, enabled=enabled, limit=limit, offset=offset, ratio=ratio)

    @app.post("/echo")
    async def echo(request: Request):
        return await request.json()

    @app.post("/items")
    async def create_item(item: ItemIn):
        return {"name": item.name, "qty": item.qty, "price": item.price}

    @app.get("/sync")
    def sync_route():
        return {"mode": "sync"}

    async def dep_actor(x: int = 1):
        return {"actor": x * 2}

    @app.get("/dep/flat")
    async def dep_flat(a=Depends(dep_actor), b=Depends(dep_actor)):
        return {"actor": a["actor"], "same": a is b}

    def sync_session():
        ctx = {"conn": "pooled"}
        try:
            yield ctx
        finally:
            ctx["closed"] = True

    @app.get("/dep/sync")
    def dep_sync(db=Depends(sync_session), x: int = 1):
        return {"conn": db["conn"], "x": x}

    @app.get("/mw/public")
    async def mw_public():
        return {"status": "ok"}

    @app.get("/auth/me")
    async def auth_me(request: Request):
        if stack == "current":
            return {"sub": request.auth["sub"], "role": request.auth["claims"]["role"]}
        claims = _verify_jwt_py(request.headers.get("authorization", ""))
        if not claims:
            raise HTTPException(401, "Not authenticated")
        return {"sub": claims["sub"], "role": claims["role"]}

    @app.get("/catalog")
    async def catalog(cat: str = "books"):
        return {"cat": cat, "items": [{"id": 1, "title": "A"}, {"id": 2, "title": "B"}]}

    if stack == "fastapi":
        uvicorn.run(
            app, host="127.0.0.1", port=port, workers=1, http="httptools",
            loop="uvloop", access_log=False, log_level="warning",
            server_header=False, date_header=False,
        )
    else:
        app.run(port=port, log_level="warning", access_log=False)


CASES = {
    "health": ("GET", "/health", None, {}, 200),
    "dynamic": ("GET", "/dynamic", None, {}, 200),
    "params": ("GET", "/items/42?limit=20", None, {}, 200),
    "multi_params": ("GET", "/items/42/filter?tag=blue&enabled=true&limit=20&offset=5&ratio=0.5", None, {}, 200),
    "echo": ("POST", "/echo", ECHO_PAYLOAD, {}, 200),
    "post_model": ("POST", "/items", ITEM_VALID, {}, 200),
    "post_422": ("POST", "/items", ITEM_INVALID, {}, 422),
    "sync": ("GET", "/sync", None, {}, 200),
    "dep_flat": ("GET", "/dep/flat?x=5", None, {}, 200),
    "dep_sync_gen": ("GET", "/dep/sync?x=7", None, {}, 200),
    "mw_public": ("GET", "/mw/public", None, {}, 200),
    "auth_ok": ("GET", "/auth/me", None, {"Authorization": f"Bearer {VALID_JWT}"}, 200),
    "auth_401": ("GET", "/auth/me", None, {"Authorization": "Bearer bad.token.sig"}, 401),
    "catalog_cache": ("GET", "/catalog?cat=books", None, {}, 200),
}


def verify_and_measure(driver: str, port: int, pid: int, name: str, concurrency: int, count: int, *, threads: bool = False):
    method, path, body, extra_headers, expected_status = CASES[name]
    data = body or b""
    hdr_lines = [f"{method} {path} HTTP/1.1", "Host: localhost"]
    if body is not None:
        hdr_lines.append("Content-Type: application/json")
    for k, v in extra_headers.items():
        hdr_lines.append(f"{k}: {v}")
    hdr_lines.append(f"Content-Length: {len(data)}")
    packet = ("\r\n".join(hdr_lines) + "\r\n\r\n").encode() + data

    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        req_hdrs = dict(extra_headers)
        if body is not None:
            req_hdrs["Content-Type"] = "application/json"
        conn.request(method, path, body=body, headers=req_hdrs)
        resp = conn.getresponse()
        reply = resp.read()
        assert resp.status == expected_status, f"{name}: got {resp.status} != {expected_status}: {reply[:120]}"
    finally:
        conn.close()

    with tempfile.TemporaryDirectory() as root:
        req_file = Path(root) / "request"
        exp_file = Path(root) / "expected"
        req_file.write_bytes(packet)
        exp_file.write_bytes(reply)

        def run_driver(repeats: int):
            cmd = [
                driver, str(port), str(concurrency), str(repeats), str(req_file), str(exp_file),
                "--status", str(expected_status),
            ]
            if threads:
                cmd.append("--threads")
            return json.loads(subprocess.check_output(cmd, timeout=90))

        run_driver(5)
        before = cpu_ns(pid)
        t0 = time.monotonic()
        row = run_driver(count)
        cpu_s = (cpu_ns(pid) - before) / 1e9
        assert row["requests"] == concurrency * count and cpu_s > 0
        row.update(
            cpu_pct=100.0 * cpu_s / (time.monotonic() - t0),
            cpu_ms_10k=cpu_s * 1e7 / row["requests"],
            **process_resources(pid),
        )
        return row


def main():
    parser = argparse.ArgumentParser()
    affinity_arguments(parser)
    parser.add_argument("--serve")
    parser.add_argument("--port", type=int)
    parser.add_argument("--driver")
    parser.add_argument("--previous")
    parser.add_argument("--current")
    parser.add_argument("--fastapi")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()

    if args.serve:
        pin_cpu("server")
        serve(args.serve, args.port)
        return

    set_affinity(args)
    stacks = ["previous", "current"] + (["fastapi"] if args.fastapi else [])
    matrix = [
        ("health", 1, 3000, False),
        ("health", 64, 250, True),
        ("health", 256, 64, False),
        ("dynamic", 1, 2000, False),
        ("dynamic", 64, 200, False),
        ("params", 64, 250, False),
        ("multi_params", 64, 200, False),
        ("echo", 64, 150, False),
        ("post_model", 64, 150, False),
        ("post_422", 64, 150, False),
        ("sync", 64, 100, False),
        ("dep_flat", 64, 150, False),
        ("dep_sync_gen", 64, 100, False),
        ("mw_public", 64, 250, False),
        ("auth_ok", 64, 150, False),
        ("auth_401", 64, 150, False),
        ("catalog_cache", 64, 250, False),
    ]
    results = []
    probe = {"health": ("GET", "/health", None, {"status": "ok"})}
    for r in range(args.rounds):
        shift = r % len(stacks)
        for stack in stacks[shift:] + stacks[:shift]:
            exe = getattr(args, stack)
            with running(stack, script=__file__, cases=probe, process_info=True, executable=exe) as (port, pid):
                for name, n, count, threaded in matrix:
                    row = verify_and_measure(args.driver, port, pid, name, n, count, threads=threaded)
                    label = f"{name}@{n}" + ("t" if threaded else "")
                    results.append(dict(stack=stack, round=r + 1, case=label, concurrency=n, **row))
                    print(f"r{r + 1} {stack:8s} {label:18s} {round(row['requests_per_second']):>8d} rps  p95={row['p95_ms']:.3f}ms  cpu={row['cpu_ms_10k']:.1f}ms/10k", flush=True)
            args.output.write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    main()
