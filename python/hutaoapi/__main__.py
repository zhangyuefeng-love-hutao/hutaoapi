"""CLI entry point:
- `hutaoapi main:app --host 0.0.0.0 --port 8000 [--workers 4] [--reload] [--ssl-certfile ... --ssl-keyfile ...]`
- `hutaoapi run main:app ...`
- `hutaoapi check main:app` (validate routes, middleware, and OpenAPI schema)
- `hutaoapi gen-ts main:app [-o client.ts]` (generate typed TypeScript SDK)
- `hutaoapi doctor main:app` (static performance & production hygiene scan)
- `hutaoapi bench main:app [--path /health] [--concurrency 16] [--requests 2000]`
"""

import argparse
import json
from pathlib import Path
import sys
from .rust.runner import check_app, run


def main(argv=None):
    raw_args = list(sys.argv[1:] if argv is None else argv)
    command = "run"
    if raw_args and raw_args[0] in ("run", "check", "gen-ts", "doctor", "bench"):
        command = raw_args.pop(0)

    parser = argparse.ArgumentParser(
        prog="hutaoapi",
        description="Run, validate, inspect, benchmark, or generate SDKs for a HutaoAPI app.",
    )
    parser.add_argument("app", help="Application import string, e.g. 'main:app'")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=8000, help="Bind port (default: 8000)")
    parser.add_argument("--workers", type=int, default=1, help="Number of worker processes (SO_REUSEPORT on POSIX)")
    parser.add_argument("--reload", action="store_true", help="Enable auto-reload on .py changes")
    parser.add_argument("--reload-dir", action="append", dest="reload_dirs", help="Directory to watch when reloading")
    parser.add_argument("--factory", action="store_true", help="Treat target as an app factory callable")
    parser.add_argument("--app-dir", default=None, help="Add directory to sys.path before importing")
    parser.add_argument("--loop", default="asyncio", choices=("asyncio", "hutaoloop", "hutao_uvloop"))
    parser.add_argument("--batch-size", type=int, default=8)
    parser.add_argument("--log-level", default="info")
    parser.add_argument("--log-format", default="text", choices=("text", "json"), help="Access log format")
    parser.add_argument("--access-log", dest="access_log", action="store_true", default=True,
                        help="Enable HTTP access logs (default: enabled)")
    parser.add_argument("--no-access-log", dest="access_log", action="store_false",
                        help="Disable HTTP access logs (recommended for benchmarks)")
    parser.add_argument("--env-file", default=None, help="Load environment variables from a .env file (Rust parser)")
    parser.add_argument("--proxy-headers", action="store_true",
                        help="Trust X-Forwarded-For / X-Real-IP from trusted proxies")
    parser.add_argument("--forwarded-allow-ips", default="127.0.0.1,::1",
                        help="Comma-separated trusted proxy IPs or '*' (default: 127.0.0.1,::1)")
    parser.add_argument("--ssl-certfile", default=None, help="Path to PEM TLS certificate chain")
    parser.add_argument("--ssl-keyfile", default=None, help="Path to PEM TLS private key")
    parser.add_argument("--ssl-reload", action="store_true", help="Hot-reload TLS certs without dropping connections")
    parser.add_argument("--no-http2", dest="http2", action="store_false", default=True, help="Disable HTTP/2")
    parser.add_argument("-o", "--output", default=None, help="Output file path for `gen-ts`")
    parser.add_argument("--path", default="/health", help="Target path for `bench`")
    parser.add_argument("--concurrency", type=int, default=16, help="Client concurrency for `bench`")
    parser.add_argument("--requests", type=int, default=2000, help="Total requests for `bench`")
    parser.add_argument("--reuse-port", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args(raw_args)

    if command == "check":
        if args.env_file:
            from .rust.env import load_dotenv
            load_dotenv(args.env_file, override=False)
        summary = check_app(args.app, factory=args.factory, app_dir=args.app_dir)
        print(json.dumps(summary, ensure_ascii=False, indent=2), flush=True)
        return

    if command == "gen-ts":
        from .cli_tools import generate_typescript_sdk
        code = generate_typescript_sdk(args.app, factory=args.factory, app_dir=args.app_dir)
        if args.output:
            Path(args.output).write_text(code, encoding="utf-8")
            print(f"Wrote TypeScript SDK to {args.output}", flush=True)
        else:
            print(code, flush=True)
        return

    if command == "doctor":
        from .cli_tools import doctor_app
        report = doctor_app(args.app, factory=args.factory, app_dir=args.app_dir)
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
        return

    if command == "bench":
        from .cli_tools import bench_app
        report = bench_app(
            args.app,
            path=args.path,
            concurrency=args.concurrency,
            requests=args.requests,
            factory=args.factory,
            app_dir=args.app_dir,
        )
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
        return

    run(
        args.app,
        host=args.host,
        port=args.port,
        workers=args.workers,
        reload=args.reload,
        reload_dirs=args.reload_dirs,
        factory=args.factory,
        app_dir=args.app_dir,
        loop=args.loop,
        batch_size=args.batch_size,
        log_level=args.log_level,
        log_format=args.log_format,
        access_log=args.access_log,
        reuse_port=args.reuse_port,
        env_file=args.env_file,
        proxy_headers=args.proxy_headers,
        forwarded_allow_ips=args.forwarded_allow_ips,
        ssl_certfile=args.ssl_certfile,
        ssl_keyfile=args.ssl_keyfile,
        ssl_reload=args.ssl_reload,
        http2=args.http2,
    )


if __name__ == "__main__":
    main()
