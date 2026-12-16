"""Compare connection-per-read and pooled database reads on disposable fixtures."""

import argparse
import asyncio
import json
import os
import sqlite3
import statistics
import tempfile
import time
from contextlib import closing
from importlib.metadata import version
from pathlib import Path

from hutaoapi.database import ReadPool
from hutaoapi.sqlite import SQLiteReader


def setup(connection_factory, param):
    with closing(connection_factory()) as connection, closing(connection.cursor()) as cursor:
        cursor.execute("DROP TABLE IF EXISTS bench_items")
        cursor.execute("CREATE TABLE bench_items (id INTEGER PRIMARY KEY, account INTEGER NOT NULL, label VARCHAR(40))")
        cursor.execute("CREATE INDEX bench_items_by_account ON bench_items(account, id)")
        cursor.executemany(f"INSERT INTO bench_items VALUES ({param},{param},{param})",
                           [(number, number % 1000, f"item-{number}") for number in range(12000)])
        connection.commit()


def baseline_reader(factory, statement, account):
    with closing(factory()) as connection, closing(connection.cursor()) as cursor:
        cursor.execute(statement, (account,))
        names = [column[0] for column in cursor.description]
        return [dict(zip(names, row)) for row in cursor.fetchall()]


async def measure(read, concurrency, requests):
    ready = asyncio.Barrier(concurrency + 1) if hasattr(asyncio, "Barrier") else None
    started = asyncio.Event()

    async def worker(index):
        await read(index)
        if ready is not None:
            await ready.wait()
        await started.wait()
        times = []
        for offset in range(requests):
            account = (index * 17 + offset * 7) % 1000
            begin = time.perf_counter_ns()
            rows = await read(account)
            times.append((time.perf_counter_ns() - begin) / 1e6)
            assert [row["id"] for row in rows] == list(range(account, 12000, 1000))
            assert all(row["label"] == f"item-{row['id']}" for row in rows)
        return times

    tasks = [asyncio.create_task(worker(index)) for index in range(concurrency)]
    if ready is not None:
        await ready.wait()
    begin = time.perf_counter()
    started.set()
    results = await asyncio.gather(*tasks)
    elapsed = time.perf_counter() - begin
    samples = sorted(value for worker_times in results for value in worker_times)
    return {"rps": len(samples) / elapsed, "p50_ms": statistics.median(samples),
            "p95_ms": samples[(95 * len(samples) + 99) // 100 - 1],
            "p99_ms": samples[(99 * len(samples) + 99) // 100 - 1], "requests": len(samples), "errors": 0}


async def compare(args, path):
    if args.engine == "sqlite":
        setup(lambda: sqlite3.connect(path), "?")
        reader = SQLiteReader(path, workers=args.workers, max_pending=64)
        uri = path.resolve().as_uri() + "?mode=ro"
        def connect():
            return sqlite3.connect(uri, uri=True, isolation_level=None, timeout=1.0, cached_statements=128)
        placeholder = "?"
        driver = {"name": "sqlite3", "engine_version": sqlite3.sqlite_version, "timeout_seconds": 1.0,
                  "cached_statements": 128, "autocommit": True}
    else:
        import pymysql
        host = os.environ["BENCH_MYSQL_HOST"]
        password = os.environ["BENCH_MYSQL_PASSWORD"]
        port = int(os.environ.get("BENCH_MYSQL_PORT", "3306"))
        def connect():
            return pymysql.connect(host=host, port=port, user="bench_read", password=password, database="hutao_bench",
                                   autocommit=True, connect_timeout=5, read_timeout=10)
        reader = ReadPool(connect, workers=args.workers, max_pending=64, reset=None)
        placeholder = "%s"
        driver = {"name": "pymysql", "version": version("pymysql"), "connect_timeout_seconds": 5,
                  "read_timeout_seconds": 10, "autocommit": True}
    statement = f"SELECT id, label FROM bench_items WHERE account={placeholder} ORDER BY id"
    limit = asyncio.Semaphore(args.workers)

    async def baseline(account):
        async with limit:
            return await asyncio.to_thread(baseline_reader, connect, statement, account)

    async def pooled(account):
        return await reader.fetch_all(statement, (account,), max_rows=12)

    async with reader:
        if args.engine == "mysql":
            driver["engine_version"] = (await reader.fetch_all("SELECT VERSION() AS version"))[0]["version"]
            try:
                await reader.fetch_all("DELETE FROM bench_items WHERE 1=0")
            except pymysql.err.OperationalError as error:
                if error.args[0] != 1142:
                    raise
            else:
                raise RuntimeError("MySQL fixture reader unexpectedly has write access")
            plan = await reader.fetch_all(f"EXPLAIN {statement}", (42,))
        else:
            try:
                await reader.fetch_all("DELETE FROM bench_items WHERE 1=0")
            except sqlite3.DatabaseError as error:
                if str(error) not in ("not authorized", "attempt to write a readonly database"):
                    raise
            else:
                raise RuntimeError("SQLite fixture reader unexpectedly has write access")
            plan = await reader.fetch_all(f"EXPLAIN QUERY PLAN {statement}", (42,))
        results = {}
        for turn in range(args.rounds):
            pairs = [("new_connection", baseline), ("reused_connection", pooled)]
            if turn % 2:
                pairs.reverse()
            for name, read in pairs:
                for concurrency in (1, 16, 32):
                    result = await measure(read, concurrency, args.requests)
                    results.setdefault(str(concurrency), {}).setdefault(name, []).append(result)
    return {"engine": args.engine, "driver": driver, "workers": args.workers, "rows": 12000,
            "read_only_verified": True, "query_plan": plan,
            "rounds": args.rounds, "requests_per_connection": args.requests, "results": {
                concurrency: {
                    name: {"median": {key: statistics.median(run[key] for run in samples) for key in samples[0]},
                           "rounds": samples}
                    for name, samples in modes.items()
                }
                for concurrency, modes in results.items()
            }}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--engine", choices=("sqlite", "mysql"), default="sqlite")
    parser.add_argument("--workers", type=int, default=2)
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--requests", type=int, default=50)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if not 1 <= args.workers <= 32 or min(args.rounds, args.requests) < 1:
        parser.error("Use 1 to 32 workers and positive round/request counts")
    with tempfile.TemporaryDirectory(prefix="hutao-db-bench-") as temporary:
        result = asyncio.run(compare(args, Path(temporary) / "bench.db"))
    report = json.dumps(result, indent=2)
    if args.output:
        args.output.write_text(report + "\n", encoding="utf-8")
    print(report)
