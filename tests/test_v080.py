"""Tests for HutaoAPI 0.8.0 features: pure-Rust staticfiles, FastAPI syntax parity, and DB upgrades."""

import asyncio
from contextlib import closing
import http.client
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

import hutaoapi
from hutaoapi import (
    BackgroundTasks,
    Body,
    FastAPI,
    HTTPException,
    JSONResponse,
    PlainTextResponse,
    Response,
    StaticFiles,
)
from hutaoapi.background import BackgroundTasks as BgFromSubmodule
from hutaoapi.database import ReadCache
from hutaoapi.sqlite import SQLiteReader, SQLiteWriter
from hutaoapi.testclient import TestClient


class V080Tests(unittest.TestCase):
    def test_exception_handler_override(self):
        app = FastAPI()

        @app.exception_handler(404)
        async def first_404(request, exc):
            return JSONResponse({"v": 1}, status_code=404)

        @app.exception_handler(404)
        async def second_404(request, exc):
            return JSONResponse({"v": 2}, status_code=404)

        class CustomError(Exception):
            pass

        @app.exception_handler(CustomError)
        async def first_err(request, exc):
            return JSONResponse({"err": 1}, status_code=418)

        @app.exception_handler(CustomError)
        async def second_err(request, exc):
            return JSONResponse({"err": 2}, status_code=418)

        @app.get("/boom")
        async def boom():
            raise CustomError("oops")

        with TestClient(app) as client:
            r404 = client.get("/missing")
            self.assertEqual(r404.status_code, 404)
            self.assertEqual(r404.json(), {"v": 2})

            r418 = client.get("/boom")
            self.assertEqual(r418.status_code, 418)
            self.assertEqual(r418.json(), {"err": 2})

    def test_fastapi_syntax_plaintext_background_on_event_and_body(self):
        self.assertIs(BackgroundTasks, BgFromSubmodule)
        self.assertTrue(callable(hutaoapi.run))

        events = []
        bg_log = []
        app = FastAPI()

        @app.on_event("startup")
        async def on_start():
            events.append("startup")

        @app.on_event("shutdown")
        def on_stop():
            events.append("shutdown")

        @app.get("/plain", response_class=PlainTextResponse)
        async def plain():
            return "hello plain"

        @app.post("/bg")
        async def enqueue(background_tasks: BackgroundTasks):
            def sync_job(x):
                bg_log.append(f"sync:{x}")

            async def async_job(y):
                bg_log.append(f"async:{y}")

            background_tasks.add_task(sync_job, 1)
            background_tasks.add_task(async_job, 2)
            return {"queued": True}

        @app.post("/echo-body")
        async def echo_body(payload: dict = Body(...)):
            return payload

        with TestClient(app) as client:
            self.assertEqual(events, ["startup"])
            r = client.get("/plain")
            self.assertEqual(r.status_code, 200)
            self.assertEqual(r.text, "hello plain")
            self.assertIn("text/plain", r.headers["content-type"])

            rb = client.post("/bg")
            self.assertEqual(rb.status_code, 200)
            self.assertEqual(rb.json(), {"queued": True})
            self.assertEqual(bg_log, ["sync:1", "async:2"])

            recho = client.post("/echo-body", json={"k": "v"})
            self.assertEqual(recho.status_code, 200)
            self.assertEqual(recho.json(), {"k": "v"})

        self.assertEqual(events, ["startup", "shutdown"])

    def test_pure_rust_staticfiles_fast_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "hello.txt").write_bytes(b"0123456789abcdef")
            (root / "sub").mkdir()
            (root / "sub" / "index.html").write_text("<h1>index</h1>", encoding="utf-8")

            app = FastAPI()
            app.mount("/static", StaticFiles(directory=root, html=True))

            async def exercise():
                async with app.listen("127.0.0.1", 0) as port:
                    def run_http():
                        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as conn:
                            conn.request("GET", "/static/hello.txt")
                            r1 = conn.getresponse()
                            body1 = r1.read()
                            etag = r1.getheader("ETag")
                            self.assertEqual(r1.status, 200)
                            self.assertEqual(body1, b"0123456789abcdef")
                            self.assertEqual(r1.getheader("X-Content-Type-Options"), "nosniff")
                            self.assertTrue(etag)

                            conn.request("GET", "/static/hello.txt", headers={"If-None-Match": etag})
                            r304 = conn.getresponse()
                            self.assertEqual(r304.read(), b"")
                            self.assertEqual(r304.status, 304)

                            conn.request("GET", "/static/hello.txt", headers={"Range": "bytes=2-5"})
                            r206 = conn.getresponse()
                            self.assertEqual(r206.status, 206)
                            self.assertEqual(r206.read(), b"2345")

                            conn.request("GET", "/static/sub")
                            r307 = conn.getresponse()
                            r307.read()
                            self.assertEqual(r307.status, 307)
                            self.assertEqual(r307.getheader("Location"), "/static/sub/")

                            conn.request("GET", "/static/sub/")
                            ridx = conn.getresponse()
                            self.assertEqual(ridx.status, 200)
                            self.assertEqual(ridx.read(), b"<h1>index</h1>")

                            conn.request("GET", "/static/../secret.txt")
                            r404 = conn.getresponse()
                            r404.read()
                            self.assertEqual(r404.status, 404)

                            conn.request("POST", "/static/hello.txt")
                            r405 = conn.getresponse()
                            r405.read()
                            self.assertEqual(r405.status, 405)

                    await asyncio.to_thread(run_http)

            asyncio.run(exercise())

    def test_sqlite_reader_writer_json_and_cache(self):
        with tempfile.TemporaryDirectory() as tmp:
            db_path = Path(tmp) / "test.db"
            conn = sqlite3.connect(db_path)
            conn.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, owner INTEGER, name TEXT)")
            conn.execute("CREATE INDEX idx_owner_id ON items(owner, id DESC)")
            conn.commit()
            conn.close()

            async def exercise():
                async with SQLiteWriter(db_path) as writer:
                    await asyncio.gather(*(
                        writer.execute("INSERT INTO items (owner, name) VALUES (?, ?)", (1, f"item-{i}"))
                        for i in range(20)
                    ))
                    with self.assertRaises(RuntimeError):
                        def failing_tx(c):
                            c.execute("INSERT INTO items (owner, name) VALUES (?, ?)", (1, "rollback-me"))
                            raise RuntimeError("abort")
                        await writer.transaction(failing_tx)

                async with SQLiteReader(db_path, workers=2) as reader:
                    count = await reader.fetch_scalar("SELECT COUNT(*) FROM items WHERE owner = ?", (1,))
                    self.assertEqual(count, 20)

                    one = await reader.fetch_one("SELECT id, name FROM items WHERE owner = ? ORDER BY id ASC LIMIT 1", (1,))
                    self.assertEqual(one["id"], 1)

                    tuples = await reader.fetch_tuples("SELECT id, name FROM items WHERE owner = ? ORDER BY id ASC LIMIT 3", (1,))
                    self.assertEqual(len(tuples), 3)
                    self.assertIsInstance(tuples[0], tuple)

                    raw_json = await reader.fetch_json(
                        "SELECT COALESCE(json_group_array(json_object('id', id, 'name', name)), '[]') "
                        "FROM (SELECT id, name FROM items WHERE owner = ? ORDER BY id DESC LIMIT 5)",
                        (1,),
                    )
                    parsed = json.loads(raw_json)
                    self.assertEqual(len(parsed), 5)
                    self.assertEqual(parsed[0]["id"], 20)

                    resp = await reader.json_response(
                        "items", ("id", "name"), where="owner = ? AND id < ?",
                        params=(1, 16), order_by="id DESC", limit=3,
                    )
                    self.assertEqual(resp.media_type, "application/json")
                    self.assertEqual([r["id"] for r in json.loads(resp.content)], [15, 14, 13])

                    cache = ReadCache(ttl=5.0)
                    calls = 0

                    async def loader():
                        nonlocal calls
                        calls += 1
                        await asyncio.sleep(0.02)
                        return await reader.fetch_json(
                            "SELECT COALESCE(json_group_array(json_object('id', id)), '[]') "
                            "FROM (SELECT id FROM items WHERE owner = ? LIMIT 2)",
                            (1,),
                        )

                    results = await asyncio.gather(*(cache.get_or_load("k1", loader) for _ in range(8)))
                    self.assertEqual(calls, 1)
                    self.assertTrue(all(r == results[0] for r in results))
                    cache.invalidate("k1")
                    await cache.get_or_load("k1", loader)
                    self.assertEqual(calls, 2)

            asyncio.run(exercise())


if __name__ == "__main__":
    unittest.main()
