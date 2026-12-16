"""GET dispatch must preserve routing, identity, body limits and file semantics."""

import asyncio
import http.client
import json
import tempfile
import unittest
from pathlib import Path

from hutaoapi import HutaoAPI, Request
from hutaoapi.middleware import HTTPFilter
from hutaoapi.responses import FileResponse


def exchange(port, method, path, headers=None, body=None):
    conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
    try:
        conn.request(method, path, body, headers or {})
        response = conn.getresponse()
        return response.status, response.headers, response.read()
    finally:
        conn.close()


class ListenerContracts(unittest.IsolatedAsyncioTestCase):
    async def test_get_index_preserves_method_shadowing_and_captures(self):
        app = HutaoAPI(max_body_bytes=8)
        calls = []

        @app.get("/items/{key}")
        async def endpoint(key: str, request: Request):
            calls.append(key)
            return [key, request.client.host, len(calls)]

        @app.post("/items/reserved")
        async def reserved():
            return {"ok": True}

        async with app.listen(port=0) as port:
            for path, key in [("x", "x"), ("x", "x"), ("a%20b", "a b"), ("%E8%83%A1", "胡")]:
                status, _, body = await asyncio.to_thread(exchange, port, "GET", "/items/" + path)
                self.assertEqual(status, 200)
                self.assertEqual(json.loads(body), [key, "127.0.0.1", len(calls)])
            for method, path, expected in [("GET", "reserved", 405), ("POST", "reserved", 200),
                                            ("POST", "x", 405), ("GET", "a/b", 404)]:
                status, _, _ = await asyncio.to_thread(exchange, port, method, "/items/" + path)
                self.assertEqual(status, expected)
            status, _, _ = await asyncio.to_thread(exchange, port, "GET", "/items/x", None, b"x" * 9)
            self.assertEqual(status, 413)
            self.assertEqual(calls, ["x", "x", "a b", "胡"])

    async def test_file_one_chunk_and_stream_boundary(self):
        app = HutaoAPI()

        async def prepare(request):
            def finish(status, headers):
                headers["X-Served"] = "yes"
            return finish

        app.add_middleware(HTTPFilter, prepare=prepare)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "blob.bin"

            @app.get("/asset")
            async def asset():
                return FileResponse(str(path))

            async with app.listen(port=0) as port:
                for count in (0, 1, 65535, 65536, 65537, 131073):
                    data = (bytes(range(256)) * 513)[:count]
                    path.write_bytes(data)
                    status, headers, body = await asyncio.to_thread(exchange, port, "GET", "/asset")
                    self.assertEqual((status, body), (200, data))
                    self.assertEqual(headers["x-served"], "yes")
                    self.assertEqual(int(headers["content-length"]), count)
                    status, _, body = await asyncio.to_thread(
                        exchange, port, "GET", "/asset", {"If-None-Match": headers["etag"]})
                    self.assertEqual((status, body), (304, b""))
                status, headers, body = await asyncio.to_thread(
                    exchange, port, "GET", "/asset", {"Range": "bytes=65537-131072"})
                self.assertEqual(status, 206)
                self.assertEqual(headers["content-range"], "bytes 65537-131072/131073")
                self.assertEqual(body, data[65537:])
                status, _, body = await asyncio.to_thread(exchange, port, "HEAD", "/asset")
                self.assertEqual((status, body), (200, b""))
