"""Contracts for lightweight filters, request binding and dependency planning."""

import asyncio
import http.client
import unittest

from hutaoapi import Depends, HutaoAPI, Request
from hutaoapi.middleware import HTTPFilter
from hutaoapi.responses import FileResponse, JSONResponse, Response, StreamingResponse
from hutaoapi.testclient import TestClient


def test_filter_order_state_and_early_response():
    app = HutaoAPI(sync_concurrency=1)
    seen = []

    def install(name):
        async def prepare(request):
            seen.append("before-" + name)
            if name == "inner" and request.path == "/blocked":
                return JSONResponse({"ok": False}, status_code=403)
            request.state.flag = name

            def after(status, headers):
                seen.append("after-" + name)
                headers["X-Status-" + name] = str(status)

            return after

        app.add_middleware(HTTPFilter, prepare=prepare)

    install("inner")
    install("outer")

    @app.get("/blocked")
    @app.get("/ok")
    def endpoint(request: Request):
        seen.append(request.state.flag)
        return {"ok": True}

    client = TestClient(app)
    result = client.get("/ok")
    assert result.json() == {"ok": True}
    assert seen == ["before-outer", "before-inner", "inner", "after-inner", "after-outer"]
    assert result.headers["x-status-inner"] == result.headers["x-status-outer"] == "200"
    seen.clear()
    denied = client.get("/blocked")
    assert denied.status_code == 403 and denied.headers["x-status-outer"] == "403"
    assert seen == ["before-outer", "before-inner", "after-outer"]


def test_query_binding_and_resource_override():
    app = HutaoAPI()
    log = []

    async def initial():
        return "initial"

    def replacement():
        log.append("enter")
        try:
            yield "replacement"
        finally:
            log.append("exit")

    @app.get("/query/{item}")
    async def query(item: int, tag: str, n: int = 1):
        return [item, tag, n]

    @app.get("/dependency")
    async def dependency(a=Depends(initial), b=Depends(initial)):
        return [a, b]

    client = TestClient(app)
    for query, expected in [("tag=a&tag=b&n=0", "b"), ("tag=a+b", "a b"), ("tag=%2B", "+"),
                            ("tag=", ""), ("tag=" + "a" * 300, "a" * 300)]:
        result = client.get("/query/5?" + query)
        assert result.json() == [5, expected, 0 if "n=0" in query else 1]
    assert client.get("/query/5?tag=x&n=oops").status_code == 422
    assert client.get("/dependency").json() == ["initial", "initial"]
    app.dependency_overrides[initial] = replacement
    assert client.get("/dependency").json() == ["replacement", "replacement"]
    assert log == ["enter", "exit"]


class FilterTransportTests(unittest.IsolatedAsyncioTestCase):
    async def test_stream_file_asgi_repeated_headers_and_large_body(self):
        app = HutaoAPI()
        blob = b"0123456789" * 8192

        async def prepare(request):
            def after(status, headers):
                headers["x-filter"] = "yes"
            return after

        app.add_middleware(HTTPFilter, prepare=prepare)

        @app.get("/bytes")
        async def large():
            return Response(content=blob, media_type="application/octet-stream")

        @app.get("/stream")
        async def streaming():
            async def chunks():
                for _ in range(20):
                    yield b"ok"

            return StreamingResponse(chunks(), media_type="text/plain")

        @app.get("/file")
        async def file():
            return FileResponse(__file__)

        async def child(scope, receive, send):
            await send({"type": "http.response.start", "status": 200,
                        "headers": [(b"set-cookie", b"a=1"), (b"set-cookie", b"b=2")]})
            await send({"type": "http.response.body", "body": b"child"})

        app.mount("/sub", child)
        native = HutaoAPI()

        @native.get("/child")
        async def native_response():
            return Response(content=b"native", media_type="text/plain")

        app.mount("/nested", native)

        def check(port):
            from pathlib import Path
            connection = http.client.HTTPConnection("127.0.0.1", port, timeout=3)
            try:
                for path, body in [("/bytes", blob), ("/stream", b"ok" * 20),
                                   ("/file", Path(__file__).read_bytes()), ("/sub/page", b"child"),
                                   ("/nested/child", b"native")]:
                    connection.request("GET", path)
                    result = connection.getresponse()
                    self.assertEqual(result.status, 200, path)
                    self.assertEqual(result.getheader("x-filter"), "yes", path)
                    self.assertEqual(result.read(), body, path)
                    if path == "/sub/page":
                        self.assertEqual(result.headers.get_all("set-cookie"), ["a=1", "b=2"])
            finally:
                connection.close()

        async with app.listen(port=0) as port:
            await asyncio.to_thread(check, port)
