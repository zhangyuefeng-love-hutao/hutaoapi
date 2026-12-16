import asyncio
import http.client
import json
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

from hutaoapi import APIRouter, Depends, HTTPException, HutaoAPI, Request, StaticFiles
from hutaoapi.responses import JSONResponse
from hutaoapi.security import HTTPBearer
from hutaoapi.testclient import TestClient


def fetch(port, method, path, headers=None):
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as client:
        client.request(method, path, headers=headers or {})
        response = client.getresponse()
        return response.status, dict(response.getheaders()), response.read()


class StandaloneTests(unittest.IsolatedAsyncioTestCase):
    async def test_greedy_routes_and_bearer_dependencies(self):
        app = HutaoAPI()
        router = APIRouter()

        @router.get("/asset/{filename:path}")
        async def asset(account: int, filename: str, credentials=Depends(HTTPBearer())):
            return {"account": account, "filename": filename, "has_bearer": credentials.scheme.lower() == "bearer"}

        app.include_router(router, prefix="/account/{account}")
        async with app.listen(port=0) as port:
            path = "/account/42/asset/folder/file.txt"
            status, headers, _ = await asyncio.to_thread(fetch, port, "GET", path)
            self.assertEqual((status, headers["www-authenticate"]), (401, "Bearer"))
            status, _, data = await asyncio.to_thread(fetch, port, "GET", path, {"Authorization": "Bearer sample"})
            self.assertEqual((status, json.loads(data)), (200, {"account": 42, "filename": "folder/file.txt", "has_bearer": True}))
        self.assertIn("/account/{account}/asset/{filename}", app.openapi()["paths"])

    async def test_static_mount_ranges_conditionals_and_parent_middleware(self):
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            root = base / "public"
            root.mkdir()
            (root / "index.html").write_bytes(b"hello world")
            (root / "404.html").write_bytes(b"missing")
            (root / "asset.bin").write_bytes(b"0123456789")
            (root / "private.bin").write_bytes(b"restricted")
            (base / "outside.bin").write_bytes(b"outside")
            try:
                (root / "symlink.bin").symlink_to(base / "outside.bin")
            except OSError:
                pass

            app = HutaoAPI()
            app.mount("/files", StaticFiles(directory=root, html=True))

            @app.middleware("http")
            async def protect(request, call_next):
                if request.url.path == "/files/private.bin":
                    raise HTTPException(403, "private")
                response = await call_next(request)
                response.headers["X-Middleware"] = "applied"
                return response

            async with app.listen(port=0) as port:
                status, headers, body = await asyncio.to_thread(fetch, port, "GET", "/files/?v=1")
                self.assertEqual((status, body), (200, b"hello world"))
                self.assertEqual(headers["x-middleware"], "applied")
                self.assertEqual(headers["x-content-type-options"], "nosniff")
                status, extra, _ = await asyncio.to_thread(fetch, port, "GET", "/files?q=1")
                self.assertEqual((status, extra["location"]), (307, "/files/?q=1"))
                status, _, data = await asyncio.to_thread(fetch, port, "GET", "/files/", {"If-None-Match": headers["etag"]})
                self.assertEqual((status, data), (304, b""))
                status, _, data = await asyncio.to_thread(fetch, port, "GET", "/files/",
                                                           {"If-Modified-Since": headers["last-modified"]})
                self.assertEqual((status, data), (304, b""))
                status, extra, data = await asyncio.to_thread(fetch, port, "GET", "/files/asset.bin", {"Range": "bytes=2-4"})
                self.assertEqual((status, extra["content-range"], data), (206, "bytes 2-4/10", b"234"))
                status, extra, data = await asyncio.to_thread(fetch, port, "HEAD", "/files/asset.bin")
                self.assertEqual((status, extra["content-length"], data), (200, "10", b""))
                status, extra, _ = await asyncio.to_thread(fetch, port, "POST", "/files/asset.bin")
                self.assertEqual((status, extra["allow"]), (405, "GET, HEAD"))
                for path in ("/files/%2e%2e/outside.bin", "/files/a%5c..%5coutside.bin", "/files/symlink.bin"):
                    status, _, data = await asyncio.to_thread(fetch, port, "GET", path)
                    self.assertEqual(status, 404)
                    self.assertNotEqual(data, b"outside")
                status, _, _ = await asyncio.to_thread(fetch, port, "GET", "/files/%70rivate.bin")
                self.assertEqual(status, 403)

            with TestClient(app) as client:
                self.assertEqual(client.get("/files/missing").content, b"missing")
                self.assertEqual(client.get("/files/asset.bin").headers["x-middleware"], "applied")
                self.assertEqual(client.get("/files/private.bin").status_code, 403)

    async def test_rust_exception_selection_and_routing_errors(self):
        app = HutaoAPI()

        class DomainError(ValueError):
            pass

        @app.exception_handler(HTTPException)
        def http_error(request, error):
            return {"path": request.path, "detail": error.detail}

        @app.exception_handler(409)
        async def duplicate(request, error):
            return JSONResponse({"matched": "status"}, status_code=409)

        @app.exception_handler(ValueError)
        async def bad_input(request: Request, error):
            return JSONResponse({"matched": "base", "path": request.path}, status_code=422)

        @app.get("/domain")
        def domain():
            raise DomainError("detail")

        @app.get("/conflict")
        async def conflict():
            raise HTTPException(409, "duplicate", {"Retry-After": "10"})

        @app.get("/unexpected")
        async def unexpected():
            raise RuntimeError("private exception text")

        async with app.listen(port=0) as port:
            status, headers, data = await asyncio.to_thread(fetch, port, "GET", "/conflict")
            self.assertEqual((status, headers["retry-after"], json.loads(data)), (409, "10", {"matched": "status"}))
            status, _, data = await asyncio.to_thread(fetch, port, "GET", "/domain")
            self.assertEqual((status, json.loads(data)), (422, {"matched": "base", "path": "/domain"}))
            status, _, data = await asyncio.to_thread(fetch, port, "GET", "/not-registered")
            self.assertEqual((status, json.loads(data)["path"]), (404, "/not-registered"))
            status, headers, _ = await asyncio.to_thread(fetch, port, "POST", "/domain")
            self.assertEqual(status, 405)
            self.assertIn("GET", headers["allow"])
            with self.assertLogs("hutaoapi", level="ERROR"):
                status, _, data = await asyncio.to_thread(fetch, port, "GET", "/unexpected")
            self.assertEqual((status, json.loads(data)), (500, {"detail": "Internal Server Error"}))

        with TestClient(app) as client:
            self.assertEqual(client.get("/conflict").json(), {"matched": "status"})
            self.assertEqual(client.get("/domain").status_code, 422)
            self.assertEqual(client.get("/not-registered").json()["detail"], "Not Found")
            denied = client.post("/domain")
            self.assertEqual(denied.status_code, 405)
            self.assertIn("GET", denied.headers["allow"])
