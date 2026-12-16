"""Regression tests for HutaoAPI 0.17.2 compatibility fixes:
- APIRouter empty path '' with deferred include_router prefix
- Affixed path parameter segments (e.g. /media/{token}.pcm, /tts/{id}.wav)
- StaticFiles UTF-8 path handling under HTTP middleware
- StreamingResponse with io.BytesIO
"""

import asyncio
import io
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from urllib.error import HTTPError
from urllib.parse import quote
from urllib.request import ProxyHandler, build_opener

from hutaoapi import APIRouter, Depends, FastAPI, HTTPException, Request, StaticFiles, StreamingResponse
from hutaoapi.testclient import TestClient


class TestV0172Compat(unittest.TestCase):
    def test_empty_path_on_prefixless_api_router(self):
        app = FastAPI()
        with self.assertRaises(ValueError):
            @app.get("")
            def bad_root():
                return {"ok": False}

        sub = APIRouter(tags=["items"])

        @sub.get("")
        def list_items(user_id: int | None = None):
            return {"action": "list", "user_id": user_id}

        @sub.put("")
        def update_items(user_id: int | None = None):
            return {"action": "put", "user_id": user_id}

        @sub.get("/{item_id}")
        def get_item(item_id: int):
            return {"item_id": item_id}

        # Nested prefixless router
        outer = APIRouter()
        outer.include_router(sub)

        app.include_router(sub, prefix="/api/account/items")
        app.include_router(outer, prefix="/api/admin/users/{user_id}/items")

        client = TestClient(app)
        self.assertEqual(client.get("/api/account/items").json(), {"action": "list", "user_id": None})
        self.assertEqual(client.put("/api/account/items").json(), {"action": "put", "user_id": None})
        self.assertEqual(client.get("/api/account/items/42").json(), {"item_id": 42})
        self.assertEqual(client.get("/api/admin/users/7/items").json(), {"action": "list", "user_id": 7})
        self.assertEqual(client.put("/api/admin/users/7/items").json(), {"action": "put", "user_id": 7})

    def test_affixed_path_segments_inprocess_and_live(self):
        app = FastAPI()

        @app.middleware("http")
        async def tag_middleware(request: Request, call_next):
            response = await call_next(request)
            response.headers["X-MW-Path"] = request.url.path
            return response

        router = APIRouter(prefix="/api/chat")

        @router.get("/speech-stream/{token}.pcm")
        def stream_pcm(token: str):
            return {"fmt": "pcm", "token": token}

        @router.get("/speech-stream/{token}.wav")
        async def stream_wav(token: str):
            return {"fmt": "wav", "token": token}

        @router.get("/speech-stream/{token}.mp3")
        def stream_mp3(token: str, request: Request):
            return {"fmt": "mp3", "token": token, "pp": dict(request.path_params)}

        @router.get("/items/v1-{item_id}.json")
        def typed_affix(item_id: int):
            return {"item_id": item_id}

        @router.get("/files/{name}.txt")
        def file_txt(name: str):
            return {"kind": "txt", "name": name}

        @router.get("/files/{raw_id}")
        def file_fallback(raw_id: str):
            return {"kind": "raw", "raw_id": raw_id}

        app.include_router(router)

        # Duplicate affixed shape must still be rejected.
        with self.assertRaises(ValueError):
            @app.get("/api/chat/speech-stream/{other}.pcm")
            def dup_pcm(other: str):
                return {"other": other}

        client = TestClient(app)
        r_pcm = client.get("/api/chat/speech-stream/abc123.pcm")
        self.assertEqual(r_pcm.status_code, 200)
        self.assertEqual(r_pcm.json(), {"fmt": "pcm", "token": "abc123"})
        self.assertEqual(r_pcm.headers["x-mw-path"], "/api/chat/speech-stream/abc123.pcm")

        self.assertEqual(client.get("/api/chat/speech-stream/xyz.wav").json(), {"fmt": "wav", "token": "xyz"})
        self.assertEqual(
            client.get("/api/chat/speech-stream/m9.mp3").json(),
            {"fmt": "mp3", "token": "m9", "pp": {"token": "m9"}},
        )
        self.assertEqual(client.get("/api/chat/speech-stream/abc.ogg").status_code, 404)
        self.assertEqual(client.get("/api/chat/items/v1-99.json").json(), {"item_id": 99})
        self.assertEqual(client.get("/api/chat/items/v1-bad.json").status_code, 422)
        self.assertEqual(client.get("/api/chat/files/readme.txt").json(), {"kind": "txt", "name": "readme"})
        self.assertEqual(client.get("/api/chat/files/readme.bin").json(), {"kind": "raw", "raw_id": "readme.bin"})

        schema = app.openapi()
        self.assertIn("/api/chat/speech-stream/{token}.pcm", schema["paths"])

        # Live Rust server check (bypass any OS HTTP proxy for 127.0.0.1)
        opener = build_opener(ProxyHandler({}))

        def fetch(url):
            with opener.open(url, timeout=5) as resp:
                return resp.status, resp.read()

        async def run_live():
            async with app.listen("127.0.0.1", 0) as port:
                base = f"http://127.0.0.1:{port}"
                st, body = await asyncio.to_thread(fetch, f"{base}/api/chat/speech-stream/live1.pcm")
                self.assertEqual(st, 200)
                self.assertIn(b'"token":"live1"', body)
                st, body = await asyncio.to_thread(fetch, f"{base}/api/chat/speech-stream/live2.wav")
                self.assertEqual(st, 200)
                self.assertIn(b'"fmt":"wav"', body)
                with self.assertRaises(HTTPError) as ctx:
                    await asyncio.to_thread(fetch, f"{base}/api/chat/speech-stream/live3.flac")
                self.assertEqual(ctx.exception.code, 404)

        asyncio.run(run_live())

    def test_static_files_utf8_under_middleware_and_bytesio_streaming(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "中文说明.txt").write_bytes("你好胡桃".encode("utf-8"))
            (root / "secret.txt").write_bytes(b"hidden")

            app = FastAPI()

            @app.middleware("http")
            async def guard(request: Request, call_next):
                if request.url.path.endswith("secret.txt"):
                    raise HTTPException(404, "not found")
                return await call_next(request)

            app.mount("/uploads", StaticFiles(directory=str(root)), name="uploads")

            @app.get("/export")
            def export_bytes():
                buf = io.BytesIO(b"line1\nline2\n")
                return StreamingResponse(buf, media_type="application/octet-stream")

            client = TestClient(app)
            self.assertEqual(client.get("/uploads/secret.txt").status_code, 404)
            ok = client.get("/uploads/" + quote("中文说明.txt"))
            self.assertEqual(ok.status_code, 200)
            self.assertEqual(ok.content, "你好胡桃".encode("utf-8"))

            exp = client.get("/export")
            self.assertEqual(exp.status_code, 200)
            self.assertEqual(exp.content, b"line1\nline2\n")


if __name__ == "__main__":
    unittest.main()
