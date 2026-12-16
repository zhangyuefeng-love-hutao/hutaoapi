"""Tests for HutaoAPI 0.10.0 Rust native acceleration and FastAPI ecosystem features."""

import asyncio
import base64
import gzip
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from contextlib import closing

import hutaoapi
from hutaoapi import (
    APIKeyCookie,
    APIKeyHeader,
    APIKeyQuery,
    Body,
    Depends,
    FastAPI,
    File,
    GZipMiddleware,
    HTTPBasic,
    HTTPBasicCredentials,
    HutaoAPI,
    Model,
    OAuth2PasswordRequestForm,
    ORJSONResponse,
    Request,
    TestClient,
    TrustedHostMiddleware,
    UploadFile,
)
from hutaoapi.rust import _native
from hutaoapi.rust.runner import check_app


def _exchange(port, method, path, headers=None, body=None):
    with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as conn:
        conn.request(method, path, headers=headers or {}, body=body)
        resp = conn.getresponse()
        return resp.status, dict(resp.getheaders()), resp.read()


class V0100Tests(unittest.TestCase):
    def test_version_and_rust_json_encoder(self):
        self.assertGreaterEqual(tuple(int(x) for x in hutaoapi.__version__.split(".")[:2]), (0, 10))
        rust_dumps = getattr(_native, "json_dumps_bytes", None)
        if rust_dumps is not None:
            class Item(Model):
                name: str
                score: float

            from hutaoapi.rust.schema import json_default
            sample = {
                "msg": "你好 \"hutao\"\n\t\\",
                "ok": True,
                "none": None,
                "nums": [0, -42, 2**40, 3.14],
                "item": Item(name="胡桃", score=9.5),
            }
            raw = rust_dumps(sample, json_default)
            self.assertIsInstance(raw, bytes)
            parsed = json.loads(raw.decode("utf-8"))
            self.assertEqual(parsed["msg"], "你好 \"hutao\"\n\t\\")
            self.assertEqual(parsed["ok"], True)
            self.assertIsNone(parsed["none"])
            self.assertEqual(parsed["nums"], [0, -42, 2**40, 3.14])
            self.assertEqual(parsed["item"], {"name": "胡桃", "score": 9.5})
            with self.assertRaises(ValueError):
                rust_dumps({"bad": float("nan")}, None)

        app = FastAPI()

        @app.get("/fast", response_class=ORJSONResponse)
        async def fast_json():
            return {"status": "ok", "items": list(range(10))}

        with TestClient(app) as client:
            r = client.get("/fast")
            self.assertEqual(r.status_code, 200)
            self.assertEqual(r.json(), {"status": "ok", "items": list(range(10))})

    def test_upload_save_to_zero_copy_memory_and_disk(self):
        async def run_check():
            app = HutaoAPI(spool_threshold=64)
            with tempfile.TemporaryDirectory() as tmp:
                @app.post("/save")
                async def save_upload(file: UploadFile = File(...)):
                    dst = Path(tmp) / f"saved_{file.filename}"
                    written = await file.save_to(dst)
                    # Cursor and read still work after save_to
                    head = await file.read(4)
                    return {
                        "rolled": file.file.rolled,
                        "written": written,
                        "disk_bytes": dst.read_bytes().decode("latin1")[:4],
                        "disk_len": dst.stat().st_size,
                        "head": head.decode("latin1"),
                    }

                async with app.listen("127.0.0.1", 0) as port:
                    for name, payload, expect_rolled in [
                        ("mem.bin", b"MEM_DATA_12345", False),
                        ("big.bin", b"DISK" + (b"0123456789ABCDEF" * 4096), True),
                    ]:
                        boundary = b"----SaveToBound"
                        body = (
                            b"--" + boundary + b"\r\n"
                            b'Content-Disposition: form-data; name="file"; filename="' + name.encode() + b'"\r\n'
                            b"Content-Type: application/octet-stream\r\n\r\n"
                            + payload
                            + b"\r\n--" + boundary + b"--\r\n"
                        )
                        status, _, raw = await asyncio.to_thread(
                            _exchange, port, "POST", "/save",
                            {"Content-Type": "multipart/form-data; boundary=----SaveToBound"}, body,
                        )
                        self.assertEqual(status, 200)
                        data = json.loads(raw)
                        self.assertEqual(data["rolled"], expect_rolled)
                        self.assertEqual(data["written"], len(payload))
                        self.assertEqual(data["disk_len"], len(payload))
                        self.assertEqual(data["disk_bytes"], payload[:4].decode("latin1"))
                        self.assertEqual(data["head"], payload[:4].decode("latin1"))

        asyncio.run(run_check())

    def test_native_gzip_metrics_request_id_timeout_and_client_addr(self):
        if getattr(_native, "json_dumps_bytes", None) is None:
            self.skipTest("Requires 0.10.0 native binary")

        async def run_check():
            app = HutaoAPI(
                metrics_url="/metrics",
                request_id=True,
                request_timeout=0.25,
            )
            app.add_middleware(GZipMiddleware, minimum_size=100, compresslevel=6)

            @app.get("/big")
            async def big(request: Request):
                return {
                    "client": list(request.client) if request.client else None,
                    "rid": request.headers.get("x-request-id"),
                    "cookies": request.cookies,
                    "base": request.base_url,
                    "disconnected": await request.is_disconnected(),
                    "payload": "hutaoapi-fast-rust-" * 60,
                }

            @app.get("/slow")
            async def slow():
                await asyncio.sleep(1.0)
                return {"done": True}

            async with app.listen("127.0.0.1", 0) as port:
                status, hdrs, raw = await asyncio.to_thread(
                    _exchange, port, "GET", "/big",
                    {"Accept-Encoding": "gzip", "Cookie": "sid=abc123; theme=blue", "Host": "demo.local"},
                )
                self.assertEqual(status, 200)
                lower_hdrs = {k.lower(): v for k, v in hdrs.items()}
                self.assertEqual(lower_hdrs.get("content-encoding"), "gzip")
                self.assertIn("accept-encoding", lower_hdrs.get("vary", "").lower())
                self.assertTrue(lower_hdrs.get("x-request-id"))
                body = json.loads(gzip.decompress(raw))
                self.assertEqual(body["rid"], lower_hdrs["x-request-id"])
                self.assertEqual(body["cookies"], {"sid": "abc123", "theme": "blue"})
                self.assertEqual(body["base"], "http://demo.local/")
                self.assertEqual(body["client"][0], "127.0.0.1")
                self.assertFalse(body["disconnected"])

                # Request timeout -> 504 Gateway Timeout JSON
                t_status, _, t_raw = await asyncio.to_thread(_exchange, port, "GET", "/slow")
                self.assertEqual(t_status, 504)
                self.assertEqual(json.loads(t_raw), {"detail": "Request Timeout"})

                # Pure-Rust Prometheus /metrics
                m_status, _, m_raw = await asyncio.to_thread(_exchange, port, "GET", "/metrics")
                self.assertEqual(m_status, 200)
                metrics_text = m_raw.decode("utf-8")
                self.assertIn('hutaoapi_http_requests_total{status="2xx"}', metrics_text)
                self.assertIn('hutaoapi_http_requests_total{status="5xx"}', metrics_text)
                self.assertIn("hutaoapi_http_request_duration_seconds_count", metrics_text)

        asyncio.run(run_check())

    def test_security_suite_trustedhost_multi_body_and_cli_check(self):
        class User(Model):
            username: str

        class Item(Model):
            title: str
            qty: int = 1

        app = FastAPI(title="Eco Suite", version="0.10.0")
        app.add_middleware(TrustedHostMiddleware, allowed_hosts=["testserver", "*.example.com"])

        basic = HTTPBasic(realm="admin")
        api_hdr = APIKeyHeader(name="X-API-Key")
        api_qry = APIKeyQuery(name="api_key")
        api_ck = APIKeyCookie(name="session_key")

        @app.post("/token")
        async def token(form: OAuth2PasswordRequestForm = Depends()):
            return {"user": form.username, "pw": form.password, "scopes": form.scopes}

        @app.get("/basic")
        async def check_basic(creds: HTTPBasicCredentials = Depends(basic)):
            return {"u": creds.username, "p": creds.password}

        @app.get("/keys")
        async def check_keys(
            h: str = Depends(api_hdr),
            q: str = Depends(api_qry),
            c: str = Depends(api_ck),
        ):
            return {"h": h, "q": q, "c": c}

        @app.post("/multi-body")
        async def multi_body(user: User, item: Item, note: str = Body("none")):
            return {"u": user.username, "t": item.title, "q": item.qty, "n": note}

        with TestClient(app) as client:
            # TrustedHost blocks bad host
            bad_host = client.get("/basic", headers={"Host": "evil.invalid"})
            self.assertEqual(bad_host.status_code, 400)

            # OAuth2PasswordRequestForm
            r_tok = client.post("/token", data={"username": "hutao", "password": "secret", "scope": "read write"})
            self.assertEqual(r_tok.status_code, 200, r_tok.text)
            self.assertEqual(r_tok.json(), {"user": "hutao", "pw": "secret", "scopes": ["read", "write"]})

            # HTTPBasic
            self.assertEqual(client.get("/basic").status_code, 401)
            auth = base64.b64encode(b"alice:wonder").decode("ascii")
            r_basic = client.get("/basic", headers={"Authorization": f"Basic {auth}"})
            self.assertEqual(r_basic.status_code, 200)
            self.assertEqual(r_basic.json(), {"u": "alice", "p": "wonder"})

            # APIKey Header + Query + Cookie
            self.assertEqual(client.get("/keys").status_code, 403)
            r_keys = client.get(
                "/keys?api_key=q2",
                headers={"X-API-Key": "h1"},
                cookies={"session_key": "c3"},
            )
            self.assertEqual(r_keys.status_code, 200, r_keys.text)
            self.assertEqual(r_keys.json(), {"h": "h1", "q": "q2", "c": "c3"})

            # Multi-Body auto-embedding + OpenAPI merged schema
            r_mb = client.post(
                "/multi-body",
                json={"user": {"username": "zhongli"}, "item": {"title": "tea", "qty": 3}, "note": "warm"},
            )
            self.assertEqual(r_mb.status_code, 200, r_mb.text)
            self.assertEqual(r_mb.json(), {"u": "zhongli", "t": "tea", "q": 3, "n": "warm"})
            spec = client.get("/openapi.json").json()
            body_ref = spec["paths"]["/multi-body"]["post"]["requestBody"]["content"]["application/json"]["schema"]["$ref"]
            mb_schema = spec["components"]["schemas"][body_ref.rsplit("/", 1)[-1]]
            self.assertEqual(set(mb_schema["properties"].keys()), {"user", "item", "note"})

        # CLI `check` subcommand & check_app()
        with tempfile.TemporaryDirectory() as tmp:
            mod = Path(tmp) / "check_demo_v010.py"
            mod.write_text(
                "from hutaoapi import FastAPI, GZipMiddleware\n"
                "app = FastAPI(title='Check Demo', metrics_url='/metrics')\n"
                "app.add_middleware(GZipMiddleware)\n"
                "@app.get('/ok')\n"
                "async def ok(): return {'ok': True}\n",
                encoding="utf-8",
            )
            summary = check_app("check_demo_v010:app", app_dir=tmp)
            self.assertEqual(summary["title"], "Check Demo")
            self.assertTrue(summary["gzip"])
            self.assertEqual(summary["metrics_url"], "/metrics")
            proc = subprocess.run(
                [sys.executable, "-m", "hutaoapi", "check", "check_demo_v010:app", "--app-dir", tmp],
                capture_output=True, text=True, check=True,
            )
            cli_out = json.loads(proc.stdout)
            self.assertEqual(cli_out["title"], "Check Demo")

    def test_json_access_log_and_multi_workers_posix(self):
        if os.name != "posix" or getattr(_native, "json_dumps_bytes", None) is None:
            self.skipTest("Multi-worker SO_REUSEPORT + JSON access log test runs on POSIX with 0.10.0 binary")

        with tempfile.TemporaryDirectory() as tmp:
            mod = Path(tmp) / "workers_demo_v010.py"
            mod.write_text(
                "import os\n"
                "from hutaoapi import FastAPI\n"
                "app = FastAPI(title='Workers Demo', request_id=True)\n"
                "@app.get('/pid')\n"
                "async def pid(): return {'pid': os.getpid()}\n",
                encoding="utf-8",
            )
            with socket.socket() as s:
                s.bind(("127.0.0.1", 0))
                port = s.getsockname()[1]

            proc = subprocess.Popen(
                [sys.executable, "-m", "hutaoapi", "run", "workers_demo_v010:app",
                 "--host", "127.0.0.1", "--port", str(port), "--workers", "2",
                 "--log-format", "json", "--app-dir", tmp],
                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True, encoding="utf-8",
            )
            pids = set()
            try:
                deadline = time.monotonic() + 8.0
                while time.monotonic() < deadline and len(pids) < 2:
                    try:
                        status, _, raw = _exchange(port, "GET", "/pid")
                        if status == 200:
                            pids.add(json.loads(raw)["pid"])
                    except OSError:
                        time.sleep(0.1)
                self.assertGreaterEqual(len(pids), 1)
                time.sleep(0.15)
            finally:
                proc.terminate()
                out, _ = proc.communicate(timeout=10)
            json_lines = [line for line in out.splitlines() if line.startswith("{")]
            self.assertTrue(json_lines, f"Expected JSON access logs, got:\n{out}")
            parsed = json.loads(json_lines[0])
            self.assertEqual(parsed["method"], "GET")
            self.assertEqual(parsed["path"], "/pid")
            self.assertEqual(parsed["status"], 200)
            self.assertTrue(parsed["request_id"])


if __name__ == "__main__":
    unittest.main()
