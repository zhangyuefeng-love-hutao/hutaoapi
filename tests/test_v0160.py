"""Architectural regression tests for HutaoAPI 0.16.0."""

import asyncio
import hashlib
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from urllib import request as urlrequest

import hutaoapi
from hutaoapi import BaseModel, ConfigDict, Field, File, HutaoAPI, Request, UploadFile
from hutaoapi.rust import _native
from hutaoapi.rust.runner import check_app
from hutaoapi.testclient import TestClient


class TestV0160Architecture(unittest.TestCase):
    def test_lazy_imports_do_not_eagerly_load_optional_submodules(self):
        code = (
            "import sys, hutaoapi\n"
            "eager = [m for m in ('hutaoapi.rust.testclient', 'hutaoapi.rust._inprocess', "
            "'hutaoapi.rust.security', 'hutaoapi.rust.middleware', 'hutaoapi.database', 'hutaoapi.sqlite') "
            "if m in sys.modules]\n"
            "assert eager == [], f'Eagerly imported: {eager}'\n"
            "from hutaoapi.middleware.cors import CORSMiddleware\n"
            "assert CORSMiddleware is hutaoapi.CORSMiddleware\n"
            "assert hutaoapi.TestClient is not None\n"
            "assert isinstance(hutaoapi.__version__, str) and hutaoapi.__version__.startswith('0.')\n"
            "print('LAZY_OK')\n"
        )
        proc = subprocess.run(
            [sys.executable, "-c", code],
            capture_output=True,
            text=True,
            check=True,
        )
        self.assertIn("LAZY_OK", proc.stdout)

    def test_swar_json_and_key_cache_roundtrip(self):
        # Long strings (>32 bytes) with escapes, control chars, Unicode, and repeated keys
        records = [
            {
                "session_id": f"sess-{i:04d}",
                "title": "A" * 40 + ' "quoted" \\path\\ \n\t\x01 中文测试 ' + "B" * 32,
                "score": i * 1.25,
                "active": (i % 2 == 0),
                "meta": {"tag": "alpha", "nested_key_repeated": i},
            }
            for i in range(50)
        ]
        raw = _native.json_dumps_bytes(records)
        parsed = _native.json_loads(raw)
        self.assertEqual(parsed, records)

    def test_single_pass_schema_validator_json(self):
        class Item(BaseModel):
            model_config = ConfigDict(extra="ignore", str_strip_whitespace=True)
            name: str = Field(min_length=2, max_length=20, alias="item_name")
            count: int = Field(ge=1, le=100, default=1)
            ratio: float = Field(gt=0.0, default=0.5)
            enabled: bool = True

        # Unknown huge nested payload should be skipped in Rust without error
        raw = (
            b'{"item_name":"  widget  ","count":5,"ratio":1.5,"enabled":false,'
            b'"ignored_obj":{"a":[1,2,3,{"deep":"skip"}]}}'
        )
        obj = Item.model_validate_json(raw)
        self.assertEqual(obj.name, "widget")
        self.assertEqual(obj.count, 5)
        self.assertEqual(obj.ratio, 1.5)
        self.assertFalse(obj.enabled)

        # Alias takes precedence over field name even if name comes later
        raw_alias = b'{"item_name":"alias_win","name":"name_lose","count":2}'
        obj2 = Item.model_validate_json(raw_alias)
        self.assertEqual(obj2.name, "alias_win")

        # Strict extra="forbid"
        class StrictItem(BaseModel):
            model_config = ConfigDict(extra="forbid")
            name: str

        with self.assertRaises(hutaoapi.SchemaValidationError) as ctx:
            StrictItem.model_validate_json(b'{"name":"ok","rogue":123}')
        errs = ctx.exception.errors()
        self.assertEqual(errs[0]["type"], "extra_forbidden")
        self.assertEqual(errs[0]["loc"], ("rogue",))

    def test_rust_headers_and_cookies_fast_path(self):
        app = HutaoAPI()

        @app.get("/inspect")
        async def inspect_req(request: Request):
            return {
                "auth": request.headers.get("Authorization"),
                "has_custom": "x-custom" in request.headers,
                "multi": request.headers.getlist("x-tag"),
                "cookies": request.cookies,
            }

        async def run():
            async with app.listen("127.0.0.1", 0) as port:
                def call():
                    req = urlrequest.Request(
                        f"http://127.0.0.1:{port}/inspect",
                        headers={
                            "Authorization": "Bearer tok123",
                            "X-Custom": "yes",
                            "Cookie": 'a=1; session="xyz"; theme=dark',
                        },
                    )
                    req.add_header("X-Tag", "t1")
                    with urlrequest.urlopen(req, timeout=5) as resp:
                        import json
                        return json.loads(resp.read())

                data = await asyncio.to_thread(call)
                self.assertEqual(data["auth"], "Bearer tok123")
                self.assertTrue(data["has_custom"])
                self.assertEqual(data["multi"], ["t1"])
                self.assertEqual(data["cookies"], {"a": "1", "session": "xyz", "theme": "dark"})

        asyncio.run(run())

    def test_multipart_telemetry_and_bounded_streaming(self):
        app = HutaoAPI(spool_threshold=32 << 10, max_upload_buffer_bytes_in_flight=48 << 10)

        @app.post("/up")
        async def upload(file: UploadFile = File(...)):
            h = hashlib.sha256()
            while chunk := await file.read(16384):
                h.update(chunk)
            return {"rolled": file.file.rolled, "sha256": h.hexdigest()}

        _native.reset_multipart_stats()
        payload = b"H" * (128 << 10)
        expected_sha = hashlib.sha256(payload).hexdigest()
        boundary = b"----hutao160test"
        body = (
            b"--" + boundary + b"\r\n"
            b'Content-Disposition: form-data; name="file"; filename="big.bin"\r\n'
            b"Content-Type: application/octet-stream\r\n\r\n"
            + payload
            + b"\r\n--" + boundary + b"--\r\n"
        )

        async def run():
            async with app.listen("127.0.0.1", 0) as port:
                def call():
                    req = urlrequest.Request(
                        f"http://127.0.0.1:{port}/up",
                        data=body,
                        headers={"Content-Type": f"multipart/form-data; boundary={boundary.decode()}"},
                        method="POST",
                    )
                    with urlrequest.urlopen(req, timeout=10) as resp:
                        import json
                        return json.loads(resp.read())

                res = await asyncio.to_thread(call)
                self.assertTrue(res["rolled"])
                self.assertEqual(res["sha256"], expected_sha)

        asyncio.run(run())
        stats = _native.multipart_stats()
        self.assertEqual(stats["active_parsers"], 0)
        self.assertEqual(stats["memory_staged_bytes"], 0)
        self.assertGreaterEqual(stats["disk_spooled_files"], 1)
        self.assertGreaterEqual(stats["disk_bytes_written"], len(payload))

    def test_native_static_directory_without_cap_std_blocks_traversal(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp) / "public"
            root.mkdir()
            (root / "hello.txt").write_text("hi-0160", encoding="utf-8")
            secret = Path(tmp) / "secret.txt"
            secret.write_text("top-secret", encoding="utf-8")
            link = root / "escape.txt"
            try:
                os.symlink(secret, link)
                has_symlink = True
            except OSError:
                has_symlink = False

            sd = _native.StaticDirectory(str(root), False)
            status, asset = sd.locate("GET", b"/hello.txt")
            self.assertEqual(status, 200)
            self.assertIsNotNone(asset)

            status_trav, asset_trav = sd.locate("GET", b"/../secret.txt")
            self.assertEqual(status_trav, 404)
            self.assertIsNone(asset_trav)

            status_pct, _ = sd.locate("GET", b"/%2e%2e/secret.txt")
            self.assertEqual(status_pct, 404)

            if has_symlink:
                status_sym, asset_sym = sd.locate("GET", b"/escape.txt")
                self.assertEqual(status_sym, 404)
                self.assertIsNone(asset_sym)

    def test_compressed_docs_ui_and_check_app_audit(self):
        app = HutaoAPI(title="AuditDemo")

        @app.get("/ping")
        async def ping():
            return {"ok": True}

        with TestClient(app) as client:
            r = client.get("/docs")
            self.assertEqual(r.status_code, 200)
            self.assertIn("AuditDemo", r.text)
            self.assertIn("__HUTAO_SCHEMA_URL__", r.text)

        summary = check_app(app)
        self.assertIn("loaded_external_stacks", summary)
        self.assertIn("migration_warnings", summary)
        self.assertEqual(summary["title"], "AuditDemo")


if __name__ == "__main__":
    unittest.main()
