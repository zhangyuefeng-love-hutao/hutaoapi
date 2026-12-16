import asyncio
import http.client
import json
import os
import tempfile
import threading
import time
import unittest
from pathlib import Path

import hutaoapi
from hutaoapi import (
    BaseModel,
    BaseSettings,
    ConfigDict,
    Field,
    HTTPSRedirectMiddleware,
    HutaoAPI,
    RateLimitMiddleware,
    Request,
    SchemaValidationError,
    SessionMiddleware,
    TestClient,
    field_validator,
    load_dotenv,
    model_validator,
    parse_dotenv,
)
from hutaoapi.rust import _native


class V0110Tests(unittest.IsolatedAsyncioTestCase):
    def test_rust_json_loads_and_schema_validator_pydantic_v2_features(self):
        self.assertGreaterEqual(tuple(int(part) for part in hutaoapi.__version__.split(".")[:2]), (0, 11))

        # Test direct Rust json_loads when available
        if hasattr(_native, "json_loads"):
            sample = '{"ok":true,"n":42,"big":1234567890123456789012345,"f":3.5,"zh":"胡桃😀","esc":"a\\nb\\t\\"c","arr":[1,null,false]}'.encode("utf-8")
            parsed = _native.json_loads(sample)
            self.assertEqual(parsed["zh"], "胡桃😀")
            self.assertEqual(parsed["big"], 1234567890123456789012345)
            self.assertEqual(parsed["esc"], 'a\nb\t"c')
            self.assertEqual(parsed["arr"], [1, None, False])
            with self.assertRaises(ValueError):
                _native.json_loads(b'{"a": 1} trailing')

        # Rust-compiled SchemaValidator model (extra="forbid", strip_whitespace, frozen, regex)
        class User(BaseModel):
            model_config = ConfigDict(extra="forbid", str_strip_whitespace=True, frozen=True)
            name: str = Field(..., min_length=2, max_length=20)
            age: int = Field(..., ge=0, le=150)
            code: str = Field("AB-01", pattern=r"^[A-Z]{2}-\d{2}$")
            active: bool = True

        u = User.model_validate_json(b'{"name": "  Hutao  ", "age": "18", "active": "yes"}')
        self.assertEqual(u.name, "Hutao")
        self.assertEqual(u.age, 18)
        self.assertTrue(u.active)
        self.assertEqual(u.code, "AB-01")
        with self.assertRaises(TypeError):
            u.age = 20  # frozen

        u2 = u.model_copy(update={"age": 19})
        self.assertEqual(u2.age, 19)
        self.assertEqual(u.age, 18)

        # extra="forbid" rejects unknown field
        with self.assertRaises(SchemaValidationError) as ctx:
            User(name="Ok", age=10, hacker="nope")
        self.assertEqual(ctx.exception.errors()[0]["type"], "extra_forbidden")

        # Regex mismatch rejected
        with self.assertRaises(SchemaValidationError):
            User(name="Ok", age=10, code="bad")

        # field_validator + model_validator
        class RangeModel(BaseModel):
            lo: int
            hi: int
            tag: str = "raw"

            @field_validator("tag", mode="after")
            @classmethod
            def upper_tag(cls, v: str) -> str:
                return v.upper()

            @model_validator(mode="after")
            def check_order(self):
                if self.lo > self.hi:
                    raise ValueError("lo must be <= hi")

        rm = RangeModel(lo=1, hi=5, tag="hello")
        self.assertEqual(rm.tag, "HELLO")
        with self.assertRaises(SchemaValidationError):
            RangeModel(lo=10, hi=2)

        # Live HTTP route using BaseModel with extra="forbid"
        app = HutaoAPI()

        @app.post("/users")
        def create_user(user: User):
            return {"name": user.name, "age": user.age}

        with TestClient(app) as client:
            r = client.post("/users", json={"name": "  Alice ", "age": 30})
            self.assertEqual(r.status_code, 200)
            self.assertEqual(r.json(), {"name": "Alice", "age": 30})
            r_bad = client.post("/users", json={"name": "Alice", "age": 30, "unknown": 1})
            self.assertEqual(r_bad.status_code, 422)

    def test_rust_dotenv_and_base_settings(self):
        raw = (
            "# comment\n"
            "APP_HOST=0.0.0.0 # inline comment\n"
            'export APP_PORT="9090"\n'
            "APP_DEBUG='true'\n"
            'APP_GREET="hello\\n${APP_HOST}"\n'
        )
        parsed = parse_dotenv(raw)
        self.assertEqual(parsed["APP_HOST"], "0.0.0.0")
        self.assertEqual(parsed["APP_PORT"], "9090")
        self.assertEqual(parsed["APP_DEBUG"], "true")
        self.assertIn("0.0.0.0", parsed["APP_GREET"])

        with tempfile.TemporaryDirectory() as tmp:
            env_path = Path(tmp) / ".env"
            env_path.write_text(raw, encoding="utf-8")

            class Settings(BaseSettings):
                model_config = ConfigDict(env_prefix="APP_", env_file=str(env_path))
                host: str = "127.0.0.1"
                port: int = 8000
                debug: bool = False

            s = Settings()
            self.assertEqual(s.host, "0.0.0.0")
            self.assertEqual(s.port, 9090)
            self.assertTrue(s.debug)

            # Explicit kwarg overrides .env
            s2 = Settings(port=7777)
            self.assertEqual(s2.port, 7777)

            # load_dotenv populates os.environ without clobbering existing keys
            os.environ.pop("HUTAO_TEST_DOTENV_K", None)
            p2 = Path(tmp) / "extra.env"
            p2.write_text("HUTAO_TEST_DOTENV_K=abc123\n", encoding="utf-8")
            loaded = load_dotenv(p2)
            self.assertEqual(loaded["HUTAO_TEST_DOTENV_K"], "abc123")
            self.assertEqual(os.environ.get("HUTAO_TEST_DOTENV_K"), "abc123")
            os.environ.pop("HUTAO_TEST_DOTENV_K", None)

    def test_rust_watcher_scan_and_watch_changes(self):
        if not hasattr(_native, "scan_tree") or not hasattr(_native, "watch_changes"):
            self.skipTest("Requires 0.11.0 native binary")
        with tempfile.TemporaryDirectory() as tmp:
            f = Path(tmp) / "app.py"
            f.write_text("x = 1\n", encoding="utf-8")
            (Path(tmp) / "ignore.txt").write_text("hi\n", encoding="utf-8")
            snap = _native.scan_tree([tmp], ["py"], None)
            self.assertEqual(len(snap), 1)
            self.assertTrue(snap[0][0].endswith("app.py"))

            def touch_later():
                time.sleep(0.12)
                f.write_text("x = 2\n", encoding="utf-8")

            t = threading.Thread(target=touch_later)
            t.start()
            changed = _native.watch_changes([tmp], ["py"], None, 40, 2000)
            t.join()
            self.assertTrue(any(p.endswith("app.py") for p in changed), f"changed={changed}")

    def test_session_middleware_and_https_redirect(self):
        app = HutaoAPI()
        app.add_middleware(SessionMiddleware, secret_key="super-secret-key", max_age=3600)

        @app.post("/login")
        def login(request: Request):
            request.session["user"] = "hutao"
            return {"logged_in": True}

        @app.get("/me")
        def me(request: Request):
            return {"user": request.session.get("user")}

        @app.post("/logout")
        def logout(request: Request):
            request.session.clear()
            return {"logged_out": True}

        with TestClient(app) as client:
            r1 = client.post("/login")
            self.assertEqual(r1.status_code, 200)
            set_cookie = r1.headers.get("set-cookie", "")
            self.assertIn("session=", set_cookie)
            cookie_val = set_cookie.split("session=", 1)[1].split(";", 1)[0]

            r2 = client.get("/me", headers={"cookie": f"session={cookie_val}"})
            self.assertEqual(r2.json(), {"user": "hutao"})

            # Tampered cookie is rejected cleanly
            r_tampered = client.get("/me", headers={"cookie": f"session={cookie_val}X"})
            self.assertEqual(r_tampered.json(), {"user": None})

            r3 = client.post("/logout", headers={"cookie": f"session={cookie_val}"})
            self.assertIn("Max-Age=0", r3.headers.get("set-cookie", ""))

        # HTTPSRedirectMiddleware
        app_https = HutaoAPI()
        app_https.add_middleware(HTTPSRedirectMiddleware)

        @app_https.get("/hello")
        def hello():
            return {"ok": True}

        with TestClient(app_https) as client:
            r = client.get("/hello?a=1", headers={"host": "example.com"})
            self.assertEqual(r.status_code, 307)
            self.assertEqual(r.headers.get("location"), "https://example.com/hello?a=1")

    async def test_native_rust_rate_limit_and_proxy_headers(self):
        if not hasattr(_native, "scan_tree"):
            self.skipTest("Requires 0.11.0 native binary")

        app = HutaoAPI(proxy_headers=True, forwarded_allow_ips="127.0.0.1,::1")
        app.add_middleware(RateLimitMiddleware, requests=2, window=60)

        @app.get("/whoami")
        def whoami(request: Request):
            return {"ip": request.client.host if request.client else None}

        async with app.listen("127.0.0.1", 0, access_log=False) as port:
            def get(xff: str):
                conn = http.client.HTTPConnection("127.0.0.1", port, timeout=5)
                conn.request("GET", "/whoami", headers={"X-Forwarded-For": xff})
                resp = conn.getresponse()
                body = json.loads(resp.read())
                hdrs = {k.lower(): v for k, v in resp.getheaders()}
                conn.close()
                return resp.status, body, hdrs

            # IP 10.0.0.1 gets 2 allowed, 3rd returns 429
            s1, b1, h1 = await asyncio.to_thread(get, "10.0.0.1, 127.0.0.1")
            self.assertEqual(s1, 200)
            self.assertEqual(b1["ip"], "10.0.0.1")
            self.assertEqual(h1.get("x-ratelimit-limit"), "2")
            self.assertEqual(h1.get("x-ratelimit-remaining"), "1")

            s2, _, h2 = await asyncio.to_thread(get, "10.0.0.1")
            self.assertEqual(s2, 200)
            self.assertEqual(h2.get("x-ratelimit-remaining"), "0")

            s3, b3, h3 = await asyncio.to_thread(get, "10.0.0.1")
            self.assertEqual(s3, 429)
            self.assertEqual(b3["detail"], "Too Many Requests")
            self.assertIn("retry-after", h3)

            # Different client IP 10.0.0.2 has its own independent bucket
            s4, b4, _ = await asyncio.to_thread(get, "10.0.0.2")
            self.assertEqual(s4, 200)
            self.assertEqual(b4["ip"], "10.0.0.2")


if __name__ == "__main__":
    unittest.main()
