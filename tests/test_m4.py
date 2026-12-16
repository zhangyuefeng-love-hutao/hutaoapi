import asyncio
import http.client
import json
import unittest
from contextlib import closing

from hutaoapi.rust import Depends, Header, HutaoAPI, OAuth2PasswordBearer, Request, Security, SecurityScopes
from hutaoapi.rust.middleware.base import BaseHTTPMiddleware
from hutaoapi.rust.middleware.cors import CORSMiddleware
from hutaoapi.rust.responses import StreamingResponse
from hutaoapi.rust.testclient import TestClient
from test_m2 import fetch


class MiddlewareTests(unittest.IsolatedAsyncioTestCase):
    async def test_buffered_middleware_waits_for_dependency_teardown(self):
        app = HutaoAPI()
        finished = asyncio.Event()

        async def dependency():
            yield
            await asyncio.sleep(0.02)
            finished.set()

        @app.middleware("http")
        async def middleware(request, call_next):
            response = await call_next(request)
            self.assertTrue(finished.is_set())
            return response

        @app.get("/test", dependencies=[Depends(dependency)])
        async def endpoint():
            return {"ok": True}

        async with app.listen(port=0) as port:
            status, _, body = await asyncio.to_thread(fetch, port, "GET", "/test")
        self.assertEqual((status, json.loads(body)), (200, {"ok": True}))

    async def test_wildcard_cors_matches_in_process_and_over_http(self):
        app = HutaoAPI()
        app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET"], allow_headers=["*"],
                           expose_headers=["X-Test"])
        app.add_json_route("/test", {"ok": True})
        origin = {"Origin": "https://client.example"}
        preflight = {**origin, "Access-Control-Request-Method": "GET", "Access-Control-Request-Headers": "X-Client"}
        cases = [("OPTIONS", preflight), ("OPTIONS", {**preflight, "Access-Control-Request-Method": "POST"}),
                 ("GET", origin), ("GET", {})]
        names = ["vary", "access-control-allow-origin", "access-control-allow-headers", "access-control-expose-headers",
                 "allow"]

        def over_http(port):
            results = []
            with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as connection:
                for method, headers in cases:
                    connection.request(method, "/test", headers=headers)
                    response = connection.getresponse()
                    results.append((response.status, response.read(), [response.getheader(name) for name in names]))
            return results

        def in_process():
            results = []
            with TestClient(app) as client:
                for method, headers in cases:
                    response = client.request(method, "/test", headers=headers)
                    values = [", ".join(response.headers.getlist(name)) or None for name in names]
                    results.append((response.status_code, response.content, values))
            return results

        async with app.listen(port=0) as port:
            actual = await asyncio.to_thread(over_http, port)
        self.assertEqual(actual, await asyncio.to_thread(in_process))
        self.assertEqual([status for status, _, _ in actual], [200, 400, 200, 200])
        self.assertEqual(actual[0][2][1:], ["*", "X-Client", None, None])
        self.assertEqual(actual[1][2][1], None)
        self.assertIn("Access-Control-Request-Headers", actual[0][2][0])
        self.assertEqual(actual[2][2], [None, "*", None, "X-Test", None])
        self.assertEqual(actual[3][2], [None, None, None, None, None])

    async def test_native_cors_preflight_denial_and_vary(self):
        app = HutaoAPI()
        app.add_middleware(CORSMiddleware, allow_origins=["https://ok.example"],
                           allow_origin_regex=r"https://[a-z]+\.test",
                           allow_methods=["GET", "POST"], allow_headers=["X-Allowed"], allow_credentials=True)
        app.add_json_route("/static", {"ok": True})

        async with app.listen(port=0) as port:
            status, headers, _ = await asyncio.to_thread(fetch, port, "OPTIONS", "/unregistered", {
                "Origin": "https://one.test", "Access-Control-Request-Method": "POST",
                "Access-Control-Request-Headers": "X-Allowed",
            })
            self.assertEqual((status, headers["access-control-allow-origin"]), (200, "https://one.test"))
            self.assertEqual(headers["access-control-allow-credentials"], "true")
            _, headers, _ = await asyncio.to_thread(fetch, port, "GET", "/static",
                                                     {"Origin": "https://ok.example"})
            self.assertEqual(headers["vary"], "Origin")
            _, headers, _ = await asyncio.to_thread(fetch, port, "GET", "/static",
                                                     {"Origin": "https://evil.test.invalid"})
            self.assertNotIn("access-control-allow-origin", headers)
            status, headers, _ = await asyncio.to_thread(fetch, port, "OPTIONS", "/static", {
                "Origin": "https://ok.example", "Access-Control-Request-Method": "POST",
                "Access-Control-Request-Headers": "X-Denied",
            })
            self.assertEqual(status, 400)
            self.assertNotIn("access-control-allow-origin", headers)

    async def test_python_middleware_order_and_stream(self):
        app = HutaoAPI()
        order = []

        @app.middleware("http")
        async def inner(request, call_next):
            order.append(request.path)
            result = await call_next(request)
            result.headers["X-Inner"] = "yes"
            return result

        class Outer(BaseHTTPMiddleware):
            async def dispatch(self, request, call_next):
                order.append("outer")
                response = await call_next(request)
                response.headers["X-Outer"] = "yes"
                return response

        class AsgiMarker:
            def __init__(self, inner):
                self.inner = inner

            async def __call__(self, scope, receive, send):
                async def annotate(message):
                    if message["type"] == "http.response.start":
                        message["headers"].append((b"x-asgi", b"yes"))
                    await send(message)
                await self.inner(scope, receive, annotate)

        app.add_middleware(Outer)
        app.add_middleware(AsgiMarker)
        app.add_json_route("/fixed", {"ok": True})

        @app.get("/stream")
        async def stream():
            return StreamingResponse(iter([b"a"] * 40))

        async with app.listen(port=0) as port:
            status, headers, body = await asyncio.to_thread(fetch, port, "GET", "/fixed")
            self.assertEqual((status, json.loads(body)), (200, {"ok": True}))
            self.assertEqual([headers[key] for key in ("x-inner", "x-outer", "x-asgi")], ["yes"] * 3)
            status, headers, body = await asyncio.to_thread(fetch, port, "GET", "/stream")
            self.assertEqual((status, body), (200, b"a" * 40))
            self.assertEqual(headers["x-asgi"], "yes")
        self.assertEqual(order, ["outer", "/fixed", "outer", "/stream"])

    async def test_asgi_middleware_can_change_request_headers_and_state(self):
        app = HutaoAPI()

        class Rewrite:
            def __init__(self, inner):
                self.inner = inner

            async def __call__(self, scope, receive, send):
                scope["headers"] = [*scope["headers"], (b"x-middleware", b"known")]
                scope["state"]["from_middleware"] = "present"

                async def rewrite():
                    return {**await receive(), "body": b'"changed"'}

                await self.inner(scope, rewrite, send)

        app.add_middleware(Rewrite)

        @app.post("/middleware")
        async def read(request: Request, x_middleware: str = Header()):
            return [await request.json(), x_middleware, request.state.from_middleware]

        async with app.listen(port=0) as port:
            status, _, body = await asyncio.to_thread(fetch, port, "POST", "/middleware")
            self.assertEqual((status, json.loads(body)), (200, ["changed", "known", "present"]))

    async def test_scopes_flow_to_nested_dependency_and_openapi(self):
        app = HutaoAPI()
        bearer = OAuth2PasswordBearer("/token", scopes={"read": "Read", "audit": "Audit"})

        async def nested(scopes: SecurityScopes, token=Depends(bearer)):
            return [token, scopes.scope_str]

        @app.get("/secure")
        async def secure(value=Security(nested, scopes=["read", "audit"])):
            return value

        async with app.listen(port=0) as port:
            status, headers, _ = await asyncio.to_thread(fetch, port, "GET", "/secure")
            self.assertEqual((status, headers["www-authenticate"]), (401, "Bearer"))
            status, _, body = await asyncio.to_thread(fetch, port, "GET", "/secure",
                                                       {"Authorization": "bearer secret"})
            self.assertEqual((status, json.loads(body)), (200, ["secret", "read audit"]))
        schema = app.openapi()
        self.assertEqual(schema["paths"]["/secure"]["get"]["security"],
                         [{"OAuth2PasswordBearer": ["read", "audit"]}])
        self.assertEqual(schema["components"]["securitySchemes"]["OAuth2PasswordBearer"]["flows"]
                         ["password"]["tokenUrl"], "/token")
