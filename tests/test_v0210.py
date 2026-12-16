"""Tests for HutaoAPI 0.21.0: DirectSocket, WebSocketHub, WS filters, off-GIL Client, NativeEpoll."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
import importlib.util
import json
import struct
import sys
import unittest

from hutaoapi import (
    AsyncClient,
    Client,
    GZipMiddleware,
    HutaoAPI,
    StreamingResponse,
    WebSocket,
    WebSocketDisconnect,
    WebSocketHub,
    hutaoloop,
)


@unittest.skipUnless(importlib.util.find_spec("websockets"), "optional WebSocket client")
class DirectWebSocketTests(unittest.IsolatedAsyncioTestCase):
    async def test_direct_socket_echo_large_binary_and_ping(self):
        from websockets.asyncio.client import connect

        app = HutaoAPI()
        used_direct = []

        @app.websocket("/echo")
        async def echo(ws: WebSocket):
            await ws.accept(subprotocol="chat.v1")
            used_direct.append(bool(ws._direct))
            try:
                while True:
                    kind, payload = await ws._receive()
                    if kind == 1:
                        await ws.send_text(payload)
                    else:
                        await ws.send_bytes(payload)
            except WebSocketDisconnect:
                pass

        async with app.listen(port=0) as port:
            async with connect(
                f"ws://127.0.0.1:{port}/echo",
                subprotocols=["chat.v1"],
                max_size=2 * 1024 * 1024,
            ) as client:
                self.assertEqual(client.subprotocol, "chat.v1")
                # RFC 6455 control ping should be auto-answered by Rust DirectSocket
                pong = await client.ping(b"hb-1")
                await asyncio.wait_for(pong, timeout=2)

                await client.send("hello-direct")
                self.assertEqual(await client.recv(), "hello-direct")

                # Large >65KiB payload (tests 16-bit & 64-bit length framing + SWAR unmasking)
                big = bytes((i % 251 for i in range(90_000)))
                await client.send(big)
                self.assertEqual(await client.recv(), big)

        if sys.platform != "win32":
            self.assertEqual(used_direct, [True])

    async def test_heartbeat_and_pcm_silence_filters_off_python(self):
        from websockets.asyncio.client import connect

        app = HutaoAPI()
        seen_by_python = []

        @app.websocket("/audio")
        async def audio(ws: WebSocket):
            await ws.accept()
            ws.configure_filters(
                heartbeat_ping='{"type":"ping"}',
                heartbeat_pong='{"type":"pong"}',
                silence_rms_threshold=0.05,
            )
            try:
                while True:
                    kind, payload = await ws._receive()
                    seen_by_python.append((kind, len(payload)))
                    if kind == 1:
                        await ws.send_text("py:" + payload)
                    else:
                        await ws.send_bytes(b"ok:" + payload[:4])
            except WebSocketDisconnect:
                pass

        async with app.listen(port=0) as port:
            async with connect(f"ws://127.0.0.1:{port}/audio") as client:
                # 1. Heartbeat ping answered entirely in Rust; never reaches Python!
                await client.send('{"type":"ping"}')
                self.assertEqual(await client.recv(), '{"type":"pong"}')

                # 2. Silent PCM16 frame dropped in Rust; never reaches Python!
                silent_pcm = b"\x00\x00" * 160
                await client.send(silent_pcm)

                # 3. Loud PCM16 frame passes through to Python!
                loud_pcm = struct.pack("<160h", *([12000, -12000] * 80))
                await client.send(loud_pcm)
                self.assertEqual(await client.recv(), b"ok:" + loud_pcm[:4])

                # 4. Normal text frame passes through to Python!
                await client.send("real-msg")
                self.assertEqual(await client.recv(), "py:real-msg")

        if sys.platform != "win32":
            self.assertEqual(seen_by_python, [(2, 320), (1, 8)])

    async def test_websocket_hub_broadcast_and_auto_prune(self):
        from websockets.asyncio.client import connect

        app = HutaoAPI()
        hub = WebSocketHub()

        @app.websocket("/room/{room}")
        async def room_ws(ws: WebSocket, room: str):
            await ws.accept()
            hub.join(room, ws)
            try:
                while True:
                    await ws.receive_text()
            except WebSocketDisconnect:
                pass
            finally:
                hub.leave(room, ws)

        @app.post("/broadcast/{room}")
        async def broadcast(room: str):
            sent, pruned = hub.broadcast_json(room, {"room": room, "ok": True})
            return {"sent": sent, "pruned": pruned, "size": hub.room_size(room)}

        async with app.listen(port=0) as port:
            clients = [
                await connect(f"ws://127.0.0.1:{port}/room/alpha")
                for _ in range(8)
            ]
            try:
                for _ in range(50):
                    if hub.room_size("alpha") == 8:
                        break
                    await asyncio.sleep(0.01)
                self.assertEqual(hub.room_size("alpha"), 8)
                self.assertIn("alpha", hub.rooms())

                sent, pruned = hub.broadcast_json("alpha", {"msg": "hello-all"})
                self.assertEqual((sent, pruned), (8, 0))
                received = await asyncio.gather(*(c.recv() for c in clients))
                self.assertEqual([json.loads(m) for m in received], [{"msg": "hello-all"}] * 8)

                sent_b, pruned_b = hub.broadcast_bytes("alpha", b"\x01\x02\x03")
                self.assertEqual((sent_b, pruned_b), (8, 0))
                received_b = await asyncio.gather(*(c.recv() for c in clients))
                self.assertEqual(received_b, [b"\x01\x02\x03"] * 8)

                # Close half the clients and verify room shrinks cleanly
                await asyncio.gather(*(c.close() for c in clients[:4]))
                for _ in range(50):
                    if hub.room_size("alpha") == 4:
                        break
                    await asyncio.sleep(0.02)
                self.assertEqual(hub.room_size("alpha"), 4)
            finally:
                await asyncio.gather(*(c.close() for c in clients), return_exceptions=True)


class NativeHttpClientTests(unittest.IsolatedAsyncioTestCase):
    async def test_client_methods_gzip_chunked_and_parallel_threads(self):
        app = HutaoAPI()
        app.add_middleware(GZipMiddleware, minimum_size=32)

        @app.get("/ping")
        async def ping(x: int = 1):
            return {"ok": True, "x": x}

        @app.post("/echo")
        async def echo(body: dict):
            return {"got": body}

        @app.get("/large")
        async def large():
            return {"payload": "hutao-" * 200}

        @app.get("/stream")
        async def stream():
            async def gen():
                yield b"chunk-1|"
                yield b"chunk-2|"
                yield b"chunk-3"
            return StreamingResponse(gen(), media_type="text/plain")

        async with app.listen(port=0) as port:
            base = f"http://127.0.0.1:{port}"

            def run_sync_checks():
                with Client(base_url=base, headers={"X-Test": "1"}) as cli:
                    r1 = cli.get("/ping", params={"x": 42})
                    assert r1.status_code == 200 and r1.json() == {"ok": True, "x": 42}

                    r2 = cli.post("/echo", json={"a": 1, "b": "雪"})
                    assert r2.status_code == 200 and r2.json() == {"got": {"a": 1, "b": "雪"}}

                    r3 = cli.get("/large", headers={"Accept-Encoding": "gzip"})
                    assert r3.status_code == 200
                    assert r3.header("content-encoding") == "gzip"
                    assert r3.json()["payload"] == "hutao-" * 200

                    r4 = cli.get("/stream")
                    assert r4.status_code == 200 and r4.text == "chunk-1|chunk-2|chunk-3"

                    # 16 parallel threads sharing one Client Keep-Alive pool off-GIL
                    def worker(idx):
                        for j in range(10):
                            resp = cli.get("/ping", params={"x": idx * 100 + j})
                            assert resp.status_code == 200
                            assert resp.json()["x"] == idx * 100 + j
                        return True

                    with ThreadPoolExecutor(max_workers=16) as pool:
                        results = list(pool.map(worker, range(16)))
                    assert all(results)

            await asyncio.to_thread(run_sync_checks)

            async with AsyncClient(base_url=base) as acli:
                resp = await acli.get("/ping", params={"x": 99})
                self.assertEqual(resp.status_code, 200)
                self.assertEqual(resp.json(), {"ok": True, "x": 99})


class NativeEpollLoopTests(unittest.TestCase):
    def test_hutaoloop_runs_with_native_epoll_on_linux(self):
        async def scenario():
            loop = asyncio.get_running_loop()
            if sys.platform.startswith("linux"):
                self.assertIsInstance(loop._selector, hutaoloop.NativeEpollSelector)
            app = HutaoAPI()

            @app.get("/health")
            async def health():
                return {"ok": True}

            async with app.listen(port=0) as port:
                def fetch():
                    with Client(base_url=f"http://127.0.0.1:{port}") as cli:
                        return cli.get("/health").json()

                data = await asyncio.to_thread(fetch)
                self.assertEqual(data, {"ok": True})

        hutaoloop.run(scenario(), batch_size=8)


if __name__ == "__main__":
    unittest.main()
