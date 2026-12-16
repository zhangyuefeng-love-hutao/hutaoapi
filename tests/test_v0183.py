"""WebSocket readiness sharing must not merge messages or lose disconnects."""

import asyncio
import importlib.util
import unittest

from hutaoapi import HutaoAPI, WebSocket, WebSocketDisconnect


@unittest.skipUnless(importlib.util.find_spec("websockets"), "optional WebSocket client")
class SocketWakeTests(unittest.IsolatedAsyncioTestCase):
    async def test_interleaved_bursts_and_close(self):
        from websockets.asyncio.client import connect

        app = HutaoAPI()
        closed = []

        @app.websocket("/echo")
        async def echo(socket: WebSocket):
            await socket.accept()
            try:
                while True:
                    await socket.send_text(await socket.receive_text())
                    await socket.send_bytes(await socket.receive_bytes())
            except WebSocketDisconnect as exc:
                closed.append(exc.code)

        async def burst(port, client):
            async with connect(f"ws://127.0.0.1:{port}/echo") as ws:
                for group in range(4):
                    values = [f"{client}/{group}/{n}" for n in range(8)]
                    for text in values:
                        await ws.send(text)
                        await ws.send(text.encode())
                    for text in values:
                        self.assertEqual(await ws.recv(), text)
                        self.assertEqual(await ws.recv(), text.encode())
                await ws.close(4001)

        async with app.listen(port=0) as port:
            await asyncio.wait_for(asyncio.gather(*(burst(port, i) for i in range(8))), 10)
            for _ in range(100):
                if len(closed) == 8:
                    break
                await asyncio.sleep(0.01)
            self.assertEqual(closed, [4001] * 8)
