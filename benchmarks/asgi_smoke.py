"""Use a real Uvicorn socket to check ASGI lifespan, HTTP streaming and WebSocket."""

import asyncio
import http.client
import socket
import sys
from contextlib import asynccontextmanager, closing

import uvicorn
from websockets.asyncio.client import connect

from hutaoapi.rust import EventSourceResponse, HutaoAPI, Request, WebSocket


async def smoke():
    history = []

    @asynccontextmanager
    async def lifespan(app):
        history.append("startup")
        yield {"message": "ready"}
        history.append("shutdown")

    app = HutaoAPI(lifespan=lifespan)

    @app.get("/chat")
    async def chat(request: Request):
        async def events():
            yield request.state.message
        return EventSourceResponse(events())

    @app.websocket("/chat")
    async def socket_chat(ws: WebSocket):
        await ws.accept()
        await ws.send_text(await ws.receive_text())

    def check_http(port):
        with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=5)) as client:
            client.request("GET", "/chat")
            result = client.getresponse()
            body = result.read()
            assert (result.status, body) == (200, b"data: ready\n\n"), (result.status, body)

    with socket.socket(socket.AF_INET) as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, lifespan="on", log_level="warning"))
        task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            async with asyncio.timeout(5):
                while not server.started:
                    if task.done():
                        task.result()
                        raise RuntimeError("Uvicorn did not start")
                    await asyncio.sleep(0.01)
                await asyncio.to_thread(check_http, port)
                async with connect(f"ws://127.0.0.1:{port}/chat") as ws:
                    await ws.send("hello")
                    assert await ws.recv() == "hello"
        finally:
            server.should_exit = True
            await asyncio.wait_for(task, 5)
    assert history == ["startup", "shutdown"]
    print(f"Python {sys.version.split()[0]} / Uvicorn {uvicorn.__version__}: HTTP SSE, same-path WebSocket, "
          "lifespan state and shutdown passed")


if __name__ == "__main__":
    asyncio.run(smoke())
