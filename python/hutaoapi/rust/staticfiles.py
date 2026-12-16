"""Mount assets served through Rust's file transport."""

import asyncio

from . import _native
from .native import HTTPException, RedirectResponse


class StaticFiles:
    def __init__(self, *, directory, html=False):
        self.directory = str(directory)
        self.html = bool(html)
        self._directory = _native.StaticDirectory(directory, html)

    def _mounted(self, prefix, handle_error):
        async def serve(job, limit, active):
            method, path, query = job.metadata()
            status, asset = await asyncio.to_thread(self._directory.locate, method, path[len(prefix):].encode("utf-8"))
            if asset is not None:
                job.send_file(asset, status, None, None, "inline", [("X-Content-Type-Options", "nosniff")])
            elif status == 307:
                redirect = RedirectResponse(path + "/" + (f"?{query}" if query else ""))
                job.respond(redirect.status_code, "text/plain; charset=utf-8", b"", list(redirect.headers.items()))
            else:
                detail, headers = ("Method Not Allowed", {"Allow": "GET, HEAD"}) if status == 405 else ("Not Found", None)
                await handle_error(job, limit, active, HTTPException(status, detail, headers))

        return serve
