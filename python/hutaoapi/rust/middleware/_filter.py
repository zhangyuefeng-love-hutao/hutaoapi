"""Request checks and header-only processing without capturing or buffering bodies."""

from .._request import Request
from .._responses import _MutableHeaders
from ..schema import json_default


class HTTPFilter:
    """Register with add_middleware(HTTPFilter, prepare=async_callable, ...).

    prepare(request) returns None to proceed, an early response, or a synchronous
    callback (status_code, headers) which may mutate headers before sending.
    Optional scope filters (`include_prefixes`, `exclude_prefixes`, `methods`,
    `when_headers`, or `when_any`) allow Rust to statically prune unaffected routes
    or dynamically bypass the Python filter when trigger headers are absent.
    """

    def __init__(
        self,
        *,
        prepare,
        include_prefixes=None,
        exclude_prefixes=None,
        methods=None,
        when_headers=None,
        when_any=None,
    ):
        if not callable(prepare):
            raise TypeError("prepare must be callable")
        self.prepare = prepare
        self.include_prefixes = tuple(include_prefixes) if include_prefixes is not None else None
        self.exclude_prefixes = tuple(exclude_prefixes or ())
        self.methods = frozenset(m.upper() for m in methods) if methods is not None else None
        self.when_headers = tuple(h.lower() for h in when_headers) if when_headers else None
        self.when_any = tuple(self._normalize_rule(r) for r in when_any) if when_any else None

    @staticmethod
    def _normalize_rule(rule: dict) -> dict:
        return {
            "prefixes": tuple(rule["prefixes"]) if rule.get("prefixes") else None,
            "exact_paths": frozenset(rule["exact_paths"]) if rule.get("exact_paths") else None,
            "methods": frozenset(m.upper() for m in rule["methods"]) if rule.get("methods") else None,
            "headers": tuple(h.lower() for h in rule["headers"]) if rule.get("headers") else None,
        }

    def route_policy(self, method: str, path: str):
        """Return 'skip', 'always', or ('conditional', (header_names...)) for a route."""
        method_u = method.upper()
        if any(path.startswith(ex) for ex in self.exclude_prefixes):
            return "skip"
        if self.when_any is not None:
            conditional_headers = []
            for rule in self.when_any:
                if rule["methods"] is not None and method_u not in rule["methods"]:
                    continue
                if rule["exact_paths"] is not None:
                    if path not in rule["exact_paths"]:
                        continue
                elif rule["prefixes"] is not None:
                    if not any(path.startswith(p) for p in rule["prefixes"]):
                        continue
                if rule["headers"] is None:
                    return "always"
                conditional_headers.extend(rule["headers"])
            if conditional_headers:
                return ("conditional", tuple(dict.fromkeys(conditional_headers)))
            return "skip"
        if self.methods is not None and method_u not in self.methods:
            return "skip"
        if self.include_prefixes is not None and not any(path.startswith(p) for p in self.include_prefixes):
            return "skip"
        if self.when_headers:
            return ("conditional", self.when_headers)
        return "always"


class _HeaderJob:
    __slots__ = ("job", "callback")

    def __init__(self, job, callback):
        self.job = job
        self.callback = callback

    def __getattr__(self, key):
        if key in ("respond_asgi", "stream_asgi"):
            raise AttributeError(key)
        return getattr(self.job, key)

    def _headers(self, status, headers):
        callback = self.callback
        if callback is None:
            return headers
        self.callback = None
        # Keep repeated headers (notably Set-Cookie) if the callback didn't replace them.
        original = headers.items() if hasattr(headers, "items") else headers or ()
        merged = _MutableHeaders(original)
        before = dict(merged)
        result = callback(status, merged)
        if result is not None:
            if hasattr(result, "close"):
                result.close()
            raise TypeError("header callback must be synchronous and return None")
        if before == merged:
            return headers
        untouched = {k.lower() for k, v in before.items() if merged.get(k) == v}
        result = [(k, v) for k, v in original if k.lower() in untouched]
        result.extend((k, v) for k, v in merged.items() if k.lower() not in untouched)
        return result

    def respond(self, status, media, body, headers=None):
        self.job.respond(status, media, body, self._headers(status, headers))

    def respond_json(self, status, body, headers=None):
        self.job.respond_json(status, body, self._headers(status, headers))

    def respond_py_json(self, status, value, default=json_default, headers=None):
        self.job.respond_py_json(status, value, default, self._headers(status, headers))

    def stream(self, status, media, headers, wake):
        return self.job.stream(status, media, self._headers(status, headers), wake)

    def send_file(self, path, status, media, filename, disposition, headers):
        self.job.send_file(path, status, media, filename, disposition, self._headers(status, headers))


def wrap_filter(handler, prepare, handle_error):
    from . import _render

    async def filtered(job, limit, active):
        request = Request(*job.metadata(), job.path_params(), job)
        try:
            action = await prepare(request)
            if action is None:
                await handler(job, limit, active)
            elif callable(action):
                await handler(_HeaderJob(job, action), limit, active)
            else:
                await _render(action, job, active)
        except Exception as error:
            await handle_error(job, limit, active, error)

    return filtered
