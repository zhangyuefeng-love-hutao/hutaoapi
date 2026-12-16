"""HutaoAPI native zero-dependency security, Ed25519 JWT, RBAC policy & API Key gateway (`hutaoapi.auth`)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time

from .rust import _native
from .rust._request import Request
from .rust._responses import HTTPException, Response

__all__ = [
    "ApiKeyGateway",
    "CSRFMiddleware",
    "PolicyGuard",
    "RevocationStore",
    "TokenEngine",
]


def _b64u_enc(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).decode("ascii").rstrip("=")


def _b64u_dec(text: str) -> bytes:
    pad = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode((text + pad).encode("ascii"))


class RevocationStore:
    """Bounded in-memory Rust revocation table (`jti` and `user_id` min `iat`)."""

    def __init__(self, *, max_entries: int = 65536):
        self._native = _native.NativeRevocationStore(max_entries)

    def revoke_jti(self, jti: str, *, ttl_secs: int = 86400) -> None:
        self._native.revoke_jti(jti, ttl_secs)

    def revoke_user_before(self, user_id: str, *, min_iat: int | None = None) -> None:
        self._native.revoke_user_before(str(user_id), min_iat)

    def is_revoked(self, *, jti: str | None = None, user_id: str | None = None, iat: int | None = None) -> bool:
        return bool(self._native.is_revoked(jti, None if user_id is None else str(user_id), iat))


class TokenEngine:
    """Zero-dependency Rust-accelerated Ed25519 (EdDSA) & HS256 JWT engine with instant revocation."""

    def __init__(
        self,
        *,
        algorithm: str = "EdDSA",
        secret: str | bytes | None = None,
        private_key: bytes | None = None,
        public_key: bytes | None = None,
        revocation: RevocationStore | None = None,
    ):
        alg = algorithm.upper()
        if alg not in ("EDDSA", "HS256"):
            raise ValueError("algorithm must be 'EdDSA' or 'HS256'")
        self.algorithm = "EdDSA" if alg == "EDDSA" else "HS256"
        self.revocation = revocation or RevocationStore()
        if self.algorithm == "EdDSA":
            if private_key is None and public_key is None:
                private_key, public_key = _native.ed25519_generate_keypair()
            self._private_key = private_key
            self._public_key = public_key
            self._secret = None
        else:
            if not secret:
                raise ValueError("HS256 requires a non-empty secret")
            self._secret = secret.encode("utf-8") if isinstance(secret, str) else bytes(secret)
            self._private_key = None
            self._public_key = None

    @staticmethod
    def generate_ed25519_keypair() -> tuple[bytes, bytes]:
        sk, pk = _native.ed25519_generate_keypair()
        return bytes(sk), bytes(pk)

    @property
    def public_key(self) -> bytes | None:
        return self._public_key

    def issue(
        self,
        subject: str,
        *,
        roles: list[str] | tuple[str, ...] = (),
        scopes: list[str] | tuple[str, ...] = (),
        expires_in: int = 3600,
        extra: dict | None = None,
        jti: str | None = None,
    ) -> str:
        now = int(time.time())
        claims = {
            "sub": str(subject),
            "iat": now,
            "exp": now + max(1, int(expires_in)),
            "jti": jti or secrets.token_hex(12),
            "roles": list(roles),
            "scopes": list(scopes),
        }
        if extra:
            claims.update(extra)
        if self.algorithm == "EdDSA":
            if self._private_key is None:
                raise RuntimeError("TokenEngine has no private_key configured for signing")
            return _native.jwt_eddsa_sign(claims, self._private_key)
        hdr = _b64u_enc(b'{"alg":"HS256","typ":"JWT"}')
        pay = _b64u_enc(json.dumps(claims, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
        msg = f"{hdr}.{pay}".encode("ascii")
        sig = _b64u_enc(hmac.new(self._secret, msg, hashlib.sha256).digest())
        return f"{hdr}.{pay}.{sig}"

    def verify(self, token: str, *, verify_exp: bool = True) -> dict:
        try:
            if self.algorithm == "EdDSA":
                if self._public_key is None:
                    raise RuntimeError("TokenEngine has no public_key configured for verification")
                claims = _native.jwt_eddsa_verify(token, self._public_key, verify_exp)
            else:
                parts = token.split(".")
                if len(parts) != 3:
                    raise ValueError("Malformed JWT")
                msg = f"{parts[0]}.{parts[1]}".encode("ascii")
                expected = _b64u_enc(hmac.new(self._secret, msg, hashlib.sha256).digest())
                if not hmac.compare_digest(expected, parts[2]):
                    raise ValueError("Invalid signature")
                claims = json.loads(_b64u_dec(parts[1]))
                if verify_exp and "exp" in claims and time.time() > float(claims["exp"]):
                    raise ValueError("Token expired")
        except Exception as exc:
            raise HTTPException(401, f"Invalid token: {exc}") from exc

        if self.revocation.is_revoked(
            jti=claims.get("jti"),
            user_id=claims.get("sub"),
            iat=claims.get("iat"),
        ):
            raise HTTPException(401, "Token has been revoked")
        return claims

    def dependency(self, *, header_name: str = "authorization"):
        """Return a `Depends(...)` callable extracting and verifying Bearer tokens."""

        async def _require_token(request: Request) -> dict:
            raw = request.headers.get(header_name, "")
            if not raw.lower().startswith("bearer "):
                raise HTTPException(401, "Missing Bearer token")
            return self.verify(raw[7:].strip())

        return _require_token


class PolicyGuard:
    """Compiled Rust RBAC/ABAC policy dependency (e.g. `PolicyGuard('role:admin & scope:users:read', token_engine)`)."""

    def __init__(self, expr: str, token_engine: TokenEngine):
        self._expr = expr
        self._policy = _native.NativePolicy(expr)
        self._engine = token_engine

    def evaluate(self, roles: list[str], scopes: list[str]) -> bool:
        return bool(self._policy.evaluate(list(roles), list(scopes)))

    async def __call__(self, request: Request) -> dict:
        raw = request.headers.get("authorization", "")
        if not raw.lower().startswith("bearer "):
            raise HTTPException(401, "Missing Bearer token")
        claims = self._engine.verify(raw[7:].strip())
        roles = claims.get("roles") or []
        scopes = claims.get("scopes") or []
        if not self._policy.evaluate(list(roles), list(scopes)):
            raise HTTPException(403, f"Forbidden by policy: {self._expr}")
        return claims


class ApiKeyGateway:
    """Sharded Rust API Key QPS & window quota billing gate."""

    def __init__(self, *, header_name: str = "x-api-key"):
        self._gate = _native.NativeQuotaGate()
        self._keys: dict[str, dict] = {}
        self._header_name = header_name.lower()

    def register_key(
        self,
        api_key: str,
        *,
        owner: str = "default",
        qps_limit: int = 0,
        quota_limit: int = 0,
        window_secs: int = 86400,
    ) -> None:
        self._keys[api_key] = {
            "owner": owner,
            "qps_limit": int(qps_limit),
            "quota_limit": int(quota_limit),
            "window_secs": int(window_secs),
        }

    def check(self, api_key: str, *, cost: int = 1) -> dict:
        cfg = self._keys.get(api_key)
        if cfg is None:
            raise HTTPException(401, "Invalid API key")
        allowed, remaining, retry_after = self._gate.check_and_consume(
            api_key, cost, cfg["qps_limit"], cfg["quota_limit"], cfg["window_secs"]
        )
        if not allowed:
            raise HTTPException(
                429,
                "API quota or QPS limit exceeded",
                headers={"Retry-After": str(retry_after)},
            )
        return {"owner": cfg["owner"], "remaining": remaining}

    def usage(self, api_key: str) -> dict:
        win_used, total = self._gate.usage(api_key)
        return {"window_used": win_used, "total_consumed": total}

    def dependency(self, *, cost: int = 1):
        async def _dep(request: Request) -> dict:
            key = request.headers.get(self._header_name, "").strip()
            if not key:
                raise HTTPException(401, f"Missing {self._header_name}")
            return self.check(key, cost=cost)

        return _dep


class CSRFMiddleware:
    """Double-submit cookie CSRF guard for mutating HTTP methods."""

    SAFE_METHODS = frozenset(("GET", "HEAD", "OPTIONS", "TRACE"))

    def __init__(self, app, *, cookie_name: str = "hutao_csrf", header_name: str = "x-csrf-token"):
        self.app = app
        self.cookie_name = cookie_name
        self.header_name = header_name.lower()

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope.get("method", "GET").upper() in self.SAFE_METHODS:
            await self.app(scope, receive, send)
            return
        headers = {k.decode("latin-1").lower(): v.decode("latin-1") for k, v in scope.get("headers", ())}
        token = headers.get(self.header_name, "")
        cookie_hdr = headers.get("cookie", "")
        cookie_val = ""
        for part in cookie_hdr.split(";"):
            if "=" in part:
                ck, cv = part.split("=", 1)
                if ck.strip() == self.cookie_name:
                    cookie_val = cv.strip().strip('"')
                    break
        if not token or not cookie_val or not hmac.compare_digest(token, cookie_val):
            body = b'{"detail":"CSRF token missing or invalid"}'
            await send({
                "type": "http.response.start",
                "status": 403,
                "headers": [(b"content-type", b"application/json"), (b"content-length", str(len(body)).encode())],
            })
            await send({"type": "http.response.body", "body": body})
            return
        await self.app(scope, receive, send)
