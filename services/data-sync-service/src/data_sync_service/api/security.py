"""Origin guard for state-changing requests (H10).

The internal /api/* routers are unauthenticated by design (local-only). Any
webpage could otherwise trigger a state-changing POST against these routes
(CSRF-style). This middleware rejects non-idempotent requests whose Origin is
not an allowed origin:

- http(s)://localhost:<port> / 127.0.0.1 / [::1]
- tauri://<host> (Tauri v2 webview)
- karios-desktop://<host> (Tauri v1 custom protocol)
- allowlisted public Web origins from KARIOS_ALLOWED_ORIGINS (comma-separated),
  defaulting to https://karios.it-t.xyz and https://agent.it-t.xyz

Requests without an Origin header (curl, desktop fetch with credentials
offload, uvicorn CLI) pass through untouched. /v1/* routes keep their own
Bearer enforcement; this is defense-in-depth for the internal surface.
"""

from __future__ import annotations

import os
from urllib.parse import urlparse

ALLOWED_SCHEMES = {"http", "https", "tauri", "karios-desktop"}
LOCAL_HOSTS = {"localhost", "127.0.0.1", "[::1]", "::1"}
DEFAULT_ALLOWED_PUBLIC_ORIGINS = {
    "https://karios.it-t.xyz",
    "https://agent.it-t.xyz",
}

IDEMPOTENT_METHODS = {"GET", "HEAD", "OPTIONS", "TRACE"}


def _normalize_origin(origin: str) -> str | None:
    """Return a canonical scheme://host[:port] origin, or None if invalid."""
    candidate = origin.strip()
    if not candidate:
        return None
    try:
        parsed = urlparse(candidate)
    except ValueError:
        return None
    scheme = parsed.scheme.lower()
    if scheme not in ALLOWED_SCHEMES or not parsed.hostname:
        return None
    if parsed.username is not None or parsed.password is not None:
        return None
    if parsed.path not in ("", "/") or parsed.query or parsed.fragment:
        return None
    try:
        port = parsed.port
    except ValueError:
        return None
    host = parsed.hostname.lower()
    if ":" in host:
        host = f"[{host}]"
    default_port = 80 if scheme == "http" else 443 if scheme == "https" else None
    if port is not None and port == default_port:
        port = None
    if port is not None:
        return f"{scheme}://{host}:{port}"
    return f"{scheme}://{host}"


def _allowed_public_origins() -> set[str]:
    raw = os.environ.get("KARIOS_ALLOWED_ORIGINS")
    if raw is None:
        return set(DEFAULT_ALLOWED_PUBLIC_ORIGINS)
    origins: set[str] = set()
    for item in raw.split(","):
        normalized = _normalize_origin(item)
        if normalized is not None and normalized.startswith(("http://", "https://")):
            origins.add(normalized)
    return origins


def _is_local_origin(origin: str) -> bool:
    normalized = _normalize_origin(origin)
    if normalized is None:
        return False
    parsed = urlparse(normalized)
    if parsed.scheme in {"tauri", "karios-desktop"}:
        return True
    if parsed.scheme not in {"http", "https"}:
        return False
    host = parsed.hostname or ""
    if host.startswith("["):
        host = host.strip("[]")
    return host in LOCAL_HOSTS


def _is_allowed_origin(origin: str) -> bool:
    if _is_local_origin(origin):
        return True
    normalized = _normalize_origin(origin)
    if normalized is None or urlparse(normalized).scheme not in {"http", "https"}:
        return False
    return normalized in _allowed_public_origins()


class LocalOriginGuardMiddleware:
    """Reject state-changing requests from untrusted web origins."""

    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        method = scope.get("method", "GET")
        headers = dict(scope.get("headers", []))
        origin = headers.get(b"origin")
        if (
            method.upper() not in IDEMPOTENT_METHODS
            and origin
            and not _is_allowed_origin(origin.decode("latin-1", "replace"))
        ):
            response = b'{"detail":"Non-local origin rejected"}'
            await send(
                {
                    "type": "http.response.start",
                    "status": 403,
                    "headers": [
                        (b"content-type", b"application/json"),
                        (b"content-length", str(len(response)).encode()),
                    ],
                }
            )
            await send({"type": "http.response.body", "body": response})
            return
        return await self.app(scope, receive, send)
