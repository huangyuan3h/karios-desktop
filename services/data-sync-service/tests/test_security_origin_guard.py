"""H10: origin guard for state-changing requests.

Verifies LocalOriginGuardMiddleware behavior against the real app:
- POST from a malicious/untrusted Origin → 403, body not executed
- POST without Origin (curl / desktop client) → passes through
- POST with a local Origin (localhost / 127.0.0.1 / tauri://) → passes through
- POST with a default or configured public Web Origin → passes through
- GET with a malicious Origin → passes through (read-only is CORS-protected)
"""

from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from data_sync_service.main import app

client = TestClient(app)


def _post_status_for_origin(origin: str) -> int:
    resp = client.post(
        "/api/tv/screeners/sync-dummy-local-origin-guard",
        json={},
        headers={"Origin": origin},
    )
    return resp.status_code


@pytest.mark.parametrize(
    "origin",
    ["http://evil.example.com", "https://malware.test", "http://192.168.1.50:8080"],
)
def test_post_from_non_local_origin_rejected(origin: str) -> None:
    assert _post_status_for_origin(origin) == 403


@pytest.mark.parametrize(
    "origin",
    [
        "http://karios.it-t.xyz",
        "https://karios.it-t.xyz.evil.com",
        "https://evil.karios.it-t.xyz",
        "https://karios.it-t.xyz:8443",
        "https://karios.it-t.xyz/some-path",
        "https://user@karios.it-t.xyz",
    ],
)
def test_post_from_spoofed_public_origin_rejected(origin: str) -> None:
    assert _post_status_for_origin(origin) == 403


@pytest.mark.parametrize(
    "origin",
    [
        "http://localhost:3000",
        "http://localhost:4173",
        "http://127.0.0.1:4330",
        "http://[::1]:4330",
        "tauri://localhost",
        "karios-desktop://localhost",
    ],
)
def test_post_from_local_origin_allowed(origin: str) -> None:
    assert _post_status_for_origin(origin) != 403


@pytest.mark.parametrize(
    "origin",
    ["https://karios.it-t.xyz", "https://agent.it-t.xyz"],
)
def test_post_from_default_public_origin_allowed(
    origin: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delenv("KARIOS_ALLOWED_ORIGINS", raising=False)
    assert _post_status_for_origin(origin) != 403


def test_custom_allowed_origins_override(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv(
        "KARIOS_ALLOWED_ORIGINS",
        " https://custom.example.com/ , https://second.example.com:8443 ",
    )
    assert _post_status_for_origin("https://custom.example.com") != 403
    assert _post_status_for_origin("https://second.example.com:8443") != 403
    assert _post_status_for_origin("https://karios.it-t.xyz") == 403
    assert _post_status_for_origin("https://agent.it-t.xyz") == 403
    assert _post_status_for_origin("https://custom.example.com.evil.com") == 403


def test_post_without_origin_allowed() -> None:
    resp = client.post(
        "/api/tv/screeners/sync-dummy-local-origin-guard",
        json={},
    )
    assert resp.status_code != 403


def test_get_with_malicious_origin_is_read_only() -> None:
    resp = client.get(
        "/healthz",
        headers={"Origin": "http://evil.example.com"},
    )
    assert resp.status_code == 200


# ---------------------------------------------------------------------------
# P2-13: explicit CORS allowlist (no wildcard) for local desktop + public Web
# ---------------------------------------------------------------------------


def test_cors_allows_local_and_public_origins() -> None:
    allowed = [
        "http://localhost:3000",
        "http://127.0.0.1:4330",
        "tauri://localhost",
        "karios-desktop://localhost",
        "https://karios.it-t.xyz",
        "https://agent.it-t.xyz",
    ]
    for origin in allowed:
        resp = client.options(
            "/v1/agent/operator-book/confirm",
            headers={
                "Origin": origin,
                "Access-Control-Request-Method": "POST",
            },
        )
        assert resp.status_code == 200, origin
        assert resp.headers.get("access-control-allow-origin") == origin


def test_cors_rejects_unknown_origin() -> None:
    resp = client.get("/healthz", headers={"Origin": "https://evil.example.com"})
    assert resp.status_code == 200
    assert resp.headers.get("access-control-allow-origin") is None

    preflight = client.options(
        "/v1/agent/operator-book/confirm",
        headers={
            "Origin": "https://evil.example.com",
            "Access-Control-Request-Method": "POST",
        },
    )
    assert preflight.headers.get("access-control-allow-origin") is None


def test_cors_honors_custom_allowed_origins(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("KARIOS_ALLOWED_ORIGINS", "https://custom.example.com")
    allowed = client.get("/healthz", headers={"Origin": "https://custom.example.com"})
    assert allowed.headers.get("access-control-allow-origin") == "https://custom.example.com"
    rejected = client.get("/healthz", headers={"Origin": "https://karios.it-t.xyz"})
    assert rejected.headers.get("access-control-allow-origin") is None
