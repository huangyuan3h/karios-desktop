"""api/webhook_routes.py + service/webhook_delivery.py coverage."""

from __future__ import annotations

import hashlib
import hmac
import json
import urllib.error

import pytest
from fastapi import HTTPException

from data_sync_service.api import webhook_routes as wr
from data_sync_service.service import webhook_delivery as wd


class TestRoutes:
    def test_create_subscription_generates_secret(self, monkeypatch) -> None:
        captured: dict = {}

        def fake_upsert(**kw):
            captured.update(kw)
            return {"id": 1, **kw}

        monkeypatch.setattr(wr.webhook_db, "upsert_subscription", fake_upsert)
        out = wr.create_subscription(
            wr.SubscriptionRequest(url="https://hook.example/a", event_types=["job_failed"])
        )
        assert out["ok"] is True
        assert len(captured["secret"]) == 32  # token_hex(16)
        assert captured["event_types"] == ["job_failed"]

    def test_create_subscription_unknown_type(self) -> None:
        with pytest.raises(HTTPException) as exc:
            wr.create_subscription(
                wr.SubscriptionRequest(url="https://hook.example/a", event_types=["nope"])
            )
        assert exc.value.status_code == 422

    def test_list_and_delete(self, monkeypatch) -> None:
        monkeypatch.setattr(wr.webhook_db, "list_subscriptions", lambda: [{"id": 1}])
        assert wr.list_subscriptions()["items"] == [{"id": 1}]
        monkeypatch.setattr(wr.webhook_db, "delete_subscription", lambda i: True)
        assert wr.delete_subscription(1)["ok"] is True
        monkeypatch.setattr(wr.webhook_db, "delete_subscription", lambda i: False)
        with pytest.raises(HTTPException) as exc:
            wr.delete_subscription(9)
        assert exc.value.status_code == 404

    def test_send_test(self, monkeypatch) -> None:
        monkeypatch.setattr(wr.webhook_db, "emit_event", lambda *a, **k: True)
        out = wr.send_test()
        assert out["ok"] is True


class TestDelivery:
    def _payload(self, d: dict) -> bytes:
        return json.dumps(
            {
                "event_id": d["event_id"],
                "event_type": d["event_type"],
                "payload": d["payload"],
                "sent_at": "2026-08-12T00:00:00+00:00",
            },
            ensure_ascii=False,
        ).encode("utf-8")

    def test_signature_matches_consumer_verification(self) -> None:
        body = b'{"a":1}'
        sig = wd._sign(body, "sekrit")
        expected = hmac.new(b"sekrit", body, hashlib.sha256).hexdigest()
        assert sig == expected
        assert sig != wd._sign(body, "other-sekrit")

    def test_deliver_success(self, monkeypatch) -> None:
        delivery = {
            "delivery_id": 1,
            "event_id": 7,
            "subscription_id": 3,
            "event_type": "job_failed",
            "payload": {"job_type": "x"},
            "url": "https://hook.example/x",
            "secret": "sekrit",
        }
        monkeypatch.setattr(
            wd,
            "datetime",
            type("DT", (), {"now": lambda tz=None: __import__("datetime").datetime(2026, 8, 12)}),
        )
        captured: dict = {}

        def fake_post(url, body, signature):
            captured["url"] = url
            captured["signature"] = signature
            assert hmac.compare_digest(signature, wd._sign(body, "sekrit"))

        monkeypatch.setattr(wd, "_post", fake_post)
        monkeypatch.setattr(wd.webhook_db, "list_pending_deliveries", lambda limit=100: [delivery])
        monkeypatch.setattr(wd.webhook_db, "mark_delivery_sent", lambda i: None)
        monkeypatch.setattr(wd, "_rate_limited", lambda d, now: set())
        out = wd.deliver_pending()
        assert out == {"ok": True, "delivered": 1, "failed": 0, "blocked": 0}
        assert captured["url"] == "https://hook.example/x"

    def test_deliver_failure_marks_retry(self, monkeypatch) -> None:
        delivery = {
            "delivery_id": 2,
            "event_id": 8,
            "subscription_id": 3,
            "event_type": "job_failed",
            "payload": {},
            "url": "https://hook.example/y",
            "secret": "sekrit",
        }
        monkeypatch.setattr(
            wd, "_post", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("refused"))
        )
        monkeypatch.setattr(wd.webhook_db, "list_pending_deliveries", lambda limit=100: [delivery])
        marks: list[int] = []
        monkeypatch.setattr(wd.webhook_db, "mark_delivery_failed", lambda i, e: marks.append(i))
        monkeypatch.setattr(wd, "_rate_limited", lambda d, now: set())
        out = wd.deliver_pending()
        assert out["failed"] == 1 and marks == [2]

    def test_rate_limited_deliveries_skipped(self, monkeypatch) -> None:
        delivery = {
            "delivery_id": 3,
            "event_id": 9,
            "subscription_id": 3,
            "event_type": "job_failed",
            "payload": {},
            "url": "https://hook.example/z",
            "secret": "sekrit",
        }
        monkeypatch.setattr(wd.webhook_db, "list_pending_deliveries", lambda limit=100: [delivery])
        monkeypatch.setattr(wd, "_rate_limited", lambda d, now: {3})
        monkeypatch.setattr(
            wd, "_post", lambda *a, **k: (_ for _ in ()).throw(AssertionError("must not post"))
        )
        out = wd.deliver_pending()
        assert out["blocked"] == 1 and out["delivered"] == 0

    def test_deliver_bark_provider_formats_body(self, monkeypatch) -> None:
        delivery = {
            "delivery_id": 9,
            "event_id": 12,
            "subscription_id": 4,
            "event_type": "execution_card",
            "payload": {
                "day": "2026-08-14",
                "gate": {"A股": {"regime": "Diverging"}},
                "candidates": [],
                "exits": [],
            },
            "url": "https://api.day.app/device-key",
            "secret": "sekrit",
            "provider": "bark",
        }
        captured: dict = {}

        def fake_post(url, body, signature):
            captured["url"] = url
            captured["body"] = json.loads(body)
            assert hmac.compare_digest(signature, wd._sign(body, "sekrit"))

        monkeypatch.setattr(wd, "_post", fake_post)
        monkeypatch.setattr(wd.webhook_db, "list_pending_deliveries", lambda limit=100: [delivery])
        monkeypatch.setattr(wd.webhook_db, "mark_delivery_sent", lambda i: None)
        monkeypatch.setattr(wd, "_rate_limited", lambda d, now: set())
        out = wd.deliver_pending()
        assert out == {"ok": True, "delivered": 1, "failed": 0, "blocked": 0}
        assert captured["url"] == "https://api.day.app/device-key"
        assert captured["body"]["title"].startswith("📋 执行卡")
        assert "A股" in captured["body"]["body"]


# ---------------------------------------------------------------------------
# P2-13: webhook SSRF validation + secret masking + no redirects
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "url",
    [
        "http://127.0.0.1:8001/hook",
        "http://127.1/hook",
        "http://2130706433/hook",
        "http://localhost:8001/hook",
        "http://foo.local/hook",
        "http://10.0.0.5/hook",
        "http://172.16.0.5/hook",
        "http://192.168.1.5/hook",
        "http://169.254.169.254/latest/meta-data",
        "http://[::1]:8001/hook",
        "http://0.0.0.0/hook",
        "http://224.0.0.1/hook",
        "http://240.0.0.1/hook",
        "http://user:pass@example.com/hook",
        "file:///etc/passwd",
        "ftp://example.com/hook",
    ],
)
def test_create_subscription_rejects_ssrf_urls(url: str) -> None:
    with pytest.raises(HTTPException) as exc:
        wr.create_subscription(wr.SubscriptionRequest(url=url, event_types=["job_failed"]))
    assert exc.value.status_code == 422


def test_create_subscription_allows_private_url_when_opted_in(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("KARIOS_WEBHOOK_ALLOW_PRIVATE", "1")
    captured: dict = {}

    def fake_upsert(**kw):
        captured.update(kw)
        return {"id": 1, **kw}

    monkeypatch.setattr(wr.webhook_db, "upsert_subscription", fake_upsert)
    out = wr.create_subscription(
        wr.SubscriptionRequest(url="http://127.0.0.1:8001/hook", event_types=["job_failed"])
    )
    assert out["ok"] is True
    assert captured["url"] == "http://127.0.0.1:8001/hook"


def test_list_subscriptions_omits_hmac_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        wr.webhook_db,
        "list_subscriptions",
        lambda: [
            {
                "id": 1,
                "url": "https://hook.example/a",
                "secret": "super-secret-hmac",
                "eventTypes": ["job_failed"],
                "enabled": True,
            }
        ],
    )
    out = wr.list_subscriptions()
    assert out["ok"] is True
    assert "super-secret-hmac" not in json.dumps(out)
    assert "secret" not in out["items"][0]
    assert out["items"][0]["url"] == "https://hook.example/a"


def test_delivery_rejects_private_url_even_if_stored(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("KARIOS_WEBHOOK_ALLOW_PRIVATE", raising=False)
    delivery = {
        "delivery_id": 21,
        "event_id": 30,
        "subscription_id": 2,
        "event_type": "job_failed",
        "payload": {},
        "url": "http://127.0.0.1:4330/internal",
        "secret": "sekrit",
    }
    failed: list[int] = []
    monkeypatch.setattr(wd.webhook_db, "list_pending_deliveries", lambda limit=100: [delivery])
    monkeypatch.setattr(wd.webhook_db, "mark_delivery_failed", lambda i, e: failed.append(i))
    monkeypatch.setattr(wd, "_rate_limited", lambda d, now: set())
    monkeypatch.setattr(
        wd,
        "_post",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("must not post private URL")),
    )
    out = wd.deliver_pending()
    assert out["delivered"] == 0
    assert out["failed"] == 1
    assert failed == [21]


def test_post_does_not_follow_redirects(monkeypatch: pytest.MonkeyPatch) -> None:
    import http.server
    import threading

    hits: list[str] = []

    class Handler(http.server.BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802
            length = int(self.headers.get("Content-Length") or 0)
            self.rfile.read(length)
            if self.path == "/redirect":
                self.send_response(302)
                self.send_header("Location", "/target")
                self.end_headers()
            else:
                hits.append(self.path)
                self.send_response(200)
                self.end_headers()

        def log_message(self, format: str, *args) -> None:  # noqa: A002
            del format, args

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        monkeypatch.setenv("KARIOS_WEBHOOK_ALLOW_PRIVATE", "1")
        port = server.server_address[1]
        with pytest.raises(urllib.error.HTTPError):
            wd._post(f"http://127.0.0.1:{port}/redirect", b"{}", "sig")
        assert hits == []
    finally:
        server.shutdown()
        server.server_close()
        thread.join(timeout=2)
