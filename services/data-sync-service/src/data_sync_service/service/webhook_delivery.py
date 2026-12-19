"""Webhook delivery (todo §14 #3 · P1 · 2026-08-12).

deliver_pending() drains queued webhook_deliveries:
  - HMAC-SHA256 signature header (X-Karios-Signature: sha256=<hex>) so the
    consumer can verify the payload really came from Karios (secret is per
    subscription, shown once at creation).
  - 5s timeout per POST; failures retry at 5/15/60 minutes (x3) then dead.
  - Rate limit: max 30 deliveries per subscription per minute (burst guard).

Runs from the scheduler every minute (webhook_delivery_job). Read-only
against delivery state; events themselves are never mutated.
"""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import json
import logging
import os
import socket
import urllib.error
import urllib.parse
import urllib.request
from datetime import UTC, datetime, timedelta
from typing import Any

from data_sync_service.db import get_connection
from data_sync_service.db import webhook as webhook_db

logger = logging.getLogger(__name__)

TIMEOUT_SECONDS = 5
MAX_PER_SUBSCRIPTION_PER_MINUTE = 30
ALLOW_PRIVATE_ENV = "KARIOS_WEBHOOK_ALLOW_PRIVATE"
_FORBIDDEN_HOSTNAMES = {"localhost", "localhost.localdomain", "ip6-localhost", "ip6-loopback"}
_FORBIDDEN_HOST_SUFFIXES = (".localhost", ".local", ".internal", ".lan", ".home.arpa")


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Refuse redirects so a validated URL cannot bounce to an internal host."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):  # type: ignore[no-untyped-def]
        raise urllib.error.HTTPError(
            req.full_url,
            code,
            f"webhook redirect blocked: {msg}",
            headers,
            fp,
        )


def _allow_private_webhooks() -> bool:
    return os.getenv(ALLOW_PRIVATE_ENV, "").strip().lower() in {"1", "true", "yes", "on"}


def _is_forbidden_ip(address: str) -> bool:
    try:
        ip = ipaddress.ip_address(address.split("%", 1)[0])
    except ValueError:
        return True
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return bool(
        ip.is_loopback
        or ip.is_private
        or ip.is_link_local
        or ip.is_multicast
        or ip.is_reserved
        or ip.is_unspecified
    )


def validate_webhook_url(url: str) -> str:
    """Validate a webhook URL against SSRF targets; raises ValueError.

    Requires http/https, rejects embedded credentials, and blocks loopback /
    private / link-local / multicast / reserved IP targets as well as local /
    internal hostnames. Dev setups may opt into private targets explicitly
    with KARIOS_WEBHOOK_ALLOW_PRIVATE=1.
    """
    raw = str(url or "").strip()
    if not raw:
        raise ValueError("webhook url is required")
    try:
        parsed = urllib.parse.urlsplit(raw)
    except ValueError as exc:
        raise ValueError("webhook url is invalid") from exc
    scheme = parsed.scheme.lower()
    if scheme not in {"http", "https"}:
        raise ValueError("webhook url must use http or https")
    if not parsed.hostname:
        raise ValueError("webhook url must include a hostname")
    if parsed.username is not None or parsed.password is not None:
        raise ValueError("webhook url must not include credentials")
    try:
        port = parsed.port
    except ValueError as exc:
        raise ValueError("webhook url has an invalid port") from exc
    if port is not None and port <= 0:
        raise ValueError("webhook url has an invalid port")
    if _allow_private_webhooks():
        return raw

    host = parsed.hostname.lower().rstrip(".")
    if host in _FORBIDDEN_HOSTNAMES or host.endswith(_FORBIDDEN_HOST_SUFFIXES):
        raise ValueError("webhook url must not target localhost or an internal hostname")
    try:
        literal_ip = ipaddress.ip_address(host.strip("[]"))
    except ValueError:
        try:
            # Also catch legacy IPv4 spellings (127.1, 2130706433, 0x7f000001).
            literal_ip = ipaddress.IPv4Address(socket.inet_aton(host))
        except OSError:
            literal_ip = None
    if literal_ip is not None and _is_forbidden_ip(str(literal_ip)):
        raise ValueError("webhook url must not target a private or reserved IP address")
    return raw


def _sign(payload: bytes, secret: str) -> str:
    return hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).hexdigest()


def _post(url: str, body: bytes, signature: str) -> None:
    validate_webhook_url(url)
    req = urllib.request.Request(
        url,
        data=body,
        method="POST",
        headers={
            "Content-Type": "application/json",
            "X-Karios-Signature": f"sha256={signature}",
            "User-Agent": "karios-webhook/1.0",
        },
    )
    opener = urllib.request.build_opener(_NoRedirectHandler())
    with opener.open(req, timeout=TIMEOUT_SECONDS) as resp:  # noqa: S310
        status = getattr(resp, "status", 200)
        if status >= 400:
            raise RuntimeError(f"consumer returned HTTP {status}")


def _rate_limited(deliveries: list[dict[str, Any]], now: datetime) -> set[int]:
    """Count deliveries already sent/failed in this minute per subscription."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT subscription_id, count(*)
                FROM webhook_deliveries
                WHERE status IN ('sent', 'dead')
                  AND delivered_at >= %s
                GROUP BY subscription_id
                """,
                (now - timedelta(minutes=1),),
            )
            rows = cur.fetchall()
    counts = dict(rows)
    blocked: set[int] = set()
    for d in deliveries:
        if counts.get(d["subscription_id"], 0) >= MAX_PER_SUBSCRIPTION_PER_MINUTE:
            blocked.add(d["delivery_id"])
    return blocked


def deliver_pending(limit: int = 100) -> dict[str, Any]:
    """Deliver due pending webhook events. Returns a summary dict."""
    now = datetime.now(UTC)
    deliveries = webhook_db.list_pending_deliveries(limit=limit)
    if not deliveries:
        return {"ok": True, "delivered": 0, "failed": 0, "blocked": 0}

    blocked = _rate_limited(deliveries, now)
    delivered = failed = 0
    for d in deliveries:
        if d["delivery_id"] in blocked:
            continue
        try:
            validate_webhook_url(d["url"])
            if d.get("provider") == "bark":
                # Bark push: formatted title/body (still HMAC-signed over the
                # exact bytes we POST — the signature header is ignored by Bark).
                from data_sync_service.service.webhook_format import format_bark

                body = json.dumps(
                    {"title": "Karios", **format_bark(d["event_type"], d["payload"])},
                    ensure_ascii=False,
                ).encode("utf-8")
            else:
                body = json.dumps(
                    {
                        "event_id": d["event_id"],
                        "event_type": d["event_type"],
                        "payload": d["payload"],
                        "sent_at": now.isoformat(),
                    },
                    ensure_ascii=False,
                ).encode("utf-8")
            _post(d["url"], body, _sign(body, d["secret"]))
        except Exception as exc:  # noqa: BLE001
            failed += 1
            logger.warning("webhook delivery %s failed: %s", d["delivery_id"], exc)
            webhook_db.mark_delivery_failed(d["delivery_id"], str(exc)[:500])
        else:
            delivered += 1
            webhook_db.mark_delivery_sent(d["delivery_id"])
    return {
        "ok": True,
        "delivered": delivered,
        "failed": failed,
        "blocked": len(blocked),
    }
