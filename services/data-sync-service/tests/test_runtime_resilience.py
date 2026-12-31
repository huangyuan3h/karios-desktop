"""Runtime resilience: domestic NO_PROXY merge and EM breaker local-error skip."""

from __future__ import annotations

import os

import pytest

from data_sync_service.clients.tushare_pool import (
    DOMESTIC_NO_PROXY_HOSTS,
    ensure_domestic_no_proxy,
)
from data_sync_service.service import em_breaker
from data_sync_service.service import em_push2_http as eh

_EM_URL = "https://push2.eastmoney.com/api/qt/stock/get"
_EM_REFERER = "https://quote.eastmoney.com/"


@pytest.fixture(autouse=True)
def _clean_breaker(monkeypatch):
    em_breaker.reset()
    monkeypatch.setattr(eh, "_EM_BLOCKED", False)
    monkeypatch.setattr(eh, "_EM_BLOCKED_AT", 0.0)
    monkeypatch.setattr(eh, "_EM_FAIL_STREAK", 0)
    monkeypatch.setattr(eh, "_PROXY", "")
    monkeypatch.setattr(eh, "_PROXY_DEGRADED", False)
    yield
    em_breaker.reset()


def _raise_direct(message: str):
    def fake_direct(url, *, params, referer, timeout):
        raise RuntimeError(message)

    return fake_direct


def test_ensure_domestic_no_proxy_preserves_and_is_idempotent(monkeypatch) -> None:
    monkeypatch.setenv("NO_PROXY", "example.com, LocalHost")
    monkeypatch.setenv("no_proxy", "keep.me")
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:7890")
    monkeypatch.setenv("HTTPS_PROXY", "http://127.0.0.1:7890")

    ensure_domestic_no_proxy()
    first_upper = os.environ["NO_PROXY"]
    first_lower = os.environ["no_proxy"]

    ensure_domestic_no_proxy()
    assert os.environ["NO_PROXY"] == first_upper
    assert os.environ["no_proxy"] == first_lower

    upper_parts = [p.strip() for p in first_upper.split(",") if p.strip()]
    lower_parts = [p.strip() for p in first_lower.split(",") if p.strip()]
    upper_seen = {p.lower() for p in upper_parts}
    lower_seen = {p.lower() for p in lower_parts}

    assert "example.com" in upper_parts
    assert "keep.me" in lower_parts
    # Case-insensitive dedup: "LocalHost" already covers localhost.
    assert sum(1 for p in upper_parts if p.lower() == "localhost") == 1
    for host in DOMESTIC_NO_PROXY_HOSTS:
        assert host.lower() in upper_seen
        assert host.lower() in lower_seen

    assert os.environ["HTTP_PROXY"] == "http://127.0.0.1:7890"
    assert os.environ["HTTPS_PROXY"] == "http://127.0.0.1:7890"


def test_em_get_json_does_not_latch_on_errno_24(monkeypatch) -> None:
    monkeypatch.setattr(
        eh,
        "_em_get_json_no_proxy",
        _raise_direct("OSError: [Errno 24] Too many open files"),
    )
    for _ in range(4):
        with pytest.raises(RuntimeError, match="Too many open files"):
            eh.em_get_json(_EM_URL, params={}, referer=_EM_REFERER)

    scope = em_breaker.scope_for(_EM_URL)
    em_breaker.check(scope)
    snap = em_breaker.snapshot()
    assert snap["ban_latched"] is False
    assert snap["fail_streak"] == 0
    assert eh._EM_FAIL_STREAK == 0


def test_em_get_json_does_not_latch_on_proxy_error(monkeypatch) -> None:
    monkeypatch.setattr(
        eh,
        "_em_get_json_no_proxy",
        _raise_direct("ProxyError: Unable to connect to proxy"),
    )
    for _ in range(4):
        with pytest.raises(RuntimeError, match="ProxyError"):
            eh.em_get_json(_EM_URL, params={}, referer=_EM_REFERER)

    scope = em_breaker.scope_for(_EM_URL)
    em_breaker.check(scope)
    snap = em_breaker.snapshot()
    assert snap["ban_latched"] is False
    assert snap["fail_streak"] == 0
    assert eh._EM_FAIL_STREAK == 0


def test_em_get_json_still_latches_on_remote_disconnected(monkeypatch) -> None:
    monkeypatch.setattr(
        eh,
        "_em_get_json_no_proxy",
        _raise_direct("RemoteDisconnected: Remote end closed connection without response"),
    )
    for _ in range(3):
        with pytest.raises(RuntimeError, match="RemoteDisconnected"):
            eh.em_get_json(_EM_URL, params={}, referer=_EM_REFERER)

    with pytest.raises(RuntimeError, match="eastmoney_ip_ban_latched"):
        eh.em_get_json(_EM_URL, params={}, referer=_EM_REFERER)
    assert em_breaker.snapshot()["ban_latched"] is True
    assert eh._EM_FAIL_STREAK == 3
