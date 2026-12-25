"""FIX 4: HK daily resumable skip + Tushare rate-limit backoff + Tencent retries."""

from __future__ import annotations

import socket
import ssl
from datetime import date
from types import SimpleNamespace

import pandas as pd
import pytest

from data_sync_service.service import hk_daily as hd
from data_sync_service.service import hk_daily_tx as tx


class _Cur:
    def __init__(self, rows=None, exc=None) -> None:
        self._rows = rows or []
        self._exc = exc
        self.executed: list = []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return None

    def execute(self, sql, params=None):
        self.executed.append((sql, params))
        if self._exc:
            raise self._exc
        return self

    def fetchall(self):
        return self._rows


class _Conn:
    def __init__(self, rows=None, exc=None) -> None:
        self._cur = _Cur(rows, exc)

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return None

    def cursor(self):
        return self._cur


class TestResumableSkip:
    def test_upfront_skip_already_synced_symbols(self, monkeypatch) -> None:
        monkeypatch.setattr(hd, "get_today_run", lambda job: None)
        monkeypatch.setattr(
            hd,
            "fetch_ts_codes_by_market",
            lambda market: ["00700.HK", "01810.HK", "09988.HK"],
        )
        monkeypatch.setattr(hd, "_today_yyyymmdd", lambda: "20260807")
        monkeypatch.setattr(hd, "get_connection", lambda: _Conn([("00700.HK",)]))
        called: list[str] = []
        monkeypatch.setattr(
            hd,
            "_sync_one_with_fallback",
            lambda code: called.append(code) or {"ok": True, "updated": 2, "source": "tencent"},
        )
        sleeps: list[float] = []
        monkeypatch.setattr(hd, "time", SimpleNamespace(sleep=lambda s: sleeps.append(s)))
        records: list[dict] = []
        monkeypatch.setattr(hd, "insert_record", lambda **kw: records.append(kw))

        out = hd.sync_hk_daily_full()

        assert called == ["01810.HK", "09988.HK"]
        assert out["ok"] is True
        assert out["updated"] == 4
        assert out["skipped_existing"] == 1
        assert out["skipped_count"] == 1
        assert out["failed_count"] == 0
        # Skipped symbol costs no pacing sleep; only the processed middle ticker sleeps once.
        assert len(sleeps) == 1
        assert records[-1]["success"] is True

    def test_prefetch_db_error_falls_back_to_full_sweep(self, monkeypatch) -> None:
        monkeypatch.setattr(hd, "get_today_run", lambda job: None)
        monkeypatch.setattr(hd, "fetch_ts_codes_by_market", lambda market: ["00700.HK"])
        monkeypatch.setattr(hd, "_today_yyyymmdd", lambda: "20260807")
        monkeypatch.setattr(hd, "get_connection", lambda: _Conn(exc=RuntimeError("db down")))
        called: list[str] = []
        monkeypatch.setattr(
            hd,
            "_sync_one_with_fallback",
            lambda code: called.append(code) or {"ok": True, "updated": 1, "source": "tencent"},
        )
        monkeypatch.setattr(hd, "time", SimpleNamespace(sleep=lambda s: None))
        monkeypatch.setattr(hd, "insert_record", lambda **kw: None)

        out = hd.sync_hk_daily_full()
        assert called == ["00700.HK"]
        assert out["updated"] == 1 and out["skipped_existing"] == 0

    def test_latest_hk_trade_date_clamps_weekend(self, monkeypatch) -> None:
        monkeypatch.setattr(hd, "_today_yyyymmdd", lambda: "20260808")  # Saturday
        assert hd._latest_hk_trade_date() == date(2026, 8, 7)
        monkeypatch.setattr(hd, "_today_yyyymmdd", lambda: "20260809")  # Sunday
        assert hd._latest_hk_trade_date() == date(2026, 8, 7)
        monkeypatch.setattr(hd, "_today_yyyymmdd", lambda: "20260810")  # Monday
        assert hd._latest_hk_trade_date() == date(2026, 8, 10)


class TestTushareRateLimitBackoff:
    @pytest.mark.parametrize(
        "msg",
        [
            "每分钟最多访问该接口",
            "rate limit exceeded",
            "HTTP 429",
            "Too Many Requests",
            "频率超限",
        ],
    )
    def test_rate_limit_detection(self, msg: str) -> None:
        assert hd._is_rate_limit_error(RuntimeError(msg)) is True

    def test_non_rate_error(self) -> None:
        assert hd._is_rate_limit_error(RuntimeError("boom")) is False

    def _patch_tushare(self, monkeypatch, pro, sleeps: list[float]) -> None:
        monkeypatch.setattr(hd, "get_settings", lambda: SimpleNamespace(tushare_tokens=("k",)))
        monkeypatch.setattr(hd, "get_last_trade_date", lambda code: None)
        monkeypatch.setattr(hd, "_backfill_start_yyyymmdd", lambda: "20200101")
        monkeypatch.setattr(hd, "_today_yyyymmdd", lambda: "20260807")
        monkeypatch.setattr(hd, "get_pool", lambda: SimpleNamespace(pro=lambda: pro))
        monkeypatch.setattr(hd, "time", SimpleNamespace(sleep=lambda s: sleeps.append(s)))
        monkeypatch.setattr(hd.random, "uniform", lambda a, b: 1.0)

    def test_retries_rate_limit_with_exponential_backoff(self, monkeypatch) -> None:
        calls = {"n": 0}

        class _Pro:
            def hk_daily(self, **kw):
                calls["n"] += 1
                if calls["n"] < 3:
                    raise RuntimeError("每分钟最多访问该接口")
                return pd.DataFrame([{"ts_code": "00700.HK"}])

        sleeps: list[float] = []
        self._patch_tushare(monkeypatch, _Pro(), sleeps)
        monkeypatch.setattr(hd, "upsert_from_dataframe", lambda df: len(df))

        out = hd._tushare_sync_one("00700.HK")
        assert out["ok"] is True and out["updated"] == 1 and out["source"] == "tushare"
        assert calls["n"] == 3
        assert len(sleeps) == 2
        assert sleeps[1] > sleeps[0]
        assert sleeps[0] == pytest.approx(hd._TUSHARE_BACKOFF_BASE_SECONDS)
        assert sleeps[1] == pytest.approx(hd._TUSHARE_BACKOFF_BASE_SECONDS * 2)

    def test_non_rate_error_fails_fast_without_sleep(self, monkeypatch) -> None:
        calls = {"n": 0}

        class _Pro:
            def hk_daily(self, **kw):
                calls["n"] += 1
                raise RuntimeError("boom")

        sleeps: list[float] = []
        self._patch_tushare(monkeypatch, _Pro(), sleeps)
        out = hd._tushare_sync_one("00700.HK")
        assert out["ok"] is False and "boom" in out["error"]
        assert calls["n"] == 1 and sleeps == []

    def test_rate_limit_gives_up_after_bounded_retries(self, monkeypatch) -> None:
        calls = {"n": 0}

        class _Pro:
            def hk_daily(self, **kw):
                calls["n"] += 1
                raise RuntimeError("rate limit")

        sleeps: list[float] = []
        self._patch_tushare(monkeypatch, _Pro(), sleeps)
        out = hd._tushare_sync_one("00700.HK")
        assert out["ok"] is False
        assert calls["n"] == hd._TUSHARE_RATE_LIMIT_MAX_RETRIES + 1
        assert len(sleeps) == hd._TUSHARE_RATE_LIMIT_MAX_RETRIES
        assert out["rateLimited"] is True


class _FakeResp:
    def __init__(self, *, status_code: int = 200, payload=None, raise_exc: Exception | None = None):
        self.status_code = status_code
        self._payload = payload or {
            "data": {
                "hk00700": {
                    "qfqday": [
                        ["2026-08-07", "1", "2", "3", "0.5", "100", {}, "0", "10"],
                    ]
                }
            }
        }
        self._raise_exc = raise_exc
        self.closed = False

    def raise_for_status(self):
        if self._raise_exc is not None:
            raise self._raise_exc

    def json(self):
        return self._payload

    def close(self):
        self.closed = True


class TestTencentTransientRetry:
    def _patch_sleep(self, monkeypatch) -> list[float]:
        sleeps: list[float] = []
        monkeypatch.setattr(tx, "time", SimpleNamespace(sleep=lambda s: sleeps.append(s)))
        monkeypatch.setattr(tx.random, "uniform", lambda a, b: 1.0)
        return sleeps

    def _run_with_sequence(self, monkeypatch, events: list) -> tuple[list, list[float]]:
        sleeps = self._patch_sleep(monkeypatch)
        calls = {"n": 0}
        responses = list(events)

        def fake_get(*a, **kw):
            calls["n"] += 1
            item = responses[min(calls["n"] - 1, len(responses) - 1)]
            if isinstance(item, Exception):
                raise item
            return item

        import requests

        monkeypatch.setattr(requests, "get", fake_get)
        rows = tx._fetch_kline_page("hk00700", date(2026, 8, 7), date(2026, 8, 7))
        return rows, sleeps

    @pytest.mark.parametrize(
        "err",
        [
            ConnectionError("Connection aborted"),
            ssl.SSLError("certificate verify failed"),
            socket.gaierror("Name or service not known"),
            TimeoutError("timed out"),
        ],
    )
    def test_transient_network_errors_retry_then_succeed(self, monkeypatch, err) -> None:
        good = _FakeResp()
        rows, sleeps = self._run_with_sequence(monkeypatch, [err, good])
        assert len(rows) == 1
        assert len(sleeps) == 1
        assert sleeps[0] > 0
        assert good.closed is True

    def test_http_429_and_5xx_retry_with_backoff(self, monkeypatch) -> None:
        r429 = _FakeResp(status_code=429)
        r503 = _FakeResp(status_code=503)
        good = _FakeResp()
        rows, sleeps = self._run_with_sequence(monkeypatch, [r429, r503, good])
        assert len(rows) == 1
        assert len(sleeps) == 2
        assert sleeps[1] > sleeps[0]
        assert r429.closed is True and r503.closed is True and good.closed is True

    def test_persistent_500_returns_empty_after_max_attempts(self, monkeypatch) -> None:
        responses = [_FakeResp(status_code=500) for _ in range(tx._FETCH_MAX_ATTEMPTS + 2)]
        rows, sleeps = self._run_with_sequence(monkeypatch, responses)
        assert rows == []
        assert len(sleeps) == tx._FETCH_MAX_ATTEMPTS - 1

    def test_non_transient_error_no_retry(self, monkeypatch) -> None:
        bad = _FakeResp(raise_exc=ValueError("invalid json payload"))
        rows, sleeps = self._run_with_sequence(monkeypatch, [bad])
        assert rows == []
        assert sleeps == []
        assert bad.closed is True
