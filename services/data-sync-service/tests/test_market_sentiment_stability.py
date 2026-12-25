"""FIX 1: market sentiment partial/stale rows + DB fallback + bounded intraday."""

from __future__ import annotations

import threading
import time
from datetime import date

import pandas as pd
import pytest

from data_sync_service.service import market_sentiment as ms


class _Cur:
    def __init__(self, rows, log=None) -> None:
        self._rows = rows
        self.log = log if log is not None else []

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return None

    def execute(self, sql, params=None):
        self.log.append((sql, params))
        return self

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None


class _Conn:
    def __init__(self, rows, log=None) -> None:
        self._rows = rows
        self._log = log

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return None

    def cursor(self):
        return _Cur(self._rows, self._log)


def _healthy(total: int = 5000, **extra):
    out = {
        "date": "2026-08-07",
        "up_count": 3000,
        "down_count": 1800,
        "flat_count": max(0, total - 4800),
        "total_count": total,
        "up_down_ratio": 3000 / 1800,
        "total_turnover_cny": 1.9e12,
        "total_volume": 1e10,
        "raw": {"source": "db.daily"},
    }
    out.update(extra)
    return out


class TestDatabaseBreadthFallback:
    def test_fetch_from_db_computes_counts_turnover_volume(self, monkeypatch) -> None:
        log: list[tuple] = []
        rows = [
            ("600000.SH", 1.0, 100.0, 2.0),
            ("000001.SZ", -1.0, 200.0, 3.0),
            ("830001.BJ", 0.0, 300.0, 4.0),
            ("00700.HK", 5.0, 999.0, 999.0),  # HK must be ignored
        ]
        monkeypatch.setattr(ms, "ensure_daily", lambda: None)
        monkeypatch.setattr(ms, "get_connection", lambda: _Conn(rows, log))
        out = ms._fetch_cn_market_breadth_from_db(date(2026, 8, 7))
        assert out["up_count"] == 1
        assert out["down_count"] == 1
        assert out["flat_count"] == 1
        assert out["total_count"] == 3
        assert out["total_turnover_cny"] == pytest.approx((2.0 + 3.0 + 4.0) * 1000.0)
        assert out["total_volume"] == pytest.approx(600.0)
        assert out["up_down_ratio"] == 1.0
        assert out["raw"]["source"] == "db.daily"
        sql, params = log[0]
        assert "daily" in sql and "NOT LIKE" in sql
        assert "%.HK" in params

    def test_fetch_from_db_empty(self, monkeypatch) -> None:
        monkeypatch.setattr(ms, "ensure_daily", lambda: None)
        monkeypatch.setattr(ms, "get_connection", lambda: _Conn([]))
        out = ms._fetch_cn_market_breadth_from_db(date(2026, 8, 7))
        assert out["total_count"] == 0 and out["up_down_ratio"] == 0.0


def test_eod_falls_back_to_db_when_tushare_errors(monkeypatch) -> None:
    monkeypatch.setattr(
        ms,
        "_tushare_pro",
        lambda: (_ for _ in ()).throw(RuntimeError("TU_SHARE_API_KEY is not set")),
    )
    monkeypatch.setattr(
        ms, "_fetch_cn_market_breadth_from_db", lambda d: _healthy(5000, date=d.isoformat())
    )
    out = ms.fetch_cn_market_breadth_eod(date(2026, 8, 7))
    assert out["total_count"] == 5000
    assert out["raw"]["source"] == "db.daily"
    assert "error" in out["raw"]["fallbackFrom"]


def test_eod_partial_tushare_falls_back_to_better_db(monkeypatch) -> None:
    df = pd.DataFrame(
        {
            "ts_code": ["600000.SH", "000001.SZ", "000002.SZ"],
            "pct_chg": [1.0, -1.0, 0.0],
            "vol": [10.0, 20.0, 30.0],
            "amount": [1.0, 2.0, 3.0],
        }
    )

    class _Pro:
        def __init__(self) -> None:
            self.calls = 0

        def daily(self, **kw):
            self.calls += 1
            return df if self.calls == 1 else pd.DataFrame()

    monkeypatch.setattr(ms, "_tushare_pro", lambda: _Pro())
    monkeypatch.setattr(ms, "_safe_trade_date", lambda d: "20260807")
    monkeypatch.setattr(ms, "_fetch_cn_market_breadth_from_db", lambda d: _healthy(5000))

    out = ms.fetch_cn_market_breadth_eod(date(2026, 8, 7))
    assert out["total_count"] == 5000
    assert out["raw"]["source"] == "db.daily"
    assert out["raw"]["fallbackFrom"]["total_count"] == 3


def test_eod_partial_keeps_external_when_db_not_better(monkeypatch) -> None:
    df = pd.DataFrame(
        {
            "ts_code": ["600000.SH", "000001.SZ"],
            "pct_chg": [1.0, -1.0],
            "vol": [10.0, 20.0],
            "amount": [1.0, 2.0],
        }
    )

    class _Pro:
        def __init__(self) -> None:
            self.calls = 0

        def daily(self, **kw):
            self.calls += 1
            return df if self.calls == 1 else pd.DataFrame()

    monkeypatch.setattr(ms, "_tushare_pro", lambda: _Pro())
    monkeypatch.setattr(ms, "_safe_trade_date", lambda d: "20260807")
    monkeypatch.setattr(ms, "_fetch_cn_market_breadth_from_db", lambda d: {"total_count": 1})
    out = ms.fetch_cn_market_breadth_eod(date(2026, 8, 7))
    assert out["total_count"] == 2
    assert out["raw"]["source"] == "tushare.daily"


def test_eod_error_raises_when_db_also_unavailable(monkeypatch) -> None:
    monkeypatch.setattr(ms, "_tushare_pro", lambda: (_ for _ in ()).throw(RuntimeError("net down")))
    monkeypatch.setattr(
        ms,
        "_fetch_cn_market_breadth_from_db",
        lambda d: (_ for _ in ()).throw(RuntimeError("db down")),
    )
    with pytest.raises(RuntimeError, match="net down"):
        ms.fetch_cn_market_breadth_eod(date(2026, 8, 7))


def _patch_compute_deps(monkeypatch, *, breadth_fn) -> None:
    monkeypatch.setattr(ms, "fetch_cn_market_breadth_eod", breadth_fn)
    monkeypatch.setattr(ms, "fetch_cn_market_breadth_intraday", lambda d: {})
    monkeypatch.setattr(ms, "_prev_open_date", lambda exc, d: date(2026, 8, 6))
    monkeypatch.setattr(ms, "_close_limit_up_pool_codes", lambda d: ["600000.SH"])
    monkeypatch.setattr(ms, "_avg_pct_chg_from_db", lambda d, pool: (0.6, 2))
    monkeypatch.setattr(ms, "_avg_pct_chg_from_realtime", lambda pool: (0.6, 2))
    monkeypatch.setattr(ms, "_failed_limitup_rate_from_db", lambda d: (40.0, 10, 6))
    monkeypatch.setattr(ms, "_compute_index_max_chg_pct", lambda d: 1.0)
    monkeypatch.setattr(ms, "_read_prev_day_turnover", lambda d: 1.5e12)
    monkeypatch.setattr(
        ms, "check_capitulation_bottom", lambda **kw: {"triggered": False, "rule": "", "raw": {}}
    )
    monkeypatch.setattr(
        ms, "check_follow_through_day", lambda **kw: {"triggered": False, "rule": "", "raw": {}}
    )
    monkeypatch.setattr(ms, "apply_breadth_panic_risk_mode", lambda mode, down, rules: mode)


def test_compute_uses_db_fallback_when_eod_errors(monkeypatch) -> None:
    _patch_compute_deps(
        monkeypatch,
        breadth_fn=lambda d: (_ for _ in ()).throw(RuntimeError("api key missing")),
    )
    monkeypatch.setattr(ms, "_fetch_cn_market_breadth_from_db", lambda d: _healthy(5000))
    out = ms.compute_cn_sentiment_for_date("2026-08-04")
    assert out["up"] == 3000 and out["down"] == 1800
    assert out["raw"]["breadth"]["raw"]["source"] == "db.daily"
    assert "breadthError" not in out["raw"]
    assert out["riskMode"] == "hot"


def test_compute_uses_db_fallback_when_eod_partial(monkeypatch) -> None:
    partial = _healthy(150, up_count=100, down_count=40, flat_count=10)
    _patch_compute_deps(monkeypatch, breadth_fn=lambda d: partial)
    monkeypatch.setattr(ms, "_fetch_cn_market_breadth_from_db", lambda d: _healthy(5000))
    out = ms.compute_cn_sentiment_for_date("2026-08-04")
    assert out["up"] == 3000
    assert out["raw"]["breadth"]["total_count"] == 5000


class TestIntradayConcurrencyCache:
    def _reset(self) -> None:
        ms._INTRADAY_BREADTH_CACHE.clear()

    def test_partial_intraday_snapshot_is_not_cached(self, monkeypatch) -> None:
        self._reset()
        calls = {"n": 0}

        def fake_quotes(part):
            calls["n"] += 1
            return {"ok": True, "items": [{"pct_chg": 1.0, "volume": 1.0, "amount": 2.0}]}

        monkeypatch.setattr(ms, "ensure_stock_basic", lambda: None)
        monkeypatch.setattr(ms, "fetch_stock_ts_codes", lambda: ["000001.SZ"])
        monkeypatch.setattr(ms, "fetch_realtime_quotes", fake_quotes)
        d = date(2026, 8, 7)
        first = ms.fetch_cn_market_breadth_intraday(d)
        second = ms.fetch_cn_market_breadth_intraday(d)
        assert first["total_count"] == 1 and second["total_count"] == 1
        assert calls["n"] == 2
        assert ms._INTRADAY_BREADTH_CACHE.get("2026-08-07") is None
        self._reset()

    def test_errored_intraday_snapshot_is_not_cached(self, monkeypatch) -> None:
        self._reset()
        calls = {"n": 0}

        def fake_quotes(part):
            calls["n"] += 1
            return {"ok": False, "error": "rate limited"}

        monkeypatch.setattr(ms, "ensure_stock_basic", lambda: None)
        monkeypatch.setattr(ms, "fetch_stock_ts_codes", lambda: ["000001.SZ"])
        monkeypatch.setattr(ms, "fetch_realtime_quotes", fake_quotes)
        d = date(2026, 8, 7)
        out1 = ms.fetch_cn_market_breadth_intraday(d)
        ms.fetch_cn_market_breadth_intraday(d)
        assert out1["total_count"] == 0
        assert calls["n"] == 2
        assert ms._INTRADAY_BREADTH_CACHE.get("2026-08-07") is None
        self._reset()

    def test_complete_intraday_snapshot_is_cached(self, monkeypatch) -> None:
        self._reset()
        calls = {"n": 0}

        def fake_quotes(part):
            calls["n"] += 1
            return {
                "ok": True,
                "items": [{"pct_chg": 1.0, "volume": 1.0, "amount": 2.0} for _ in range(1500)],
            }

        monkeypatch.setattr(ms, "ensure_stock_basic", lambda: None)
        monkeypatch.setattr(
            ms, "fetch_stock_ts_codes", lambda: [f"60{i:04d}.SH" for i in range(60)]
        )
        monkeypatch.setattr(ms, "fetch_realtime_quotes", fake_quotes)
        d = date(2026, 8, 7)
        first = ms.fetch_cn_market_breadth_intraday(d)
        second = ms.fetch_cn_market_breadth_intraday(d)
        assert first["total_count"] == 3000
        assert second is first
        assert calls["n"] == 2  # 2 batches, second call served from cache
        self._reset()

    def test_empty_universe_not_cached(self, monkeypatch) -> None:
        self._reset()
        monkeypatch.setattr(ms, "ensure_stock_basic", lambda: None)
        monkeypatch.setattr(ms, "fetch_stock_ts_codes", lambda: [])
        out = ms.fetch_cn_market_breadth_intraday(date(2026, 8, 7))
        assert out["total_count"] == 0
        assert ms._INTRADAY_BREADTH_CACHE.get("2026-08-07") is None
        self._reset()

    def test_intraday_concurrency_is_bounded(self, monkeypatch) -> None:
        self._reset()
        monkeypatch.delenv("MARKET_SENTIMENT_INTRADAY_WORKERS", raising=False)
        monkeypatch.setattr(ms, "INTRADAY_BREADTH_MAX_WORKERS", 2)
        inflight = 0
        max_inflight = 0
        lock = threading.Lock()

        def fake_quotes(part):
            nonlocal inflight, max_inflight
            with lock:
                inflight += 1
                max_inflight = max(max_inflight, inflight)
            time.sleep(0.01)
            with lock:
                inflight -= 1
            return {
                "ok": True,
                "items": [
                    {"ts_code": c, "pct_chg": 1.0, "volume": 1.0, "amount": 2.0} for c in part
                ],
            }

        codes = [f"60{i:04d}.SH" for i in range(300)]
        monkeypatch.setattr(ms, "ensure_stock_basic", lambda: None)
        monkeypatch.setattr(ms, "fetch_stock_ts_codes", lambda: codes)
        monkeypatch.setattr(ms, "fetch_realtime_quotes", fake_quotes)
        out = ms.fetch_cn_market_breadth_intraday(date(2026, 8, 7))
        assert out["total_count"] == 300
        assert 1 <= max_inflight <= 2
        self._reset()


class TestSentimentResolutionAndPersistence:
    def _patch_resolve(
        self,
        monkeypatch,
        *,
        latest_db: str,
        cached: list[dict],
        is_trading: bool = True,
        target: date = date(2026, 8, 7),
    ) -> None:
        monkeypatch.setattr(ms, "last_open_date_on_or_before", lambda d: target)
        monkeypatch.setattr(ms, "get_latest_date", lambda: latest_db)
        monkeypatch.setattr(ms, "is_cn_trading_day", lambda d: is_trading)
        monkeypatch.setattr(ms, "list_days", lambda **kw: cached)
        monkeypatch.setattr(
            ms,
            "get_open_dates",
            lambda **kw: [date(2026, 8, 6), date(2026, 8, 7)],
        )

    def test_partial_cached_today_resyncs_without_force(self, monkeypatch) -> None:
        partial = {
            "date": "2026-08-07",
            "upCount": 100,
            "downCount": 50,
            "flatCount": 0,
            "totalCount": 150,
        }
        self._patch_resolve(monkeypatch, latest_db="2026-08-07", cached=[partial])
        dates, skip = ms._resolve_sentiment_sync_dates(request_date=date(2026, 8, 7), force=False)
        assert skip is None
        assert dates == [date(2026, 8, 7)]

    def test_zero_count_cached_today_resyncs(self, monkeypatch) -> None:
        zero = {"date": "2026-08-07", "totalCount": 0}
        self._patch_resolve(monkeypatch, latest_db="2026-08-07", cached=[zero])
        dates, skip = ms._resolve_sentiment_sync_dates(request_date=date(2026, 8, 7), force=False)
        assert skip is None and dates == [date(2026, 8, 7)]

    def test_healthy_cached_today_still_skips(self, monkeypatch) -> None:
        healthy = {
            "date": "2026-08-07",
            "upCount": 3000,
            "downCount": 1800,
            "flatCount": 100,
            "totalCount": 4900,
        }
        self._patch_resolve(monkeypatch, latest_db="2026-08-07", cached=[healthy])
        dates, skip = ms._resolve_sentiment_sync_dates(request_date=date(2026, 8, 7), force=False)
        assert dates == [] and skip is not None and skip["skipped"] is True
        assert skip["reason"] == "already_synced"

    def test_partial_target_on_non_trading_day_resyncs(self, monkeypatch) -> None:
        partial = {"date": "2026-08-07", "totalCount": 120}
        self._patch_resolve(
            monkeypatch,
            latest_db="2026-08-07",
            cached=[partial],
            is_trading=False,
        )
        dates, skip = ms._resolve_sentiment_sync_dates(request_date=date(2026, 8, 8), force=False)
        assert skip is None and dates == [date(2026, 8, 7)]

    def test_partial_latest_db_row_is_included_in_catchup(self, monkeypatch) -> None:
        partial = {"date": "2026-08-05", "totalCount": 80}
        self._patch_resolve(monkeypatch, latest_db="2026-08-05", cached=[partial])
        monkeypatch.setattr(
            ms,
            "get_open_dates",
            lambda **kw: [date(2026, 8, 6), date(2026, 8, 7)],
        )
        dates, skip = ms._resolve_sentiment_sync_dates(request_date=date(2026, 8, 7), force=False)
        assert skip is None
        assert dates == [date(2026, 8, 5), date(2026, 8, 6), date(2026, 8, 7)]

    def test_persist_does_not_overwrite_healthy_row_with_partial(self, monkeypatch) -> None:
        healthy = {
            "date": "2026-08-07",
            "upCount": 3000,
            "downCount": 1800,
            "flatCount": 100,
            "totalCount": 4900,
            "riskMode": "hot",
        }
        monkeypatch.setattr(
            ms,
            "compute_cn_sentiment_for_date",
            lambda d: {
                "date": d,
                "up": 0,
                "down": 0,
                "flat": 0,
                "ratio": 0.0,
                "marketTurnoverCny": 0.0,
                "marketVolume": 0.0,
                "premium": 0.0,
                "failedRate": 0.0,
                "riskMode": "caution",
                "rules": [],
                "raw": {},
            },
        )
        monkeypatch.setattr(ms, "list_days", lambda **kw: [healthy])
        upsert_calls: list[list] = []
        monkeypatch.setattr(ms, "upsert_daily_rows", lambda rows: upsert_calls.append(rows))

        out = ms._persist_sentiment_for_date("2026-08-07")
        assert out == healthy
        assert upsert_calls == []

    def test_persist_overwrites_with_healthy_or_existing_partial(self, monkeypatch) -> None:
        partial_existing = {"date": "2026-08-07", "totalCount": 100, "riskMode": "caution"}
        monkeypatch.setattr(
            ms,
            "compute_cn_sentiment_for_date",
            lambda d: {
                "date": d,
                "up": 3000,
                "down": 1800,
                "flat": 100,
                "ratio": 1.67,
                "marketTurnoverCny": 1.9e12,
                "marketVolume": 1e10,
                "premium": 0.6,
                "failedRate": 40.0,
                "riskMode": "hot",
                "rules": [],
                "raw": {},
            },
        )
        monkeypatch.setattr(ms, "list_days", lambda **kw: [partial_existing])
        upsert_calls: list[list] = []
        monkeypatch.setattr(ms, "upsert_daily_rows", lambda rows: upsert_calls.append(rows))
        ms._persist_sentiment_for_date("2026-08-07")
        assert len(upsert_calls) == 1
        assert upsert_calls[0][0]["total_count"] == 4900

    def test_sync_refreshes_partial_cached_row_without_force(self, monkeypatch) -> None:
        partial = {
            "date": "2026-08-07",
            "upCount": 100,
            "downCount": 50,
            "flatCount": 0,
            "totalCount": 150,
        }
        monkeypatch.setattr(ms, "last_open_date_on_or_before", lambda d: date(2026, 8, 7))
        monkeypatch.setattr(ms, "get_latest_date", lambda: "2026-08-07")
        monkeypatch.setattr(ms, "is_cn_trading_day", lambda d: True)
        monkeypatch.setattr(ms, "list_days", lambda **kw: [partial])
        synced: list[str] = []
        monkeypatch.setattr(
            ms,
            "_persist_sentiment_for_date",
            lambda d: synced.append(d) or {"date": d, "totalCount": 4900},
        )
        out = ms.sync_cn_sentiment(date_str="2026-08-07", force=False)
        assert synced == ["2026-08-07"]
        assert out["ok"] is True
