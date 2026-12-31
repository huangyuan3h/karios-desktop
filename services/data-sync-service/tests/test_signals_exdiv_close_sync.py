"""Regressions: Harbor parking pick, ex-div stoploss, close-sync readiness, observation ETFs."""

from __future__ import annotations

from datetime import date, datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

from data_sync_service.scheduler import close_sync_job, etf_daily_job
from data_sync_service.scheduler import paper_s3_intake_job as s3_job
from data_sync_service.scheduler import paper_trading_update_job as paper_job
from data_sync_service.service import close_sync as cs
from data_sync_service.service import etf_daily as ed
from data_sync_service.service import multi_asset_sleeve as mas
from data_sync_service.service import trendok as tk


def _patch_sleeve(
    monkeypatch: pytest.MonkeyPatch, pick: dict | None, *, held_mom: float = -1.0
) -> None:
    monkeypatch.setattr(mas, "_pick", lambda **kw: pick)
    monkeypatch.setattr(mas, "_etf_trail_exit", lambda held, day: None)
    monkeypatch.setattr(mas, "_held_leg_mom", lambda ts, day: held_mom)
    monkeypatch.setattr(mas, "intraday_trail_watch_for_day", lambda held, day: None)


def _cn_block() -> dict:
    return {
        "regime": "Strong",
        "panicCooldown": {"active": False},
        "circuitBlocked": False,
        "s3Candidates": [],
    }


# ---------------------------------------------------------------------------
# Fix 1: Harbor parking leg selection
# ---------------------------------------------------------------------------


def test_m30_book_picks_harbor_511260_not_b3_gold_first(monkeypatch: pytest.MonkeyPatch) -> None:
    """Yuan M30 book: 518880 2.29% listed before Harbor 511260 92.65% must HOLD 511260."""
    pick = {
        "key": "BOND10",
        "ts": "511260.SH",
        "symbol": "ETF:511260",
        "name": "十年国债",
        "mom60": 1.2,
        "above_ma200": True,
    }
    _patch_sleeve(monkeypatch, pick)
    holdings = [
        {"symbol": "ETF:518880", "ts_code": "518880.SH", "positionPct": 2.29},
        {"symbol": "CN:600000", "ts_code": "600000.SH", "positionPct": 5.06},
        {"symbol": "ETF:511260", "ts_code": "511260.SH", "positionPct": 92.65},
        {"symbol": "ETF:513100", "ts_code": "513100.SH", "positionPct": 0.0},
    ]
    out = mas.build_multi_asset_sleeve(
        day="2026-12-29", cn_block=_cn_block(), holdings_override=holdings
    )
    assert out["action"] == "HOLD"
    assert out["holding"] is True
    assert "511260" in str(out.get("message") or "")
    assert out.get("action") != "ROTATE"


def test_explicit_b3_leg_is_skipped_even_if_listed_first(monkeypatch: pytest.MonkeyPatch) -> None:
    pick = {
        "key": "BOND10",
        "ts": "511260.SH",
        "symbol": "ETF:511260",
        "name": "十年国债",
        "mom60": 1.2,
        "above_ma200": True,
    }
    _patch_sleeve(monkeypatch, pick)
    holdings = [
        {
            "symbol": "ETF:518880",
            "ts_code": "518880.SH",
            "positionPct": 40.0,
            "leg": "b3",
        },
        {"symbol": "ETF:511260", "ts_code": "511260.SH", "positionPct": 50.0},
    ]
    out = mas.build_multi_asset_sleeve(
        day="2026-12-29", cn_block=_cn_block(), holdings_override=holdings
    )
    assert out["action"] == "HOLD"
    assert "511260" in str(out.get("message") or "")


def test_genuine_rotation_of_primary_harbor_leg_still_rotates(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pick = {
        "key": "BOND10",
        "ts": "511260.SH",
        "symbol": "ETF:511260",
        "name": "十年国债",
        "mom60": 8.0,
        "above_ma200": True,
    }
    _patch_sleeve(monkeypatch, pick, held_mom=-0.05)
    holdings = [
        {"symbol": "ETF:518880", "ts_code": "518880.SH", "positionPct": 90.0},
    ]
    out = mas.build_multi_asset_sleeve(
        day="2026-12-29", cn_block=_cn_block(), holdings_override=holdings
    )
    assert out["action"] == "ROTATE"
    assert out["symbol"] == "ETF:518880"
    assert "511260" in str(out.get("message") or "")


def test_zero_position_registry_row_does_not_shadow_primary(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pick = {
        "key": "OIL",
        "ts": "513350.SH",
        "symbol": "ETF:513350",
        "name": "油气",
        "mom60": 5.0,
        "above_ma200": True,
    }
    _patch_sleeve(monkeypatch, pick)
    holdings = [
        {"symbol": "ETF:513110", "ts_code": "513110.SH", "positionPct": 0.0},
        {"symbol": "ETF:513350", "ts_code": "513350.SH", "positionPct": 63.5},
    ]
    out = mas.build_multi_asset_sleeve(
        day="2026-11-03", cn_block=_cn_block(), holdings_override=holdings
    )
    assert out["action"] == "HOLD"
    assert "513350" in str(out.get("message") or "")


# ---------------------------------------------------------------------------
# Fix 2: ex-dividend stored stoploss adjustment
# ---------------------------------------------------------------------------


def _exdiv_bars() -> list[dict]:
    return [
        {
            "trade_date": "2026-12-21",
            "date": "2026-12-21",
            "close": 136.784,
            "pre_close": 136.700,
        },
        {
            "trade_date": "2026-12-22",
            "date": "2026-12-22",
            "close": 134.905,
            "pre_close": 134.746,
        },
    ]


def test_adjust_stored_stoploss_scales_511260_exdiv() -> None:
    stored = 136.380874
    adjusted, flag = tk._adjust_stored_stoploss_for_corporate_actions(
        stored, "2026-12-21", _exdiv_bars()
    )
    expected = round(stored * (134.746 / 136.784), 6)
    assert flag is True
    assert adjusted == expected
    assert adjusted == pytest.approx(134.35, abs=0.02)
    # Scaled stop sits below the ex-div close — no false HARD_STOP_HIT.
    assert 134.905 > adjusted


def test_adjust_stored_stoploss_ignores_normal_session() -> None:
    bars = [
        {"trade_date": "2026-12-21", "close": 136.784, "pre_close": 136.500},
        {"trade_date": "2026-12-22", "close": 134.700, "pre_close": 136.784},
    ]
    adjusted, flag = tk._adjust_stored_stoploss_for_corporate_actions(
        136.380874, "2026-12-21", bars
    )
    assert flag is False
    assert adjusted == 136.380874
    # Genuine drop through the unadjusted stop is still a HARD_STOP_HIT.
    assert 134.700 < adjusted


def test_exdiv_resolve_persists_and_does_not_double_adjust() -> None:
    bars = _exdiv_bars()
    store = {
        "511260.SH": {
            "stop_loss_price": 136.380874,
            "as_of_date": "2026-12-21",
        }
    }
    upserts: list[dict] = []

    def fake_get(codes):
        return {c: dict(store[c]) for c in codes if c in store}

    def fake_upsert(rows):
        upserts.extend(rows)
        for row in rows:
            store[row["ts_code"]] = {
                "stop_loss_price": row["stop_loss_price"],
                "as_of_date": row["as_of_date"],
            }
        return len(rows)

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(tk, "get_stoploss_batch", fake_get)
        mp.setattr(tk, "upsert_stoploss_batch", fake_upsert)
        first, used = tk._resolve_effective_stoploss(
            "511260.SH", 130.0, "2026-12-22", None, bars=bars
        )
        second, used2 = tk._resolve_effective_stoploss(
            "511260.SH", 130.0, "2026-12-22", None, bars=bars
        )

    expected = round(136.380874 * (134.746 / 136.784), 6)
    assert first == expected
    assert used is True
    assert upserts[0]["stop_loss_price"] == expected
    assert upserts[0]["as_of_date"] == "2026-12-22"
    assert second == expected
    assert used2 is True
    assert second == first


def test_normal_drop_keeps_stored_stop_and_hits() -> None:
    bars = [
        {"trade_date": "2026-12-21", "close": 136.784, "pre_close": 136.500},
        {"trade_date": "2026-12-22", "close": 134.700, "pre_close": 136.784},
    ]
    store = {"511260.SH": {"stop_loss_price": 136.380874, "as_of_date": "2026-12-21"}}

    with pytest.MonkeyPatch.context() as mp:
        mp.setattr(tk, "get_stoploss_batch", lambda codes: store)
        mp.setattr(tk, "upsert_stoploss_batch", lambda rows: len(rows))
        effective, used = tk._resolve_effective_stoploss(
            "511260.SH", 130.0, "2026-12-22", None, bars=bars
        )

    assert used is True
    assert effective == 136.380874
    assert 134.700 < effective  # HARD_STOP_HIT


# ---------------------------------------------------------------------------
# Fix 3: close_sync readiness
# ---------------------------------------------------------------------------


def test_is_close_sync_record_ready_rejects_prior_day_marker() -> None:
    assert cs.is_close_sync_record_ready(None, "2026-12-29") is False
    assert cs.is_close_sync_record_ready({"success": False}, "2026-12-29") is False
    stale = {"success": True, "last_ts_code": "20261228"}
    assert cs.is_close_sync_record_ready(stale, "2026-12-29") is False
    assert cs.is_close_sync_record_ready(stale, date(2026, 12, 29)) is False
    ready = {"success": True, "last_ts_code": "20261229"}
    assert cs.is_close_sync_record_ready(ready, "2026-12-29") is True
    # Legacy mocks without a date marker stay ready on success alone.
    assert cs.is_close_sync_record_ready({"success": True}, "2026-12-29") is True


def test_paper_jobs_close_sync_ready_is_date_aware(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(paper_job, "shanghai_today", lambda: date(2026, 12, 29))
    monkeypatch.setattr(s3_job, "shanghai_today", lambda: date(2026, 12, 29))

    monkeypatch.setattr(
        paper_job,
        "get_today_run",
        lambda alias: {"success": True, "last_ts_code": "20261228"},
    )
    monkeypatch.setattr(
        s3_job,
        "get_today_run",
        lambda alias: {"success": True, "last_ts_code": "20261228"},
    )
    assert paper_job._close_sync_ready() is False
    assert s3_job._close_sync_ready() is False

    monkeypatch.setattr(
        paper_job,
        "get_today_run",
        lambda alias: {"success": True, "last_ts_code": "20261229"},
    )
    monkeypatch.setattr(
        s3_job,
        "get_today_run",
        lambda alias: {"success": True, "last_ts_code": "20261229"},
    )
    assert paper_job._close_sync_ready() is True
    assert s3_job._close_sync_ready() is True


def _run_close_sync_job(monkeypatch: pytest.MonkeyPatch, result: dict) -> list[str]:
    recorded: list[str] = []
    monkeypatch.setattr(close_sync_job, "sync_close", lambda exchange, force: result)
    monkeypatch.setattr(close_sync_job, "run_post_close_sync", lambda: {})
    monkeypatch.setattr(close_sync_job, "record_success", lambda *a, **k: recorded.append("ok"))
    monkeypatch.setattr(close_sync_job, "record_failure", lambda *a, **k: recorded.append("fail"))
    monkeypatch.setattr(close_sync_job, "run_post_close_catchup", lambda **k: None)
    close_sync_job.run()
    return recorded


def test_close_sync_job_partial_does_not_record_success(monkeypatch: pytest.MonkeyPatch) -> None:
    recorded = _run_close_sync_job(
        monkeypatch,
        {
            "ok": True,
            "partial": True,
            "message": "pre-close catchup: synced until yesterday; will sync today after close",
            "trade_dates": ["2026-12-28"],
        },
    )
    assert recorded == []


def test_close_sync_job_too_early_skip_does_not_record_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorded = _run_close_sync_job(
        monkeypatch,
        {
            "ok": True,
            "skipped": True,
            "message": "too early; market close sync is available after 17:05 Asia/Shanghai",
        },
    )
    assert recorded == []


def test_close_sync_job_insufficient_skip_does_not_record_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    recorded = _run_close_sync_job(
        monkeypatch,
        {
            "ok": True,
            "skipped": True,
            "message": "already up to date",
            "meta": {"sufficient": False, "endDateDailyRows": 10},
        },
    )
    assert recorded == []


def test_close_sync_job_full_land_records_success(monkeypatch: pytest.MonkeyPatch) -> None:
    recorded = _run_close_sync_job(
        monkeypatch,
        {
            "ok": True,
            "updated_daily_rows": 5000,
            "updated_adj_factor_rows": 5000,
            "trade_dates": ["2026-12-29"],
        },
    )
    assert recorded == ["ok"]


def test_sync_close_does_not_skip_when_marker_is_prior_day(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    synced: list[str] = []
    monkeypatch.setattr(cs, "_cn_today", lambda: date(2026, 12, 29))
    monkeypatch.setattr(
        cs,
        "_cn_now",
        lambda: datetime(2026, 12, 29, 18, 0, tzinfo=ZoneInfo("Asia/Shanghai")),
    )
    monkeypatch.setattr(
        cs,
        "get_today_run",
        lambda _jt: {"success": True, "last_ts_code": "20261228"},
    )
    monkeypatch.setattr(cs, "is_trading_day", lambda exchange, d: True)
    monkeypatch.setattr(
        cs,
        "get_last_success",
        lambda _jt: {"last_ts_code": "20261228", "sync_at": "2026-12-28T10:00:00+08:00"},
    )
    monkeypatch.setattr(cs, "count_rows_for_trade_date", lambda _d: 5000)
    monkeypatch.setattr(cs, "get_open_dates", lambda **_: [date(2026, 12, 29)])
    monkeypatch.setattr(cs, "get_settings", lambda: type("S", (), {"tushare_tokens": ("k",)})())
    monkeypatch.setattr(cs, "get_pool", lambda: SimpleNamespace(pro=lambda: object()))
    monkeypatch.setattr(cs, "_fetch_paged_daily", lambda pro, td: synced.append(td) or 100)
    monkeypatch.setattr(cs, "_fetch_paged_adj_factor", lambda pro, td: 50)
    monkeypatch.setattr(cs, "insert_record", lambda *a, **k: None)
    from data_sync_service.service import cn_extra_sync as extra

    monkeypatch.setattr(extra, "sync_margin_detail_for_dates", lambda dates: {"ok": True})
    monkeypatch.setattr(extra, "sync_moneyflow_for_dates", lambda dates: {"ok": True})
    monkeypatch.setattr(extra, "sync_hk_hold_for_dates", lambda dates: {"ok": True})
    monkeypatch.setattr(extra, "sync_financial_for_range", lambda s, e: {"ok": True})
    monkeypatch.setattr(extra, "sync_holder_for_range", lambda s, e: {"ok": True})

    out = cs.sync_close(force=False)
    assert out.get("skipped") is not True
    assert out["ok"] is True
    assert synced == ["20261229"]


def test_sync_close_still_skips_when_marker_covers_today(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(cs, "_cn_today", lambda: date(2026, 12, 29))
    monkeypatch.setattr(
        cs,
        "_cn_now",
        lambda: datetime(2026, 12, 29, 18, 0, tzinfo=ZoneInfo("Asia/Shanghai")),
    )
    monkeypatch.setattr(
        cs,
        "get_today_run",
        lambda _jt: {"success": True, "last_ts_code": "20261229"},
    )
    monkeypatch.setattr(cs, "is_trading_day", lambda exchange, d: True)
    out = cs.sync_close(force=False)
    assert out["ok"] is True
    assert out.get("skipped") is True
    assert "already synced" in out.get("message", "")


# ---------------------------------------------------------------------------
# Fix 4: observation ETF daily freshness
# ---------------------------------------------------------------------------


def test_observation_etf_codes_cover_eight_names() -> None:
    expected = [
        "512010.SH",
        "512170.SH",
        "512690.SH",
        "159928.SZ",
        "510880.SH",
        "515080.SH",
        "512800.SH",
        "515170.SH",
    ]
    assert ed.OBSERVATION_ETF_TS_CODES == expected
    assert ed.SLEEVE_ETF_TS_CODES == [
        "518880.SH",
        "513350.SH",
        "513110.SH",
        "513100.SH",
        "511260.SH",
    ]


def test_sync_observation_etfs_fetches_all_eight(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []

    class _Pro:
        def fund_daily(self, **kw) -> pd.DataFrame:
            calls.append(kw["ts_code"])
            return pd.DataFrame(
                {"ts_code": [kw["ts_code"]], "trade_date": ["20261229"], "close": [1.0]}
            )

    class _Settings:
        tushare_tokens = ("TEST_KEY",)

    monkeypatch.setattr(ed, "get_settings", lambda: _Settings())
    monkeypatch.setattr(ed, "get_pool", lambda: SimpleNamespace(pro=lambda: _Pro()))
    monkeypatch.setattr(ed, "get_last_trade_date", lambda ts: date(2026, 12, 1))
    monkeypatch.setattr(ed, "_sync_end_date", lambda ts: "20261229")
    monkeypatch.setattr(ed, "upsert_from_dataframe", lambda df: len(df))
    monkeypatch.setattr(ed, "insert_record", lambda **kw: None)
    monkeypatch.setattr(ed, "time", type("t", (), {"sleep": staticmethod(lambda s: None)}))

    out = ed.sync_observation_etfs()
    assert out["ok"] is True
    assert out["updated"] == 8
    assert calls == ed.OBSERVATION_ETF_TS_CODES


def test_etf_daily_job_runs_observation_best_effort(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []
    monkeypatch.setattr(
        etf_daily_job,
        "sync_sleeve_etfs",
        lambda: seen.append("sleeve") or {"ok": True, "updated": 5},
    )
    monkeypatch.setattr(
        etf_daily_job,
        "sync_observation_etfs",
        lambda: seen.append("obs") or {"ok": True, "updated": 8},
    )
    monkeypatch.setattr(etf_daily_job, "record_dict_result", lambda *a, **k: None)
    monkeypatch.setattr(
        "data_sync_service.scheduler._job_guard.insert_record", lambda *a, **k: None
    )
    etf_daily_job.run()
    assert seen == ["sleeve", "obs"]
