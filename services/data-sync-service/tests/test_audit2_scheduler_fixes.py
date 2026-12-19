"""Regression coverage for audit-2 scheduler / job-catalog fixes."""

from __future__ import annotations

from datetime import date, datetime
from types import SimpleNamespace
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

SH = ZoneInfo("Asia/Shanghai")


def _capture_records(monkeypatch: pytest.MonkeyPatch, module) -> list[dict]:
    records: list[dict] = []
    monkeypatch.setattr(
        module,
        "insert_record",
        lambda job_type, success, last_ts_code=None, error_message=None, **kw: records.append(
            {
                "job_type": job_type,
                "success": success,
                "last_ts_code": last_ts_code,
                "error_message": error_message,
            }
        ),
    )
    return records


# ---------------------------------------------------------------------------
# P1-5: HK daily sync race + partial failure status
# ---------------------------------------------------------------------------


def test_hk_daily_service_partial_failure_is_not_recorded_as_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from data_sync_service.service import hk_daily as hd

    monkeypatch.setattr(hd, "get_today_run", lambda job: None)
    monkeypatch.setattr(hd, "fetch_ts_codes_by_market", lambda market: ["00700.HK", "00941.HK"])
    monkeypatch.setattr(hd, "time", type("T", (), {"sleep": staticmethod(lambda s: None)}))
    calls = {"n": 0}

    def fallback(code: str) -> dict:
        calls["n"] += 1
        if calls["n"] == 1:
            return {"ok": True, "updated": 3, "source": "tencent"}
        raise RuntimeError("boom")

    monkeypatch.setattr(hd, "_sync_one_with_fallback", fallback)
    seen: list[dict] = []
    monkeypatch.setattr(hd, "insert_record", lambda **kw: seen.append(kw))

    out = hd.sync_hk_daily_full()

    assert out["failed_count"] == 1
    assert out["partial"] is True
    assert seen[-1]["success"] is False
    assert "partial" in (seen[-1]["error_message"] or "")


def test_hk_daily_job_partial_failure_records_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    from data_sync_service.scheduler import hk_daily_job as job

    captured: list[dict] = []
    monkeypatch.setattr(
        job,
        "run_guarded",
        lambda jid, fn, log=None: {
            "ok": True,
            "updated": 12,
            "skipped_count": 1,
            "failed_count": 2,
            "sources": {"tencent": 12},
        },
    )
    monkeypatch.setattr(
        job,
        "record_dict_result",
        lambda jid, result, ok_log=None, fail_log=None: captured.append(result),
    )
    catchup: list[int] = []
    monkeypatch.setattr(job, "_trigger_hk_catchup", lambda result: catchup.append(1))

    job.run()

    assert captured and captured[0]["ok"] is False
    assert "partial" in captured[0]["error"]
    assert catchup == [1]  # bars still landed → HK score/intake catch-up runs


def test_hk_catchup_refreshes_stale_scores_and_reruns_hk_intake(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from data_sync_service.scheduler import paper_s3_intake_job as s3_job
    from data_sync_service.scheduler import watchlist_automation_job as wa_job

    records = {
        "hk_daily_full": {"success": True, "sync_at": "2026-12-18T09:00:00+00:00"},
        "paper_s3_intake_HK": {"success": True},
    }
    coverage = {"count": 500, "latestRecordedAt": "2026-12-18T08:50:00+00:00"}
    monkeypatch.setattr(
        "data_sync_service.db.sync_job_record.get_today_run", lambda job: records.get(job)
    )
    monkeypatch.setattr(
        "data_sync_service.db.watchlist_automation.score_daily_coverage",
        lambda day, prefix: coverage,
    )
    refreshed: list[int] = []
    monkeypatch.setattr(
        "data_sync_service.service.watchlist_automation.refresh_hk_scores",
        lambda **kw: refreshed.append(1) or {"ok": True, "updated": 500},
    )
    intake: list[int] = []
    monkeypatch.setattr(
        s3_job,
        "run_hk",
        lambda **kw: intake.append(1) or {"ok": True, "ran": True, "markets": ["HK"]},
    )

    stale = wa_job.trigger_hk_catchup_if_needed()
    assert stale == {"needed": True, "scores_refreshed": True, "intake_ran": True}
    assert refreshed == [1] and intake == [1]

    coverage = {"count": 500, "latestRecordedAt": "2026-12-18T09:05:00+00:00"}
    refreshed.clear()
    intake.clear()
    fresh = wa_job.trigger_hk_catchup_if_needed()
    assert fresh == {"needed": False, "scores_refreshed": False, "intake_ran": False}
    assert refreshed == [] and intake == []

    coverage = {"count": 500, "latestRecordedAt": "2026-12-18T08:50:00+00:00"}
    stale2 = wa_job.trigger_hk_catchup_if_needed()
    assert stale2["scores_refreshed"] is True and intake == [1]


def test_hk_daily_job_triggers_catchup_when_bars_synced(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from data_sync_service.scheduler import hk_daily_job as job

    monkeypatch.setattr(
        job,
        "run_guarded",
        lambda jid, fn, log=None: {
            "ok": True,
            "updated": 8,
            "skipped_count": 0,
            "failed_count": 0,
            "sources": {"tencent": 8},
        },
    )
    monkeypatch.setattr(job, "record_dict_result", lambda *a, **k: None)
    called: list[int] = []
    monkeypatch.setattr(job, "_trigger_hk_catchup", lambda result: called.append(result["updated"]))
    job.run()
    assert called == [8]


def test_watchlist_retry_checks_hk_even_when_cn_applied(monkeypatch: pytest.MonkeyPatch) -> None:
    from data_sync_service.scheduler import watchlist_automation_job as wa_job
    from data_sync_service.scheduler import watchlist_retry_job as retry_job

    monkeypatch.setattr(retry_job, "_cstonight", lambda: "2026-12-18")
    monkeypatch.setattr("data_sync_service.db.trade_calendar.is_trading_day", lambda *a, **k: True)
    monkeypatch.setattr(
        "data_sync_service.db.watchlist_automation.automation_applied_on",
        lambda day: True,
    )
    monkeypatch.setattr(
        wa_job,
        "trigger_hk_catchup_if_needed",
        lambda **kw: {"needed": True, "scores_refreshed": True, "intake_ran": True},
    )
    monkeypatch.setattr(
        "data_sync_service.service.watchlist_automation.run_watchlist_automation",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("CN automation already applied")),
    )
    records = _capture_records(monkeypatch, retry_job)

    retry_job.run()

    assert len(records) == 1
    assert records[0]["success"] is True
    assert "HK catch-up" in (records[0]["error_message"] or "")


def test_paper_s3_intake_hk_only_does_not_touch_cn(monkeypatch: pytest.MonkeyPatch) -> None:
    from data_sync_service.scheduler import paper_s3_intake_job as s3_job

    monkeypatch.setattr(s3_job, "_today_iso_utc", lambda: "2026-12-18")
    monkeypatch.setattr(s3_job, "is_trading_day", lambda ex, d: True)
    monkeypatch.setattr(
        s3_job,
        "get_today_run",
        lambda job: {"success": True} if job in ("stock_close_sync", "close_sync") else None,
    )
    monkeypatch.setattr(
        "data_sync_service.db.watchlist_automation.automation_applied_on",
        lambda day: True,
    )
    calls: list[tuple[str, str]] = []
    monkeypatch.setattr(
        s3_job,
        "run_intake_s3",
        lambda **kw: calls.append((kw["trade_date"], kw["market"])) or {},
    )
    records = _capture_records(monkeypatch, s3_job)

    out = s3_job.run_hk()

    assert out["ran"] is True
    assert calls == [("2026-12-18", "HK")]
    assert [(r["job_type"], r["success"]) for r in records] == [("paper_s3_intake_HK", True)]


def test_paper_s3_intake_hk_catchup_not_ready_does_not_insert_failure(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from data_sync_service.scheduler import paper_s3_intake_job as s3_job

    monkeypatch.setattr(s3_job, "_today_iso_utc", lambda: "2026-12-18")
    monkeypatch.setattr(s3_job, "is_trading_day", lambda ex, d: True)
    monkeypatch.setattr(s3_job, "_close_sync_ready", lambda: False)
    monkeypatch.setattr(s3_job, "_watchlist_applied", lambda day: False)
    monkeypatch.setattr(
        s3_job,
        "run_intake_s3",
        lambda **kw: (_ for _ in ()).throw(AssertionError("must not run")),
    )
    records = _capture_records(monkeypatch, s3_job)
    out = s3_job.run_hk()
    assert out["ran"] is False
    assert records == []


# ---------------------------------------------------------------------------
# P1-6: EOD catch-up failed retry + missing post-close jobs + watchdog heal
# ---------------------------------------------------------------------------


def _patch_eod_env(monkeypatch: pytest.MonkeyPatch, now: datetime, today_runs: dict) -> None:
    from data_sync_service import scheduler as scheduler_pkg

    monkeypatch.setattr(scheduler_pkg, "_cst_now", lambda: now)
    monkeypatch.setattr("data_sync_service.db.trade_calendar.is_trading_day", lambda *a, **k: True)
    monkeypatch.setattr(
        "data_sync_service.service.trade_calendar_utils.last_open_date_on_or_before",
        lambda d, exchange="SSE": d,
    )
    monkeypatch.setattr(
        "data_sync_service.service.trade_calendar_utils.is_non_trading_day", lambda d: False
    )
    monkeypatch.setattr(
        scheduler_pkg, "_automation_applied_today", lambda day: bool(today_runs.get("_applied"))
    )
    monkeypatch.setattr(
        "data_sync_service.db.sync_job_record.get_today_run",
        lambda job: today_runs.get(job),
    )
    monkeypatch.setattr(
        "data_sync_service.db.sync_job_record.get_last_success",
        lambda job: {
            "success": True,
            "last_ts_code": "20261218",
            "sync_at": "2026-12-18T09:00:00+00:00",
        },
    )


def _stub_all_catchup_jobs(monkeypatch: pytest.MonkeyPatch) -> dict[str, list[int]]:
    from data_sync_service import scheduler as scheduler_pkg

    calls: dict[str, list[int]] = {}

    def _mk(name: str):
        def _run() -> None:
            calls.setdefault(name, []).append(1)

        return _run

    for attr, name in (
        ("etf_daily_job", "sleeve_etf_daily_sync"),
        ("paper_trading_update_job", "paper_trading_update"),
        ("daily_confirm_reconcile_job", "daily_confirm_reconcile"),
        ("factor_live_job", "factor_live_append"),
        ("factor_vault_job", "factor_vault_refresh"),
        ("sgap_decay_job", "sgap_decay_refresh"),
        ("strategy_alerts_job", "strategy_alerts_refresh"),
        ("cn_industry_post_close_job", "cn_industry_post_close_sync"),
        ("paper_backtest_mirror_job", "paper_backtest_mirror"),
        ("sleeve_paper_job", "sleeve_paper_auto"),
        ("bar_5min_job", "bar_5min_close"),
        ("regime_paper_job", "regime_paper_append"),
        ("watchlist_automation_job", "watchlist_automation"),
        ("paper_s3_intake_job", "paper_s3_intake"),
        ("close_sync_job", "close_sync"),
    ):
        monkeypatch.setattr(getattr(scheduler_pkg, attr), "run", _mk(name))
    return calls


def test_eod_catchup_retries_failed_runs(monkeypatch: pytest.MonkeyPatch) -> None:
    from data_sync_service import scheduler as scheduler_pkg

    now = datetime(2026, 12, 18, 19, 40, tzinfo=SH)
    runs = {job: {"success": True} for job in ("stock_close_sync",)}
    runs["cn_industry_post_close_sync"] = {"success": False}
    _patch_eod_env(monkeypatch, now, runs)
    calls = _stub_all_catchup_jobs(monkeypatch)

    scheduler_pkg.catchup_missed_eod_chain()

    assert calls.get("cn_industry_post_close_sync") == [1]


def test_eod_catchup_runs_missing_post_close_jobs(monkeypatch: pytest.MonkeyPatch) -> None:
    from data_sync_service import scheduler as scheduler_pkg

    now = datetime(2026, 12, 18, 20, 0, tzinfo=SH)
    runs = {"stock_close_sync": {"success": True}, "_applied": True}
    _patch_eod_env(monkeypatch, now, runs)
    calls = _stub_all_catchup_jobs(monkeypatch)

    scheduler_pkg.catchup_missed_eod_chain()

    for name in (
        "sleeve_etf_daily_sync",
        "paper_trading_update",
        "daily_confirm_reconcile",
        "factor_live_append",
        "factor_vault_refresh",
        "sgap_decay_refresh",
        "strategy_alerts_refresh",
    ):
        assert calls.get(name) == [1], name


def test_watchdog_self_heal_paper_update_records_success(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from data_sync_service.scheduler import paper_chain_watchdog_job as pcw

    monkeypatch.setattr(
        "data_sync_service.service.paper_trading.run_update",
        lambda today_iso: {"scanned": 1, "updated": 1, "closed": 0},
    )
    records = _capture_records(monkeypatch, pcw)
    assert pcw._self_heal("paper_trading_update", "2026-12-18") is True
    assert any(r["job_type"] == "paper_trading_update" and r["success"] is True for r in records)


# ---------------------------------------------------------------------------
# P1-7: close catch-up lock + early return on skipped
# ---------------------------------------------------------------------------


def test_close_catchup_skipped_returns_without_post_close(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from data_sync_service.scheduler import close_catchup_job as job

    monkeypatch.setattr(job, "get_today_run", lambda jt: None)
    monkeypatch.setattr(
        job,
        "sync_close",
        lambda exchange, force: {
            "ok": True,
            "skipped": True,
            "message": "too early; market close sync is available after 17:05 Asia/Shanghai",
        },
    )
    monkeypatch.setattr(
        job,
        "run_post_close_sync",
        lambda: (_ for _ in ()).throw(AssertionError("post_close must not run on skip")),
    )
    records = _capture_records(monkeypatch, job)
    job.run()
    assert records and records[0]["success"] is True


def test_close_catchup_skips_when_lock_held(monkeypatch: pytest.MonkeyPatch) -> None:
    from data_sync_service.scheduler import close_catchup_job as job
    from data_sync_service.scheduler import close_sync_job

    monkeypatch.setattr(
        job,
        "sync_close",
        lambda exchange, force: (_ for _ in ()).throw(AssertionError("lock not honored")),
    )
    monkeypatch.setattr(
        close_sync_job,
        "sync_close",
        lambda exchange, force: (_ for _ in ()).throw(AssertionError("lock not honored")),
    )
    assert job.CLOSE_SYNC_LOCK.acquire(blocking=False)
    try:
        job.run()
        close_sync_job.run()
    finally:
        job.CLOSE_SYNC_LOCK.release()


# ---------------------------------------------------------------------------
# P1-8: Harbor parking mirror freshness + trading-day gate
# ---------------------------------------------------------------------------


def test_sync_sleeve_etfs_all_empty_records_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    from data_sync_service.service import etf_daily as ed

    class _Pro:
        def fund_daily(self, **kw):
            return pd.DataFrame()

    monkeypatch.setattr(ed, "get_settings", lambda: SimpleNamespace(tushare_tokens=("k",)))
    monkeypatch.setattr(ed, "get_pool", lambda: SimpleNamespace(pro=lambda: _Pro()))
    monkeypatch.setattr(ed, "get_last_trade_date", lambda ts: date(2026, 8, 21))
    monkeypatch.setattr(ed, "_sync_end_date", lambda ts: "20260831")
    monkeypatch.setattr(ed, "time", type("T", (), {"sleep": staticmethod(lambda s: None)}))
    records = _capture_records(monkeypatch, ed)

    out = ed.sync_sleeve_etfs()

    assert out["ok"] is False and "empty" in out["error"]
    assert records and records[-1]["success"] is False
    assert "empty" in (records[-1]["error_message"] or "")


def test_sleeve_paper_job_skips_holiday_and_missing_bars(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from data_sync_service.scheduler import sleeve_paper_job as job

    monkeypatch.setattr(
        "data_sync_service.service.trade_calendar_utils.shanghai_today",
        lambda: date(2026, 12, 18),
    )
    applied: list[str] = []
    monkeypatch.setattr(
        job,
        "apply_sleeve_to_paper",
        lambda day: applied.append(day) or {},
    )
    records = _capture_records(monkeypatch, job)

    monkeypatch.setattr(job, "is_trading_day", lambda ex, d: False)
    job.run()
    assert applied == []
    assert records[-1]["success"] is True
    assert "not a trading day" in (records[-1]["error_message"] or "")

    monkeypatch.setattr(job, "is_trading_day", lambda ex, d: True)
    monkeypatch.setattr(
        "data_sync_service.service.multi_asset_sleeve.sleeve_etf_bars_landed",
        lambda day: False,
    )
    job.run()
    assert applied == []
    assert records[-1]["success"] is False
    assert "not landed" in (records[-1]["error_message"] or "")

    monkeypatch.setattr(
        "data_sync_service.service.multi_asset_sleeve.sleeve_etf_bars_landed",
        lambda day: True,
    )
    monkeypatch.setattr(
        "data_sync_service.service.daily_adjust.emit_trail_if_active", lambda day: None
    )
    monkeypatch.setattr(job, "_run_recon", lambda day: None)
    job.run()
    assert applied == ["2026-12-18"]
    assert records[-1]["success"] is True


# ---------------------------------------------------------------------------
# P1-9: satellite window force bypass
# ---------------------------------------------------------------------------


def test_satellite_force_bypasses_window_guard(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    from data_sync_service.scheduler import satellite_live_job as job
    from data_sync_service.service import satellite_live as sl

    monkeypatch.setattr(job, "_cst_now", lambda: datetime(2026, 9, 21, 20, 0, tzinfo=SH))
    monkeypatch.setattr("data_sync_service.db.trade_calendar.is_trading_day", lambda *a: True)
    monkeypatch.setattr(sl, "report_path", lambda: tmp_path / "panel.json")
    monkeypatch.setattr(job, "_emit_action", lambda panel: None)
    monkeypatch.setattr(sl, "persist_quotes", lambda *a, **k: 0)
    monkeypatch.setattr(
        sl,
        "build_live_panel",
        lambda day: {
            "tradeDate": day,
            "decisionAvailable": True,
            "coverage": 0.9,
            "gateOpen": False,
            "wouldFill": [],
            "gapCount": 1,
            "poolSize": 1,
            "breadth1430": 0.3,
        },
    )
    records = _capture_records(monkeypatch, job)

    out = job.run(force=True)

    assert out["ok"] is True and not out.get("skipped")
    assert records[0]["success"] is True


# ---------------------------------------------------------------------------
# P2-4: trading-day gates for intake and watchdog
# ---------------------------------------------------------------------------


def test_paper_s3_intake_skips_cleanly_on_sse_holiday(monkeypatch: pytest.MonkeyPatch) -> None:
    from data_sync_service.scheduler import paper_s3_intake_job as s3_job

    monkeypatch.setattr(s3_job, "_today_iso_utc", lambda: "2026-10-01")
    monkeypatch.setattr(s3_job, "is_trading_day", lambda ex, d: False)
    monkeypatch.setattr(
        s3_job,
        "run_intake_s3",
        lambda **kw: (_ for _ in ()).throw(AssertionError("must not run on holiday")),
    )
    records = _capture_records(monkeypatch, s3_job)

    s3_job.run()

    assert len(records) == 2
    assert all(r["success"] is True for r in records)
    assert all("not a trading day" in (r["error_message"] or "") for r in records)


def test_paper_s3_intake_skips_hk_on_hk_holiday(monkeypatch: pytest.MonkeyPatch) -> None:
    from data_sync_service.scheduler import paper_s3_intake_job as s3_job

    monkeypatch.setattr(s3_job, "_today_iso_utc", lambda: "2026-12-18")
    monkeypatch.setattr(
        s3_job,
        "is_trading_day",
        lambda ex, d: False if ex in ("HKEX", "HK") else True,
    )
    monkeypatch.setattr(
        s3_job,
        "get_today_run",
        lambda job: {"success": True} if job == "stock_close_sync" else None,
    )
    monkeypatch.setattr(
        "data_sync_service.db.watchlist_automation.automation_applied_on",
        lambda day: True,
    )
    calls: list[str] = []
    monkeypatch.setattr(s3_job, "run_intake_s3", lambda **kw: calls.append(kw["market"]) or {})
    records = _capture_records(monkeypatch, s3_job)

    s3_job.run()

    assert calls == ["CN"]
    hk_rows = [r for r in records if r["job_type"] == "paper_s3_intake_HK"]
    assert hk_rows and hk_rows[0]["success"] is True
    assert "not a trading day" in (hk_rows[0]["error_message"] or "")


def test_paper_chain_watchdog_skips_cleanly_on_holiday(monkeypatch: pytest.MonkeyPatch) -> None:
    from data_sync_service.scheduler import paper_chain_watchdog_job as pcw

    monkeypatch.setattr(pcw, "_today", lambda: "2026-10-01")
    monkeypatch.setattr(pcw, "is_trading_day", lambda ex, d: False)
    monkeypatch.setattr(
        pcw,
        "_run_ok",
        lambda job: (_ for _ in ()).throw(AssertionError("must not check chain on holiday")),
    )
    monkeypatch.setattr(
        "data_sync_service.db.webhook.emit_event",
        lambda *a, **k: (_ for _ in ()).throw(AssertionError("no holiday alert")),
    )
    records = _capture_records(monkeypatch, pcw)

    pcw.run()

    assert records and records[0]["success"] is True
    assert "not a trading day" in (records[0]["error_message"] or "")


# ---------------------------------------------------------------------------
# P2-5: startup pre-close cross-day self-heal reaches watchlist block
# ---------------------------------------------------------------------------


def test_startup_pre_close_uses_yesterday_for_close_ok(monkeypatch: pytest.MonkeyPatch) -> None:
    from data_sync_service import scheduler as scheduler_pkg

    now = datetime(2026, 12, 18, 10, 0, tzinfo=SH)
    monkeypatch.setattr(scheduler_pkg, "_cst_now", lambda: now)
    monkeypatch.setattr("data_sync_service.db.trade_calendar.is_trading_day", lambda *a, **k: True)
    monkeypatch.setattr(
        "data_sync_service.service.trade_calendar_utils.last_open_date_on_or_before",
        lambda d, exchange="SSE": d,
    )
    monkeypatch.setattr(
        "data_sync_service.service.trade_calendar_utils.is_non_trading_day", lambda d: False
    )
    monkeypatch.setattr(
        "data_sync_service.db.sync_job_record.get_today_run",
        lambda job: None,
    )

    def fake_last_success(job: str):
        if job == "stock_close_sync":
            # Last successful close is yesterday's open (2026-12-17).
            return {"success": True, "last_ts_code": "20261217"}
        return None

    monkeypatch.setattr("data_sync_service.db.sync_job_record.get_last_success", fake_last_success)
    monkeypatch.setattr(scheduler_pkg, "_automation_applied_today", lambda day: True)
    called: list[str] = []
    for attr, name in (
        ("close_sync_job", "close_sync"),
        ("watchlist_automation_job", "watchlist_automation"),
        ("cn_industry_post_close_job", "cn_industry"),
        ("paper_s3_intake_job", "paper_s3_intake"),
        ("sleeve_paper_job", "sleeve_paper"),
        ("paper_trading_update_job", "paper_trading_update"),
        ("daily_confirm_reconcile_job", "daily_confirm_reconcile"),
        ("factor_live_job", "factor_live"),
        ("factor_vault_job", "factor_vault"),
        ("sgap_decay_job", "sgap_decay"),
        ("strategy_alerts_job", "strategy_alerts"),
        ("etf_daily_job", "etf_daily"),
        ("paper_backtest_mirror_job", "paper_backtest_mirror"),
        ("bar_5min_job", "bar_5min"),
        ("regime_paper_job", "regime_paper"),
    ):
        monkeypatch.setattr(
            getattr(scheduler_pkg, attr), "run", lambda name=name: called.append(name)
        )

    scheduler_pkg.catchup_missed_eod_chain()

    assert "close_sync" not in called
    assert called.count("watchlist_automation") == 1
    assert called.count("cn_industry") == 1


# ---------------------------------------------------------------------------
# P2-6: job catalog alignment
# ---------------------------------------------------------------------------


def test_sync_job_catalog_includes_canonical_catchup_and_paper_jobs() -> None:
    from data_sync_service.api.sync_routes import SYNC_JOB_TYPES

    assert "close_sync_catchup" in SYNC_JOB_TYPES
    assert "stock_close_catchup" not in SYNC_JOB_TYPES
    for job in (
        "paper_trading_update",
        "paper_trading_intake",
        "paper_s3_intake_CN",
        "paper_s3_intake_HK",
        "backtest_paper_recon",
    ):
        assert job in SYNC_JOB_TYPES


def test_watchdog_self_heal_clears_paper_update_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from data_sync_service.scheduler import paper_chain_watchdog_job as pcw

    state = {
        "watchlist_automation": {"success": True},
        "paper_s3_intake_CN": {"success": True},
        "paper_s3_intake_HK": {"success": True},
        "stock_close_sync": {"success": True},
        "paper_trading_update": None,
    }
    monkeypatch.setattr(pcw, "_today", lambda: "2026-12-18")
    monkeypatch.setattr(pcw, "is_trading_day", lambda ex, d: True)
    monkeypatch.setattr(pcw, "get_today_run", lambda job: state.get(job))
    monkeypatch.setattr(
        "data_sync_service.db.watchlist_automation.automation_applied_on",
        lambda day: True,
    )
    monkeypatch.setattr(
        "data_sync_service.service.paper_trading.run_update",
        lambda today_iso: {"scanned": 0, "updated": 0, "closed": 0},
    )
    monkeypatch.setattr("data_sync_service.db.webhook.emit_event", lambda *a, **k: True)
    records: list[tuple] = []

    def fake_insert(job_type, success, last_ts_code=None, error_message=None, **kw):
        records.append((job_type, success, last_ts_code, error_message))
        if job_type == "paper_trading_update" and success:
            state["paper_trading_update"] = {"success": True}

    monkeypatch.setattr(pcw, "insert_record", fake_insert)

    pcw.run()

    assert any(r[0] == "paper_trading_update" and r[1] is True for r in records)
    assert records[-1][0] == "paper_chain_watchdog" and records[-1][1] is True
    assert not any("still missing" in str(r[3]) for r in records)
