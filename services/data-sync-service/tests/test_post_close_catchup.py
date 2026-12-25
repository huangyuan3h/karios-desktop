"""FIX 3: idempotent post-close downstream catch-up after delayed close_sync."""

from __future__ import annotations

from typing import Any

import pytest

from data_sync_service.scheduler import close_catchup_job as catchup_job
from data_sync_service.scheduler import close_sync_job as sync_job
from data_sync_service.scheduler import post_close_catchup as pcc


def _patch_runners(monkeypatch: pytest.MonkeyPatch, calls: list[str]) -> None:
    from data_sync_service.scheduler import (
        bar_5min_job,
        paper_s3_intake_job,
        paper_trading_update_job,
        watchlist_automation_job,
    )

    def mk(name: str):
        def _run() -> None:
            calls.append(name)

        return _run

    monkeypatch.setattr(watchlist_automation_job, "run", mk("watchlist_automation"))
    monkeypatch.setattr(paper_s3_intake_job, "run", mk("paper_s3_intake"))
    monkeypatch.setattr(paper_trading_update_job, "run", mk("paper_trading_update"))
    monkeypatch.setattr(bar_5min_job, "run", mk("bar_5min_close"))


def _patch_brief_cache(monkeypatch: pytest.MonkeyPatch) -> tuple[list[str], list[str]]:
    invalidated: list[str] = []
    warmed: list[str] = []
    monkeypatch.setattr(
        "data_sync_service.service.agent_brief.invalidate_judgment_brief_cache",
        lambda reason="": invalidated.append(reason),
    )
    monkeypatch.setattr(
        "data_sync_service.api.backtest_routes.warm_default_timelines_async",
        lambda **kw: warmed.append(str(kw.get("reason") or "")),
    )
    return invalidated, warmed


def _patch_sentiment(monkeypatch: pytest.MonkeyPatch, calls: list[str]) -> None:
    monkeypatch.setattr(pcc, "_today_iso", lambda: "2026-12-18")
    monkeypatch.setattr(
        pcc,
        "sync_cn_sentiment",
        lambda *, date_str, force=False: (
            calls.append(f"sentiment:{date_str}:{force}") or {"ok": True, "asOfDate": date_str}
        ),
    )


def test_catchup_runs_missing_jobs_and_sentiment(monkeypatch) -> None:
    calls: list[str] = []
    _patch_runners(monkeypatch, calls)
    _patch_sentiment(monkeypatch, calls)
    out = pcc.run_post_close_catchup(is_done=lambda job: False)
    assert out["ok"] is True
    assert calls == [
        "sentiment:2026-12-18:False",
        "watchlist_automation",
        "paper_s3_intake",
        "paper_trading_update",
        "bar_5min_close",
    ]
    assert out["ran"] == [
        "market_sentiment",
        "watchlist_automation",
        "paper_s3_intake",
        "paper_trading_update",
        "bar_5min_close",
    ]


def test_catchup_skips_already_succeeded_jobs(monkeypatch) -> None:
    calls: list[str] = []
    _patch_runners(monkeypatch, calls)
    _patch_sentiment(monkeypatch, calls)
    done = {"watchlist_automation", "paper_trading_update", "bar_5min_close"}
    out = pcc.run_post_close_catchup(is_done=lambda job: job in done)
    assert calls == ["sentiment:2026-12-18:False", "paper_s3_intake"]
    assert set(out["skipped"]) == done
    assert out["missed"] == ["paper_s3_intake"]


def test_catchup_paper_s3_done_when_both_markets_succeeded(monkeypatch) -> None:
    calls: list[str] = []
    _patch_runners(monkeypatch, calls)
    _patch_sentiment(monkeypatch, calls)
    done = {
        "watchlist_automation",
        "paper_s3_intake_CN",
        "paper_s3_intake_HK",
        "paper_trading_update",
        "bar_5min_close",
    }
    out = pcc.run_post_close_catchup(is_done=lambda job: job in done)
    assert calls == []
    assert out["ran"] == []
    assert "paper_s3_intake" in out["skipped"]


def test_catchup_all_done_is_noop(monkeypatch) -> None:
    calls: list[str] = []
    _patch_runners(monkeypatch, calls)
    _patch_sentiment(monkeypatch, calls)
    out = pcc.run_post_close_catchup(is_done=lambda job: True)
    assert calls == []
    assert out["ran"] == []
    assert out["ok"] is True


def test_catchup_isolates_single_job_error(monkeypatch) -> None:
    calls: list[str] = []
    _patch_runners(monkeypatch, calls)
    _patch_sentiment(monkeypatch, calls)
    monkeypatch.setattr(
        pcc,
        "_run_watchlist_automation",
        lambda: (_ for _ in ()).throw(RuntimeError("watchlist boom")),
    )
    out = pcc.run_post_close_catchup(is_done=lambda job: False)
    assert "watchlist_automation" in out["errors"]
    # Remaining jobs still ran despite the earlier failure.
    assert calls == [
        "sentiment:2026-12-18:False",
        "paper_s3_intake",
        "paper_trading_update",
        "bar_5min_close",
    ]
    assert out["ok"] is False


def test_catchup_isolates_sentiment_error(monkeypatch) -> None:
    calls: list[str] = []
    _patch_runners(monkeypatch, calls)
    monkeypatch.setattr(pcc, "_today_iso", lambda: "2026-12-18")
    monkeypatch.setattr(
        pcc,
        "sync_cn_sentiment",
        lambda **kw: (_ for _ in ()).throw(RuntimeError("sentiment boom")),
    )
    out = pcc.run_post_close_catchup(is_done=lambda job: False)
    assert "market_sentiment" in out["errors"]
    assert calls == [
        "watchlist_automation",
        "paper_s3_intake",
        "paper_trading_update",
        "bar_5min_close",
    ]


def test_catchup_lock_prevents_overlap(monkeypatch) -> None:
    calls: list[str] = []
    _patch_runners(monkeypatch, calls)
    _patch_sentiment(monkeypatch, calls)
    assert pcc.DOWNSTREAM_CATCHUP_LOCK.acquire(blocking=False)
    try:
        out = pcc.run_post_close_catchup(is_done=lambda job: False)
    finally:
        pcc.DOWNSTREAM_CATCHUP_LOCK.release()
    assert out["skipped"] is True
    assert out["reason"] == "lock_busy"
    assert calls == []


def test_status_store_unavailable_skips_everything(monkeypatch) -> None:
    calls: list[str] = []
    _patch_runners(monkeypatch, calls)
    _patch_sentiment(monkeypatch, calls)

    def boom(job: str) -> bool:
        raise RuntimeError("db down")

    out = pcc.run_post_close_catchup(is_done=boom)
    assert out["skipped"] is True and out["reason"] == "status_unavailable"
    assert calls == []


def test_close_sync_job_triggers_downstream_catchup(monkeypatch) -> None:
    calls: list[str] = []
    _patch_runners(monkeypatch, calls)
    _patch_sentiment(monkeypatch, calls)
    _patch_brief_cache(monkeypatch)
    monkeypatch.setattr(
        sync_job,
        "sync_close",
        lambda exchange, force: {
            "ok": True,
            "updated_daily_rows": 100,
            "updated_adj_factor_rows": 5,
            "trade_dates": ["2026-12-18"],
        },
    )
    monkeypatch.setattr(sync_job, "run_post_close_sync", lambda: {})
    monkeypatch.setattr(sync_job, "record_success", lambda *a, **k: None)
    monkeypatch.setattr(sync_job, "record_failure", lambda *a, **k: None)
    # Only watchlist already succeeded today; the rest should run.
    monkeypatch.setattr(
        sync_job,
        "get_today_run",
        lambda job: {"success": True} if job == "watchlist_automation" else None,
    )

    sync_job.run()

    assert calls == [
        "sentiment:2026-12-18:False",
        "paper_s3_intake",
        "paper_trading_update",
        "bar_5min_close",
    ]


def test_close_sync_job_skipped_does_not_trigger_catchup(monkeypatch) -> None:
    calls: list[str] = []
    _patch_runners(monkeypatch, calls)
    _patch_sentiment(monkeypatch, calls)
    _patch_brief_cache(monkeypatch)
    monkeypatch.setattr(
        sync_job, "sync_close", lambda exchange, force: {"ok": True, "skipped": True}
    )
    monkeypatch.setattr(sync_job, "run_post_close_sync", lambda: {})
    monkeypatch.setattr(sync_job, "record_success", lambda *a, **k: None)
    monkeypatch.setattr(sync_job, "record_failure", lambda *a, **k: None)
    monkeypatch.setattr(sync_job, "get_today_run", lambda job: None)
    sync_job.run()
    assert calls == []


def test_close_sync_job_respects_downstream_lock(monkeypatch) -> None:
    calls: list[str] = []
    _patch_runners(monkeypatch, calls)
    _patch_sentiment(monkeypatch, calls)
    _patch_brief_cache(monkeypatch)
    monkeypatch.setattr(
        sync_job,
        "sync_close",
        lambda exchange, force: {"ok": True, "updated_daily_rows": 1, "trade_dates": []},
    )
    monkeypatch.setattr(sync_job, "run_post_close_sync", lambda: {})
    monkeypatch.setattr(sync_job, "record_success", lambda *a, **k: None)
    monkeypatch.setattr(sync_job, "record_failure", lambda *a, **k: None)
    monkeypatch.setattr(sync_job, "get_today_run", lambda job: None)
    assert pcc.DOWNSTREAM_CATCHUP_LOCK.acquire(blocking=False)
    try:
        sync_job.run()
    finally:
        pcc.DOWNSTREAM_CATCHUP_LOCK.release()
    assert calls == []


def test_close_catchup_job_success_triggers_downstream_and_brief_cache(monkeypatch) -> None:
    calls: list[str] = []
    _patch_runners(monkeypatch, calls)
    _patch_sentiment(monkeypatch, calls)
    invalidated, warmed = _patch_brief_cache(monkeypatch)
    monkeypatch.setattr(catchup_job, "get_today_run", lambda job: None)
    monkeypatch.setattr(
        catchup_job,
        "sync_close",
        lambda exchange, force: {
            "ok": True,
            "updated_daily_rows": 10,
            "updated_adj_factor_rows": 2,
            "trade_dates": ["2026-12-18"],
        },
    )
    monkeypatch.setattr(catchup_job, "run_post_close_sync", lambda: {"ok": True})
    monkeypatch.setattr(catchup_job, "insert_record", lambda *a, **k: None)

    catchup_job.run()

    assert calls == [
        "sentiment:2026-12-18:False",
        "watchlist_automation",
        "paper_s3_intake",
        "paper_trading_update",
        "bar_5min_close",
    ]
    assert invalidated == ["close_sync_catchup"]
    assert warmed == ["close_sync_catchup"]


def test_close_catchup_job_close_already_done_heals_missing_downstream(monkeypatch) -> None:
    calls: list[str] = []
    _patch_runners(monkeypatch, calls)
    _patch_sentiment(monkeypatch, calls)
    invalidated, warmed = _patch_brief_cache(monkeypatch)
    outcomes: dict[str, Any] = {
        "stock_close_sync": {"success": True},
        "watchlist_automation": {"success": True},
        "paper_s3_intake_CN": {"success": True},
        "paper_s3_intake_HK": {"success": True},
        "paper_trading_update": {"success": True},
        # bar_5min_close missing
    }
    monkeypatch.setattr(catchup_job, "get_today_run", lambda job: outcomes.get(job))
    monkeypatch.setattr(
        catchup_job,
        "sync_close",
        lambda exchange, force: (_ for _ in ()).throw(AssertionError("close must not rerun")),
    )
    catchup_job.run()
    assert calls == ["sentiment:2026-12-18:False", "bar_5min_close"]
    assert invalidated == ["close_sync_catchup"]
    assert warmed == ["close_sync_catchup"]


def test_close_catchup_job_close_done_all_downstream_done_is_quiet(monkeypatch) -> None:
    calls: list[str] = []
    _patch_runners(monkeypatch, calls)
    _patch_sentiment(monkeypatch, calls)
    invalidated, warmed = _patch_brief_cache(monkeypatch)
    monkeypatch.setattr(catchup_job, "get_today_run", lambda job: {"success": True})
    monkeypatch.setattr(
        catchup_job,
        "sync_close",
        lambda exchange, force: (_ for _ in ()).throw(AssertionError("close must not rerun")),
    )
    catchup_job.run()
    assert calls == []
    assert invalidated == [] and warmed == []


def test_downstream_lock_is_dedicated_from_close_lock() -> None:
    assert pcc.DOWNSTREAM_CATCHUP_LOCK is not catchup_job.CLOSE_SYNC_LOCK
    assert sync_job.DOWNSTREAM_CATCHUP_LOCK is pcc.DOWNSTREAM_CATCHUP_LOCK
