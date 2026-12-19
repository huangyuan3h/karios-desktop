"""Paper S-3 intake readiness gate + late watchlist catch-up triggers."""

from __future__ import annotations

from typing import Any

import pytest

from data_sync_service.scheduler import paper_s3_intake_job as s3_job
from data_sync_service.scheduler import watchlist_automation_job as wa_job


def _patch_records(monkeypatch: pytest.MonkeyPatch, module: Any) -> list[dict[str, Any]]:
    records: list[dict[str, Any]] = []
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


def test_intake_skips_and_records_false_when_close_not_ready(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(s3_job, "_today_iso_utc", lambda: "2026-12-18")
    monkeypatch.setattr(
        s3_job,
        "get_today_run",
        lambda job: (
            {"success": True} if job in ("paper_s3_intake_CN", "paper_s3_intake_HK") else None
        ),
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
    records = _patch_records(monkeypatch, s3_job)

    s3_job.run()

    assert calls == []
    assert records == [
        {
            "job_type": "paper_s3_intake_CN",
            "success": False,
            "last_ts_code": None,
            "error_message": "skipped: close_sync_or_watchlist_not_ready",
        },
        {
            "job_type": "paper_s3_intake_HK",
            "success": False,
            "last_ts_code": None,
            "error_message": "skipped: close_sync_or_watchlist_not_ready",
        },
    ]


def test_intake_skips_when_watchlist_not_applied(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(s3_job, "_today_iso_utc", lambda: "2026-12-18")
    monkeypatch.setattr(
        s3_job,
        "get_today_run",
        lambda job: {"success": True} if job == "stock_close_sync" else None,
    )
    monkeypatch.setattr(
        "data_sync_service.db.watchlist_automation.automation_applied_on",
        lambda day: False,
    )
    calls: list[tuple[str, str]] = []
    monkeypatch.setattr(
        s3_job,
        "run_intake_s3",
        lambda **kw: calls.append((kw["trade_date"], kw["market"])) or {},
    )
    records = _patch_records(monkeypatch, s3_job)

    s3_job.run()

    assert calls == []
    assert len(records) == 2
    assert all(r["success"] is False for r in records)
    assert all(r["error_message"] == "skipped: close_sync_or_watchlist_not_ready" for r in records)


def test_intake_runs_when_close_and_watchlist_ready(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(s3_job, "_today_iso_utc", lambda: "2026-12-18")
    monkeypatch.setattr(
        s3_job,
        "get_today_run",
        lambda job: {"success": True} if job == "stock_close_sync" else None,
    )
    monkeypatch.setattr(
        "data_sync_service.db.watchlist_automation.automation_applied_on",
        lambda day: True,
    )
    calls: list[tuple[str, str]] = []
    monkeypatch.setattr(
        s3_job,
        "run_intake_s3",
        lambda **kw: (
            calls.append((kw["trade_date"], kw["market"]))
            or {"candidates": 2, "inserted": 1, "skipped": 1, "skippedReasons": {}}
        ),
    )
    records = _patch_records(monkeypatch, s3_job)

    s3_job.run()

    assert calls == [("2026-12-18", "CN"), ("2026-12-18", "HK")]
    assert [(r["job_type"], r["success"]) for r in records] == [
        ("paper_s3_intake_CN", True),
        ("paper_s3_intake_HK", True),
    ]


def test_late_watchlist_applied_triggers_s3_catchup_once(monkeypatch: pytest.MonkeyPatch) -> None:
    state = {"s3_succeeded": False, "s3_runs": 0}
    monkeypatch.setattr(
        wa_job,
        "run_watchlist_automation",
        lambda trigger, force: {
            "ok": True,
            "skipped": False,
            "applied": True,
            "runId": "r1",
            "tradeDate": "2026-12-18",
            "remove": [],
            "alphaAdd": [],
        },
    )
    _patch_records(monkeypatch, wa_job)
    monkeypatch.setattr(
        s3_job,
        "intake_succeeded_today",
        lambda: state["s3_succeeded"],
    )

    def fake_s3_run() -> None:
        state["s3_runs"] += 1
        state["s3_succeeded"] = True

    monkeypatch.setattr(s3_job, "run", fake_s3_run)

    wa_job.run()
    assert state["s3_runs"] == 1

    # Already succeeded today: a second applied watchlist run must not re-run.
    wa_job.run()
    assert state["s3_runs"] == 1


def test_watchlist_skip_or_unapplied_does_not_trigger_s3(monkeypatch: pytest.MonkeyPatch) -> None:
    s3_calls = 0
    monkeypatch.setattr(
        wa_job,
        "run_watchlist_automation",
        lambda trigger, force: {
            "ok": True,
            "skipped": True,
            "skipReason": "close_sync_not_ready",
            "runId": "r1",
            "tradeDate": "2026-12-18",
        },
    )
    _patch_records(monkeypatch, wa_job)
    monkeypatch.setattr(s3_job, "intake_succeeded_today", lambda: False)

    def fake_s3_run() -> None:
        nonlocal s3_calls
        s3_calls += 1

    monkeypatch.setattr(s3_job, "run", fake_s3_run)
    wa_job.run()
    assert s3_calls == 0

    monkeypatch.setattr(
        wa_job,
        "run_watchlist_automation",
        lambda trigger, force: {
            "ok": True,
            "skipped": False,
            "applied": False,
            "runId": "r2",
            "tradeDate": "2026-12-18",
        },
    )
    wa_job.run()
    assert s3_calls == 0


def test_watchdog_requires_applied_watchlist_before_s3_ok(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from data_sync_service.scheduler import paper_chain_watchdog_job as pcw

    monkeypatch.setattr(pcw, "get_today_run", lambda job: {"success": True})
    monkeypatch.setattr(
        "data_sync_service.db.watchlist_automation.automation_applied_on",
        lambda day: False,
    )
    assert pcw._run_ok("watchlist_automation") is False
    assert pcw._run_ok("paper_s3_intake") is False

    monkeypatch.setattr(
        "data_sync_service.db.watchlist_automation.automation_applied_on",
        lambda day: True,
    )
    assert pcw._run_ok("paper_s3_intake") is True


def test_late_retry_triggers_s3_when_applied(monkeypatch: pytest.MonkeyPatch) -> None:
    from data_sync_service.scheduler import watchlist_retry_job as retry_job

    monkeypatch.setattr("data_sync_service.db.trade_calendar.is_trading_day", lambda *a, **k: True)
    monkeypatch.setattr(
        "data_sync_service.db.watchlist_automation.automation_applied_on",
        lambda day: False,
    )
    monkeypatch.setattr(retry_job, "get_today_run", lambda job: {"success": True})
    monkeypatch.setattr(
        "data_sync_service.service.watchlist_automation.run_watchlist_automation",
        lambda trigger, force: {
            "ok": True,
            "skipped": False,
            "applied": True,
            "runId": "r1",
            "tradeDate": "2026-12-18",
        },
    )
    _patch_records(monkeypatch, retry_job)
    state = {"succeeded": False, "runs": 0}
    monkeypatch.setattr(s3_job, "intake_succeeded_today", lambda: state["succeeded"])

    def fake_s3_run() -> None:
        state["runs"] += 1
        state["succeeded"] = True

    monkeypatch.setattr(s3_job, "run", fake_s3_run)

    retry_job.run()
    assert state["runs"] == 1
