"""Scheduler job wiring coverage: create_scheduler + all cron/interval jobs."""

from __future__ import annotations

import logging
from importlib import import_module

import pytest
from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.interval import IntervalTrigger

from data_sync_service import scheduler as scheduler_pkg


@pytest.fixture(autouse=True)
def _no_real_job_records(monkeypatch: pytest.MonkeyPatch):
    """OPT-139: job run()s now leave sync_job_record rows via _job_guard —
    keep these wiring tests DB-free by stubbing the single record target."""
    monkeypatch.setattr(
        "data_sync_service.scheduler._job_guard.insert_record",
        lambda *a, **k: None,
    )
    from data_sync_service.scheduler import hk_daily_job

    monkeypatch.setattr(hk_daily_job, "_trigger_hk_catchup", lambda result: None)


MODULES = {
    "adj_factor_job": ("adj_factor_full_sync", "sync_adj_factor_full", "30 18 * * fri"),
    "eastmoney_industry_job": (
        "eastmoney_industry_sync",
        "sync_eastmoney_industry_incremental",
        "0 18 * * mon-fri",
    ),
    "etf_daily_job": ("sleeve_etf_daily_sync", "sync_sleeve_etfs", "25 17 * * mon-fri"),
    "fund_basic_job": ("etf_fund_basic_sync", "sync_etf_fund_basic", "0 4 1 * *"),
    "hk_basic_job": ("hk_basic_sync", "sync_hk_basic", "30 3 1 * *"),
    "hk_daily_job": ("hk_daily_full_sync", "sync_hk_daily_full", "30 17 * * *"),
    "hk_industry_job": ("hk_industry_sync", "sync_hk_industry", "0 2 * * *"),
    "index_daily_job": ("index_daily_full_sync", "sync_index_daily_full", "30 16 * * mon-fri"),
    "macro_daily_job": ("macro_daily_full_sync", "sync_macro_daily_full", "0 7 * * tue-sat"),
}


@pytest.mark.parametrize("mod_name", sorted(MODULES))
def test_cron_job_constants_and_trigger(mod_name: str) -> None:
    job = import_module(f"data_sync_service.scheduler.{mod_name}")
    expected_id, _, expected_cron = MODULES[mod_name]
    assert job.JOB_ID == expected_id
    assert job.CRON_EXPRESSION == expected_cron
    assert job.TIMEZONE == "Asia/Shanghai"
    assert isinstance(job.build_trigger(), CronTrigger)


@pytest.mark.parametrize("mod_name", sorted(MODULES))
def test_cron_job_run_logs_ok(monkeypatch: pytest.MonkeyPatch, mod_name: str) -> None:
    job = import_module(f"data_sync_service.scheduler.{mod_name}")
    _, svc, _ = MODULES[mod_name]
    if mod_name == "hk_industry_job":
        monkeypatch.setattr(job, "get_hk_industry_status", lambda: {"missingHk": 3, "totalHk": 100})
    if mod_name == "etf_daily_job":
        monkeypatch.setattr(job, "sync_observation_etfs", lambda **kw: {"ok": True, "updated": 0})
    monkeypatch.setattr(job, svc, lambda **kw: {"ok": True, "updated": 5})
    msgs = _capture_logs(monkeypatch, job)
    job.run()
    assert any("ok" in m for m in msgs)


@pytest.mark.parametrize("mod_name", sorted(MODULES))
def test_cron_job_run_logs_skipped(monkeypatch: pytest.MonkeyPatch, mod_name: str) -> None:
    if mod_name == "etf_daily_job":
        # run() is the daily sleeve sync — it has no skipped branch; the
        # monthly full sync's skipped branch is covered by
        # test_etf_daily_run_full_logs_skipped below.
        pytest.skip("sleeve run() never skips")
    job = import_module(f"data_sync_service.scheduler.{mod_name}")
    _, svc, _ = MODULES[mod_name]
    if mod_name == "hk_industry_job":
        monkeypatch.setattr(job, "get_hk_industry_status", lambda: {"missingHk": 0, "totalHk": 0})
    monkeypatch.setattr(
        job, svc, lambda **kw: {"ok": True, "skipped": True, "message": "noop", "coveragePct": 100}
    )
    msgs = _capture_logs(monkeypatch, job)
    job.run()
    assert any("skipped" in m for m in msgs)


@pytest.mark.parametrize("mod_name", sorted(MODULES))
def test_cron_job_run_logs_failure(monkeypatch: pytest.MonkeyPatch, mod_name: str) -> None:
    job = import_module(f"data_sync_service.scheduler.{mod_name}")
    _, svc, _ = MODULES[mod_name]
    if mod_name == "hk_industry_job":
        monkeypatch.setattr(job, "get_hk_industry_status", lambda: {"missingHk": 5, "totalHk": 100})
    if mod_name == "etf_daily_job":
        monkeypatch.setattr(job, "sync_observation_etfs", lambda **kw: {"ok": True, "updated": 0})
    monkeypatch.setattr(job, svc, lambda **kw: {"ok": False, "error": "upstream down"})
    msgs = _capture_logs(monkeypatch, job)
    job.run()
    assert any("failed" in m and "upstream down" in m for m in msgs)


def test_etf_daily_full_job_constants_and_skipped(monkeypatch: pytest.MonkeyPatch) -> None:
    """etf_daily_job.run() is the daily sleeve sync (covered by the generic
    tests); the monthly full sync lives in run_full() with its own IDs."""
    from data_sync_service.scheduler import etf_daily_job as job

    assert job.FULL_JOB_ID == "etf_daily_full_sync"
    assert job.FULL_CRON_EXPRESSION == "0 19 1 * *"
    monkeypatch.setattr(job, "sync_etf_daily_full", lambda **kw: {"ok": True, "skipped": True})
    msgs = _capture_logs(monkeypatch, job)
    job.run_full()
    assert any("skipped" in m for m in msgs)


def _capture_logs(monkeypatch: pytest.MonkeyPatch, job) -> list[str]:  # noqa: ANN001
    messages: list[str] = []

    def fake_info(msg: str, *args, **kwargs) -> None:
        messages.append(str(msg) % args if args else str(msg))

    def fake_warning(msg: str, *args, **kwargs) -> None:
        messages.append(str(msg) % args if args else str(msg))

    monkeypatch.setattr(job.logger, "info", fake_info)
    monkeypatch.setattr(job.logger, "warning", fake_warning)
    return messages


class TestCreateScheduler:
    def test_registers_all_jobs(self, monkeypatch: pytest.MonkeyPatch) -> None:
        class FakeScheduler:
            def __init__(self, **kwargs) -> None:  # noqa: ANN003
                self.jobs: list[tuple] = []
                self.job_kwargs: dict[str, dict] = {}

            def add_job(self, func, trigger, id=None, replace_existing=False, **kwargs) -> None:  # noqa: A002, ANN001
                self.jobs.append((func, trigger, id, replace_existing))
                self.job_kwargs[id] = kwargs

        monkeypatch.setattr(scheduler_pkg, "BackgroundScheduler", FakeScheduler)
        sched = scheduler_pkg.create_scheduler()
        ids = {job[2] for job in sched.jobs}
        expected = {
            "stock_basic_sync",
            "hk_basic_sync",
            "hk_daily_full_sync",
            "etf_fund_basic_sync",
            "etf_daily_full_sync",
            "daily_full_sync",
            "adj_factor_full_sync",
            "close_sync",
            "close_sync_catchup",
            "news_fetch_job",
            "alpha_radar_ingest_job",
            "alpha_radar_process_job",
            "alpha_radar_pipeline_job",
            "index_daily_full_sync",
            "macro_daily_full_sync",
            "watchlist_automation",
            "intraday_score",
            "eastmoney_industry_sync",
            "em_probe",
            "hk_industry_sync",
            "index_basic_sync",
            "cn_industry_post_close_sync",
            "paper_trading_intake",
            "paper_trading_update",
            "paper_s3_intake",
            "allocation_decide",
            "backtest_paper_recon",
            "timeline_warmup",
            "stock_daily_basic_sync",
            "sleeve_etf_daily_sync",
            "news_enrich_job",
            "research_report_sync",
            "decision_snapshot",
            "decision_outcome",
            "decision_action_tracking",
            "morning_brief_am",
            "morning_brief_pm",
            "eod_chain_startup_catchup",
            "rolling_oos",
            "trading_brief_open",
            "trading_brief_midday",
            "trading_brief_action",
            "paper_chain_watchdog",
            "paper_backtest_mirror",
            "weekly_review",
            "intraday_alarm",
            "candidate_diff",
            "webhook_delivery",
            "behavior_audit",
            "minute_capture",
            "bar_5min_close",
            "sleeve_paper_auto",
            "satellite_live_panel",
            "factor_signals_sync",
            "risk_state_sync",
            "xq_follow_snapshot",
            "zt_pool_snapshot",
            "etf_snapshot_sync",
            "watchlist_automation_retry",
            "factor_vault_refresh",
            "sgap_decay_refresh",
            "factor_live_append",
            "daily_confirm_reconcile",
            "strategy_alerts_refresh",
            "regime_paper_append",
        }
        assert ids == expected

    def test_triggers_are_cron_or_interval(self, monkeypatch: pytest.MonkeyPatch) -> None:
        class FakeScheduler:
            def __init__(self, **kwargs) -> None:  # noqa: ANN003
                self.jobs: list[tuple] = []
                self.job_kwargs: dict[str, dict] = {}

            def add_job(self, func, trigger, id=None, replace_existing=False, **kwargs) -> None:  # noqa: A002, ANN001
                self.jobs.append((func, trigger, id, replace_existing))
                self.job_kwargs[id] = kwargs

        monkeypatch.setattr(scheduler_pkg, "BackgroundScheduler", FakeScheduler)
        sched = scheduler_pkg.create_scheduler()
        for _func, trigger, jid, _replace in sched.jobs:
            if jid == "eod_chain_startup_catchup":
                # One-shot restart catch-up (DateTrigger), not a cron/interval.
                from apscheduler.triggers.date import DateTrigger

                assert isinstance(trigger, DateTrigger)
                continue
            assert isinstance(trigger, (CronTrigger, IntervalTrigger))

    def test_intraday_jobs_have_short_misfire_grace_time(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        class FakeScheduler:
            def __init__(self, **kwargs) -> None:  # noqa: ANN003
                self.jobs: list[tuple] = []
                self.job_kwargs: dict[str, dict] = {}

            def add_job(self, func, trigger, id=None, replace_existing=False, **kwargs) -> None:  # noqa: A002, ANN001
                self.jobs.append((func, trigger, id, replace_existing))
                self.job_kwargs[id] = kwargs

        monkeypatch.setattr(scheduler_pkg, "BackgroundScheduler", FakeScheduler)
        sched = scheduler_pkg.create_scheduler()
        assert (
            sched.job_kwargs["satellite_live_panel"]["misfire_grace_time"]
            == scheduler_pkg.INTRADAY_MISFIRE_GRACE_SECONDS
            == 15 * 60
        )
        for jid in (
            "satellite_live_panel",
            "intraday_alarm",
            "intraday_score",
            "trading_brief_open",
            "trading_brief_midday",
            "trading_brief_action",
        ):
            assert sched.job_kwargs[jid]["misfire_grace_time"] == 15 * 60, jid
        # Long-running EOD jobs still inherit the 12h global default.
        assert "misfire_grace_time" not in sched.job_kwargs["close_sync"]


class TestStockBasicJob:
    def test_constants_and_trigger(self) -> None:
        from data_sync_service.scheduler import stock_basic_job

        assert stock_basic_job.JOB_ID == "stock_basic_sync"
        assert stock_basic_job.CRON_EXPRESSION == "0 18 * * fri"
        assert isinstance(stock_basic_job.build_trigger(), CronTrigger)

    def test_run_ok(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import stock_basic_job

        monkeypatch.setattr(stock_basic_job, "sync_stock_basic", lambda: {"ok": True, "updated": 5})
        msgs = _capture_logs(monkeypatch, stock_basic_job)
        stock_basic_job.run()
        assert any("stock_basic_sync ok" in m for m in msgs)

    def test_run_failed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import stock_basic_job

        monkeypatch.setattr(
            stock_basic_job, "sync_stock_basic", lambda: {"ok": False, "error": "boom"}
        )
        msgs = _capture_logs(monkeypatch, stock_basic_job)
        stock_basic_job.run()
        assert any("stock_basic_sync failed" in m and "boom" in m for m in msgs)


class TestCloseSyncJob:
    def test_run_ok_runs_post(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import close_sync_job

        monkeypatch.setattr(
            close_sync_job,
            "sync_close",
            lambda exchange, force: {
                "ok": True,
                "updated_daily_rows": 100,
                "updated_adj_factor_rows": 5,
                "trade_dates": ["2026-08-07"],
            },
        )
        monkeypatch.setattr(
            close_sync_job,
            "run_post_close_sync",
            lambda: {"indexDaily": {"ok": True}, "macroDaily": {"ok": True}},
        )
        msgs = _capture_logs(monkeypatch, close_sync_job)
        close_sync_job.run()
        assert any("close_sync ok" in m for m in msgs)
        assert any("post_close_sync" in m for m in msgs)

    def test_run_skipped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import close_sync_job

        monkeypatch.setattr(
            close_sync_job,
            "sync_close",
            lambda exchange, force: {"ok": True, "skipped": True, "message": "not trading day"},
        )
        monkeypatch.setattr(close_sync_job, "run_post_close_sync", lambda: {})
        msgs = _capture_logs(monkeypatch, close_sync_job)
        close_sync_job.run()
        assert any("skipped" in m for m in msgs)

    def test_run_failed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import close_sync_job

        monkeypatch.setattr(
            close_sync_job, "sync_close", lambda exchange, force: {"ok": False, "error": "boom"}
        )
        msgs = _capture_logs(monkeypatch, close_sync_job)
        close_sync_job.run()
        assert any("close_sync failed" in m and "boom" in m for m in msgs)


class TestDailySyncJob:
    def test_run_ok(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import daily_sync_job

        monkeypatch.setattr(
            daily_sync_job,
            "sync_close",
            lambda exchange, force: {"ok": True, "updated_daily_rows": 10},
        )
        msgs = _capture_logs(monkeypatch, daily_sync_job)
        daily_sync_job.run()
        assert any("ok" in m for m in msgs)

    def test_run_skipped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import daily_sync_job

        monkeypatch.setattr(
            daily_sync_job, "sync_close", lambda exchange, force: {"ok": True, "skipped": True}
        )
        msgs = _capture_logs(monkeypatch, daily_sync_job)
        daily_sync_job.run()
        assert any("skipped" in m for m in msgs)

    def test_run_failed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import daily_sync_job

        monkeypatch.setattr(
            daily_sync_job, "sync_close", lambda exchange, force: {"ok": False, "error": "boom"}
        )
        msgs = _capture_logs(monkeypatch, daily_sync_job)
        daily_sync_job.run()
        assert any("failed" in m for m in msgs)

    def test_run_non_dict(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import daily_sync_job

        monkeypatch.setattr(daily_sync_job, "sync_close", lambda exchange, force: None)
        msgs = _capture_logs(monkeypatch, daily_sync_job)
        daily_sync_job.run()
        assert any("completed" in m for m in msgs)


class TestCloseCatchupJob:
    def test_skips_when_close_done(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import close_catchup_job

        monkeypatch.setattr(close_catchup_job, "get_today_run", lambda job_type: {"success": True})
        monkeypatch.setattr(
            close_catchup_job,
            "sync_close",
            lambda exchange, force: (_ for _ in ()).throw(AssertionError("should not run")),
        )
        close_catchup_job.run()

    def test_ok_records(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import close_catchup_job

        monkeypatch.setattr(close_catchup_job, "get_today_run", lambda job_type: None)
        monkeypatch.setattr(
            close_catchup_job,
            "sync_close",
            lambda exchange, force: {
                "ok": True,
                "updated_daily_rows": 1,
                "updated_adj_factor_rows": 1,
                "trade_dates": ["2026-08-07"],
            },
        )
        monkeypatch.setattr(close_catchup_job, "run_post_close_sync", lambda: {"ok": True})
        records = []
        monkeypatch.setattr(
            close_catchup_job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, last_ts_code, error_message)
            ),
        )
        close_catchup_job.run()
        assert records == [("close_sync_catchup", True, "2026-08-07", None)]

    def test_skipped_records(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import close_catchup_job

        monkeypatch.setattr(close_catchup_job, "get_today_run", lambda job_type: None)
        monkeypatch.setattr(
            close_catchup_job,
            "sync_close",
            lambda exchange, force: {"ok": True, "skipped": True, "message": "not trading day"},
        )
        monkeypatch.setattr(close_catchup_job, "run_post_close_sync", lambda: {})
        records = []
        monkeypatch.setattr(
            close_catchup_job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, last_ts_code, error_message)
            ),
        )
        close_catchup_job.run()
        assert records == [("close_sync_catchup", True, "not trading day", "skipped")]

    def test_failed_records(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import close_catchup_job

        monkeypatch.setattr(close_catchup_job, "get_today_run", lambda job_type: None)
        monkeypatch.setattr(
            close_catchup_job, "sync_close", lambda exchange, force: {"ok": False, "error": "boom"}
        )
        records = []
        monkeypatch.setattr(
            close_catchup_job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, last_ts_code, error_message)
            ),
        )
        close_catchup_job.run()
        assert records == [("close_sync_catchup", False, None, "boom")]

    def test_crash_records(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import close_catchup_job

        monkeypatch.setattr(close_catchup_job, "get_today_run", lambda job_type: None)
        monkeypatch.setattr(
            close_catchup_job,
            "sync_close",
            lambda exchange, force: (_ for _ in ()).throw(RuntimeError("crash")),
        )
        records = []
        monkeypatch.setattr(
            close_catchup_job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, last_ts_code, error_message)
            ),
        )
        close_catchup_job.run()
        assert records == [("close_sync_catchup", False, None, "crash")]


class TestWatchlistAutomationJob:
    def test_ok(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import watchlist_automation_job as job

        monkeypatch.setattr(
            job,
            "run_watchlist_automation",
            lambda trigger, force: {"ok": True, "remove": [], "alphaAdd": [], "runId": "r1"},
        )
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, last_ts_code, error_message)
            ),
        )
        job.run()
        assert records == [("watchlist_automation", True, "r1", None)]

    def test_skipped(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import watchlist_automation_job as job

        monkeypatch.setattr(
            job,
            "run_watchlist_automation",
            lambda trigger, force: {
                "ok": True,
                "skipped": True,
                "skipReason": "cold start",
                "runId": None,
            },
        )
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, last_ts_code, error_message)
            ),
        )
        msgs = _capture_logs(monkeypatch, job)
        job.run()
        assert records == [("watchlist_automation", False, None, "cold start")]
        assert any("skipped" in m for m in msgs)

    def test_failed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import watchlist_automation_job as job

        monkeypatch.setattr(
            job, "run_watchlist_automation", lambda trigger, force: {"ok": False, "error": "boom"}
        )
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, last_ts_code, error_message)
            ),
        )
        job.run()
        assert records == [("watchlist_automation", False, None, "boom")]

    def test_exception(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import watchlist_automation_job as job

        monkeypatch.setattr(
            job,
            "run_watchlist_automation",
            lambda trigger, force: (_ for _ in ()).throw(RuntimeError("crash")),
        )
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, last_ts_code, error_message)
            ),
        )
        job.run()
        assert records == [("watchlist_automation", False, None, "crash")]


class TestDecisionJobs:
    @pytest.mark.parametrize(
        ("mod_name", "svc", "record_id", "log_word"),
        [
            (
                "decision_action_job",
                "extract_pending_actions",
                "decision_action_tracking",
                "extracted",
            ),
            ("decision_outcome_job", "apply_daily_outcomes", "decision_outcome", "updated"),
            ("decision_snapshot_job", "build_daily_snapshot", "decision_snapshot", None),
        ],
    )
    def test_ok(
        self,
        monkeypatch: pytest.MonkeyPatch,
        mod_name: str,
        svc: str,
        record_id: str,
        log_word: str | None,
    ) -> None:
        job = import_module(f"data_sync_service.scheduler.{mod_name}")
        if log_word == "extracted":
            monkeypatch.setattr(job, "extract_pending_actions", lambda: {"extracted": 2})
            monkeypatch.setattr(job, "match_executions", lambda: {"matched": 1})
            monkeypatch.setattr(job, "track_action_outcomes", lambda: {"tracked": 1})
        elif log_word == "updated":
            monkeypatch.setattr(job, "apply_daily_outcomes", lambda days: {"updated": 3})
        else:
            monkeypatch.setattr(job, "build_daily_snapshot", lambda: {"snapshot": "s"})
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, error_message)
            ),
        )
        job.run()
        assert records == [(record_id, True, None)]

    @pytest.mark.parametrize(
        "mod_name",
        ["decision_action_job", "decision_outcome_job", "decision_snapshot_job"],
    )
    def test_exception(self, monkeypatch: pytest.MonkeyPatch, mod_name: str) -> None:
        job = import_module(f"data_sync_service.scheduler.{mod_name}")
        for name in dir(job):
            if name.startswith(
                (
                    "extract_pending_actions",
                    "match_executions",
                    "track_action_outcomes",
                    "apply_daily_outcomes",
                    "build_daily_snapshot",
                )
            ):
                monkeypatch.setattr(
                    job, name, lambda **kw: (_ for _ in ()).throw(RuntimeError("crash"))
                )
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, error_message)
            ),
        )
        job.run()
        assert records[0][1] is False and records[0][2] == "crash"


class TestPaperTradingJobs:
    @staticmethod
    def _allow_update_gate(monkeypatch: pytest.MonkeyPatch, job, mod_name: str) -> None:
        if mod_name == "paper_trading_update_job":
            monkeypatch.setattr(job, "is_non_trading_day", lambda _d: False)
            monkeypatch.setattr(job, "_close_sync_ready", lambda: True)

    @pytest.mark.parametrize(
        ("mod_name", "svc", "record_id"),
        [
            ("paper_trading_intake_job", "run_intake", "paper_trading_intake"),
            ("paper_trading_update_job", "run_update", "paper_trading_update"),
        ],
    )
    def test_ok(
        self, monkeypatch: pytest.MonkeyPatch, mod_name: str, svc: str, record_id: str
    ) -> None:
        job = import_module(f"data_sync_service.scheduler.{mod_name}")
        self._allow_update_gate(monkeypatch, job, mod_name)
        monkeypatch.setattr(
            job, svc, lambda **kw: {"inserted": 3, "skipped": 1, "skippedReasons": {}}
        )
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, error_message)
            ),
        )
        job.run()
        assert records == [(record_id, True, None)]

    @pytest.mark.parametrize(
        ("mod_name", "svc", "record_id"),
        [
            ("paper_trading_intake_job", "run_intake", "paper_trading_intake"),
            ("paper_trading_update_job", "run_update", "paper_trading_update"),
        ],
    )
    def test_partial_error(
        self, monkeypatch: pytest.MonkeyPatch, mod_name: str, svc: str, record_id: str
    ) -> None:
        job = import_module(f"data_sync_service.scheduler.{mod_name}")
        self._allow_update_gate(monkeypatch, job, mod_name)
        monkeypatch.setattr(job, svc, lambda **kw: {"error": "partial"})
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, error_message)
            ),
        )
        job.run()
        assert records == [(record_id, False, "partial")]

    @pytest.mark.parametrize(
        ("mod_name", "svc", "record_id"),
        [
            ("paper_trading_intake_job", "run_intake", "paper_trading_intake"),
            ("paper_trading_update_job", "run_update", "paper_trading_update"),
        ],
    )
    def test_exception(
        self, monkeypatch: pytest.MonkeyPatch, mod_name: str, svc: str, record_id: str
    ) -> None:
        job = import_module(f"data_sync_service.scheduler.{mod_name}")
        self._allow_update_gate(monkeypatch, job, mod_name)
        monkeypatch.setattr(job, svc, lambda **kw: (_ for _ in ()).throw(RuntimeError("crash")))
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, error_message)
            ),
        )
        job.run()
        assert records == [(record_id, False, "crash")]

    def test_update_skips_non_trading_day(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from datetime import date

        job = import_module("data_sync_service.scheduler.paper_trading_update_job")
        monkeypatch.setattr(job, "shanghai_today", lambda: date(2026, 10, 1))
        monkeypatch.setattr(job, "is_non_trading_day", lambda _d: True)
        recorded: list = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: recorded.append(
                (jt, success, error_message)
            ),
        )
        called: list = []
        monkeypatch.setattr(job, "run_update", lambda **kw: called.append(kw) or {})
        job.run()
        assert called == []
        assert recorded == [(job.JOB_ID, True, job.SKIP_NOT_TRADING_DAY)]

    def test_update_skips_when_close_sync_not_ready(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from datetime import date

        job = import_module("data_sync_service.scheduler.paper_trading_update_job")
        monkeypatch.setattr(job, "shanghai_today", lambda: date(2026, 10, 9))
        monkeypatch.setattr(job, "is_non_trading_day", lambda _d: False)
        monkeypatch.setattr(job, "_close_sync_ready", lambda: False)
        recorded: list = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: recorded.append(
                (jt, success, error_message)
            ),
        )
        called: list = []
        monkeypatch.setattr(job, "run_update", lambda **kw: called.append(kw) or {})
        job.run()
        assert called == []
        assert recorded == [(job.JOB_ID, False, "close_sync_not_ready")]

    def test_update_uses_shanghai_today_date(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from datetime import date

        job = import_module("data_sync_service.scheduler.paper_trading_update_job")
        monkeypatch.setattr(job, "shanghai_today", lambda: date(2026, 10, 9))
        monkeypatch.setattr(job, "is_non_trading_day", lambda _d: False)
        monkeypatch.setattr(job, "_close_sync_ready", lambda: True)
        recorded: list = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: recorded.append(
                (jt, success, error_message)
            ),
        )
        captured: dict = {}

        def _fake_update(**kw):
            captured.update(kw)
            return {"scanned": 1, "updated": 1, "closed": 0, "closeReasons": {}}

        monkeypatch.setattr(job, "run_update", _fake_update)
        job.run()
        assert captured == {"today_iso": "2026-10-09"}
        assert recorded == [(job.JOB_ID, True, None)]

    def test_close_sync_ready_accepts_alias(self, monkeypatch: pytest.MonkeyPatch) -> None:
        job = import_module("data_sync_service.scheduler.paper_trading_update_job")
        seen: list[str] = []

        def _fake_today_run(alias: str):
            seen.append(alias)
            return {"success": alias == "close_sync"}

        monkeypatch.setattr(job, "get_today_run", _fake_today_run)
        assert job._close_sync_ready() is True
        assert seen == ["stock_close_sync", "close_sync"]


class TestMorningBriefJob:
    def test_triggers(self) -> None:
        from data_sync_service.scheduler import morning_brief_job

        assert isinstance(morning_brief_job.build_am_trigger(), CronTrigger)
        assert isinstance(morning_brief_job.build_pm_trigger(), CronTrigger)
        assert morning_brief_job.JOB_ID_AM == "morning_brief_am"
        assert morning_brief_job.JOB_ID_PM == "morning_brief_pm"

    @pytest.mark.parametrize(
        ("brief_type", "job_id"),
        [("morning", "morning_brief_am"), ("midday", "morning_brief_pm")],
    )
    def test_ok(self, monkeypatch: pytest.MonkeyPatch, brief_type: str, job_id: str) -> None:
        from data_sync_service.scheduler import morning_brief_job as job

        monkeypatch.setattr(
            "data_sync_service.service.morning_brief.generate_brief",
            lambda brief_type: {"items": [{"id": "i1"}]},
        )
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, last_ts_code, error_message)
            ),
        )
        job.run(brief_type=brief_type)
        assert records == [(job_id, True, "1", None)]

    @pytest.mark.parametrize(
        ("brief_type", "job_id"),
        [("morning", "morning_brief_am"), ("midday", "morning_brief_pm")],
    )
    def test_empty_items_records_failure(
        self, monkeypatch: pytest.MonkeyPatch, brief_type: str, job_id: str
    ) -> None:
        from data_sync_service.scheduler import morning_brief_job as job

        monkeypatch.setattr(
            "data_sync_service.service.morning_brief.generate_brief",
            lambda brief_type: {"items": []},
        )
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, last_ts_code, error_message)
            ),
        )
        job.run(brief_type=brief_type)
        assert records == [(job_id, False, "0", "No enriched items available for brief")]

    def test_exception(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import morning_brief_job as job

        monkeypatch.setattr(
            "data_sync_service.service.morning_brief.generate_brief",
            lambda brief_type: (_ for _ in ()).throw(RuntimeError("crash")),
        )
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, error_message)
            ),
        )
        job.run(brief_type="morning")
        assert records == [("morning_brief_am", False, "crash")]


class TestNewsJobs:
    def test_fetch_ok(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import news_fetch_job as job

        monkeypatch.setattr(job, "fetch_all_sources", lambda: {"source_a": 5, "source_b": 3})
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, last_ts_code, error_message)
            ),
        )
        job.run()
        assert records == [("news_fetch_job", True, "8", None)]

    def test_fetch_partial_failure(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import news_fetch_job as job

        monkeypatch.setattr(job, "fetch_all_sources", lambda: {"a": 5, "b": -1, "c": "n/a"})
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, last_ts_code, error_message)
            ),
        )
        job.run()
        assert records == [("news_fetch_job", False, "5", "1 source(s) failed; fetched=5")]

    def test_fetch_exception(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import news_fetch_job as job

        monkeypatch.setattr(
            job, "fetch_all_sources", lambda: (_ for _ in ()).throw(RuntimeError("crash"))
        )
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, error_message)
            ),
        )
        job.run()
        assert records == [("news_fetch_job", False, "crash")]

    def test_enrich_ok(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import news_enrich_job as job

        monkeypatch.setattr(
            "data_sync_service.service.news_enrich.run_enrichment_cycle",
            lambda max_batches: {"totalFailed": 0, "totalEnriched": 10, "batchesProcessed": 2},
        )
        monkeypatch.setattr(
            "data_sync_service.db.news.count_by_enrichment_status", lambda: {"pending": 0}
        )
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, last_ts_code, error_message)
            ),
        )
        job.run()
        assert records == [("news_enrich_job", True, "10", None)]

    def test_enrich_partial_failure(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import news_enrich_job as job

        monkeypatch.setattr(
            "data_sync_service.service.news_enrich.run_enrichment_cycle",
            lambda max_batches: {"totalFailed": 2, "totalEnriched": 3, "batchesProcessed": 1},
        )
        monkeypatch.setattr("data_sync_service.db.news.count_by_enrichment_status", lambda: {})
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, last_ts_code, error_message)
            ),
        )
        job.run()
        assert records == [("news_enrich_job", False, "3", "failed=2; enriched=3")]

    def test_enrich_exception(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import news_enrich_job as job

        monkeypatch.setattr(
            "data_sync_service.service.news_enrich.run_enrichment_cycle",
            lambda max_batches: (_ for _ in ()).throw(RuntimeError("crash")),
        )
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, error_message)
            ),
        )
        job.run()
        assert records == [("news_enrich_job", False, "crash")]

    def test_enrich_trigger(self) -> None:
        from apscheduler.triggers.cron import CronTrigger

        from data_sync_service.scheduler import news_enrich_job

        # OPT-108: LLM off-peak — nightly cron (20:00/23:00/05:00).
        trig = news_enrich_job.build_trigger()
        assert isinstance(trig, CronTrigger)
        hours = sorted({e.first for e in trig.fields[5].expressions})  # hour field
        assert hours == [5, 20, 23]


class TestResearchJob:
    def test_ok(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import research_report_job as job

        monkeypatch.setattr(
            "data_sync_service.service.research.sync_research_reports",
            lambda days, max_pages: {"ok": True, "fetched": 4, "inserted": 3},
        )
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, last_ts_code, error_message)
            ),
        )
        job.run()
        assert records == [("research_report_sync", True, "3", None)]

    def test_failed(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import research_report_job as job

        monkeypatch.setattr(
            "data_sync_service.service.research.sync_research_reports",
            lambda days, max_pages: {
                "ok": False,
                "error": "upstream down",
                "fetched": 0,
                "inserted": 0,
            },
        )
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, last_ts_code, error_message)
            ),
        )
        job.run()
        assert records == [("research_report_sync", False, "0", "upstream down")]

    def test_exception(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import research_report_job as job

        monkeypatch.setattr(
            "data_sync_service.service.research.sync_research_reports",
            lambda days, max_pages: (_ for _ in ()).throw(RuntimeError("crash")),
        )
        records = []
        monkeypatch.setattr(
            job,
            "insert_record",
            lambda jt, success, last_ts_code=None, error_message=None: records.append(
                (jt, success, error_message)
            ),
        )
        job.run()
        assert records == [("research_report_sync", False, "crash")]

    def test_trigger(self) -> None:
        from data_sync_service.scheduler import research_report_job

        assert isinstance(research_report_job.build_trigger(), IntervalTrigger)


class TestAlphaRadarJobs:
    def test_fetch_skipped(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO)
        from data_sync_service.scheduler import alpha_radar_fetch_job as job

        monkeypatch.setattr(
            job,
            "run_alpha_radar_pipeline",
            lambda force, trigger: {"skipped": True, "lastRunAt": "2026-08-08T00:00:00Z"},
        )
        job.run()
        assert "skipped" in caplog.text

    def test_fetch_ok(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO)
        from data_sync_service.scheduler import alpha_radar_fetch_job as job

        monkeypatch.setattr(
            job,
            "run_alpha_radar_pipeline",
            lambda force, trigger: {"ok": True, "ingestStats": {"stored": 3}, "trendCount": 2},
        )
        job.run()
        assert "complete" in caplog.text

    def test_fetch_failed_result(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO)
        from data_sync_service.scheduler import alpha_radar_fetch_job as job

        monkeypatch.setattr(
            job,
            "run_alpha_radar_pipeline",
            lambda force, trigger: {"ok": False, "errors": ["boom"]},
        )
        # NOTE (2026-09-08): job.run() records REAL failure rows (system_events
        # job_failed:alpha_radar_pipeline_job polluted dev on 09-04/09-06).
        # This test asserts on logs only — stub the record write.
        monkeypatch.setattr(job, "insert_record", lambda *a, **k: None)
        job.run()
        assert "failed" in caplog.text

    def test_fetch_exception(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO)
        from data_sync_service.scheduler import alpha_radar_fetch_job as job

        monkeypatch.setattr(
            job,
            "run_alpha_radar_pipeline",
            lambda force, trigger: (_ for _ in ()).throw(RuntimeError("crash")),
        )
        monkeypatch.setattr(job, "insert_record", lambda *a, **k: None)
        job.run()
        assert "failed" in caplog.text

    def test_ingest_ok(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO)
        from data_sync_service.scheduler import alpha_radar_ingest_job as job

        monkeypatch.setattr(
            job,
            "run_alpha_radar_ingest",
            lambda trigger: {
                "ingestStats": {"stored": 1, "new": 1, "requeued": 0, "unchanged": 0},
                "rawBacklogCount": 2,
            },
        )
        job.run()
        assert "complete" in caplog.text

    def test_ingest_exception(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO)
        from data_sync_service.scheduler import alpha_radar_ingest_job as job

        monkeypatch.setattr(
            job,
            "run_alpha_radar_ingest",
            lambda trigger: (_ for _ in ()).throw(RuntimeError("crash")),
        )
        job.run()
        assert "failed" in caplog.text

    def test_ingest_interval_hours(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import alpha_radar_ingest_job as job

        monkeypatch.setenv("ALPHA_RADAR_INGEST_INTERVAL_HOURS", "6")
        assert job.ingest_interval_hours() == 6
        monkeypatch.setenv("ALPHA_RADAR_INGEST_INTERVAL_HOURS", "abc")
        assert job.ingest_interval_hours() == job.DEFAULT_INTERVAL_HOURS
        monkeypatch.setenv("ALPHA_RADAR_INGEST_INTERVAL_HOURS", "0")
        assert job.ingest_interval_hours() == 1
        monkeypatch.delenv("ALPHA_RADAR_INGEST_INTERVAL_HOURS")
        assert job.ingest_interval_hours() == job.DEFAULT_INTERVAL_HOURS
        assert isinstance(job.build_trigger(), IntervalTrigger)

    def test_process_ok(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO)
        from data_sync_service.scheduler import alpha_radar_process_job as job

        monkeypatch.setattr(
            job,
            "run_alpha_radar_process",
            lambda trigger: {
                "processedHeadlines": 5,
                "trendsProduced": 2,
                "processRounds": 1,
                "rawBacklogCount": 0,
            },
        )
        job.run()
        assert "complete" in caplog.text

    def test_process_exception(
        self, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
    ) -> None:
        caplog.set_level(logging.INFO)
        from data_sync_service.scheduler import alpha_radar_process_job as job

        monkeypatch.setattr(
            job,
            "run_alpha_radar_process",
            lambda trigger: (_ for _ in ()).throw(RuntimeError("crash")),
        )
        job.run()
        assert "failed" in caplog.text

    def test_process_interval_hours(self, monkeypatch: pytest.MonkeyPatch) -> None:
        from data_sync_service.scheduler import alpha_radar_process_job as job

        monkeypatch.setenv("ALPHA_RADAR_PROCESS_INTERVAL_HOURS", "3")
        assert job.process_interval_hours() == 3
        monkeypatch.setenv("ALPHA_RADAR_PROCESS_INTERVAL_HOURS", "xyz")
        assert job.process_interval_hours() == job.DEFAULT_INTERVAL_HOURS
        monkeypatch.delenv("ALPHA_RADAR_PROCESS_INTERVAL_HOURS")
        assert job.process_interval_hours() == job.DEFAULT_INTERVAL_HOURS
        from apscheduler.triggers.cron import CronTrigger

        assert isinstance(job.build_trigger(), CronTrigger)  # OPT-108 nightly

    def test_fetch_trigger(self) -> None:
        from apscheduler.triggers.cron import CronTrigger

        from data_sync_service.scheduler import alpha_radar_fetch_job

        assert isinstance(alpha_radar_fetch_job.build_trigger(), CronTrigger)  # OPT-108 nightly


# ---------------------------------------------------------------------------
# EOD-chain restart catch-up (2026-08-11: in-memory job store silently drops
# cron fires missed during a restart — 2026-08-10 17:30/18:15 both skipped).
# ---------------------------------------------------------------------------


def _monkey_cst(monkeypatch, h: int, m: int) -> None:
    from datetime import datetime
    from zoneinfo import ZoneInfo

    monkeypatch.setattr(
        scheduler_pkg,
        "_cst_now",
        lambda: datetime(2026, 8, 10, h, m, tzinfo=ZoneInfo("Asia/Shanghai")),
    )


def _patch_today_runs(
    monkeypatch,
    *,
    close_ok=True,
    ran: set[str] | None = None,
    automation_applied: bool | None = None,
) -> dict:
    """Patch the sync-record + applied-run seams.

    Returns a mutable state so a fake ``watchlist_automation_job.run`` can flip
    ``applied`` (mirrors the real retry applying a run).
    """
    from data_sync_service.db import sync_job_record as sjr

    ran = ran or set()

    def fake_today_run(job_type: str) -> dict | None:
        if job_type == "stock_close_sync":
            return {"success": close_ok} if close_ok else None
        return {"success": True} if job_type in ran else None

    monkeypatch.setattr(sjr, "get_today_run", fake_today_run)
    state = {
        "applied": ("watchlist_automation" in ran)
        if automation_applied is None
        else automation_applied
    }
    monkeypatch.setattr(
        scheduler_pkg, "_automation_applied_today", lambda day: bool(state["applied"])
    )
    # Isolate the newer post-close catch-up steps from real network/DB work.
    for _mod in (
        "etf_daily_job",
        "paper_trading_update_job",
        "daily_confirm_reconcile_job",
        "factor_live_job",
        "factor_vault_job",
        "sgap_decay_job",
        "strategy_alerts_job",
    ):
        monkeypatch.setattr(getattr(scheduler_pkg, _mod), "run", lambda: None)
    return state


def test_catchup_reruns_missing_eod_chain(monkeypatch) -> None:
    """17:40 evening restart with close_sync done but no EOD steps recorded →
    watchlist_automation re-runs; paper_s3_intake waits for its slot guard
    (17:45) and the fresh watchlist record."""
    _monkey_cst(monkeypatch, 17, 40)
    _patch_today_runs(monkeypatch)
    calls: dict[str, int] = {"wa": 0, "s3": 0, "cn": 0, "mirror": 0, "sleeve": 0}
    monkeypatch.setattr(
        scheduler_pkg.watchlist_automation_job,
        "run",
        lambda: calls.__setitem__("wa", calls["wa"] + 1),
    )
    monkeypatch.setattr(
        scheduler_pkg.paper_s3_intake_job, "run", lambda: calls.__setitem__("s3", calls["s3"] + 1)
    )
    monkeypatch.setattr(
        scheduler_pkg.cn_industry_post_close_job,
        "run",
        lambda: calls.__setitem__("cn", calls["cn"] + 1),
    )
    monkeypatch.setattr(
        scheduler_pkg.paper_backtest_mirror_job,
        "run",
        lambda: calls.__setitem__("mirror", calls["mirror"] + 1),
    )
    monkeypatch.setattr(
        scheduler_pkg.sleeve_paper_job,
        "run",
        lambda: calls.__setitem__("sleeve", calls["sleeve"] + 1),
    )
    scheduler_pkg.catchup_missed_eod_chain()
    assert calls == {"wa": 1, "s3": 0, "cn": 0, "mirror": 0, "sleeve": 0}


def test_catchup_retries_skipped_watchlist_automation(monkeypatch) -> None:
    """2026-09-17: a SKIPPED 17:30 run (close_sync late) is retried in the
    evening, and the S-3 intake re-runs even though its own record exists —
    it must see the refreshed close scores."""
    _monkey_cst(monkeypatch, 19, 40)
    state = _patch_today_runs(
        monkeypatch,
        ran={"watchlist_automation", "paper_s3_intake_CN"},
        automation_applied=False,
    )
    calls: dict[str, int] = {"wa": 0, "s3": 0}

    def wa_run() -> None:
        calls["wa"] += 1
        state["applied"] = True  # the retry applies the pool

    monkeypatch.setattr(scheduler_pkg.watchlist_automation_job, "run", wa_run)
    monkeypatch.setattr(
        scheduler_pkg.paper_s3_intake_job, "run", lambda: calls.__setitem__("s3", calls["s3"] + 1)
    )
    # Isolate the remaining chain steps (their slots are already past at 19:40).
    monkeypatch.setattr(scheduler_pkg.cn_industry_post_close_job, "run", lambda: None)
    monkeypatch.setattr(scheduler_pkg.paper_backtest_mirror_job, "run", lambda: None)
    monkeypatch.setattr(scheduler_pkg.sleeve_paper_job, "run", lambda: None)
    monkeypatch.setattr(scheduler_pkg.bar_5min_job, "run", lambda: None)
    monkeypatch.setattr(scheduler_pkg.regime_paper_job, "run", lambda: None)

    scheduler_pkg.catchup_missed_eod_chain()

    assert calls["wa"] == 1
    assert calls["s3"] == 1  # stale pre-close run re-executed


def test_catchup_does_not_retry_skipped_before_close(monkeypatch) -> None:
    """Before the 17:35 guard a skipped run is left alone (close not ready)."""
    _monkey_cst(monkeypatch, 17, 20)
    _patch_today_runs(monkeypatch, ran={"watchlist_automation"}, automation_applied=False)
    calls: dict[str, int] = {"wa": 0}
    monkeypatch.setattr(
        scheduler_pkg.watchlist_automation_job,
        "run",
        lambda: calls.__setitem__("wa", calls["wa"] + 1),
    )
    scheduler_pkg.catchup_missed_eod_chain()
    assert calls["wa"] == 0


def test_watchdog_treats_skipped_watchlist_run_as_missing(monkeypatch) -> None:
    """paper_chain_watchdog: the skipped run's sync record says success, but
    the applied-run table says no pool → it must count as missing."""
    from data_sync_service.scheduler import paper_chain_watchdog_job as pcw

    monkeypatch.setattr(pcw, "get_today_run", lambda job: {"success": True})
    monkeypatch.setattr(
        "data_sync_service.db.watchlist_automation.automation_applied_on",
        lambda day: False,
    )
    assert pcw._run_ok("watchlist_automation") is False

    monkeypatch.setattr(
        "data_sync_service.db.watchlist_automation.automation_applied_on",
        lambda day: True,
    )
    assert pcw._run_ok("watchlist_automation") is True


def test_catchup_respects_already_run_and_slots(monkeypatch) -> None:
    """Steps with a today-record are not re-run; s3 runs once past 17:45 with
    a watchlist record; the 18:15 step runs once past its slot; before the
    17:30 slot nothing runs."""
    _monkey_cst(monkeypatch, 18, 30)
    _patch_today_runs(monkeypatch, ran={"watchlist_automation"})
    calls: dict[str, int] = {"wa": 0, "s3": 0, "cn": 0, "mirror": 0, "sleeve": 0}
    monkeypatch.setattr(
        scheduler_pkg.watchlist_automation_job,
        "run",
        lambda: calls.__setitem__("wa", calls["wa"] + 1),
    )
    monkeypatch.setattr(
        scheduler_pkg.paper_s3_intake_job, "run", lambda: calls.__setitem__("s3", calls["s3"] + 1)
    )
    monkeypatch.setattr(
        scheduler_pkg.cn_industry_post_close_job,
        "run",
        lambda: calls.__setitem__("cn", calls["cn"] + 1),
    )
    monkeypatch.setattr(
        scheduler_pkg.paper_backtest_mirror_job,
        "run",
        lambda: calls.__setitem__("mirror", calls["mirror"] + 1),
    )
    monkeypatch.setattr(
        scheduler_pkg.sleeve_paper_job,
        "run",
        lambda: calls.__setitem__("sleeve", calls["sleeve"] + 1),
    )
    scheduler_pkg.catchup_missed_eod_chain()
    assert calls == {"wa": 0, "s3": 1, "cn": 1, "mirror": 1, "sleeve": 1}

    _monkey_cst(monkeypatch, 17, 20)
    calls2: dict[str, int] = {"wa": 0, "s3": 0, "cn": 0, "mirror": 0, "sleeve": 0}
    monkeypatch.setattr(
        scheduler_pkg.watchlist_automation_job,
        "run",
        lambda: calls2.__setitem__("wa", calls2["wa"] + 1),
    )
    monkeypatch.setattr(
        scheduler_pkg.paper_s3_intake_job, "run", lambda: calls2.__setitem__("s3", calls2["s3"] + 1)
    )
    monkeypatch.setattr(
        scheduler_pkg.cn_industry_post_close_job,
        "run",
        lambda: calls2.__setitem__("cn", calls2["cn"] + 1),
    )
    monkeypatch.setattr(
        scheduler_pkg.paper_backtest_mirror_job,
        "run",
        lambda: calls2.__setitem__("mirror", calls2["mirror"] + 1),
    )
    monkeypatch.setattr(
        scheduler_pkg.sleeve_paper_job,
        "run",
        lambda: calls2.__setitem__("sleeve", calls2["sleeve"] + 1),
    )
    scheduler_pkg.catchup_missed_eod_chain()
    assert calls2 == {"wa": 0, "s3": 0, "cn": 0, "mirror": 0, "sleeve": 0}


def test_catchup_sleeve_paper_guards_slot_and_today_record(monkeypatch) -> None:
    """sleeve_paper_auto (18:20): doesn't run before 18:25, runs once after,
    and skips when today's record already exists (2026-09-14 restart gap)."""
    _patch_today_runs(monkeypatch)
    calls: dict[str, int] = {"sleeve": 0}
    monkeypatch.setattr(
        scheduler_pkg.sleeve_paper_job,
        "run",
        lambda: calls.__setitem__("sleeve", calls["sleeve"] + 1),
    )
    # isolate every other chain step: the cross-day heals below use
    # get_last_success (not the patched get_today_run) and would otherwise
    # run the real sync jobs.
    monkeypatch.setattr(scheduler_pkg.paper_backtest_mirror_job, "run", lambda: None)
    monkeypatch.setattr(scheduler_pkg.watchlist_automation_job, "run", lambda: None)
    monkeypatch.setattr(scheduler_pkg.paper_s3_intake_job, "run", lambda: None)
    monkeypatch.setattr(scheduler_pkg.cn_industry_post_close_job, "run", lambda: None)
    from data_sync_service.scheduler import close_sync_job

    monkeypatch.setattr(close_sync_job, "run", lambda: None)
    _monkey_cst(monkeypatch, 18, 22)
    scheduler_pkg.catchup_missed_eod_chain()
    assert calls == {"sleeve": 0}  # before its 18:25 guard

    _monkey_cst(monkeypatch, 18, 26)
    scheduler_pkg.catchup_missed_eod_chain()
    assert calls == {"sleeve": 1}

    _patch_today_runs(monkeypatch, ran={"sleeve_paper_auto"})
    scheduler_pkg.catchup_missed_eod_chain()
    assert calls == {"sleeve": 1}  # already ran today


def test_catchup_skips_without_close_sync_or_on_weekend(monkeypatch) -> None:
    _monkey_cst(monkeypatch, 18, 30)
    _patch_today_runs(monkeypatch, close_ok=False)
    ran: list[str] = []
    monkeypatch.setattr(scheduler_pkg.watchlist_automation_job, "run", lambda: ran.append("wa"))
    monkeypatch.setattr(scheduler_pkg.paper_s3_intake_job, "run", lambda: ran.append("s3"))
    monkeypatch.setattr(scheduler_pkg.cn_industry_post_close_job, "run", lambda: ran.append("cn"))
    monkeypatch.setattr(
        scheduler_pkg.paper_backtest_mirror_job, "run", lambda: ran.append("mirror")
    )
    monkeypatch.setattr(scheduler_pkg.sleeve_paper_job, "run", lambda: ran.append("sleeve"))
    scheduler_pkg.catchup_missed_eod_chain()
    assert ran == []


def test_catchup_regime_paper_waits_until_timelines(monkeypatch) -> None:
    """19:25 cron, catch-up only at/after 19:30, and a today-record is enough."""
    _patch_today_runs(monkeypatch)
    calls = {"paper": 0}
    for name in (
        "watchlist_automation_job",
        "paper_s3_intake_job",
        "cn_industry_post_close_job",
        "paper_backtest_mirror_job",
        "sleeve_paper_job",
        "bar_5min_job",
    ):
        monkeypatch.setattr(getattr(scheduler_pkg, name), "run", lambda: None)
    monkeypatch.setattr(
        scheduler_pkg.regime_paper_job,
        "run",
        lambda: calls.__setitem__("paper", calls["paper"] + 1),
    )
    from data_sync_service.scheduler import close_sync_job

    monkeypatch.setattr(close_sync_job, "run", lambda: None)

    _monkey_cst(monkeypatch, 19, 20)
    scheduler_pkg.catchup_missed_eod_chain()
    assert calls["paper"] == 0

    _monkey_cst(monkeypatch, 19, 30)
    scheduler_pkg.catchup_missed_eod_chain()
    assert calls["paper"] == 1

    _patch_today_runs(monkeypatch, ran={"regime_paper_append"})
    scheduler_pkg.catchup_missed_eod_chain()
    assert calls["paper"] == 1
