from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from apscheduler.schedulers.background import BackgroundScheduler  # type: ignore[import-not-found]
from apscheduler.triggers.cron import CronTrigger  # type: ignore[import-not-found]
from apscheduler.triggers.date import DateTrigger

from data_sync_service.scheduler import (
    adj_factor_job,
    allocation_decide_job,
    alpha_radar_fetch_job,
    alpha_radar_ingest_job,
    alpha_radar_process_job,
    backtest_recon_job,
    bar_5min_job,
    behavior_audit_job,
    candidate_diff_job,
    close_catchup_job,
    close_sync_job,
    cn_industry_post_close_job,
    daily_basic_job,
    daily_confirm_reconcile_job,
    daily_sync_job,
    decision_action_job,
    decision_outcome_job,
    decision_snapshot_job,
    eastmoney_industry_job,
    em_probe_job,
    etf_daily_job,
    etf_snapshot_job,
    factor_live_job,
    factor_signals_job,
    factor_vault_job,
    fund_basic_job,
    hk_basic_job,
    hk_daily_job,
    hk_industry_job,
    index_basic_job,
    index_daily_job,
    intraday_alarm_job,
    intraday_score_job,
    macro_daily_job,
    minute_capture_job,
    morning_brief_job,
    news_enrich_job,
    news_fetch_job,
    paper_backtest_mirror_job,
    paper_chain_watchdog_job,
    paper_s3_intake_job,
    paper_trading_intake_job,
    paper_trading_update_job,
    regime_paper_job,
    research_report_job,
    risk_state_sync_job,
    rolling_oos_job,
    satellite_live_job,
    sgap_decay_job,
    sleeve_paper_job,
    stock_basic_job,
    strategy_alerts_job,
    timeline_warmup_job,
    trading_brief_job,
    watchlist_automation_job,
    watchlist_retry_job,
    webhook_delivery_job,
    weekly_review_job,
    xq_follow_job,
    zt_pool_snapshot_job,
)

# Time-sensitive intraday jobs must not fire/execute hours late after a
# wake-from-sleep or long restart (the global default is 12h).
INTRADAY_MISFIRE_GRACE_SECONDS = 15 * 60


def create_scheduler() -> BackgroundScheduler:
    scheduler = BackgroundScheduler(
        timezone="UTC",
        job_defaults={
            "coalesce": True,
            "max_instances": 1,
            # Allow running missed jobs after wake-up/restart (seconds).
            "misfire_grace_time": 12 * 60 * 60,
        },
    )
    scheduler.add_job(
        stock_basic_job.run,
        stock_basic_job.build_trigger(),
        id=stock_basic_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        hk_basic_job.run,
        hk_basic_job.build_trigger(),
        id=hk_basic_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        hk_daily_job.run,
        hk_daily_job.build_trigger(),
        id=hk_daily_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        fund_basic_job.run,
        fund_basic_job.build_trigger(),
        id=fund_basic_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        etf_daily_job.run,
        etf_daily_job.build_trigger(),
        id=etf_daily_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        etf_daily_job.run_full,
        CronTrigger.from_crontab(etf_daily_job.FULL_CRON_EXPRESSION, timezone="Asia/Shanghai"),
        id=etf_daily_job.FULL_JOB_ID,
        replace_existing=True,
    )
    # 2026-10 datafix: monthly research-panel CSV snapshot (was manual-only,
    # went stale 2026-09-11). Day-2 19:30 avoids the fragile day-1 full run.
    scheduler.add_job(
        etf_snapshot_job.run,
        etf_snapshot_job.build_trigger(),
        id=etf_snapshot_job.JOB_ID,
        replace_existing=True,
    )
    # 2026-10 datafix: 20:30 late retry for the 17:30 watchlist race
    # (close_sync regularly lands after 17:30 on heavy days).
    scheduler.add_job(
        watchlist_retry_job.run,
        watchlist_retry_job.build_trigger(),
        id=watchlist_retry_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        daily_sync_job.run,
        daily_sync_job.build_trigger(),
        id=daily_sync_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        adj_factor_job.run,
        adj_factor_job.build_trigger(),
        id=adj_factor_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        close_sync_job.run,
        close_sync_job.build_trigger(),
        id=close_sync_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        close_catchup_job.run,
        close_catchup_job.build_trigger(),
        id=close_catchup_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        news_fetch_job.run,
        news_fetch_job.build_trigger(),
        id=news_fetch_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        news_enrich_job.run,
        news_enrich_job.build_trigger(),
        id=news_enrich_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        alpha_radar_ingest_job.run,
        alpha_radar_ingest_job.build_trigger(),
        id=alpha_radar_ingest_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        alpha_radar_process_job.run,
        alpha_radar_process_job.build_trigger(),
        id=alpha_radar_process_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        alpha_radar_fetch_job.run,
        alpha_radar_fetch_job.build_trigger(),
        id=alpha_radar_fetch_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        index_daily_job.run,
        index_daily_job.build_trigger(),
        id=index_daily_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        macro_daily_job.run,
        macro_daily_job.build_trigger(),
        id=macro_daily_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        watchlist_automation_job.run,
        watchlist_automation_job.build_trigger(),
        id=watchlist_automation_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        intraday_score_job.run,
        intraday_score_job.build_trigger(),
        id=intraday_score_job.JOB_ID,
        replace_existing=True,
        misfire_grace_time=INTRADAY_MISFIRE_GRACE_SECONDS,
    )
    scheduler.add_job(
        eastmoney_industry_job.run,
        eastmoney_industry_job.build_trigger(),
        id=eastmoney_industry_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        em_probe_job.run,
        em_probe_job.build_trigger(),
        id=em_probe_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        factor_signals_job.run,
        factor_signals_job.build_trigger(),
        id=factor_signals_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        hk_industry_job.run,
        hk_industry_job.build_trigger(),
        id=hk_industry_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        index_basic_job.run,
        index_basic_job.build_trigger(),
        id=index_basic_job.JOB_ID,
        replace_existing=True,
    )
    # stock_dailybasic (total_mv / circ_mv) — market-cap refresh (17:20).
    scheduler.add_job(
        daily_basic_job.run,
        daily_basic_job.build_trigger(),
        id=daily_basic_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        cn_industry_post_close_job.run,
        cn_industry_post_close_job.build_trigger(),
        id=cn_industry_post_close_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        sleeve_paper_job.run,
        sleeve_paper_job.build_trigger(),
        id=sleeve_paper_job.JOB_ID,
        replace_existing=True,
    )
    # OPT-222: live 14:30 satellite panel snapshot (watchlist card). No startup
    # catch-up: the print is time-sensitive, a late rerun would capture the
    # wrong window — a missed day simply shows "待 14:30 判定" on the card.
    scheduler.add_job(
        satellite_live_job.run,
        satellite_live_job.build_trigger(),
        id=satellite_live_job.JOB_ID,
        replace_existing=True,
        misfire_grace_time=INTRADAY_MISFIRE_GRACE_SECONDS,
    )
    scheduler.add_job(
        minute_capture_job.run,
        minute_capture_job.build_trigger(),
        id=minute_capture_job.JOB_ID,
        replace_existing=True,
    )
    # TIP-017: risk-state sensors (ETF shares / margin total / north-bound /
    # HSI-HSTECH global bars + margin_detail/moneyflow catch-up) — 18:50.
    scheduler.add_job(
        risk_state_sync_job.run,
        risk_state_sync_job.build_trigger(),
        id=risk_state_sync_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        bar_5min_job.run,
        bar_5min_job.build_trigger(),
        id=bar_5min_job.JOB_ID,
        replace_existing=True,
    )
    # OPT-049: paper-trading intake + update (after cn_industry_post_close).
    scheduler.add_job(
        paper_trading_intake_job.run,
        paper_trading_intake_job.build_trigger(),
        id=paper_trading_intake_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        paper_trading_update_job.run,
        paper_trading_update_job.build_trigger(),
        id=paper_trading_update_job.JOB_ID,
        replace_existing=True,
    )
    # Weekly backtest-vs-paper reconciliation (Monday morning, last Friday).
    scheduler.add_job(
        backtest_recon_job.run,
        backtest_recon_job.build_trigger(),
        id=backtest_recon_job.JOB_ID,
        replace_existing=True,
    )
    # Daily real-book behavior audit (weekdays 18:45 — fresh watchlist banner).
    scheduler.add_job(
        behavior_audit_job.run,
        behavior_audit_job.build_trigger(),
        id=behavior_audit_job.JOB_ID,
        replace_existing=True,
    )
    # Monthly rolling-OOS monitor (first Monday, strategy-fade early warning).
    scheduler.add_job(
        rolling_oos_job.run,
        rolling_oos_job.build_trigger(),
        id=rolling_oos_job.JOB_ID,
        replace_existing=True,
    )
    # Paper-chain watchdog (18:05 — self-heal the 17:30/17:42/17:45 chain).
    scheduler.add_job(
        paper_chain_watchdog_job.run,
        paper_chain_watchdog_job.build_trigger(),
        id=paper_chain_watchdog_job.JOB_ID,
        replace_existing=True,
    )
    # Candidate-add diff (17:35 weekdays — gate-reopen / new strong RS push).
    scheduler.add_job(
        candidate_diff_job.run,
        candidate_diff_job.build_trigger(),
        id=candidate_diff_job.JOB_ID,
        replace_existing=True,
    )
    # Intraday drawdown alarm (hourly 10-14 weekdays — backstop for broker conditional orders).
    scheduler.add_job(
        intraday_alarm_job.run,
        intraday_alarm_job.build_trigger(),
        id=intraday_alarm_job.JOB_ID,
        replace_existing=True,
        misfire_grace_time=INTRADAY_MISFIRE_GRACE_SECONDS,
    )
    # Webhook delivery (every minute — HMAC-signed event pushes).
    scheduler.add_job(
        webhook_delivery_job.run,
        webhook_delivery_job.build_trigger(),
        id=webhook_delivery_job.JOB_ID,
        replace_existing=True,
    )
    # Weekly review (Monday 07:40 — decision quality report for the agent).
    scheduler.add_job(
        weekly_review_job.run,
        weekly_review_job.build_trigger(),
        id=weekly_review_job.JOB_ID,
        replace_existing=True,
    )
    # Snowball follow-count daily snapshot (15:40 weekdays — attention panel,
    # no history API, forward-only accumulation).
    scheduler.add_job(
        xq_follow_job.run,
        xq_follow_job.build_trigger(),
        id=xq_follow_job.JOB_ID,
        replace_existing=True,
    )
    # EM limit-up pools daily snapshot (17:45 weekdays — 封单/首封/炸板/连板
    # panel; pool API keeps only ~2 weeks, forward-only accumulation).
    scheduler.add_job(
        zt_pool_snapshot_job.run,
        zt_pool_snapshot_job.build_trigger(),
        id=zt_pool_snapshot_job.JOB_ID,
        replace_existing=True,
    )
    # Trading-session briefs (10:00 / 12:00 / 14:30 weekdays — user's rhythm).
    for _bt in ("open", "midday", "action"):
        scheduler.add_job(
            getattr(trading_brief_job, f"run_{_bt}"),
            trading_brief_job.build_trigger(_bt),
            id=f"{trading_brief_job.JOB_ID}_{_bt}",
            replace_existing=True,
            misfire_grace_time=INTRADAY_MISFIRE_GRACE_SECONDS,
        )
    # T4: weekly R5c allocation decision (Monday, before the update cron).
    scheduler.add_job(
        allocation_decide_job.run,
        allocation_decide_job.build_trigger(),
        id=allocation_decide_job.JOB_ID,
        replace_existing=True,
    )
    # G4: S-3 backtest paper intake (after regular intake, before update).
    scheduler.add_job(
        paper_s3_intake_job.run,
        paper_s3_intake_job.build_trigger(),
        id=paper_s3_intake_job.JOB_ID,
        replace_existing=True,
    )
    # Backtest mirror — disabled 2026-12-19 (audit #3 option A): kept
    # registered as a no-op so existing health/log references stay valid;
    # the HK live paper ledger is canonical.
    scheduler.add_job(
        paper_backtest_mirror_job.run,
        paper_backtest_mirror_job.build_trigger(),
        id=paper_backtest_mirror_job.JOB_ID,
        replace_existing=True,
    )
    # (second registration removed OPT-139: duplicate of the block above;
    # same id + replace_existing made it harmless but confusing)
    # TIP-012: research report ingestion (研报 → Alpha channel)
    scheduler.add_job(
        research_report_job.run,
        research_report_job.build_trigger(),
        id=research_report_job.JOB_ID,
        replace_existing=True,
    )
    # TIP-015: decision archive snapshot + T+1 outcome feedback
    scheduler.add_job(
        decision_snapshot_job.run,
        decision_snapshot_job.build_trigger(),
        id=decision_snapshot_job.JOB_ID,
        replace_existing=True,
    )
    scheduler.add_job(
        decision_outcome_job.run,
        decision_outcome_job.build_trigger(),
        id=decision_outcome_job.JOB_ID,
        replace_existing=True,
    )
    # TIP-015: extract brief actions → match executions → track outcomes
    scheduler.add_job(
        decision_action_job.run,
        decision_action_job.build_trigger(),
        id=decision_action_job.JOB_ID,
        replace_existing=True,
    )
    # 14:30 confirmation loop: fill next-session fills / deviations onto the
    # same daily_confirm row (weekdays 18:55, before factor_live_append 19:00).
    scheduler.add_job(
        daily_confirm_reconcile_job.run,
        daily_confirm_reconcile_job.build_trigger(),
        id=daily_confirm_reconcile_job.JOB_ID,
        replace_existing=True,
    )
    # Timeline warmup: past-year single-track (08:20 weekdays) -> file cache for <100ms loads
    scheduler.add_job(
        timeline_warmup_job.run,
        timeline_warmup_job.build_trigger(),
        id=timeline_warmup_job.JOB_ID,
        replace_existing=True,
    )
    # Factor live overlay (weekdays 19:00 — append new closed S-gap/Harbor
    # trades + recompute the parking path; read-only replay, fail-open).
    scheduler.add_job(
        factor_live_job.run,
        factor_live_job.build_trigger(),
        id=factor_live_job.JOB_ID,
        replace_existing=True,
    )
    # Factor vault daily refresh (weekdays 19:10 — read-only file recompute,
    # never touches live params/orders/broker; fail-open keeps yesterday).
    scheduler.add_job(
        factor_vault_job.run,
        factor_vault_job.build_trigger(),
        id=factor_vault_job.JOB_ID,
        replace_existing=True,
    )
    # S-gap decay daily refresh (weekdays 19:15 — revival_pos step-up emits
    # sgap_revival; fail-open keeps yesterday on error).
    scheduler.add_job(
        sgap_decay_job.run,
        sgap_decay_job.build_trigger(),
        id=sgap_decay_job.JOB_ID,
        replace_existing=True,
    )
    # After-close strategy alerts (weekdays 19:20 — decay / revival / excess
    # delta pack for chat; read-only against the vault, advice only).
    scheduler.add_job(
        strategy_alerts_job.run,
        strategy_alerts_job.build_trigger(),
        id=strategy_alerts_job.JOB_ID,
        replace_existing=True,
    )
    # 2-state paper log (weekdays 19:25 — after the close-fed timelines exist).
    # Scoreboard only: no orders, no settings write, failure does not page.
    scheduler.add_job(
        regime_paper_job.run,
        regime_paper_job.build_trigger(),
        id=regime_paper_job.JOB_ID,
        replace_existing=True,
    )
    # Track 3: Morning Brief (AM 08:30 + PM 12:30 Asia/Shanghai, weekdays)
    scheduler.add_job(
        lambda: morning_brief_job.run(brief_type="morning"),
        morning_brief_job.build_am_trigger(),
        id=morning_brief_job.JOB_ID_AM,
        replace_existing=True,
        misfire_grace_time=INTRADAY_MISFIRE_GRACE_SECONDS,
    )
    scheduler.add_job(
        lambda: morning_brief_job.run(brief_type="midday"),
        morning_brief_job.build_pm_trigger(),
        id=morning_brief_job.JOB_ID_PM,
        replace_existing=True,
        misfire_grace_time=INTRADAY_MISFIRE_GRACE_SECONDS,
    )
    # EOD-chain restart catch-up: a few seconds after startup, re-run any
    # close-time step the restart skipped (see catchup_missed_eod_chain).
    scheduler.add_job(
        catchup_missed_eod_chain,
        DateTrigger(run_date=datetime.now(tz=UTC) + timedelta(seconds=3)),
        id="eod_chain_startup_catchup",
        replace_existing=True,
    )
    return scheduler


def _cst_now() -> datetime:
    return datetime.now(tz=ZoneInfo("Asia/Shanghai"))


def _automation_applied_today(day_iso: str) -> bool:
    """True when the pool automation applied a non-skipped run for ``day_iso``.

    A SKIPPED run (``close_sync_not_ready`` after a late start) records
    ``success=True`` in ``sync_job_record`` but never built the pool — the
    chain used to stop there and never retry once close_sync landed in the
    evening (2026-09-17 fix: 09-15/16 lost both days' pools).
    """
    try:
        from data_sync_service.db.watchlist_automation import automation_applied_on

        return bool(automation_applied_on(day_iso))
    except Exception:  # noqa: BLE001
        return False  # DB error → treat as not done; the retry is idempotent


def catchup_missed_eod_chain() -> None:
    """Re-run today's EOD chain steps missed by a backend restart.

    The in-process APScheduler keeps jobs in an in-memory job store: when the
    process restarts AFTER a cron fire time, ``add_job`` schedules the NEXT
    occurrence and the missed run is silently dropped (misfire_grace_time
    only applies to jobs already in the store). A dev restart around the
    close-time window therefore loses the whole chain — 2026-08-10: 17:30
    watchlist_automation and 18:15 cn_industry_post_close_sync both skipped
    while close_sync (17:10) and hk_daily_full (17:51) fired fine.

    Fired once, ~3s after startup. Each step is guarded by its own
    ``sync_job_record`` today-row, so the normal scheduled path is untouched.
    Time-of-day guards sit AFTER each cron slot to avoid racing a fire that
    is about to happen (or just happened) normally.

    2026-08-25 extension: startup self-heal for cross-day miss (e.g. process
    closed 2026-08-24 18:00 before EOD chain → 2026-08-25 10:00 health stale).
    Calls stock_close_sync pre-close catchup for the latest open date even
    before 17:35, then heals watchlist/mainline regardless of clock.
    """
    logger = logging.getLogger(__name__)
    from data_sync_service.db.sync_job_record import get_last_success, get_today_run
    from data_sync_service.service.trade_calendar_utils import last_open_date_on_or_before

    now = _cst_now()
    # --- cross-day self-heal (any time on a weekday) ---
    # If yesterday was an open day but stock_close_sync never landed for it,
    # run pre-close catchup immediately — sync_close() internally caps end_date
    # to yesterday before 17:05, so it never races today's unfinished close.
    try:
        from data_sync_service.db.trade_calendar import is_trading_day as _is_td2

        _is_today_open2 = _is_td2("SSE", now.date()) is True
        _before_close2 = now.hour * 60 + now.minute < 17 * 60 + 5
        if _is_today_open2 and _before_close2:
            from datetime import timedelta as _td2

            latest_open = last_open_date_on_or_before(now.date() - _td2(days=1), exchange="SSE")
        else:
            latest_open = last_open_date_on_or_before(now.date(), exchange="SSE")
        if latest_open and now.weekday() < 5:
            last_ok = get_last_success("stock_close_sync")
            marker = str((last_ok or {}).get("last_ts_code") or "")
            need_close = False
            if not last_ok or not last_ok.get("success"):
                need_close = True
            elif len(marker) == 8 and marker.isdigit():
                try:
                    from datetime import date as _date

                    mdate = _date.fromisoformat(f"{marker[:4]}-{marker[4:6]}-{marker[6:8]}")
                    if mdate < latest_open:
                        need_close = True
                except ValueError:
                    need_close = True
            else:
                need_close = True
            if need_close:
                logger.info(
                    "startup self-heal: stock_close_sync stale (last %s < latest_open %s) — running pre-close catchup",
                    marker or "none",
                    latest_open.isoformat(),
                )
                try:
                    close_sync_job.run()
                except Exception:  # noqa: BLE001
                    logger.warning(
                        "startup self-heal: stock_close_sync catchup failed", exc_info=True
                    )
    except Exception:  # noqa: BLE001
        logger.warning("startup self-heal: close check failed", exc_info=True)

    from data_sync_service.service.trade_calendar_utils import is_non_trading_day

    if is_non_trading_day(now.date()):
        return
    from data_sync_service.service.close_sync import is_close_sync_record_ready

    close_ok = is_close_sync_record_ready(get_today_run("stock_close_sync"), now.date())
    # warm close_ok from cross-day heal: if we just caught up latest_open,
    # todayRun may still be None before close — treat latest_open success as ok.
    # Before today's close on a trading day, today's close cannot exist yet;
    # compare against the latest OPEN day strictly before today so the
    # cross-day watchlist/mainline heal below is reachable.
    if not close_ok:
        try:
            from datetime import timedelta as _td_close

            from data_sync_service.db.trade_calendar import is_trading_day as _is_td_close

            _today_open_close = _is_td_close("SSE", now.date()) is True
            _before_close = now.hour * 60 + now.minute < 17 * 60 + 5
            ref_date = (
                now.date() - _td_close(days=1)
                if (_today_open_close and _before_close)
                else now.date()
            )
            latest_open2 = last_open_date_on_or_before(ref_date, exchange="SSE")
            last_ok2 = get_last_success("stock_close_sync")
            m2 = str((last_ok2 or {}).get("last_ts_code") or "")
            if latest_open2 and len(m2) == 8 and m2 == latest_open2.strftime("%Y%m%d"):
                close_ok = True
        except Exception:
            pass
    if not close_ok:
        return

    def already(job_type: str) -> bool:
        return bool((get_today_run(job_type) or {}).get("success"))

    # --- cross-day watchlist/mainline heal (any time) ---
    # Yesterday's scores/mainline should be healed at 10:00 startup, not 17:35.
    try:
        from data_sync_service.db.trade_calendar import is_trading_day as _is_td

        _is_today_open = _is_td("SSE", now.date()) is True
        _before_close = now.hour * 60 + now.minute < 17 * 60 + 5
        if _is_today_open and _before_close:
            # today not settled yet — heal through yesterday
            from datetime import timedelta as _td

            latest_open3 = last_open_date_on_or_before(now.date() - _td(days=1), exchange="SSE")
        else:
            latest_open3 = last_open_date_on_or_before(now.date(), exchange="SSE")
        if latest_open3:
            ws_ok = get_last_success("watchlist_automation")
            wsm = str((ws_ok or {}).get("last_ts_code") or "")
            need_ws = False
            if not ws_ok or not ws_ok.get("success"):
                need_ws = True
            elif len(wsm) == 8 and wsm.isdigit():
                try:
                    from datetime import date as _date2

                    if _date2.fromisoformat(f"{wsm[:4]}-{wsm[4:6]}-{wsm[6:8]}") < latest_open3:
                        need_ws = True
                except ValueError:
                    need_ws = True
            else:
                # watchlist uses uuid marker on old runs — fall back to date check via sync_at
                try:
                    from datetime import datetime as _dt

                    sa = _dt.fromisoformat(str(ws_ok.get("sync_at")))
                    if sa.astimezone(ZoneInfo("Asia/Shanghai")).date() < latest_open3:
                        need_ws = True
                except Exception:
                    need_ws = True
            if need_ws:
                logger.info(
                    "startup self-heal: watchlist_automation stale (last %s < latest_open %s) — running",
                    wsm or "none",
                    latest_open3.isoformat(),
                )
                try:
                    watchlist_automation_job.run()
                except Exception:  # noqa: BLE001
                    logger.warning("startup self-heal: watchlist_automation failed", exc_info=True)
            # mainline follows watchlist; heal if still stale after watchlist
            cn_ok = get_last_success("cn_industry_post_close_sync")
            # cn_industry uses no marker — use sync_at date
            try:
                from datetime import datetime as _dt2

                cn_date = (
                    _dt2.fromisoformat(str(cn_ok.get("sync_at")))
                    .astimezone(ZoneInfo("Asia/Shanghai"))
                    .date()
                    if cn_ok and cn_ok.get("sync_at")
                    else None
                )
                if not cn_ok or not cn_ok.get("success") or not cn_date or cn_date < latest_open3:
                    logger.info("startup self-heal: cn_industry_post_close_sync stale — running")
                    try:
                        cn_industry_post_close_job.run()
                    except Exception:  # noqa: BLE001
                        logger.warning("startup self-heal: cn_industry failed", exc_info=True)
            except Exception:
                pass
    except Exception:  # noqa: BLE001
        logger.warning("startup self-heal: watchlist/mainline check failed", exc_info=True)

    # watchlist_automation cron: 17:30 — catch up only after its slot
    # (17:35 avoids racing the normal 17:30 fire when started just before).
    # A SKIPPED run (close_sync late) counts as NOT done: the chain must retry
    # once close lands late in the evening (09-15/16 both lost the day's pool
    # because the 17:30 pass skipped and the catch-up trusted its record).
    watchlist_applied = _automation_applied_today(now.date().isoformat())
    watchlist_retried = False
    if (now.hour, now.minute) >= (17, 35) and not watchlist_applied:
        logger.info("eod chain catchup: watchlist_automation missed/skipped (restart) — re-running")
        try:
            watchlist_automation_job.run()
            watchlist_retried = _automation_applied_today(now.date().isoformat())
        except Exception:  # noqa: BLE001
            logger.warning("eod chain catchup: watchlist_automation run failed", exc_info=True)
        watchlist_applied = _automation_applied_today(now.date().isoformat())
    # paper_s3_intake cron: 17:42 — needs today's applied scores from the step
    # above; 17:45 avoids racing the normal 17:42 fire. A skipped/failed row
    # (success=False) is not done. Idempotent re-runs are safe (per-symbol/day
    # dedupe) even in the 17:42-17:45 double-run window. When the automation
    # was just retried, re-run the intake even if a (stale, pre-close-scores)
    # successful run exists — it must see the refreshed close scores.
    s3_done = bool((get_today_run("paper_s3_intake_CN") or {}).get("success")) and bool(
        (get_today_run("paper_s3_intake_HK") or {}).get("success")
    )
    if (
        (now.hour, now.minute) >= (17, 45)
        and (watchlist_retried or watchlist_applied)
        and (watchlist_retried or not s3_done)
    ):
        logger.info("eod chain catchup: paper_s3_intake missed (restart) — re-running")
        try:
            paper_s3_intake_job.run()
        except Exception:  # noqa: BLE001
            logger.warning("eod chain catchup: paper_s3_intake run failed", exc_info=True)
    # paper_trading_update cron: 17:45 — 17:50 avoids racing the normal fire.
    if (now.hour, now.minute) >= (17, 50) and not already("paper_trading_update"):
        logger.info("eod chain catchup: paper_trading_update missed (restart) — re-running")
        try:
            paper_trading_update_job.run()
        except Exception:  # noqa: BLE001
            logger.warning("eod chain catchup: paper_trading_update run failed", exc_info=True)
    # cn_industry_post_close_sync cron: 18:15 — 18:25 avoids the race.
    if (now.hour, now.minute) >= (18, 25) and not already("cn_industry_post_close_sync"):
        logger.info("eod chain catchup: cn_industry_post_close_sync missed (restart) — re-running")
        try:
            cn_industry_post_close_job.run()
        except Exception:  # noqa: BLE001
            logger.warning(
                "eod chain catchup: cn_industry_post_close_sync run failed", exc_info=True
            )
    # paper_backtest_mirror cron: 18:05 — kept for record continuity; run()
    # is a no-op since 2026-12-19 (audit #3 option A).
    if (now.hour, now.minute) >= (18, 10) and not already("paper_backtest_mirror"):
        logger.info("eod chain catchup: paper_backtest_mirror missed (restart) — re-running")
        try:
            paper_backtest_mirror_job.run()
        except Exception:  # noqa: BLE001
            logger.warning("eod chain catchup: paper_backtest_mirror run failed", exc_info=True)
    # sleeve_etf_daily_sync cron: 17:25 — catch up before the 18:20 sleeve
    # mirror needs today's ETF bars (17:30 guard avoids racing the normal fire).
    if (now.hour, now.minute) >= (17, 30) and not already("sleeve_etf_daily_sync"):
        logger.info("eod chain catchup: sleeve_etf_daily_sync missed (restart) — re-running")
        try:
            etf_daily_job.run()
        except Exception:  # noqa: BLE001
            logger.warning("eod chain catchup: sleeve_etf_daily_sync run failed", exc_info=True)
    # sleeve_paper_auto cron: 18:20 — 18:25 avoids the race; mirrors the
    # Harbor ETF parking decision into the paper book (needs today's CN
    # close data). 2026-09-14: a restart before 18:20 silently dropped the
    # day's mirror and the core recon went red (缺买) until the next session;
    # the other chain steps self-heal, this one did not.
    if (now.hour, now.minute) >= (18, 25) and not already("sleeve_paper_auto"):
        logger.info("eod chain catchup: sleeve_paper_auto missed (restart) — re-running")
        try:
            sleeve_paper_job.run()
        except Exception:  # noqa: BLE001
            logger.warning("eod chain catchup: sleeve_paper_auto run failed", exc_info=True)
    # bar_5min_close cron: 18:40 — 18:45 avoids the race. Fetches the day's
    # 14:30 prints and then refreshes the 星舰 pool (OPT-219): the 17:30
    # automation ran before the fill panel existed.
    if (now.hour, now.minute) >= (18, 45) and not already("bar_5min_close"):
        logger.info("eod chain catchup: bar_5min_close missed (restart) — re-running")
        try:
            bar_5min_job.run()
        except Exception:  # noqa: BLE001
            logger.warning("eod chain catchup: bar_5min_close run failed", exc_info=True)
    # daily_confirm_reconcile cron: 18:55 — 19:00 guard.
    if (now.hour, now.minute) >= (19, 0) and not already("daily_confirm_reconcile"):
        logger.info("eod chain catchup: daily_confirm_reconcile missed (restart) — re-running")
        try:
            daily_confirm_reconcile_job.run()
        except Exception:  # noqa: BLE001
            logger.warning("eod chain catchup: daily_confirm_reconcile run failed", exc_info=True)
    # factor_live_append cron: 19:00 — 19:05 guard.
    if (now.hour, now.minute) >= (19, 5) and not already("factor_live_append"):
        logger.info("eod chain catchup: factor_live_append missed (restart) — re-running")
        try:
            factor_live_job.run()
        except Exception:  # noqa: BLE001
            logger.warning("eod chain catchup: factor_live_append run failed", exc_info=True)
    # factor_vault_refresh cron: 19:10 — 19:15 guard.
    if (now.hour, now.minute) >= (19, 15) and not already("factor_vault_refresh"):
        logger.info("eod chain catchup: factor_vault_refresh missed (restart) — re-running")
        try:
            factor_vault_job.run()
        except Exception:  # noqa: BLE001
            logger.warning("eod chain catchup: factor_vault_refresh run failed", exc_info=True)
    # sgap_decay_refresh cron: 19:15 — 19:20 guard.
    if (now.hour, now.minute) >= (19, 20) and not already("sgap_decay_refresh"):
        logger.info("eod chain catchup: sgap_decay_refresh missed (restart) — re-running")
        try:
            sgap_decay_job.run()
        except Exception:  # noqa: BLE001
            logger.warning("eod chain catchup: sgap_decay_refresh run failed", exc_info=True)
    # strategy_alerts_refresh cron: 19:20 — 19:25 guard.
    if (now.hour, now.minute) >= (19, 25) and not already("strategy_alerts_refresh"):
        logger.info("eod chain catchup: strategy_alerts_refresh missed (restart) — re-running")
        try:
            strategy_alerts_job.run()
        except Exception:  # noqa: BLE001
            logger.warning("eod chain catchup: strategy_alerts_refresh run failed", exc_info=True)
    # regime_paper_append cron: 19:25 — after factor_live (19:00) has been
    # able to warm the frozen timelines this log reads. 19:30 avoids racing
    # the normal fire. Idempotent: dates already in the CSV are skipped.
    if (now.hour, now.minute) >= (19, 30) and not already("regime_paper_append"):
        logger.info("eod chain catchup: regime_paper_append missed (restart) — re-running")
        try:
            regime_paper_job.run()
        except Exception:  # noqa: BLE001
            logger.warning("eod chain catchup: regime_paper_append run failed", exc_info=True)
