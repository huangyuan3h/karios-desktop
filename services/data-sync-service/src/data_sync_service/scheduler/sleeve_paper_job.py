"""Harbor parking auto-configuration for the paper book.

Weekdays 18:20 Asia/Shanghai — after close_sync (17:10), watchlist_automation
(17:30) and cn_industry_post_close (17:35), mirror the Harbor idle-cash ETF
parking decision into paper_trades: signal on the T close, fill/buy at the
T+1 open (`resolve_next_open_fill`), close the leg on SELL_TO_REPO / ROTATE.
Idempotent by design.

Rule: B11 `docs/backtests/stable/etf-parking-baseline-2026-09-13.md`.
"""

from __future__ import annotations

import logging
from datetime import date

from apscheduler.triggers.cron import CronTrigger

from data_sync_service.db.sync_job_record import insert_record
from data_sync_service.service.sleeve_paper_auto import apply_sleeve_to_paper

logger = logging.getLogger(__name__)

JOB_ID = "sleeve_paper_auto"
RECON_JOB_ID = "sleeve_paper_recon"  # OPT-151: daily core-leg expected-vs-actual
CRON_EXPRESSION = "20 18 * * mon-fri"  # weekdays 18:20 Asia/Shanghai
TIMEZONE = "Asia/Shanghai"


def build_trigger() -> CronTrigger:
    return CronTrigger.from_crontab(CRON_EXPRESSION, timezone=TIMEZONE)


def is_trading_day(exchange: str, cal_date: date) -> bool | None:
    """Lazy wrapper so tests can patch either this symbol or the DB helper."""
    from data_sync_service.db.trade_calendar import is_trading_day as _is_trading_day

    return _is_trading_day(exchange, cal_date)


def run() -> None:
    from data_sync_service.service.multi_asset_sleeve import sleeve_etf_bars_landed
    from data_sync_service.service.trade_calendar_utils import shanghai_today

    today = shanghai_today()
    day = today.isoformat()
    try:
        trading_flag = is_trading_day("SSE", today)
    except Exception as exc:  # noqa: BLE001
        logger.warning("sleeve_paper_auto trading-day check failed: %s", exc)
        trading_flag = None
    if trading_flag is not True:
        insert_record(JOB_ID, success=True, error_message="not a trading day — skip")
        logger.info("sleeve_paper_auto skipped %s: not a trading day", day)
        return
    try:
        bars_landed = sleeve_etf_bars_landed(day)
    except Exception as exc:  # noqa: BLE001
        logger.warning("sleeve_paper_auto ETF freshness check failed: %s", exc)
        bars_landed = False
    if not bars_landed:
        msg = f"ETF bars not landed for {day} — skip"
        insert_record(JOB_ID, success=False, error_message=msg)
        logger.warning("sleeve_paper_auto skipped %s: ETF bars not landed", day)
        return
    try:
        out = apply_sleeve_to_paper(day=day)
    except Exception as exc:  # noqa: BLE001
        logger.exception("sleeve_paper_auto: %s", exc)
        insert_record(JOB_ID, success=False, error_message=str(exc))
        return
    insert_record(JOB_ID, success=True)
    logger.info("sleeve_paper_auto %s: %s (%s)", day, out.get("action"), out.get("reason"))
    # C) Trail fire must reach Bark on the close-of-signal day, not only at the
    # next 14:30 adjust. Reads the LIVE registry (not the paper book) and emits
    # once per day+symbol while the leg remains held. Fail-open.
    try:
        from data_sync_service.service.daily_adjust import emit_trail_if_active

        alert = emit_trail_if_active(day)
        if alert:
            logger.info(
                "sleeve_paper_auto %s: trail alert pushed (%s pending=%s)",
                day,
                alert.get("symbol"),
                alert.get("pendingOpenSell"),
            )
    except Exception as exc:  # noqa: BLE001
        logger.warning("sleeve_paper_auto: trail alert failed: %s", exc)
    _run_recon(day)


def _run_recon(day: str) -> None:
    """OPT-151: after the mirror, reconcile expected-vs-actual into
    sync_job_record so a paper/book gap surfaces in the watchdog and the
    notifications hub (never raises)."""
    try:
        from data_sync_service.service.sleeve_paper_recon import sleeve_paper_recon

        recon = sleeve_paper_recon(day=day)
    except Exception as exc:  # noqa: BLE001
        logger.exception("sleeve_paper_recon: %s", exc)
        insert_record(RECON_JOB_ID, success=False, error_message=str(exc))
        return
    if recon.get("ok"):
        insert_record(RECON_JOB_ID, success=True)
        return
    mismatches = (
        (recon.get("missedBuys") or [])
        + (recon.get("missedSells") or [])
        + (recon.get("extraOpens") or [])
    )
    insert_record(
        RECON_JOB_ID,
        success=False,
        error_message=f"core recon mismatch: {', '.join(mismatches) or recon.get('error') or 'unknown'}",
    )
    logger.warning("sleeve_paper_recon %s mismatch: %s", day, mismatches)
