"""Paper-trading update cron (OPT-049).

Runs at 17:45 Asia/Shanghai on weekdays — after close_sync has settled the
day's bars and after the intake crons. For every open trade, looks up today's
close, updates pnl_pct / holding_days, and applies close conditions.

P1-4: the job gates on (1) today (Asia/Shanghai) being an SSE trading day and
(2) today's stock_close_sync having succeeded — never settle exits on stale
bars or on a holiday. It also dates the run in Asia/Shanghai rather than UTC.
"""

from __future__ import annotations

import logging

from apscheduler.triggers.cron import CronTrigger

from data_sync_service.db.sync_job_record import get_today_run, insert_record
from data_sync_service.service.close_sync import is_close_sync_record_ready
from data_sync_service.service.paper_trading import run_update
from data_sync_service.service.trade_calendar_utils import (
    is_non_trading_day,
    shanghai_today,
)

logger = logging.getLogger(__name__)

JOB_ID = "paper_trading_update"
# Weekdays 17:45 Asia/Shanghai (after paper_trading_intake 17:40).
CRON_EXPRESSION = "45 17 * * mon-fri"
TIMEZONE = "Asia/Shanghai"
CLOSE_JOB_ALIASES = ("stock_close_sync", "close_sync")
ERROR_CLOSE_SYNC_NOT_READY = "close_sync_not_ready"
SKIP_NOT_TRADING_DAY = "not a trading day — skip"


def build_trigger() -> CronTrigger:
    return CronTrigger.from_crontab(CRON_EXPRESSION, timezone=TIMEZONE)


def _close_sync_ready() -> bool:
    """True when today's stock_close_sync (or legacy alias) covers today."""
    try:
        target = shanghai_today()
        for alias in CLOSE_JOB_ALIASES:
            rec = get_today_run(alias)
            if is_close_sync_record_ready(rec, target):
                return True
    except Exception as exc:  # noqa: BLE001 — fail closed: stale bars must not settle
        logger.warning("paper_trading_update close_sync readiness check failed: %s", exc)
    return False


def run() -> None:
    today_date = shanghai_today()
    today = today_date.isoformat()
    if is_non_trading_day(today_date):
        insert_record(JOB_ID, success=True, error_message=SKIP_NOT_TRADING_DAY)
        logger.info("paper_trading_update skipped %s: not a trading day", today)
        return
    if not _close_sync_ready():
        insert_record(JOB_ID, success=False, error_message=ERROR_CLOSE_SYNC_NOT_READY)
        logger.warning("paper_trading_update skipped %s: %s", today, ERROR_CLOSE_SYNC_NOT_READY)
        return
    try:
        summary = run_update(today_iso=today)
    except Exception as exc:  # noqa: BLE001
        insert_record(JOB_ID, success=False, error_message=str(exc))
        logger.warning("paper_trading_update failed: %s", exc)
        return

    if "error" in summary:
        insert_record(JOB_ID, success=False, error_message=str(summary.get("error")))
        logger.warning("paper_trading_update partial: %s", summary)
        return

    insert_record(JOB_ID, success=True)
    logger.info(
        "paper_trading_update ok: %s -> %d scanned, %d updated, %d closed (%s)",
        today,
        summary.get("scanned", 0),
        summary.get("updated", 0),
        summary.get("closed", 0),
        summary.get("closeReasons", {}),
    )
