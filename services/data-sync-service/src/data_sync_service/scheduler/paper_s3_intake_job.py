"""Paper-trading S-3 intake cron (G4).

Runs at 17:42 Asia/Shanghai on weekdays — after watchlist_automation
(17:30, scores fresh) and the regular paper intake (17:40), 3 minutes before
paper_trading_update (17:45). Paper-trades today's S-3 backtest candidates
(score>=65 · RS>=50% · regime!=Weak · mainline · panic cooldown) so the
paper record probes the S-3 strategy out of sample.

2026-08-10 (HK parallel line): the same job also runs the HK line intake
(source='S3HK', HSI/HSTECH regime gates) right after the CN one — both
markets paper-trade their own candidates independently.

Idempotent on (symbol, entry_date, side) — re-running the same day is a no-op.
"""

from __future__ import annotations

import logging
from datetime import UTC, datetime

from apscheduler.triggers.cron import CronTrigger

from data_sync_service.db.sync_job_record import get_today_run, insert_record
from data_sync_service.service.paper_s3 import run_intake_s3

logger = logging.getLogger(__name__)

JOB_ID = "paper_s3_intake"
# Weekdays 17:42 Asia/Shanghai (after paper_trading_intake 17:40).
CRON_EXPRESSION = "42 17 * * mon-fri"
TIMEZONE = "Asia/Shanghai"
CLOSE_JOB_ALIASES = ("stock_close_sync", "close_sync")
SKIP_NOT_READY = "skipped: close_sync_or_watchlist_not_ready"
MARKETS = ("CN", "HK")


def build_trigger() -> CronTrigger:
    return CronTrigger.from_crontab(CRON_EXPRESSION, timezone=TIMEZONE)


def _today_iso_utc() -> str:
    return datetime.now(tz=UTC).date().isoformat()


def _close_sync_ready() -> bool:
    for alias in CLOSE_JOB_ALIASES:
        rec = get_today_run(alias)
        if bool((rec or {}).get("success")):
            return True
    return False


def _watchlist_applied(today: str) -> bool:
    try:
        from data_sync_service.db.watchlist_automation import automation_applied_on

        return bool(automation_applied_on(today))
    except Exception as exc:  # noqa: BLE001
        logger.warning("paper_s3_intake watchlist readiness check failed: %s", exc)
        return False


def intake_succeeded_today() -> bool:
    """True only when both markets have a successful intake run today."""
    for market in MARKETS:
        rec = get_today_run(f"{JOB_ID}_{market}")
        if not bool((rec or {}).get("success")):
            return False
    return True


def run() -> None:
    today = _today_iso_utc()
    close_ok = _close_sync_ready()
    watchlist_ok = _watchlist_applied(today)
    if not (close_ok and watchlist_ok):
        # Never score S-3 on stale/missing bars or pre-close scores. Record a
        # non-success row (the watchdog / catch-up treats it as missing) and
        # wait for the applied-watchlist trigger or later retry.
        for market in MARKETS:
            insert_record(
                f"{JOB_ID}_{market}",
                success=False,
                error_message=SKIP_NOT_READY,
            )
        logger.warning(
            "paper_s3_intake skipped %s: close_sync_ready=%s watchlist_applied=%s",
            today,
            close_ok,
            watchlist_ok,
        )
        return

    for market in MARKETS:
        try:
            summary = run_intake_s3(trade_date=today, market=market)
        except Exception as exc:  # noqa: BLE001
            insert_record(f"{JOB_ID}_{market}", success=False, error_message=str(exc))
            logger.warning("paper_s3_intake[%s] failed: %s", market, exc)
            continue

        if "error" in summary:
            insert_record(
                f"{JOB_ID}_{market}", success=False, error_message=str(summary.get("error"))
            )
            logger.warning("paper_s3_intake[%s] partial: %s", market, summary)
            continue

        insert_record(f"{JOB_ID}_{market}", success=True)
        logger.info(
            "paper_s3_intake[%s] ok: %s -> %d candidates, %d inserted, %d skipped (%s)",
            market,
            today,
            summary.get("candidates", 0),
            summary.get("inserted", 0),
            summary.get("skipped", 0),
            summary.get("skippedReasons", {}),
        )
