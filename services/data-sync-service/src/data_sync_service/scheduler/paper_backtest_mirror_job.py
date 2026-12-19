"""Disabled: replay of the S-3 backtest engine into the paper book.

2026-12-19 (audit #3, option A): HK keeps its independent live paper ledger.
This job used to spawn ``scripts/mirror_backtest_to_paper.py --market HK``
daily at 18:05, which did ``DELETE FROM paper_trades WHERE source='S3HK'``
and re-inserted the backtest engine's trades — overwriting the live HK paper
ledger written by the 17:42 HK live intake. The job id stays registered so
existing health/log references keep working, but ``run()`` is now a no-op
that records a disabled status and never deletes or rewrites paper_trades.
"""

from __future__ import annotations

import logging

from apscheduler.triggers.cron import CronTrigger  # type: ignore[import-not-found]

from data_sync_service.db.sync_job_record import insert_record

logger = logging.getLogger(__name__)

JOB_ID = "paper_backtest_mirror"
# Daily 18:05 Asia/Shanghai — retained so the scheduler wiring stays stable.
CRON_EXPRESSION = "5 18 * * *"
TIMEZONE = "Asia/Shanghai"

DISABLED_MESSAGE = "disabled: HK live paper ledger is canonical (audit #3 option A)"


def build_trigger() -> CronTrigger:
    return CronTrigger.from_crontab(CRON_EXPRESSION, timezone=TIMEZONE)


def run() -> None:
    """No-op: record disabled status (success=True so it never pages)."""
    insert_record(JOB_ID, success=True, error_message=DISABLED_MESSAGE)
    logger.info("paper_backtest_mirror %s", DISABLED_MESSAGE)
