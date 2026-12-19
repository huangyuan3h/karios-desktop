"""Catch-up close sync job to heal missed runs (e.g. sleep)."""

from __future__ import annotations

import logging
import threading
from datetime import datetime
from zoneinfo import ZoneInfo

from apscheduler.triggers.cron import CronTrigger

from data_sync_service.db.sync_job_record import get_today_run, insert_record
from data_sync_service.service.close_sync import JOB_TYPE as CLOSE_JOB_TYPE
from data_sync_service.service.close_sync import sync_close
from data_sync_service.service.post_close_sync import run_post_close_sync

logger = logging.getLogger(__name__)

JOB_ID = "close_sync_catchup"
# Every 10 minutes after close time on weekdays (Asia/Shanghai).
CRON_EXPRESSION = "*/10 17-23 * * mon-fri"
TIMEZONE = "Asia/Shanghai"

# Shared with close_sync_job: non-blocking acquire prevents concurrent
# close-sync / catch-up runs from racing each other.
CLOSE_SYNC_LOCK = threading.Lock()


def build_trigger() -> CronTrigger:
    return CronTrigger.from_crontab(CRON_EXPRESSION, timezone=TIMEZONE)


def run() -> None:
    if not CLOSE_SYNC_LOCK.acquire(blocking=False):
        logger.info("close_sync_catchup skipped: another close sync is already in flight")
        return
    try:
        # Avoid running when close sync already succeeded today.
        today_run = get_today_run(CLOSE_JOB_TYPE)
        if today_run and bool(today_run.get("success")):
            return

        now_cn = datetime.now(ZoneInfo("Asia/Shanghai"))
        logger.info("close_sync_catchup tick at %s", now_cn.isoformat())
        try:
            result = sync_close(exchange="SSE", force=True)
            if result.get("ok"):
                if result.get("skipped"):
                    logger.info("close_sync_catchup skipped: %s", result.get("message", ""))
                    insert_record(
                        JOB_ID,
                        success=True,
                        last_ts_code=result.get("message"),
                        error_message="skipped",
                    )
                    return
                logger.info(
                    "close_sync_catchup ok: daily=%s adj_factor=%s dates=%s",
                    result.get("updated_daily_rows", 0),
                    result.get("updated_adj_factor_rows", 0),
                    result.get("trade_dates", []),
                )
                insert_record(
                    JOB_ID,
                    success=True,
                    last_ts_code=",".join(result.get("trade_dates") or []),
                    error_message=None,
                )
                post = run_post_close_sync()
                logger.info("close_sync_catchup post_close_sync: %s", post)
            else:
                logger.warning("close_sync_catchup failed: %s", result.get("error", "unknown"))
                insert_record(
                    JOB_ID,
                    success=False,
                    last_ts_code=None,
                    error_message=result.get("error", "unknown"),
                )
        except Exception as exc:
            logger.warning("close_sync_catchup crashed: %s", exc)
            insert_record(JOB_ID, success=False, error_message=str(exc))
    finally:
        CLOSE_SYNC_LOCK.release()
