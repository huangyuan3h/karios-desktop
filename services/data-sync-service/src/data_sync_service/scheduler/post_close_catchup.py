"""Idempotent post-close downstream catch-up after close_sync succeeds.

When a laptop sleeps through the 17:30-18:40 chain (or close_sync itself is
delayed until late evening), the scheduled downstream jobs were skipped /
missed. As soon as close_sync lands, refresh sentiment and run any missing
same-day downstream jobs once. All steps are idempotent and checked via
today's ``sync_job_record`` success rows so re-ticks / overlaps are harmless.

A dedicated non-blocking ``DOWNSTREAM_CATCHUP_LOCK`` prevents overlapping
scheduler ticks from colliding; each downstream job runs inside its own
try/except so one failure never aborts the rest.
"""

from __future__ import annotations

import logging
import threading
from collections.abc import Callable
from typing import Any

logger = logging.getLogger(__name__)

# Dedicated lock (distinct from CLOSE_SYNC_LOCK) so two catch-up calls never
# collide even if a future caller invokes this outside a close-sync job.
DOWNSTREAM_CATCHUP_LOCK = threading.Lock()


def _today_iso() -> str:
    from data_sync_service.service.trade_calendar_utils import shanghai_today_iso

    return shanghai_today_iso()


def _default_is_done(job_type: str) -> bool:
    from data_sync_service.db import sync_job_record

    rec = sync_job_record.get_today_run(job_type)
    return bool((rec or {}).get("success"))


def sync_cn_sentiment(*, date_str: str, force: bool = False) -> dict[str, Any]:
    """Thin dynamic wrapper so tests/patching see the live source module."""
    from data_sync_service.service import market_sentiment

    return market_sentiment.sync_cn_sentiment(date_str=date_str, force=force)


def _run_watchlist_automation() -> Any:
    from data_sync_service.scheduler import watchlist_automation_job

    return watchlist_automation_job.run()


def _run_paper_s3_intake() -> Any:
    from data_sync_service.scheduler import paper_s3_intake_job

    return paper_s3_intake_job.run()


def _run_paper_trading_update() -> Any:
    from data_sync_service.scheduler import paper_trading_update_job

    return paper_trading_update_job.run()


def _run_bar_5min_close() -> Any:
    from data_sync_service.scheduler import bar_5min_job

    return bar_5min_job.run()


# job_type used for same-day success check (runner resolved dynamically below
# so tests can patch either this module's runner or the scheduler module).
_DOWNSTREAM_JOB_TYPES: tuple[str, ...] = (
    "watchlist_automation",
    "paper_s3_intake",
    "paper_trading_update",
    "bar_5min_close",
)
_RUNNER_NAMES: dict[str, str] = {
    "watchlist_automation": "_run_watchlist_automation",
    "paper_s3_intake": "_run_paper_s3_intake",
    "paper_trading_update": "_run_paper_trading_update",
    "bar_5min_close": "_run_bar_5min_close",
}


def _runner_for(job_type: str) -> Callable[[], Any]:
    return globals()[_RUNNER_NAMES[job_type]]


def _job_already_done(job_type: str, is_done: Callable[[str], bool]) -> bool:
    try:
        if job_type == "paper_s3_intake":
            if bool(is_done("paper_s3_intake")):
                return True
            return bool(is_done("paper_s3_intake_CN")) and bool(is_done("paper_s3_intake_HK"))
        return bool(is_done(job_type))
    except Exception as exc:  # noqa: BLE001 — unknown status → fail-safe skip
        logger.warning(
            "post-close catchup status check failed for %s (%s) — skipping job",
            job_type,
            exc,
        )
        return True


def run_post_close_catchup(
    *,
    trigger: str = "close_sync",
    is_done: Callable[[str], bool] | None = None,
) -> dict[str, Any]:
    """Run missing same-day post-close downstream jobs (idempotent, lock-gated)."""
    if not DOWNSTREAM_CATCHUP_LOCK.acquire(blocking=False):
        logger.info(
            "post-close downstream catchup skipped: another catchup is in flight (trigger=%s)",
            trigger,
        )
        return {
            "ok": True,
            "skipped": True,
            "reason": "lock_busy",
            "trigger": trigger,
            "ran": [],
            "missed": [],
            "errors": {},
        }

    try:
        checker = is_done or _default_is_done
        # Preflight: if the run-record store itself is unavailable, don't fire
        # real downstream jobs blindly. (Callers' health/watchdogs will report
        # the DB outage separately.)
        try:
            checker("watchlist_automation")
        except Exception as exc:  # noqa: BLE001
            logger.warning(
                "post-close downstream catchup skipped (%s): status store unavailable: %s",
                trigger,
                exc,
            )
            return {
                "ok": True,
                "skipped": True,
                "reason": "status_unavailable",
                "trigger": trigger,
                "ran": [],
                "missed": [],
                "errors": {},
            }

        summary: dict[str, Any] = {
            "ok": True,
            "trigger": trigger,
            "ran": [],
            "skipped": [],
            "missed": [],
            "errors": {},
        }

        # Compute missing same-day downstream jobs first. If every downstream
        # job already succeeded today there is nothing to catch up (skip the
        # sentiment refresh too — no spammy repeated work).
        pending: list[str] = []
        for job_type in _DOWNSTREAM_JOB_TYPES:
            if _job_already_done(job_type, checker):
                summary["skipped"].append(job_type)
            else:
                pending.append(job_type)
                summary["missed"].append(job_type)
        if not pending:
            return summary

        # 1) Post-close market sentiment refresh (overwrites partial/intraday rows).
        try:
            today = _today_iso()
            sentiment = sync_cn_sentiment(date_str=today, force=False)
            summary["sentiment"] = sentiment
            summary["ran"].append("market_sentiment")
            if isinstance(sentiment, dict) and sentiment.get("ok") is False:
                err = str(sentiment.get("error") or sentiment.get("reason") or "sentiment_failed")
                summary["errors"]["market_sentiment"] = err
                logger.warning("post-close catchup sentiment refresh returned not-ok: %s", err)
        except Exception as exc:  # noqa: BLE001 — one failure must not abort the rest
            summary["errors"]["market_sentiment"] = f"{type(exc).__name__}: {exc}"
            logger.warning(
                "post-close catchup sentiment refresh failed: %s",
                exc,
                exc_info=True,
            )

        # 2) Missing same-day downstream jobs.
        for job_type in pending:
            try:
                _runner_for(job_type)()
                summary["ran"].append(job_type)
            except Exception as exc:  # noqa: BLE001
                summary["errors"][job_type] = f"{type(exc).__name__}: {exc}"
                logger.warning(
                    "post-close catchup job %s failed: %s",
                    job_type,
                    exc,
                    exc_info=True,
                )

        summary["ok"] = not summary["errors"]
        if summary["ran"]:
            logger.info(
                "post-close downstream catchup done (trigger=%s): ran=%s skipped=%s errors=%s",
                trigger,
                summary["ran"],
                summary["skipped"],
                summary["errors"],
            )
        return summary
    finally:
        DOWNSTREAM_CATCHUP_LOCK.release()
