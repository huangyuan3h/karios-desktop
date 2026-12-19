"""Watchlist post-close automation job (17:30 Asia/Shanghai, weekdays)."""

from __future__ import annotations

import logging

from apscheduler.triggers.cron import CronTrigger

from data_sync_service.db.sync_job_record import insert_record
from data_sync_service.service.watchlist_automation import run_watchlist_automation

logger = logging.getLogger(__name__)

JOB_ID = "watchlist_automation"
CRON_EXPRESSION = "30 17 * * mon-fri"
TIMEZONE = "Asia/Shanghai"


def build_trigger() -> CronTrigger:
    return CronTrigger.from_crontab(CRON_EXPRESSION, timezone=TIMEZONE)


def trigger_paper_s3_intake_if_needed(result: dict[str, object], *, skipped: bool = False) -> bool:
    """Run the S-3 intake once after today's watchlist pool was applied.

    The 17:42 intake cron can lose the race with a late close_sync: at 17:30
    the watchlist skips (``close_sync_not_ready``) and the intake sees stale or
    missing bars. Once a later retry/self-heal actually applies the pool, the
    intake must run again (it is idempotent per symbol/day).
    """
    if skipped:
        return False
    trade_date = str(result.get("tradeDate") or "")[:10]
    applied = result.get("applied")
    if applied is None:
        if not trade_date:
            return False
        try:
            from data_sync_service.db.watchlist_automation import automation_applied_on

            applied = automation_applied_on(trade_date)
        except Exception:  # noqa: BLE001
            applied = False
    if not applied:
        return False
    try:
        from data_sync_service.scheduler import paper_s3_intake_job

        try:
            succeeded = bool(paper_s3_intake_job.intake_succeeded_today())
        except Exception:  # noqa: BLE001 — reader error: run idempotent catch-up
            succeeded = False
        if succeeded:
            return False
        paper_s3_intake_job.run()
        return True
    except Exception as exc:  # noqa: BLE001
        logger.warning("watchlist_automation S-3 intake catch-up failed: %s", exc)
        return False


def _parse_iso_utc(value: str):
    from datetime import UTC, datetime

    text = str(value or "").strip()
    if not text:
        return None
    try:
        dt = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt


def trigger_hk_catchup_if_needed(*, hk_synced_at: str | None = None) -> dict[str, bool]:
    """Refresh today's HK scores and re-run HK-only S-3 intake when stale/missing.

    ``hk_daily_full_sync`` and ``watchlist_automation`` both fire at 17:30:
    when the HK bars land after the 17:30 scoring pass, today's HK scores were
    computed on stale bars (or never) and ``paper_s3_intake_HK`` may have run
    against them. This lightweight catch-up only touches the HK line.
    """
    outcome = {"needed": False, "scores_refreshed": False, "intake_ran": False}
    try:
        from datetime import datetime
        from zoneinfo import ZoneInfo

        from data_sync_service.db.sync_job_record import get_today_run
        from data_sync_service.db.watchlist_automation import score_daily_coverage

        today = datetime.now(tz=ZoneInfo("Asia/Shanghai")).date().isoformat()
        if hk_synced_at is None:
            hk_rec = get_today_run("hk_daily_full")
            hk_synced_at = str((hk_rec or {}).get("sync_at") or "") or None
        coverage = score_daily_coverage(today, "HK:")
        count = int(coverage.get("count") or 0)
        latest_raw = str(coverage.get("latestRecordedAt") or "")
        need_scores = count <= 0
        if not need_scores and hk_synced_at and latest_raw:
            latest_dt = _parse_iso_utc(latest_raw)
            sync_dt = _parse_iso_utc(str(hk_synced_at))
            if latest_dt is not None and sync_dt is not None and latest_dt < sync_dt:
                need_scores = True
        if need_scores:
            outcome["needed"] = True
            try:
                from data_sync_service.service.watchlist_automation import refresh_hk_scores

                refreshed = refresh_hk_scores()
                if isinstance(refreshed, dict) and refreshed.get("ok"):
                    outcome["scores_refreshed"] = True
            except Exception as exc:  # noqa: BLE001
                logger.warning("HK score catch-up failed: %s", exc)

        from data_sync_service.scheduler import paper_s3_intake_job

        hk_intake_ok = bool((get_today_run("paper_s3_intake_HK") or {}).get("success"))
        if outcome["scores_refreshed"] or not hk_intake_ok:
            outcome["needed"] = True
            try:
                res = paper_s3_intake_job.run_hk()
                outcome["intake_ran"] = bool(res.get("ran")) if isinstance(res, dict) else True
            except Exception as exc:  # noqa: BLE001
                logger.warning("HK S-3 intake catch-up failed: %s", exc)
    except Exception as exc:  # noqa: BLE001
        logger.warning("HK catch-up check failed: %s", exc)
    return outcome


def run() -> None:
    try:
        result = run_watchlist_automation(trigger="scheduled", force=False)
        skipped = bool(result.get("skipped"))
        skip_reason = str(result.get("skipReason") or "")
        # 闸门跳过（非交易日 / close未就绪）不算失败，不推 Bark，watchdog 静默
        is_gate_skip = skipped and skip_reason in ("not_trading_day", "close_sync_not_ready")
        success = (result.get("ok", True) and not skipped) or is_gate_skip
        err_msg = (
            None if is_gate_skip else (result.get("skipReason") if skipped else result.get("error"))
        )
        run_id = result.get("runId") or None
        insert_record(
            JOB_ID,
            success=success,
            last_ts_code=run_id,
            error_message=err_msg,
        )
        if skipped:
            logger.info(
                "watchlist_automation skipped: %s (runId=%s)",
                result.get("skipReason"),
                result.get("runId"),
            )
        else:
            logger.info(
                "watchlist_automation ok: remove=%s alpha=%s runId=%s",
                len(result.get("remove") or []),
                len(result.get("alphaAdd") or []),
                result.get("runId"),
            )
            trigger_paper_s3_intake_if_needed(result, skipped=False)
    except Exception as e:
        insert_record(JOB_ID, success=False, error_message=str(e))
        logger.warning("watchlist_automation failed: %s", e)
