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
from datetime import UTC, date, datetime

from apscheduler.triggers.cron import CronTrigger

from data_sync_service.db.sync_job_record import get_today_run, insert_record
from data_sync_service.service.close_sync import is_close_sync_record_ready
from data_sync_service.service.paper_s3 import run_intake_s3
from data_sync_service.service.trade_calendar_utils import shanghai_today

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


def is_trading_day(exchange: str, cal_date: date) -> bool | None:
    """Lazy wrapper so tests can patch this symbol or the DB helper."""
    from data_sync_service.db.trade_calendar import is_trading_day as _is_trading_day

    return _is_trading_day(exchange, cal_date)


def _market_trading_flag(market: str, day_iso: str) -> bool | None:
    """True/False from the exchange calendar; None when unavailable."""
    try:
        day = date.fromisoformat(day_iso[:10])
    except ValueError:
        return None
    exchanges = ("HKEX", "HK") if market == "HK" else ("SSE",)
    for exchange in exchanges:
        try:
            flag = is_trading_day(exchange, day)
        except Exception as exc:  # noqa: BLE001
            logger.warning("paper_s3_intake trading-day check failed (%s): %s", exchange, exc)
            return None
        if flag is not None:
            return flag
    return None


def _close_sync_ready() -> bool:
    target = shanghai_today()
    for alias in CLOSE_JOB_ALIASES:
        rec = get_today_run(alias)
        if is_close_sync_record_ready(rec, target):
            return True
    return False


def _watchlist_applied(today: str) -> bool:
    try:
        from data_sync_service.db.watchlist_automation import automation_applied_on

        return bool(automation_applied_on(today))
    except Exception as exc:  # noqa: BLE001
        logger.warning("paper_s3_intake watchlist readiness check failed: %s", exc)
        return False


def intake_market_succeeded_today(market: str) -> bool:
    rec = get_today_run(f"{JOB_ID}_{market}")
    return bool((rec or {}).get("success"))


def intake_succeeded_today() -> bool:
    """True only when both markets have a successful intake run today."""
    for market in MARKETS:
        if not intake_market_succeeded_today(market):
            return False
    return True


def _run_markets(markets: tuple[str, ...], *, record_not_ready: bool = True) -> dict[str, object]:
    today = _today_iso_utc()
    active: list[str] = []
    for market in markets:
        if _market_trading_flag(market, today) is False:
            insert_record(
                f"{JOB_ID}_{market}",
                success=True,
                error_message="not a trading day — skip",
            )
            logger.info("paper_s3_intake[%s] skipped %s: not a trading day", market, today)
            continue
        active.append(market)
    if not active:
        return {"ok": True, "skipped": "not_trading_day", "ran": False, "markets": []}

    close_ok = _close_sync_ready()
    watchlist_ok = _watchlist_applied(today)
    if not (close_ok and watchlist_ok):
        # Never score S-3 on stale/missing bars or pre-close scores. Record a
        # non-success row (the watchdog / catch-up treats it as missing) and
        # wait for the applied-watchlist trigger or later retry.
        if record_not_ready:
            for market in active:
                insert_record(
                    f"{JOB_ID}_{market}",
                    success=False,
                    error_message=SKIP_NOT_READY,
                )
        logger.warning(
            "paper_s3_intake skipped %s: close_sync_ready=%s watchlist_applied=%s markets=%s",
            today,
            close_ok,
            watchlist_ok,
            active,
        )
        return {"ok": False, "skipped": SKIP_NOT_READY, "ran": False, "markets": active}

    ran = False
    for market in active:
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
        ran = True
        logger.info(
            "paper_s3_intake[%s] ok: %s -> %d candidates, %d inserted, %d skipped (%s)",
            market,
            today,
            summary.get("candidates", 0),
            summary.get("inserted", 0),
            summary.get("skipped", 0),
            summary.get("skippedReasons", {}),
        )
    return {"ok": True, "ran": ran, "markets": active}


def run() -> None:
    _run_markets(MARKETS)


def run_hk(*, record_not_ready: bool = False) -> dict[str, object]:
    """HK-only catch-up used after hk_daily bars land (does not touch CN).

    By default a not-ready gate returns without inserting a failure row so the
    ～17:30 HK sync cannot page before the 17:42 scheduled intake has even run;
    the late watchlist retry re-runs this once close/watchlist are applied.
    """
    return _run_markets(("HK",), record_not_ready=record_not_ready)
