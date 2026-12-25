"""Daily HK K-line sync: full sync with resume and skip-if-today-ok.

Source priority for each ts_code (highest first):

  1. **Tencent ifzq** (``hk_daily_tx``) — plain-JSON HK K-lines, no JS
     decoding / V8 dependency. Reliable on macOS where akshare's Sina
     decoder crashes the whole process. Full OHLCV history via paging.
  2. **akshare** (``ak.stock_hk_daily``) — Sina Finance source. Fast, full
     history, but its py_mini_racer (V8) decoder crashes on macOS 26, so it
     is skipped there and only used on non-darwin platforms.
  3. **yfinance** — kept as fallback for tickers Sina/Tencent can't
     resolve, or when both are unreachable. Subject to IP-level rate caps
     and has been observed returning "delisted" for valid HK tickers.
  4. **tushare** (``pro.hk_daily``) — last-resort fallback. Long history
     and survives upstream outages, but rate-limited to ~1 call/min on
     lower-tier keys, so unsuitable for full-market batches.

The per-stock logic is incremental (only fetches rows newer than the
cached last_trade_date), so re-running daily is cheap and resilient.
"""

from __future__ import annotations

import logging
import random
import sys
import time
from datetime import UTC, date, datetime, timedelta
from typing import Any

import pandas as pd  # type: ignore[import-not-found, import-untyped]

from data_sync_service.clients.tushare_pool import get_pool
from data_sync_service.config import get_settings
from data_sync_service.db import get_connection
from data_sync_service.db.daily import get_last_trade_date, upsert_from_dataframe
from data_sync_service.db.stock_basic import fetch_ts_codes_by_market
from data_sync_service.db.sync_job_record import get_today_run, insert_record

logger = logging.getLogger(__name__)

JOB_TYPE = "hk_daily_full"
# First-time backfill starts 5 years ago today (matches hk_daily_ak default).
# TrendOK only needs ~1y of bars; 5y keeps long-term backtests working.
DAILY_FIELDS = [
    "ts_code",
    "trade_date",
    "open",
    "high",
    "low",
    "close",
    "pre_close",
    "change",
    "pct_chg",
    "vol",
    "amount",
]

# Default pacing between per-ticker calls. Sources are documented as having
# no strict per-call rate cap, but we still space requests to be polite.
# 0.2s × 2700 stocks ≈ 9 minutes for a full sweep.
_AK_DELAY_SECONDS = 0.2
_PROGRESS_EVERY = 50
_BACKFILL_YEARS = 5

# Tushare hk_daily is rate-limited on many keys (e.g. "每分钟最多访问").
# Retry rate-limit errors with exponential backoff + jitter; non-rate errors
# still fail fast.
_TUSHARE_RATE_LIMIT_MAX_RETRIES = 3  # total attempts = retries + 1
_TUSHARE_BACKOFF_BASE_SECONDS = 15.0
_TUSHARE_BACKOFF_MAX_SECONDS = 120.0
_RATE_LIMIT_HINTS: tuple[str, ...] = (
    "每分钟最多访问",
    "rate limit",
    "ratelimit",
    "too many requests",
    "429",
    "频率超限",
    "访问频次",
    "每分钟",
)


def _is_rate_limit_error(exc: BaseException) -> bool:
    msg = str(exc).lower()
    return any(hint in msg for hint in _RATE_LIMIT_HINTS)


def _tushare_backoff_delay(attempt: int) -> float:
    base = min(
        _TUSHARE_BACKOFF_MAX_SECONDS,
        _TUSHARE_BACKOFF_BASE_SECONDS * (2 ** max(0, int(attempt))),
    )
    jittered = base * random.uniform(0.7, 1.3)
    return max(0.1, min(_TUSHARE_BACKOFF_MAX_SECONDS * 1.3, jittered))


def _latest_hk_trade_date() -> date:
    """Latest expected HK weekday session (Mon-Fri) on/before today."""
    today = datetime.strptime(_today_yyyymmdd(), "%Y%m%d").date()
    d = today
    while d.weekday() >= 5:
        d -= timedelta(days=1)
    return d


def _fetch_synced_hk_codes_for_date(trade_date: date) -> set[str]:
    """Batch query ts_codes that already have bars on ``trade_date``.

    Used for cheap resumable restarts after sleep/reconnect: a mid-run
    interruption (e.g. at 02322.HK) no longer re-fetches every earlier ticker
    or burns Tushare rate-limit budget. Fail-open: DB lookup error → empty set.
    """
    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    SELECT ts_code
                    FROM daily
                    WHERE ts_code LIKE %s AND trade_date = %s
                    """,
                    ("%.HK", trade_date.isoformat()),
                )
                rows = cur.fetchall()
    except Exception:  # noqa: BLE001 — pre-skip is an optimization, never fatal
        logger.warning(
            "hk_daily_full_sync upfront synced-code lookup failed; continuing without skip",
            exc_info=True,
        )
        return set()
    out: set[str] = set()
    for r in rows or []:
        if isinstance(r, dict):
            code = r.get("ts_code")
        else:
            code = r[0] if r else None
        code_str = str(code or "").strip().upper()
        if code_str:
            out.add(code_str)
    return out


def _today_yyyymmdd() -> str:
    return datetime.now(UTC).strftime("%Y%m%d")


def _date_to_yyyymmdd(d: date) -> str:
    return d.strftime("%Y%m%d")


def _backfill_start_yyyymmdd() -> str:
    """Earliest date tushare will pull on first-time full sync (5y ago today)."""
    return _date_to_yyyymmdd(datetime.now(UTC).date() - timedelta(days=365 * _BACKFILL_YEARS))


def _sync_one_with_fallback(ts_code: str) -> dict[str, Any]:
    """Sync a single HK ts_code: tencent → akshare → yfinance → tushare.

    Tencent ifzq is the primary source (plain JSON, no V8). akshare is only
    used on non-darwin platforms where its V8 decoder cannot crash the
    process. Returns the merged result with ``source`` set to whichever
    backend actually delivered bars (or the highest that didn't fail), and
    ``updated`` reflecting the rows written.
    """
    # 1. Tencent ifzq: no V8 / JS decoding, works on macOS.
    from data_sync_service.service.hk_daily_tx import sync_hk_daily_for_ts_code_tx

    tx_result = sync_hk_daily_for_ts_code_tx(ts_code)
    if tx_result.get("ok") and int(tx_result.get("updated") or 0) > 0:
        return tx_result

    # 2. akshare (Sina): fastest + no rate cap — non-darwin only.
    ak_result = {"ok": False, "error": "akshare_disabled_on_darwin"}
    if sys.platform != "darwin":
        from data_sync_service.service.hk_daily_ak import sync_hk_daily_for_ts_code_ak

        ak_result = sync_hk_daily_for_ts_code_ak(ts_code)
        if ak_result.get("ok") and int(ak_result.get("updated") or 0) > 0:
            return ak_result
    ak_error = None if ak_result.get("ok") else ak_result.get("error")

    # 3. yfinance: kept for tickers Sina/Tencent can't resolve.
    from data_sync_service.service.hk_daily_yf import sync_hk_daily_for_ts_code_yf

    yf_result = sync_hk_daily_for_ts_code_yf(ts_code)
    if yf_result.get("ok") and int(yf_result.get("updated") or 0) > 0:
        return yf_result

    # 4. tushare: last resort (1 call/min rate cap, but most reliable).
    ts_result = _tushare_sync_one(ts_code)
    if ts_result.get("ok") and int(ts_result.get("updated") or 0) > 0:
        return ts_result

    # Nothing delivered new bars. Return the most informative error from
    # whichever source failed first (tencent), then a normalised "no data".
    if not tx_result.get("ok"):
        return {
            "ok": True,
            "updated": 0,
            "skipped": True,
            "ts_code": ts_code,
            "source": "tencent",
            "message": f"tencent failed: {tx_result.get('error')}; no other source had data either",
        }
    if not ak_result.get("ok"):
        return {
            "ok": True,
            "updated": 0,
            "skipped": True,
            "ts_code": ts_code,
            "source": "akshare",
            "message": f"akshare failed: {ak_error}; no other source had data either",
        }
    return {
        "ok": True,
        "updated": 0,
        "skipped": True,
        "ts_code": ts_code,
        "source": "tencent",
        "message": "no source delivered new bars",
    }


def sync_hk_daily_full() -> dict[str, Any]:
    """
    Full sync for HK stocks with source-priority fallback
    (tencent → akshare → yfinance → tushare):
    - If today's run already succeeded: skip.
    - If today's run failed: resume from the ts_code after last_ts_code.
    - Per-stock logic is incremental (only fetches rows newer than cached last_trade_date).
    """
    run = get_today_run(JOB_TYPE)
    if run and run.get("success"):
        return {"ok": True, "skipped": True, "message": "already synced today"}

    ts_codes = fetch_ts_codes_by_market("HK")
    if not ts_codes:
        return {"ok": True, "updated": 0, "message": "no HK stock list"}

    start_index = 0
    if run and run.get("success") is False and run.get("last_ts_code"):
        try:
            idx = ts_codes.index(run["last_ts_code"])
            start_index = idx + 1
        except ValueError:
            pass

    target_trade_date = _latest_hk_trade_date()
    existing_synced = _fetch_synced_hk_codes_for_date(target_trade_date)

    total_rows = 0
    skipped_count = 0
    skipped_existing = 0
    failed_count = 0
    source_counts: dict[str, int] = {"tencent": 0, "akshare": 0, "yfinance": 0, "tushare": 0}
    remaining = len(ts_codes) - start_index
    logger.info(
        "hk_daily_full_sync start: total=%s resuming_from=%s remaining=%s "
        "target_date=%s prefetched_synced=%s",
        len(ts_codes),
        start_index,
        remaining,
        target_trade_date.isoformat(),
        len(existing_synced),
    )

    for i in range(start_index, len(ts_codes)):
        ts_code = ts_codes[i]
        # Resumable upfront skip: already-synced for the target date → no API
        # call and no pacing sleep. Critical after a mid-run interruption.
        if str(ts_code or "").strip().upper() in existing_synced:
            skipped_count += 1
            skipped_existing += 1
            done = i + 1 - start_index
            if done % _PROGRESS_EVERY == 0 or done == remaining:
                logger.info(
                    "hk_daily_full_sync progress: %s/%s updated=%s skipped=%s "
                    "(prefetched=%s) failed=%s sources=%s",
                    done,
                    remaining,
                    total_rows,
                    skipped_count,
                    skipped_existing,
                    failed_count,
                    source_counts,
                )
            continue
        try:
            result = _sync_one_with_fallback(ts_code)
            updated = int(result.get("updated") or 0) if result.get("ok") else 0
            source = result.get("source") or "unknown"
            if updated == 0:
                skipped_count += 1
            else:
                total_rows += updated
                source_counts[source] = source_counts.get(source, 0) + 1
        except Exception as exc:  # noqa: BLE001
            failed_count += 1
            logger.warning("hk_daily_full_sync %s exception: %s", ts_code, exc)
            # Continue instead of aborting: a single bad ticker should not
            # block the whole batch. Resume next day picks up where we left.

        done = i + 1 - start_index
        if done % _PROGRESS_EVERY == 0 or done == remaining:
            logger.info(
                "hk_daily_full_sync progress: %s/%s updated=%s skipped=%s "
                "(prefetched=%s) failed=%s sources=%s",
                done,
                remaining,
                total_rows,
                skipped_count,
                skipped_existing,
                failed_count,
                source_counts,
            )

        if _AK_DELAY_SECONDS > 0 and i < len(ts_codes) - 1:
            time.sleep(_AK_DELAY_SECONDS)

    partial = failed_count > 0
    error_message = (
        f"partial: {failed_count} ticker(s) failed (updated={total_rows}, skipped={skipped_count})"
        if partial
        else None
    )
    insert_record(
        job_type=JOB_TYPE,
        success=not partial,
        last_ts_code=None,
        error_message=error_message,
    )
    logger.info(
        "hk_daily_full_sync done: total=%s updated=%s skipped=%s "
        "(prefetched=%s) failed=%s sources=%s",
        remaining,
        total_rows,
        skipped_count,
        skipped_existing,
        failed_count,
        source_counts,
    )
    return {
        "ok": True,
        "partial": partial,
        "updated": total_rows,
        "skipped_count": skipped_count,
        "skipped_existing": skipped_existing,
        "failed_count": failed_count,
        "sources": source_counts,
    }


def _tushare_sync_one(ts_code: str) -> dict[str, Any]:
    """Single-ticker tushare fallback used by sync_hk_daily_full.

    First-time sync pulls 5 years of history; subsequent calls are
    incremental from the cached last_trade_date. Rate-limit errors retry with
    exponential backoff + jitter; non-rate errors fail fast.
    """
    code = (ts_code or "").strip().upper()
    if not code:
        return {"ok": False, "error": "ts_code is required"}
    settings = get_settings()
    if not settings.tushare_tokens:
        return {"ok": False, "error": "TU_SHARE_API_KEY is not set"}

    last_date = get_last_trade_date(code)
    if last_date is None:
        start_date = _backfill_start_yyyymmdd()
    else:
        start_date = _date_to_yyyymmdd(last_date + timedelta(days=1))
    end_date = _today_yyyymmdd()
    if start_date > end_date:
        return {"ok": True, "updated": 0, "skipped": True, "ts_code": code}

    try:
        pro = get_pool().pro()
        attempt = 0
        while True:
            try:
                df: pd.DataFrame = pro.hk_daily(
                    ts_code=code,
                    start_date=start_date,
                    end_date=end_date,
                    fields=",".join(DAILY_FIELDS),
                )
                break
            except Exception as exc:  # noqa: BLE001 — only rate limits retry
                if not _is_rate_limit_error(exc) or attempt >= _TUSHARE_RATE_LIMIT_MAX_RETRIES:
                    raise
                delay = _tushare_backoff_delay(attempt)
                logger.warning(
                    "hk_daily tushare rate-limited for %s (attempt %d/%d): %s — retrying in %.1fs",
                    code,
                    attempt + 1,
                    _TUSHARE_RATE_LIMIT_MAX_RETRIES + 1,
                    exc,
                    delay,
                )
                time.sleep(delay)
                attempt += 1
        updated = 0
        if df is not None and not df.empty:
            updated = upsert_from_dataframe(df)
        return {"ok": True, "updated": updated, "ts_code": code, "source": "tushare"}
    except Exception as e:  # noqa: BLE001
        return {
            "ok": False,
            "error": str(e),
            "ts_code": code,
            "rateLimited": _is_rate_limit_error(e),
        }


def get_hk_daily_sync_status() -> dict[str, Any]:
    """Return today's run record for hk_daily_full if any."""
    run = get_today_run(JOB_TYPE)
    if run is None:
        return {"job_type": JOB_TYPE, "today_run": None}
    return {"job_type": JOB_TYPE, "today_run": run}


def sync_hk_daily_for_ts_code(ts_code: str) -> dict[str, Any]:
    """
    Single-ticker HK sync using the source-priority chain
    (tencent → akshare → yfinance → tushare). Used by market_bars for the
    hot-path ``bars?force=true`` refresh.
    """
    return _sync_one_with_fallback(ts_code)
