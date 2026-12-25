"""Data freshness health endpoint (TIP-013).

Reports per-source last-sync freshness so the Copy All payload can carry
visible timestamps instead of relying on faith.
"""

from __future__ import annotations

import statistics
from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter

router = APIRouter(prefix="/api/health", tags=["health"])

# Coverage floors for daily sources: a sync cut short by sleep/disconnect can
# still have a recent timestamp (written mid-run) while only a fraction of the
# market landed. These thresholds make partial coverage visible as stale/partial.
HK_DAILY_MIN_COVERAGE = 2000
CN_DAILY_MIN_COVERAGE = 4000
SENTIMENT_MIN_TOTAL_COUNT = 3000

# (source, job_type, data_table, data_table_ts_column, threshold_minutes)
_SOURCES: tuple[dict[str, Any], ...] = (
    {
        "source": "market",
        "weekendTolerant": True,
        "label": "行情",
        "jobType": "stock_close_sync",
        "table": "daily",
        "tableTsColumn": "trade_date",
        "whereSql": "ts_code NOT LIKE '%.HK'",
        "thresholdMinutes": 24 * 60,
        "coverage": "cn_daily",
        "minCoverage": CN_DAILY_MIN_COVERAGE,
    },
    {
        "source": "cn_daily",
        "weekendTolerant": True,
        "label": "日线",
        "jobType": "stock_close_sync",
        "table": "daily",
        "tableTsColumn": "trade_date",
        "whereSql": "ts_code NOT LIKE '%.HK'",
        "thresholdMinutes": 24 * 60,
        "coverage": "cn_daily",
        "minCoverage": CN_DAILY_MIN_COVERAGE,
    },
    {
        "source": "daily_basic",
        "weekendTolerant": True,
        "label": "市值 dailybasic",
        "jobType": "stock_daily_basic_sync",
        "table": "stock_dailybasic",
        "tableTsColumn": "trade_date",
        "thresholdMinutes": 48 * 60,
    },
    {
        "source": "news",
        "label": "新闻",
        "jobType": "news_fetch_job",
        "table": "news_items",
        "tableTsColumn": "fetched_at",
        "thresholdMinutes": 6 * 60,
    },
    {
        "source": "research",
        "label": "研报",
        "jobType": "research_report_sync",
        "table": "research_reports",
        "tableTsColumn": "created_at",
        "thresholdMinutes": 24 * 60,
    },
    {
        "source": "watchlist",
        "weekendTolerant": True,
        "label": "Watchlist 评分",
        "jobType": "watchlist_automation",
        "table": None,
        "tableTsColumn": None,
        "thresholdMinutes": 48 * 60,
    },
    {
        "source": "macro",
        "weekendTolerant": True,
        "label": "宏观",
        "jobType": "macro_daily_full",
        "table": None,
        "tableTsColumn": None,
        "thresholdMinutes": 48 * 60,
    },
    {
        "source": "alpha_radar",
        "weekendTolerant": True,
        "label": "Alpha Radar",
        "jobType": "alpha_radar_pipeline",
        "table": None,
        "tableTsColumn": None,
        "thresholdMinutes": 24 * 60,
    },
    # 2026-08-10 (P1-3 staleness): HK strategy-line freshness — HK daily
    # bars, HSI/HSTECH macro, HK score snapshots and CN mainline scores.
    # These lagged for days while uvicorn cached an empty tushare key
    # (hk_basic_sync / macro_daily "false-success"); surfacing them here
    # turns that silent drift into a visible alert.
    {
        "source": "hk_daily",
        "weekendTolerant": True,
        "label": "HK 日线",
        "jobType": "hk_daily_full",
        "table": "daily",
        "tableTsColumn": "trade_date",
        "whereSql": "ts_code LIKE '%.HK'",
        "thresholdMinutes": 48 * 60,
        "coverage": "hk_daily",
        "minCoverage": HK_DAILY_MIN_COVERAGE,
    },
    {
        "source": "sentiment",
        "weekendTolerant": True,
        "label": "市场情绪",
        "jobType": "cn_industry_post_close_sync",
        "table": "market_cn_sentiment_daily",
        "tableTsColumn": "updated_at",
        "thresholdMinutes": 48 * 60,
        "coverage": "sentiment",
    },
    {
        "source": "hk_macro",
        "weekendTolerant": True,
        "label": "HK 指数（HSI/HSTECH）",
        "jobType": "macro_daily_full",
        "table": "macro_daily",
        "tableTsColumn": "trade_date",
        "whereSql": "series_id IN ('HSI','HSTECH')",
        "thresholdMinutes": 48 * 60,
    },
    {
        "source": "hk_score",
        "weekendTolerant": True,
        "label": "HK 评分",
        "jobType": "watchlist_automation",
        "table": "watchlist_score_daily",
        "tableTsColumn": "trade_date",
        "whereSql": "symbol LIKE 'HK:%'",
        "thresholdMinutes": 48 * 60,
    },
    {
        "source": "mainline",
        "weekendTolerant": True,
        "label": "主线评分",
        "jobType": "cn_industry_post_close_sync",
        "table": "market_cn_industry_mainline_scores_daily",
        "tableTsColumn": "date",
        "thresholdMinutes": 48 * 60,
    },
    # OPT-126: East Money egress probe (own job_type `em_probe`, 10min).
    # stale = never ran / older than 20min / any host failing / IP ban latched.
    {
        "source": "eastmoney_probe",
        "weekendTolerant": True,
        "label": "东财出口探针",
        "jobType": "em_probe",
        "table": None,
        "tableTsColumn": None,
        "resolver": "em_probe_status",
        "thresholdMinutes": 20,
    },
)


def _last_table_timestamp(
    table: str | None,
    ts_column: str | None,
    where_sql: str | None = None,
) -> str | None:
    if not table or not ts_column:
        return None
    from data_sync_service.db import get_connection

    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                where = f" WHERE {where_sql}" if where_sql else ""
                cur.execute(
                    f"SELECT MAX({ts_column}) FROM {table}{where}",
                    None,
                )
                row = cur.fetchone()
        if not row or row[0] is None:
            return None
        ts = row[0]
        return ts.isoformat() if hasattr(ts, "isoformat") else str(ts)
    except Exception:  # noqa: BLE001
        return None


def _job_last_success(job_type: str) -> str | None:
    from data_sync_service.db.sync_job_record import get_last_success

    rec = get_last_success(job_type)
    if not rec:
        return None
    sync_at = rec.get("sync_at")
    return sync_at.isoformat() if hasattr(sync_at, "isoformat") else sync_at


def _alpha_radar_last_at() -> str | None:
    try:
        from data_sync_service.service.alpha_radar_pipeline import pipeline_status

        status = pipeline_status()
        for key in ("lastFetchAt", "lastProcessedAt", "lastRunAt", "last_sync_at"):
            if status and status.get(key):
                ts = status[key]
                return ts.isoformat() if hasattr(ts, "isoformat") else str(ts)
    except Exception:  # noqa: BLE001
        pass
    return None


def _parse_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        ts = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if ts.tzinfo is None:
            ts = ts.replace(tzinfo=UTC)
        return ts
    except ValueError:
        return None


def _looks_like_date(value: Any) -> bool:
    if value is None:
        return False
    if hasattr(value, "strftime"):
        return True
    if isinstance(value, (bytes, bytearray)):
        return False
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return False
    text = str(value).strip()
    if len(text) >= 8 and text[:4].isdigit() and text[4:5] in ("-", ""):
        return True
    return False


def _to_int(value: Any, default: int = 0) -> int:
    try:
        if value is None:
            return default
        return int(float(value))
    except (TypeError, ValueError):
        return default


def _fetch_rows_for_coverage(sql: str, params: tuple[Any, ...]) -> list[Any]:
    from data_sync_service.db import get_connection

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = None
            try:
                rows = cur.fetchall()
            except Exception:  # noqa: BLE001
                rows = None
            if not rows:
                try:
                    one = cur.fetchone()
                    if one:
                        rows = [one]
                except Exception:  # noqa: BLE001
                    pass
    return list(rows or [])


def _normalize_daily_count_row(row: Any) -> tuple[Any, int]:
    if isinstance(row, dict):
        date_val = (
            row.get("trade_date")
            or row.get("date")
            or row.get("max_trade_date")
            or row.get("latest_date")
        )
        count_val = (
            row.get("count")
            if row.get("count") is not None
            else row.get("cnt")
            if row.get("cnt") is not None
            else row.get("symbols")
            if row.get("symbols") is not None
            else row.get("n")
        )
        return date_val, _to_int(count_val)
    if hasattr(row, "__iter__") and not isinstance(row, (str, bytes, bytearray)):
        vals = list(row)
    else:
        vals = [row]
    if not vals:
        return None, 0
    if len(vals) == 1:
        return None, _to_int(vals[0])
    date_val: Any = None
    count_val: Any = None
    for value in vals[:2]:
        if date_val is None and _looks_like_date(value):
            date_val = value
        elif count_val is None:
            count_val = value
    if count_val is None:
        count_val = next((v for v in vals if not _looks_like_date(v)), 0)
    return date_val, _to_int(count_val)


def _daily_coverage(kind: str, *, min_coverage: int) -> dict[str, Any] | None:
    if kind == "hk_daily":
        sql = (
            "SELECT trade_date, COUNT(DISTINCT ts_code) FROM daily "
            "WHERE ts_code LIKE %s "
            "GROUP BY trade_date ORDER BY trade_date DESC LIMIT 5"
        )
        params: tuple[Any, ...] = ("%.HK",)
        floor = max(1500, int(min_coverage or HK_DAILY_MIN_COVERAGE))
    else:
        sql = (
            "SELECT trade_date, COUNT(DISTINCT ts_code) FROM daily "
            "WHERE ts_code NOT LIKE %s "
            "GROUP BY trade_date ORDER BY trade_date DESC LIMIT 5"
        )
        params = ("%.HK",)
        floor = max(1500, int(min_coverage or CN_DAILY_MIN_COVERAGE))
    try:
        rows = _fetch_rows_for_coverage(sql, params)
    except Exception:  # noqa: BLE001 — DB unavailable/mocked out → unknown, not stale
        return None
    if not rows:
        return None
    counts: list[int] = []
    latest_date: Any = None
    latest_count = 0
    for idx, row in enumerate(rows):
        date_val, count = _normalize_daily_count_row(row)
        counts.append(count)
        if idx == 0:
            latest_date = date_val
            latest_count = count
    if not counts:
        return None
    median_count = float(statistics.median(counts))
    expected = max(floor, int(median_count * 0.8))
    partial = latest_count < expected
    latest_iso = (
        latest_date.isoformat() if hasattr(latest_date, "isoformat") else str(latest_date or "")
    )
    out: dict[str, Any] = {
        "coverageCount": latest_count,
        "expectedCoverage": expected,
        "partial": partial,
        "latestCoverageDate": latest_iso or None,
        "coverageSource": "daily",
    }
    if partial:
        out["degradedReason"] = (
            f"覆盖不足: 最新交易日 {latest_iso or '?'} 仅 {latest_count}/{expected} 只"
        )
    return out


def _sentiment_coverage() -> dict[str, Any] | None:
    sql = (
        "SELECT date, up_count, down_count, flat_count, total_count "
        "FROM market_cn_sentiment_daily ORDER BY date DESC LIMIT 1"
    )
    try:
        rows = _fetch_rows_for_coverage(sql, ())
    except Exception:  # noqa: BLE001
        return None
    if not rows:
        return None
    row = rows[0]
    latest_date: Any = None
    total = 0
    up = down = flat = 0
    if isinstance(row, dict):
        latest_date = row.get("date")
        total = _to_int(row.get("total_count") or row.get("totalCount"))
        up = _to_int(row.get("up_count") or row.get("upCount"))
        down = _to_int(row.get("down_count") or row.get("downCount"))
        flat = _to_int(row.get("flat_count") or row.get("flatCount"))
    elif hasattr(row, "__iter__") and not isinstance(row, (str, bytes, bytearray)):
        vals = list(row)
        if len(vals) >= 5:
            latest_date, up, down, flat, total = (
                vals[0],
                _to_int(vals[1]),
                _to_int(vals[2]),
                _to_int(vals[3]),
                _to_int(vals[4]),
            )
        elif len(vals) == 4:
            up, down, flat, total = (
                _to_int(vals[0]),
                _to_int(vals[1]),
                _to_int(vals[2]),
                _to_int(vals[3]),
            )
        elif len(vals) == 1:
            total = _to_int(vals[0])
        else:
            total = sum(_to_int(v) for v in vals)
    else:
        total = _to_int(row)
    side_sum = up + down + flat
    if total <= 0 and side_sum > 0:
        total = side_sum
    partial = total < SENTIMENT_MIN_TOTAL_COUNT or side_sum <= 0
    latest_iso = (
        latest_date.isoformat() if hasattr(latest_date, "isoformat") else str(latest_date or "")
    )
    out: dict[str, Any] = {
        "coverageCount": total,
        "expectedCoverage": SENTIMENT_MIN_TOTAL_COUNT,
        "partial": partial,
        "latestCoverageDate": latest_iso or None,
        "coverageSource": "market_cn_sentiment_daily",
    }
    if partial:
        out["degradedReason"] = (
            f"市场情绪覆盖不足: total_count={total}/{SENTIMENT_MIN_TOTAL_COUNT}"
            + (f" (up/down/flat={up}/{down}/{flat})" if side_sum == 0 else "")
        )
    return out


def _coverage_for_source(spec: dict[str, Any]) -> dict[str, Any] | None:
    kind = spec.get("coverage")
    if not kind:
        return None
    try:
        if kind == "hk_daily":
            return _daily_coverage(
                "hk_daily",
                min_coverage=int(spec.get("minCoverage") or HK_DAILY_MIN_COVERAGE),
            )
        if kind == "cn_daily":
            return _daily_coverage(
                "cn_daily",
                min_coverage=int(spec.get("minCoverage") or CN_DAILY_MIN_COVERAGE),
            )
        if kind == "sentiment":
            return _sentiment_coverage()
    except Exception:  # noqa: BLE001 — never fail the health endpoint on coverage
        return None
    return None


def datasource_freshness() -> list[dict[str, Any]]:
    now = datetime.now(UTC)
    # Non-trading days have no new data until the next close; relax the
    # thresholds so the alert does not cry wolf on weekends/holidays.
    weekend_extra_hours = _relax_extra_hours(now)
    sources: list[dict[str, Any]] = []
    for spec in _SOURCES:
        if spec.get("resolver") == "em_probe_status":
            sources.append(_em_probe_source(spec))
            continue
        job_at = _job_last_success(spec["jobType"])
        table_at = _last_table_timestamp(
            spec.get("table"),
            spec.get("tableTsColumn"),
            spec.get("whereSql"),
        )
        candidate = max(
            [t for t in (job_at, table_at) if _parse_dt(t) is not None],
            key=lambda t: _parse_dt(t) or now,
            default=None,
        )
        if spec["source"] == "alpha_radar":
            radar_at = _alpha_radar_last_at()
            if _parse_dt(radar_at) and (
                not candidate or (_parse_dt(radar_at) or now) > (_parse_dt(candidate) or now)
            ):
                candidate = radar_at
        last = _parse_dt(candidate)
        age_minutes = int((now - last).total_seconds() / 60) if last else None
        weekend_bonus = weekend_extra_hours * 60 if spec.get("weekendTolerant") else 0
        threshold = spec["thresholdMinutes"] + weekend_bonus
        stale = age_minutes is None or age_minutes > threshold
        entry: dict[str, Any] = {
            "source": spec["source"],
            "label": spec["label"],
            "group": spec.get("group"),
            "lastSyncedAt": candidate,
            "ageMinutes": age_minutes,
            "thresholdMinutes": threshold,
            "stale": stale,
        }
        coverage = _coverage_for_source(spec)
        if coverage is not None:
            for key, value in coverage.items():
                if value is not None:
                    entry[key] = value
            partial = bool(coverage.get("partial"))
            entry["partial"] = partial
            if partial:
                entry["stale"] = True
                entry["degraded"] = True
                if not entry.get("degradedReason"):
                    entry["degradedReason"] = "partial coverage"
            else:
                entry["degraded"] = False
        entry["status"] = (
            "partial" if entry.get("partial") else ("stale" if entry["stale"] else "ok")
        )
        sources.append(entry)
    return sources


def _em_probe_source(spec: dict[str, Any]) -> dict[str, Any]:
    """East Money egress probe status (OPT-126).

    Extra keys (banLatched/hosts/...) ride along for the frontend health
    banner; the standard stale contract stays intact.
    """
    import time

    try:
        from data_sync_service.service.em_probe import probe_status
        from data_sync_service.service.em_push2_http import (
            breaker_scope_status,
            breaker_status,
        )

        status = probe_status()
        breaker = breaker_status()
        # 2026-11-06: the production latch is path-scoped (clist/push2his down
        # must not ban healthy stock/get or reportapi). Surface both views.
        scoped = breaker_scope_status()
    except Exception:  # noqa: BLE001
        status = {"at": None, "checks": [], "failing": []}
        breaker = {
            "ban_latched": False,
            "cooldown_remaining_s": 0,
            "fail_streak": 0,
            "proxy_degraded": False,
        }
        scoped = {"ban_latched": False, "cooldown_remaining_s": 0, "latched_scopes": []}
    at = status.get("at")
    age_minutes = int((time.time() - at) / 60) if at else None
    failing = status.get("failing") or []
    latched = bool(breaker.get("ban_latched")) or bool(scoped.get("ban_latched"))
    stale = (
        age_minutes is None or age_minutes > spec["thresholdMinutes"] or bool(failing) or latched
    )
    last = datetime.fromtimestamp(at, UTC).isoformat() if at else None
    return {
        "source": spec["source"],
        "label": spec["label"],
        "group": spec.get("group"),
        "lastSyncedAt": last,
        "ageMinutes": age_minutes,
        "thresholdMinutes": spec["thresholdMinutes"],
        "stale": stale,
        "banLatched": latched,
        "cooldownRemainingS": max(
            int(breaker.get("cooldown_remaining_s") or 0),
            int(scoped.get("cooldown_remaining_s") or 0),
        ),
        "failStreak": max(
            int(breaker.get("fail_streak") or 0),
            int(scoped.get("fail_streak") or 0),
        ),
        "proxyDegraded": breaker.get("proxy_degraded"),
        "latchedScopes": scoped.get("latched_scopes") or [],
        "scopes": scoped.get("scopes") or {},
        "hosts": status.get("checks"),
        "failingHosts": failing,
    }


def _is_shanghai_weekend(now: datetime) -> bool:
    """True on Sat/Sun OR a calendar non-trading day (holiday-aware freshness relax)."""
    from datetime import timedelta, timezone

    from data_sync_service.service.trade_calendar_utils import is_non_trading_day

    sh = now.astimezone(timezone(timedelta(hours=8)))
    if sh.weekday() >= 5:
        return True
    return is_non_trading_day(sh.date())


def _relax_extra_hours(now: datetime) -> int:
    """Freshness threshold relaxation for non-trading streaks.

    Weekend Sat+Sun → 48h (legacy behavior). Longer holidays (国庆/春节)
    scale 24h per consecutive non-trading day, capped at 10 days — one
    calendar query, computed locally. Falls back to the weekend rule when
    the calendar is unreadable.
    """
    from datetime import timedelta, timezone

    try:
        from data_sync_service.db.trade_calendar import get_open_dates

        sh = now.astimezone(timezone(timedelta(hours=8))).date()
        start = sh - timedelta(days=14)
        opens = set(get_open_dates(exchange="SSE", start_date=start, end_date=sh))
        if not opens:
            # Unseeded calendar: legacy Mon–Fri fallback.
            return 48 if sh.weekday() >= 5 else 0
        streak = 0
        d = sh
        while d not in opens and streak < 10:
            streak += 1
            d -= timedelta(days=1)
        if streak:
            # Weekend floor stays 48h (legacy); longer holiday streaks scale.
            return 24 * max(streak, 2)
    except Exception:  # noqa: BLE001
        pass
    return 48 if _is_shanghai_weekend(now) else 0


def recent_job_failures(hours: int = 24) -> dict[str, Any]:
    """Aggregate sync job failures from the last `hours` (R5 job-failure alerts)."""
    from data_sync_service.db.sync_job_record import list_recent_failures

    recs = list_recent_failures(hours=hours)
    latest_by_job: dict[str, dict[str, Any]] = {}
    for r in recs:
        jt = str(r.get("job_type") or "unknown")
        if jt not in latest_by_job:
            latest_by_job[jt] = r
    failures = [
        {
            "jobType": jt,
            "syncedAt": rec.get("sync_at"),
            "lastTsCode": rec.get("last_ts_code"),
            "errorMessage": rec.get("error_message"),
            # Cap the per-job count: high-frequency manual retries (e.g. an
            # option-IV source with no data) would otherwise flood the alert.
            "failures24h": min(
                sum(1 for r in recs if str(r.get("job_type") or "unknown") == jt),
                10,
            ),
        }
        for jt, rec in latest_by_job.items()
    ]
    return {
        "ok": len(failures) == 0,
        "hours": hours,
        "count": len(failures),
        "failures": failures,
    }


@router.get("/job-failures")
def job_failures_endpoint(hours: int = 24) -> dict[str, Any]:
    """Recent sync job failures (last 24h by default) — surfaced for desktop alerts."""
    return recent_job_failures(hours=hours)


@router.get("/system-events")
def system_events_endpoint(limit: int = 100, include_resolved: bool = False) -> dict[str, Any]:
    from data_sync_service.db.system_events import list_events

    return {"ok": True, "events": list_events(limit=limit, include_resolved=include_resolved)}


@router.post("/system-events/{event_id}/resolve")
def system_events_resolve(event_id: int) -> dict[str, Any]:
    from data_sync_service.db.system_events import resolve_event

    ok = resolve_event(event_id)
    return {"ok": ok}


@router.get("/datasources")
def datasources_endpoint() -> dict[str, Any]:
    """Per-source data freshness for Copy All header (TIP-013)."""
    from data_sync_service.clients.tushare_pool import pool_snapshot

    return {
        "ok": True,
        "generatedAt": datetime.now(UTC).isoformat(),
        "sources": datasource_freshness(),
        # OPT-124: tushare multi-token quota (remaining/reset) for the
        # frontend health banner. Best-effort: never fails the endpoint.
        "tushare_quota": pool_snapshot(),
    }
