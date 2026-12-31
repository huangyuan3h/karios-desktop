"""Daily K-line table: schema, upsert from tushare, get last trade date, fetch for API."""

from __future__ import annotations

from datetime import date
from typing import Any

import pandas as pd

from data_sync_service.db import get_connection
from data_sync_service.db._ensure_guard import ensure_once

TABLE_NAME = "daily"

CREATE_SQL = f"""
CREATE TABLE IF NOT EXISTS {TABLE_NAME} (
    ts_code    TEXT NOT NULL,
    trade_date DATE NOT NULL,
    open       NUMERIC,
    high       NUMERIC,
    low        NUMERIC,
    close      NUMERIC,
    pre_close  NUMERIC,
    change     NUMERIC,
    pct_chg    NUMERIC,
    vol        NUMERIC,
    amount     NUMERIC,
    adj_factor NUMERIC,
    PRIMARY KEY (ts_code, trade_date)
);
-- Note: OPT-221 (2026-09-17) re-added the trade_date B-tree that 0009 dropped:
-- MAX(trade_date) / DISTINCT / COUNT(DISTINCT) / date-range joins cannot use
-- the PK prefix or the BRIN (measured 3.2s -> ~0s for MAX). The BRIN stays for
-- large sequential range scans; the two indexes coexist.
CREATE INDEX IF NOT EXISTS idx_daily_trade_date_btree ON {TABLE_NAME} (trade_date);
CREATE INDEX IF NOT EXISTS idx_daily_trade_date_brin ON {TABLE_NAME} USING BRIN (trade_date) WITH (pages_per_range = 32);
"""

UPSERT_SQL = f"""
INSERT INTO {TABLE_NAME} (ts_code, trade_date, open, high, low, close, pre_close, change, pct_chg, vol, amount)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (ts_code, trade_date) DO UPDATE SET
    open = EXCLUDED.open,
    high = EXCLUDED.high,
    low = EXCLUDED.low,
    close = EXCLUDED.close,
    pre_close = EXCLUDED.pre_close,
    change = EXCLUDED.change,
    pct_chg = EXCLUDED.pct_chg,
    vol = EXCLUDED.vol,
    amount = EXCLUDED.amount;
"""


def _ensure_table_impl() -> None:
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(CREATE_SQL)
            # Backfill schema change for existing databases.
            cur.execute(f"ALTER TABLE {TABLE_NAME} ADD COLUMN IF NOT EXISTS adj_factor NUMERIC")
        conn.commit()


def ensure_table() -> None:
    ensure_once("daily", _ensure_table_impl)


def _numeric(val: Any) -> float | None:
    if pd.isna(val) or val is None:
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def _scalar(val: object) -> str | None:
    if pd.isna(val) or val is None:
        return None
    return str(val).strip() or None


def _date_str(val: object) -> str | None:
    if pd.isna(val) or val is None:
        return None
    if hasattr(val, "strftime"):
        return val.strftime("%Y-%m-%d")
    s = str(val).strip()
    if len(s) == 8 and s.isdigit():
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    return s or None


def get_last_trade_date(ts_code: str) -> date | None:
    """Return the latest trade_date for ts_code in DB, or None."""
    ensure_table()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT MAX(trade_date) FROM {TABLE_NAME} WHERE ts_code = %s",
                (ts_code,),
            )
            row = cur.fetchone()
    return row[0] if row and row[0] else None


def get_last_adj_factor_date(ts_code: str) -> date | None:
    """Return the latest trade_date with non-null adj_factor for ts_code, or None."""
    ensure_table()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT MAX(trade_date) FROM {TABLE_NAME} WHERE ts_code = %s AND adj_factor IS NOT NULL",
                (ts_code,),
            )
            row = cur.fetchone()
    return row[0] if row and row[0] else None


def count_rows_for_trade_date(trade_date: str) -> int:
    """
    Return number of rows for a given trade_date (YYYY-MM-DD).
    Used for verifying that a market-wide sync actually landed.
    """
    ensure_table()
    d = _date_str(trade_date)
    if not d:
        return 0
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"SELECT COUNT(*) FROM {TABLE_NAME} WHERE trade_date = %s",
                (d,),
            )
            row = cur.fetchone()
    try:
        return int(row[0] or 0) if row else 0
    except Exception:
        return 0


def upsert_from_dataframe(df: pd.DataFrame) -> int:
    """Upsert daily bars from tushare DataFrame. Returns number of rows upserted."""
    ensure_table()
    rows = []
    for row in df.itertuples(index=False):
        rows.append(
            (
                _scalar(getattr(row, "ts_code", None)),
                _date_str(getattr(row, "trade_date", None)),
                _numeric(getattr(row, "open", None)),
                _numeric(getattr(row, "high", None)),
                _numeric(getattr(row, "low", None)),
                _numeric(getattr(row, "close", None)),
                _numeric(getattr(row, "pre_close", None)),
                _numeric(getattr(row, "change", None)),
                _numeric(getattr(row, "pct_chg", None)),
                _numeric(getattr(row, "vol", None)),
                _numeric(getattr(row, "amount", None)),
            )
        )
    if not rows:
        return 0
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.executemany(UPSERT_SQL, rows)
        conn.commit()
    return len(rows)


def fetch_daily(
    ts_code: str | None = None,
    start_date: str | None = None,
    end_date: str | None = None,
    limit: int = 5000,
) -> list[dict[str, Any]]:
    """Return daily bars from DB with optional filters. Dates as YYYY-MM-DD."""
    ensure_table()
    conditions: list[str] = []
    params: list[object] = []
    if ts_code:
        conditions.append("ts_code = %s")
        params.append(ts_code)
    if start_date:
        conditions.append("trade_date >= %s")
        params.append(start_date)
    if end_date:
        conditions.append("trade_date <= %s")
        params.append(end_date)
    where_sql = " WHERE " + " AND ".join(conditions) if conditions else ""
    params.append(limit)
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT ts_code, trade_date, open, high, low, close, pre_close, change, pct_chg, vol, amount, adj_factor
                FROM {TABLE_NAME}
                {where_sql}
                ORDER BY ts_code, trade_date
                LIMIT %s
                """,
                params,
            )
            rows = cur.fetchall()
            columns = [d.name for d in cur.description]
    out: list[dict[str, Any]] = []
    for row in rows:
        obj: dict[str, Any] = {}
        for col, val in zip(columns, row, strict=False):
            if val is None:
                obj[col] = None
            elif hasattr(val, "strftime"):
                obj[col] = val.strftime("%Y-%m-%d")
            elif hasattr(val, "__float__") and col != "ts_code":
                try:
                    obj[col] = float(val)
                except (TypeError, ValueError):
                    obj[col] = val
            else:
                obj[col] = val
        out.append(obj)
    return out


def fetch_daily_for_codes(
    ts_codes: list[str],
    start_date: str,
    end_date: str,
) -> list[dict[str, Any]]:
    """
    Return daily bars for multiple ts_codes in a date range (inclusive).
    Dates should be YYYY-MM-DD.
    """
    ensure_table()
    codes = [c.strip().upper() for c in ts_codes if c and c.strip()]
    if not codes:
        return []
    start2 = _date_str(start_date)
    end2 = _date_str(end_date)
    if not start2 or not end2:
        return []
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT ts_code, trade_date, open, high, low, close, pre_close, change, pct_chg, vol, amount, adj_factor
                FROM {TABLE_NAME}
                WHERE ts_code = ANY(%s)
                  AND trade_date >= %s
                  AND trade_date <= %s
                ORDER BY ts_code, trade_date
                """,
                (codes, start2, end2),
            )
            rows = cur.fetchall()
            columns = [d.name for d in cur.description]
    out: list[dict[str, Any]] = []
    for row in rows:
        obj: dict[str, Any] = {}
        for col, val in zip(columns, row, strict=False):
            if val is None:
                obj[col] = None
            elif hasattr(val, "strftime"):
                obj[col] = val.strftime("%Y-%m-%d")
            elif hasattr(val, "__float__") and col != "ts_code":
                try:
                    obj[col] = float(val)
                except (TypeError, ValueError):
                    obj[col] = val
            else:
                obj[col] = val
        out.append(obj)
    return out


def fetch_last_adj_factors(
    ts_codes: list[str],
    end_date: str,
) -> dict[str, float]:
    """
    Return latest adj_factor per ts_code up to end_date.
    Missing or non-positive factors are omitted.
    """
    ensure_table()
    codes = [c.strip().upper() for c in ts_codes if c and c.strip()]
    if not codes:
        return {}
    end2 = _date_str(end_date)
    if not end2:
        return {}
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT ts_code, adj_factor
                FROM (
                  SELECT
                    ts_code, adj_factor,
                    row_number() OVER (PARTITION BY ts_code ORDER BY trade_date DESC) AS rn
                  FROM {TABLE_NAME}
                  WHERE ts_code = ANY(%s)
                    AND trade_date <= %s
                    AND adj_factor IS NOT NULL
                ) t
                WHERE rn = 1
                """,
                (codes, end2),
            )
            rows = cur.fetchall()
    out: dict[str, float] = {}
    for row in rows:
        if not row:
            continue
        code = str(row[0] or "").strip().upper()
        factor = row[1]
        try:
            f = float(factor)
        except (TypeError, ValueError):
            continue
        if f > 0:
            out[code] = f
    return out


def fetch_qfq_ratios(
    ts_codes: list[str],
    start_date: str,
    end_date: str,
) -> dict[str, dict[str, float]]:
    """{ts_code: {trade_date: adj_factor / adj_latest}} over [start, end].

    ``daily`` stores qfq prices; a raw print (``bar_5min``) times this ratio
    lands on the same qfq basis (mirror of ``bar_5min.derived_1500_marks``,
    which applies the inverse ``adj_latest / adj``). Ratios are causal for an
    intraday fill: the day's ``adj_factor`` is published before the session.
    """
    codes = [c.strip().upper() for c in ts_codes if c and c.strip()]
    if not codes:
        return {}
    start2 = _date_str(start_date)
    end2 = _date_str(end_date)
    if not start2 or not end2:
        return {}
    ensure_table()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                WITH latest AS (
                    SELECT DISTINCT ON (ts_code) ts_code, adj_factor AS adj_latest
                    FROM {TABLE_NAME}
                    WHERE ts_code = ANY(%s)
                      AND adj_factor IS NOT NULL AND adj_factor > 0
                    ORDER BY ts_code, trade_date DESC
                )
                SELECT d.ts_code, d.trade_date,
                       COALESCE(l.adj_latest / NULLIF(d.adj_factor, 0), 1.0)
                FROM {TABLE_NAME} d
                LEFT JOIN latest l USING (ts_code)
                WHERE d.ts_code = ANY(%s)
                  AND d.trade_date >= %s AND d.trade_date <= %s
                  AND d.adj_factor IS NOT NULL AND d.adj_factor > 0
                """,
                (codes, codes, start2, end2),
            )
            rows = cur.fetchall()
    out: dict[str, dict[str, float]] = {}
    for code, trade_date, ratio in rows:
        d = trade_date.strftime("%Y-%m-%d") if hasattr(trade_date, "strftime") else str(trade_date)
        try:
            r = float(ratio)
        except (TypeError, ValueError):
            continue
        if r > 0:
            out.setdefault(str(code), {})[d] = r
    return out


def fetch_latest_trade_date_for_codes(ts_codes: list[str]) -> str | None:
    """
    Return the latest trade_date across ts_codes, as YYYY-MM-DD.
    """
    ensure_table()
    codes = [c.strip().upper() for c in ts_codes if c and c.strip()]
    if not codes:
        return None
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT MAX(trade_date)
                FROM {TABLE_NAME}
                WHERE ts_code = ANY(%s)
                """,
                (codes,),
            )
            row = cur.fetchone()
    if not row or not row[0]:
        return None
    d = row[0]
    if hasattr(d, "strftime"):
        return d.strftime("%Y-%m-%d")
    return str(d)


def fetch_trade_dates_for_codes(
    ts_codes: list[str],
    start_date: str,
    end_date: str,
) -> list[str]:
    """
    Return distinct trade_date values for the given ts_codes in a date range.
    Dates are returned as YYYY-MM-DD, ordered ascending.
    """
    ensure_table()
    codes = [c.strip().upper() for c in ts_codes if c and c.strip()]
    if not codes:
        return []
    start2 = _date_str(start_date)
    end2 = _date_str(end_date)
    if not start2 or not end2:
        return []
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT DISTINCT trade_date
                FROM {TABLE_NAME}
                WHERE ts_code = ANY(%s)
                  AND trade_date >= %s
                  AND trade_date <= %s
                ORDER BY trade_date
                """,
                (codes, start2, end2),
            )
            rows = cur.fetchall()
    out: list[str] = []
    for row in rows:
        if not row:
            continue
        d = row[0]
        if hasattr(d, "strftime"):
            out.append(d.strftime("%Y-%m-%d"))
        else:
            out.append(str(d))
    return out


def update_adj_factor_from_dataframe(df: pd.DataFrame) -> int:
    """
    Update daily.adj_factor from a DataFrame with columns: ts_code, trade_date, adj_factor.
    trade_date may be YYYYMMDD or YYYY-MM-DD; we normalize to YYYY-MM-DD.
    Returns number of input rows processed (best-effort; DB update count may differ).
    """
    ensure_table()
    rows = []
    for row in df.itertuples(index=False):
        ts_code = _scalar(getattr(row, "ts_code", None))
        trade_date = _date_str(getattr(row, "trade_date", None))
        adj_factor = _numeric(getattr(row, "adj_factor", None))
        if not ts_code or not trade_date:
            continue
        rows.append((adj_factor, ts_code, trade_date))

    if not rows:
        return 0

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.executemany(
                f"UPDATE {TABLE_NAME} SET adj_factor = %s WHERE ts_code = %s AND trade_date = %s",
                rows,
            )
        conn.commit()
    return len(rows)


def fetch_last_bars(ts_code: str, days: int = 60) -> list[dict[str, Any]]:
    """
    Return last N daily bars for a single ts_code, ordered by date ASC.
    Fields: date, open, high, low, close, volume, amount (all strings).
    """
    ensure_table()
    days2 = max(1, min(int(days), 400))
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT trade_date, open, high, low, close, vol, amount
                FROM {TABLE_NAME}
                WHERE ts_code = %s
                ORDER BY trade_date DESC
                LIMIT %s
                """,
                (ts_code, days2),
            )
            rows = cur.fetchall()
    # Reverse to ASC
    out: list[dict[str, Any]] = []
    for r in reversed(rows):
        d = r[0].strftime("%Y-%m-%d") if r and hasattr(r[0], "strftime") else str(r[0])
        out.append(
            {
                "date": d,
                "open": str(r[1] or ""),
                "high": str(r[2] or ""),
                "low": str(r[3] or ""),
                "close": str(r[4] or ""),
                "volume": str(r[5] or ""),
                "amount": str(r[6] or ""),
            }
        )
    return out


def fetch_last_ohlcv_batch(
    ts_codes: list[str], days: int = 120, *, as_of: str | None = None
) -> dict[str, list[tuple[str, str, str, str, str, str]]]:
    """
    Fetch last N OHLCV rows per ts_code in ONE query.

    Returns mapping:
      ts_code -> list of tuples (date, open, high, low, close, volume) ordered by date ASC.

    Notes:
    - Uses window function (row_number over partition).
    - Values are returned as strings for reuse with existing safe float parser.
    - ``as_of`` (YYYY-MM-DD) bounds ``trade_date <= as_of`` for as-of replay
      (D1 fix 2026-08-22: historical D must not see 2026 future closes).
    """
    ensure_table()
    codes = [c.strip().upper() for c in ts_codes if c and c.strip()]
    if not codes:
        return {}
    days2 = max(10, min(int(days), 400))
    as_of2 = _date_str(as_of) if as_of else None
    with get_connection() as conn:
        with conn.cursor() as cur:
            if as_of2:
                cur.execute(
                    f"""
                    SELECT ts_code, trade_date, open, high, low, close, vol
                    FROM (
                      SELECT
                        ts_code, trade_date, open, high, low, close, vol,
                        row_number() OVER (PARTITION BY ts_code ORDER BY trade_date DESC) AS rn
                      FROM {TABLE_NAME}
                      WHERE ts_code = ANY(%s) AND trade_date <= %s
                    ) t
                    WHERE rn <= %s
                    ORDER BY ts_code ASC, trade_date ASC
                    """,
                    (codes, as_of2, days2),
                )
            else:
                cur.execute(
                    f"""
                    SELECT ts_code, trade_date, open, high, low, close, vol
                    FROM (
                      SELECT
                        ts_code, trade_date, open, high, low, close, vol,
                        row_number() OVER (PARTITION BY ts_code ORDER BY trade_date DESC) AS rn
                      FROM {TABLE_NAME}
                      WHERE ts_code = ANY(%s)
                    ) t
                    WHERE rn <= %s
                    ORDER BY ts_code ASC, trade_date ASC
                    """,
                    (codes, days2),
                )
            rows = cur.fetchall()
    out: dict[str, list[tuple[str, str, str, str, str, str]]] = {}
    for r in rows:
        code = str(r[0])
        d = r[1].strftime("%Y-%m-%d") if hasattr(r[1], "strftime") else str(r[1])
        out.setdefault(code, []).append(
            (
                d,
                str(r[2] or ""),
                str(r[3] or ""),
                str(r[4] or ""),
                str(r[5] or ""),
                str(r[6] or ""),
            )
        )
    return out


def fetch_last_pre_close_batch(
    ts_codes: list[str], days: int = 120, *, as_of: str | None = None
) -> dict[str, dict[str, str]]:
    """Fetch last N ``pre_close`` values per ts_code.

    Returns mapping: ts_code -> {YYYY-MM-DD: pre_close_str}. Used by TrendOK
    stoploss corporate-action adjustment; scoring still uses the 6-tuple
    OHLCV batch so existing callers keep their unpack shape.
    """
    ensure_table()
    codes = [c.strip().upper() for c in ts_codes if c and c.strip()]
    if not codes:
        return {}
    days2 = max(10, min(int(days), 400))
    as_of2 = _date_str(as_of) if as_of else None
    with get_connection() as conn:
        with conn.cursor() as cur:
            if as_of2:
                cur.execute(
                    f"""
                    SELECT ts_code, trade_date, pre_close
                    FROM (
                      SELECT
                        ts_code, trade_date, pre_close,
                        row_number() OVER (PARTITION BY ts_code ORDER BY trade_date DESC) AS rn
                      FROM {TABLE_NAME}
                      WHERE ts_code = ANY(%s) AND trade_date <= %s
                    ) t
                    WHERE rn <= %s
                    ORDER BY ts_code ASC, trade_date ASC
                    """,
                    (codes, as_of2, days2),
                )
            else:
                cur.execute(
                    f"""
                    SELECT ts_code, trade_date, pre_close
                    FROM (
                      SELECT
                        ts_code, trade_date, pre_close,
                        row_number() OVER (PARTITION BY ts_code ORDER BY trade_date DESC) AS rn
                      FROM {TABLE_NAME}
                      WHERE ts_code = ANY(%s)
                    ) t
                    WHERE rn <= %s
                    ORDER BY ts_code ASC, trade_date ASC
                    """,
                    (codes, days2),
                )
            rows = cur.fetchall()
    out: dict[str, dict[str, str]] = {}
    for r in rows:
        code = str(r[0])
        d = r[1].strftime("%Y-%m-%d") if hasattr(r[1], "strftime") else str(r[1])
        out.setdefault(code, {})[d] = str(r[2] or "")
    return out


def fetch_ohlcv_batch_between(
    ts_codes: list[str],
    start_date: str,
    end_date: str,
) -> dict[str, list[tuple[str, str, str, str, str, str]]]:
    """Fetch OHLCV rows per ts_code within a date window, in ONE query.

    Returns mapping: ts_code -> [(date, open, high, low, close, volume), ...]
    ordered by date ASC. Same tuple shape as :func:`fetch_last_ohlcv_batch`
    so callers can share parsing (OPT-063 backtest engine).
    """
    ensure_table()
    codes = [c.strip().upper() for c in ts_codes if c and c.strip()]
    if not codes:
        return {}
    start2 = _date_str(start_date)
    end2 = _date_str(end_date)
    if not start2 or not end2:
        return {}
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                f"""
                SELECT ts_code, trade_date, open, high, low, close, vol
                FROM {TABLE_NAME}
                WHERE ts_code = ANY(%s)
                  AND trade_date >= %s
                  AND trade_date <= %s
                ORDER BY ts_code ASC, trade_date ASC
                """,
                (codes, start2, end2),
            )
            rows = cur.fetchall()
    out: dict[str, list[tuple[str, str, str, str, str, str]]] = {}
    for r in rows:
        code = str(r[0])
        d = r[1].strftime("%Y-%m-%d") if hasattr(r[1], "strftime") else str(r[1])
        out.setdefault(code, []).append(
            (
                d,
                str(r[2] or ""),
                str(r[3] or ""),
                str(r[4] or ""),
                str(r[5] or ""),
                str(r[6] or ""),
            )
        )
    return out


def list_hk_universe_symbols(top_n: int = 500, *, as_of: str | None = None) -> list[str]:
    """HK strategy-line universe — volume top-N proxy for the Hang Seng
    Composite (2026-08-10: official constituent APIs unreachable from this
    network). Returns ['HK:XXXXX', ...] sorted by volume desc.

    ``as_of`` bounds the lookback window (trade_date <= as_of); defaults to
    the latest ~90 calendar days.
    """
    from datetime import date, timedelta

    end = as_of or date.today().isoformat()
    start = (date.fromisoformat(end) - timedelta(days=120)).isoformat()
    out: list[str] = []
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT ts_code FROM daily
                WHERE ts_code LIKE '%%.HK' AND vol > 0
                  AND trade_date >= %s AND trade_date <= %s
                GROUP BY ts_code ORDER BY sum(vol) DESC LIMIT %s
                """,
                (start, end, top_n),
            )
            for (ts_code,) in cur.fetchall():
                out.append(f"HK:{str(ts_code).split('.')[0].zfill(5)}")
    return out
