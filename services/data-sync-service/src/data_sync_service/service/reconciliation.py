"""Weekly backtest-vs-paper reconciliation service (2026-08-11).

Answers for one trading day: what the S-3 backtest (CN + HK lines) says we
SHOULD hold at that day's close (engine end-of-day snapshots) vs what the
paper book ACTUALLY holds — per market, with entry-date alignment checks.
The Monday cron runs it for last Friday and persists the snapshot
(db/reconciliation), so drift between the backtest world and the real book
is measured weekly instead of silently diverging.

This is the "矫正操作" loop: any missing/extra/entry-skew row is a decision
point for the weekly review / decision agent, not a surprise.
"""

from __future__ import annotations

import logging
from statistics import median
from typing import Any

from data_sync_service.db.daily import fetch_ohlcv_batch_between
from data_sync_service.db.paper_trading import SOURCE_S3, SOURCE_S3_HK, list_paper_trades
from data_sync_service.service.backtest_engine import BacktestConfig, BacktestData, simulate
from data_sync_service.service.paper_trading import _resolve_ts_code
from data_sync_service.service.strategy_config import (
    HK_S3_CONFIG,
    S3_CONFIG,
    WINDOWS,
)

logger = logging.getLogger(__name__)


def _mk_config(market: str, start: str, end: str) -> BacktestConfig:
    base = HK_S3_CONFIG if market == "HK" else S3_CONFIG
    return BacktestConfig(start_date=start, end_date=end, **base)


def _entry(row: dict) -> str:
    """paper rows expose entryDate (camelCase via _row_to_dict)."""
    return str(row.get("entryDate") or row.get("entry_date") or "")


def _price(row: dict) -> float | None:
    """paper entry price (camelCase entryPrice via _row_to_dict)."""
    v = row.get("entryPrice") if row.get("entryPrice") is not None else row.get("entry_price")
    try:
        return float(v) if v not in (None, "") else None
    except (TypeError, ValueError):
        return None


def _closes_for(symbols: set[str], start: str, end: str) -> dict[str, dict[str, float]]:
    """symbol -> {date: close} window lookup (one query, HK/CN daily both live here).

    Positions carry the paper symbol (``HK:00622``); the daily table stores
    ts_codes (``00622.HK``) — resolve before querying (2026-08-11 fix).
    """
    if not symbols:
        return {}
    resolved: dict[str, str] = {}
    for s in symbols:
        r = _resolve_ts_code(s)
        if r:
            resolved[s] = r[1]
    rows = fetch_ohlcv_batch_between(sorted(resolved.values()), start, end)
    out: dict[str, dict[str, float]] = {}
    by_ts: dict[str, str] = {ts: sym for sym, ts in resolved.items()}
    for code, bars in rows.items():
        sym = by_ts.get(code, code)
        out[sym] = {str(d): float(c) for d, _, _, _, c, _ in bars if c not in ("", None)}
    return out


def _pct(entry: float, cur: float) -> float | None:
    """Return pct return entry→cur, None when uncomputable."""
    if not entry or not cur:
        return None
    return (cur - entry) / entry * 100.0


def _is_parking_symbol(symbol: str) -> bool:
    """True for the Harbor parking ETF family (ETF:513350 / 513350.SH / bare).

    Parking legs are a separate strategy leg (reconciled by
    ``sleeve_paper_recon``); the S-3 stock recon must not read them as
    ``extra``. 2026-09-17 audit: the paper book tags sleeve ETF rows
    ``market='CN'``, so every parked day looked like drift in the weekly
    ``backtest_paper_recon`` CN bucket.
    """
    from data_sync_service.service.multi_asset_sleeve import multi_key_for_symbol

    return multi_key_for_symbol(symbol) is not None


def _pending_next_open_on(row: dict, day: str) -> bool:
    """True when a next_open trade was signalled on/before ``day`` but fills later.

    Paper rows book ``entryDate = signalDate + 1 session`` (T+1 open). On the
    signal day close the backtest snapshot already holds the leg, while the
    paper row's entryDate is still in the future — without this alignment the
    weekly recon flags a false ``missing`` on every entry signal day.
    """
    snap = row.get("signalSnapshot") or row.get("signal_snapshot") or {}
    if not isinstance(snap, dict):
        return False
    if str(snap.get("entryMode") or "") != "next_open":
        return False
    sig_day = str(snap.get("signalDate") or "")[:10]
    if not sig_day or sig_day > day:
        return False
    entry = _entry(row)
    return bool(entry) and entry[:10] > day


def _paper_holdings_on(day: str) -> dict[str, dict]:
    """symbol -> row for paper trades open on `day` (S-3 stock legs only).

    Only the two S-3 source lines belong to this reconciliation. TV / ALPHA /
    MANUAL are separate paper books, and parking has its own recon. Read the
    full open book (no default 50-row cap) so older legs cannot silently
    become "missing".
    """
    out: dict[str, dict] = {}
    for row in list_paper_trades(limit=None):
        sym = str(row.get("symbol") or "")
        src = row.get("source")
        if src in (None, ""):
            # Pre-0018_source_attribution rows carry source=NULL; exclude
            # parking first, then attribute non-parking stock rows by symbol
            # market (HK: -> S3HK, else S3).
            if _is_parking_symbol(sym):
                continue
            is_hk = sym.startswith("HK:")
            row = {
                **row,
                "source": SOURCE_S3_HK if is_hk else SOURCE_S3,
                "market": "HK" if is_hk else "CN",
            }
        elif src not in (SOURCE_S3, SOURCE_S3_HK):
            continue
        if _is_parking_symbol(sym):
            continue
        entry = _entry(row)
        held = entry[:10] <= day or _pending_next_open_on(row, day)
        if not held:
            continue
        close_date = row.get("closeDate") or row.get("close_date")
        if row.get("status") == "open":
            out[sym] = row
        elif row.get("status") == "closed" and (not close_date or str(close_date)[:10] > day):
            out[sym] = row
    return out


def reconcile_day(
    day: str, *, window: str = "valid", end_date: str | None = None
) -> dict[str, Any]:
    """Full reconciliation for one trading day, per market (CN + HK).

    ``window`` picks the S-3 window config; ``end_date`` extends the window
    (for reconciling recent days beyond the fixed window end, e.g. today).
    Returns {reconDate, window, markets: {CN: {...}, HK: {...}}}.
    """
    if window not in WINDOWS:
        raise ValueError(f"unknown window {window!r} (valid: {list(WINDOWS)})")
    start, w_end = WINDOWS[window]
    end = max(end_date, w_end) if end_date else w_end
    if not (start <= day <= end):
        raise ValueError(f"{day} not in window {start}..{end}")

    paper = _paper_holdings_on(day)
    markets: dict[str, Any] = {}
    for market in ("CN", "HK"):
        cfg = _mk_config(market, start, end)
        data = BacktestData(cfg)
        run = simulate(cfg, data=data)
        snap = next((s for s in run.positions_by_day if s["date"] == day), None)
        if snap is None:
            markets[market] = {"available": False, "reason": f"no snapshot for {day}"}
            continue
        expect = {p["symbol"]: p for p in snap["positions"]}
        actual = {k: v for k, v in paper.items() if str(v.get("market") or "CN") == market}
        aligned, missing_h, extra = [], [], []
        # C4 half-way metric (2026-08-11): return diff backtest-vs-paper on
        # aligned names — one query for entry-day and recon-day closes.
        all_symbols = set(expect) | set(actual)
        closes = _closes_for(all_symbols, start, day)
        diff_vals: list[float] = []
        bt_vals: list[float] = []
        pp_vals: list[float] = []
        for s in sorted(set(expect) & set(actual)):
            bt_entry = expect[s]["entry_date"]
            bt_map = closes.get(s, {})
            bt_entry_close = bt_map.get(bt_entry)
            day_close = bt_map.get(day)
            bt_ret = _pct(bt_entry_close, day_close) if bt_entry_close and day_close else None
            pp_entry_price = _price(actual[s])
            pp_ret = _pct(pp_entry_price, day_close) if pp_entry_price and day_close else None
            d = (pp_ret - bt_ret) if (pp_ret is not None and bt_ret is not None) else None
            if d is not None:
                diff_vals.append(d)
            if bt_ret is not None:
                bt_vals.append(bt_ret)
            if pp_ret is not None:
                pp_vals.append(pp_ret)
            aligned.append(
                {
                    "symbol": s,
                    "entry": bt_entry,
                    "paperEntry": _entry(actual[s]),
                    "entrySkew": _entry(actual[s]) != bt_entry,
                    "score": expect[s].get("score_at_entry"),
                    "btReturnPct": round(bt_ret, 2) if bt_ret is not None else None,
                    "paperReturnPct": round(pp_ret, 2) if pp_ret is not None else None,
                    "returnDiffPct": round(d, 2) if d is not None else None,
                }
            )
        for s in sorted(set(expect) - set(actual)):
            p = expect[s]
            missing_h.append(
                {
                    "symbol": s,
                    "entry": p["entry_date"],
                    "score": p.get("score_at_entry"),
                    "positionPct": p.get("position_pct"),
                }
            )
        for s in sorted(set(actual) - set(expect)):
            a = actual[s]
            extra.append(
                {
                    "symbol": s,
                    "entry": _entry(a),
                    "source": a.get("source"),
                }
            )
        markets[market] = {
            "available": True,
            "expected": len(expect),
            "actual": len(actual),
            "aligned": len(aligned),
            "missing": len(missing_h),
            "extra": len(extra),
            "alignedList": aligned,
            "missingList": missing_h,
            "extraList": extra,
            # C4 half-way: median return gap (paper − backtest) over aligned
            # names; positive = paper running ahead of the backtest replay.
            "alignedReturnDiffPct": round(median(diff_vals), 2) if diff_vals else None,
            "btReturnMedianPct": round(median(bt_vals), 2) if bt_vals else None,
            "paperReturnMedianPct": round(median(pp_vals), 2) if pp_vals else None,
        }
    return {"reconDate": day, "window": window, "markets": markets}


def run_and_persist(
    day: str, *, window: str = "valid", end_date: str | None = None
) -> dict[str, Any]:
    """reconcile_day + persist (idempotent per day+market). Cron entry point.

    ``end_date`` extends the frozen window so recent days (e.g. last Friday)
    stay reconcilable — without it the weekly job fails every Monday once the
    day falls past the frozen window end (2026-08-24/31, 2026-09-07).
    """
    from data_sync_service.db.reconciliation import insert_recon

    out = reconcile_day(day, window=window, end_date=end_date)
    for market, m in out["markets"].items():
        if not m.get("available"):
            continue
        detail = (
            [{"type": "missing", **x} for x in m.get("missingList", [])]
            + [{"type": "extra", **x} for x in m.get("extraList", [])]
            + [{"type": "aligned", **x} for x in m.get("alignedList", [])]
        )
        insert_recon(
            recon_date=out["reconDate"],
            market=market,
            window=out["window"],
            expected=m["expected"],
            actual=m["actual"],
            aligned=m["aligned"],
            missing=m["missing"],
            extra=m["extra"],
            aligned_return_diff_pct=m.get("alignedReturnDiffPct"),
            bt_return_median_pct=m.get("btReturnMedianPct"),
            paper_return_median_pct=m.get("paperReturnMedianPct"),
            detail=detail,
        )
    return out


def _registry_holdings_on(day: str) -> dict[str, dict]:
    """symbol -> registry row for holdings open on ``day`` (legacy real book).

    Current-state watchlist registry, positionPct > 0. Kept as the fallback
    when ``user_trades`` has no records for the window.
    """
    from data_sync_service.db.watchlist_automation import list_registry

    out: dict[str, dict] = {}
    for row in list_registry():
        sym = str(row.get("symbol") or "").upper()
        pct = row.get("positionPct")
        entry = str(row.get("entryDate") or "")
        try:
            held = pct is not None and float(pct) > 0 and bool(entry) and entry <= day
        except (TypeError, ValueError):
            held = False
        if held:
            out[sym] = row
    return out


def _load_user_trades(day: str) -> list[tuple]:
    """Actual recorded fills with trade_date <= ``day`` (patchable seam)."""
    from data_sync_service.db import get_connection

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT symbol, side, trade_date, price, position_pct "
                "FROM user_trades WHERE trade_date <= %s "
                "ORDER BY trade_date, id",
                (day,),
            )
            return list(cur.fetchall())


def _real_holdings_on(day: str) -> dict[str, dict]:
    """symbol -> row for the user's REAL positions open on ``day``.

    Reconstructed from ``user_trades`` (BUY/ADD open, SELL close) so historical
    audits stay correct after a position is sold — unlike the current-state
    registry. Falls back to ``_registry_holdings_on`` when there are no trade
    records (pre-2026-08-11 history / tests).
    """
    try:
        rows = _load_user_trades(day)
    except Exception:  # noqa: BLE001
        return _registry_holdings_on(day)
    if not rows:
        return _registry_holdings_on(day)
    out: dict[str, dict] = {}
    for sym, side, trade_date, price, pct in rows:
        s = str(sym or "").upper()
        if not s:
            continue
        side_u = str(side or "").upper()
        entry = trade_date.isoformat() if hasattr(trade_date, "isoformat") else str(trade_date)
        if side_u == "BUY":
            out[s] = {
                "symbol": s,
                "positionPct": float(pct) if pct is not None else None,
                "costPrice": float(price) if price is not None else None,
                "entryDate": entry,
            }
        elif side_u == "ADD":
            prev = out.get(s) or {}
            out[s] = {
                "symbol": s,
                "positionPct": float(pct) if pct is not None else prev.get("positionPct"),
                "costPrice": float(price) if price is not None else prev.get("costPrice"),
                "entryDate": prev.get("entryDate") or entry,
            }
        elif side_u == "SELL":
            out.pop(s, None)
    return out


def reconcile_registry(
    day: str,
    *,
    window: str = "valid",
    end_date: str | None = None,
    mode: str = "single_track",
) -> dict[str, Any]:
    """BEHAVIOR AUDIT (2026-08-13): the user's REAL holdings vs the S-3
    backtest "should hold" set for one trading day.

    Unlike reconcile_day (paper book), this compares the user's REAL trades
    (``user_trades`` reconstructed as-of ``day``; registry fallback) against the
    engine's end-of-day snapshot:

      - ``extra``  → holding the backtest does NOT hold:
        · backtest never entered it  → "买了不该买"
        · backtest already exited it → "该卖没卖" (backtest closed, user still in)
      - ``missing``→ backtest holds it, the user does not (info: 该持没买)

    ``mode`` is accepted for caller compatibility; the audit is S-3 only.

    Returns {reconDate, window, markets: {CN: {…, extraList: [{symbol, name,
    costPrice, entryDate, pnlPct?, kind: 'never_entered'|'exited'}]}}}. The
    caller persists it (db.behavior_audit) and the watchlist page renders it.
    """
    if window not in WINDOWS:
        raise ValueError(f"unknown window {window!r} (valid: {list(WINDOWS)})")
    start, w_end = WINDOWS[window]
    end = max(end_date or day, w_end, day)  # audit day always covered
    if not (start <= day <= end):
        raise ValueError(f"{day} not in window {start}..{end}")

    real = _real_holdings_on(day)
    markets: dict[str, Any] = {}
    for market in ("CN", "HK"):
        cfg = _mk_config(market, start, end)
        data = BacktestData(cfg)
        run = simulate(cfg, data=data)
        snap = next((s for s in run.positions_by_day if s["date"] == day), None)
        if snap is None:
            markets[market] = {"available": False, "reason": f"no snapshot for {day}"}
            continue
        expect = set(p["symbol"] for p in snap["positions"])
        # symbols the backtest ENTERED at some point <= day — whether still
        # open or already closed — mark "the backtest held this name": an
        # extra holding with this flag is 该卖没卖 (backtest exited, user in).
        was_held: set[str] = set()
        for t in run.trades:
            if t.entry_date <= day:
                was_held.add(t.symbol)
        was_held |= expect

        in_market = {
            s: r
            for s, r in real.items()
            if not _is_parking_symbol(s)
            and _resolve_ts_code(s) is not None
            and _resolve_ts_code(s)[0] == market
        }
        extra_list: list[dict[str, Any]] = []
        for s in sorted(set(in_market) - expect):
            r = in_market[s]
            cost = r.get("costPrice")
            entry = str(r.get("entryDate") or "")
            extra_list.append(
                {
                    "symbol": s,
                    "name": str(r.get("name") or ""),
                    "costPrice": float(cost) if cost else None,
                    "entryDate": entry,
                    "kind": "exited" if s in was_held else "never_entered",
                }
            )
        missing_list: list[dict[str, Any]] = [
            {
                "symbol": s,
                "entry": next(
                    (p.get("entry_date") for p in snap["positions"] if p["symbol"] == s),
                    None,
                ),
                "score": next(
                    (p.get("score_at_entry") for p in snap["positions"] if p["symbol"] == s),
                    None,
                ),
            }
            for s in sorted(expect - set(in_market))
        ]
        markets[market] = {
            "available": True,
            "expected": len(expect),
            "actual": len(in_market),
            "extra": len(extra_list),
            "missing": len(missing_list),
            "extraList": extra_list,
            "missingList": missing_list,
        }
    return {"reconDate": day, "window": window, "markets": markets}


def run_registry_and_persist(
    day: str, *, window: str = "valid", mode: str = "single_track"
) -> dict[str, Any]:
    """reconcile_registry + persist to db.behavior_audit (idempotent)."""
    from data_sync_service.db.behavior_audit import insert_audit

    out = reconcile_registry(day, window=window, mode=mode)
    for market, m in out["markets"].items():
        if not m.get("available"):
            continue
        insert_audit(
            audit_date=out["reconDate"],
            market=market,
            expected=m["expected"],
            actual=m["actual"],
            extra=m["extra"],
            missing=m["missing"],
            extra_list=m.get("extraList") or [],
            missing_list=m.get("missingList") or [],
        )
    return out
