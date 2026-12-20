"""港湾 (Harbor) baseline: S-3 stock core + idle-cash ETF parking.

Validated in B11 (`docs/backtests/stable/etf-parking-baseline-2026-09-13.md`):
park the whole idle fraction in the mom60+MA200 argmax ETF (GOLD/OIL/NASDAQ/
BOND10), causal trail8 exit, 0.05%/side cost; no idle floor, no STOCK gate.

`build_harbor_timeline` mirrors the row shape of
`pick_strong_track.build_mom_compare_timeline` so the UI chart keeps working:
  navBase   = S-3 engine NAV (stock core alone)
  navSingle = Harbor NAV (engine return + idle * parking return)
Used by GET /api/backtest/timeline?strategy=harbor.
"""

from __future__ import annotations

import bisect
import csv
import logging
from pathlib import Path
from typing import Any

logger = logging.getLogger(__name__)

LOOKBACK = 60
MA_WINDOW = 200
TRAIL_PCT = 8.0
COST = 0.0005
MODE = "harbor"
STRATEGY_LABEL = "港湾"
# H2 hysteresis band (mom60 leadership required to rotate). Product default
# since the 2026-09-18 unify decision (H-H2-UNIFY): Live/paper/timeline/
# watchlist all park with this band; ``parking_replay`` keeps 0.0 as its
# research default so frozen canonical experiments stay reproducible.
HYST_BAND = 0.02

MULTI_TS: dict[str, str] = {
    "GOLD": "518880.SH",
    "OIL": "513350.SH",
    "NASDAQ": "513110.SH",
    "BOND10": "511260.SH",
}
NASDAQ_ALIASES = ("513110.SH", "513100.SH")


def merge_recent_db_closes(
    out: dict[str, dict[str, float]],
    wanted: set[str] | tuple[str, ...] | None = None,
) -> dict[str, dict[str, float]]:
    """Append DB ETF closes newer than each series' last research-panel date.

    ``data/etf/etf_daily.csv`` stores adjusted closes (``close_adj =
    close × adj_factor``), but ``daily.close`` for ETFs is the RAW close and
    ETF ``adj_factor`` is not synced (NULL) — appending raw closes used to
    break the series basis (513100 −80%, 510500 +193% on 2026-09-14; the
    fake jump poisoned parking picks, B3 NAV and every trailing Timeline).
    The tail is therefore scaled onto the CSV basis:
      - prefer the stored ``adj_factor`` of the anchor row when present
        (raw × adj = CSV basis),
      - otherwise use the same-date overlap ratio ``CSV(v) / DB(v)`` (the
        frozen history and the DB share at least one date),
      - no overlap → factor 1.0 (legacy behavior, logged).
    Only dates after each series' last CSV date are appended; the frozen
    history stays byte-identical. Failures are logged and ignored: this is a
    display-freshness path, never a gate.
    """
    want = sorted({str(t) for t in (wanted or ()) if t})
    if not want:
        return out
    from data_sync_service.db import get_connection

    def _dstr(day: object) -> str:
        return day.strftime("%Y-%m-%d") if hasattr(day, "strftime") else str(day)

    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                for ts in want:
                    series = out.get(ts) or {}
                    last = max(series, default="")
                    anchor_factor: float | None = None
                    if last:
                        cur.execute(
                            """
                            SELECT trade_date, close, adj_factor
                            FROM daily
                            WHERE ts_code = %s AND trade_date <= %s
                            ORDER BY trade_date DESC
                            LIMIT 1
                            """,
                            (ts, last),
                        )
                        row = cur.fetchone()
                        if row:
                            v0, db_close, db_adj = row
                            if db_adj and float(db_adj) > 0:
                                anchor_factor = float(db_adj)
                            elif db_close and float(db_close) > 0:
                                csv_v0 = series.get(_dstr(v0))
                                if csv_v0:
                                    anchor_factor = float(csv_v0) / float(db_close)
                        if anchor_factor is None:
                            logger.warning(
                                "merge_recent_db_closes: no common basis for %s "
                                "(tail appended raw — expect a discontinuity)",
                                ts,
                            )
                    cur.execute(
                        """
                        SELECT trade_date, close, adj_factor
                        FROM daily
                        WHERE ts_code = %s AND trade_date > %s
                        ORDER BY trade_date
                        """,
                        (ts, last or "1900-01-01"),
                    )
                    for day, close, adj in cur.fetchall():
                        try:
                            c = float(close)
                        except (TypeError, ValueError):
                            continue
                        if c <= 0:
                            continue
                        factor = float(adj) if adj and float(adj) > 0 else anchor_factor
                        if factor is not None:
                            c *= factor
                        out.setdefault(ts, {})[_dstr(day)] = c
    except Exception as exc:  # noqa: BLE001
        logger.warning("merge_recent_db_closes failed: %s", exc)
    return out


def load_etf_closes() -> dict[str, dict[str, float]]:
    """Adjusted ETF closes from the research panel + the fresh DB tail."""
    wanted = {*MULTI_TS.values(), *NASDAQ_ALIASES}
    csv_path = Path(__file__).resolve().parents[3] / "data" / "etf" / "etf_daily.csv"
    out: dict[str, dict[str, float]] = {}
    if csv_path.exists():
        with csv_path.open(newline="", encoding="utf-8") as fh:
            for row in csv.DictReader(fh):
                ts = str(row.get("ts_code") or "")
                if ts not in wanted:
                    continue
                d = str(row.get("trade_date") or "")
                d = f"{d[:4]}-{d[4:6]}-{d[6:8]}"
                try:
                    c = float(row.get("close_adj") or 0)
                except (TypeError, ValueError):
                    continue
                if c > 0:
                    out.setdefault(ts, {})[d] = c
    if out:
        return merge_recent_db_closes(out, wanted)
    from data_sync_service.service.pick_strong_track import fetch_etf_closes

    for key, ts in MULTI_TS.items():
        out[ts] = fetch_etf_closes().get(key) or {}
    return merge_recent_db_closes(out, wanted)


NAMES: dict[str, str] = {
    "GOLD": "华安黄金ETF",
    "OIL": "富国油气QDII",
    "NASDAQ": "纳指100QDII",
    "BOND10": "10年国债ETF",
}


def pick_parking(
    etf_close: dict[str, dict[str, float]],
    as_of: str,
    *,
    bond_ungated: bool = False,
    days_by_ts: dict[str, list[str]] | None = None,
    exclude_keys: set[str] | None = None,
) -> dict[str, Any] | None:
    """Canonical Harbor pick as of the ``as_of`` close (single source).

    - NASDAQ: best alias among 513110/513100; the returned ``ts`` IS that alias
    - momentum = close(as_of) / close(LOOKBACK sessions earlier) - 1
    - gate: close(as_of) >= MA200 (BOND10 may bypass with ``bond_ungated``)
    - coverage: at least 3 of the 4 keys need >= MA_WINDOW bars
    - ``exclude_keys``: keys made ineligible (used by the cooldown timer);
      ``all_mom``/``all_above`` still report their raw data.
    """
    days_by_ts = days_by_ts or {ts: sorted(mp.keys()) for ts, mp in etf_close.items()}
    all_mom: dict[str, float | None] = {}
    all_above: dict[str, bool] = {}
    chosen: dict[str, tuple[float, str]] = {}
    covered = 0
    for key, ts in MULTI_TS.items():
        aliases = NASDAQ_ALIASES if key == "NASDAQ" else (ts,)
        rows_alias: list[tuple[float, str, bool]] = []
        for a in aliases:
            mp = etf_close.get(a) or {}
            ds = days_by_ts.get(a) or []
            i = bisect.bisect_right(ds, as_of) - 1
            if i < MA_WINDOW - 1:
                continue
            ago_i = i - LOOKBACK
            if ago_i < 0 or not mp[ds[ago_i]]:
                continue
            close = mp[ds[i]]
            ma200 = sum(mp[ds[j]] for j in range(i - MA_WINDOW + 1, i + 1)) / MA_WINDOW
            mom = close / mp[ds[ago_i]] - 1.0
            above = close >= ma200 or (bond_ungated and key == "BOND10")
            rows_alias.append((mom, a, above))
        if rows_alias:
            covered += 1
        above_rows = [r for r in rows_alias if r[2]]
        disp = max(above_rows or rows_alias, key=lambda r: r[0]) if rows_alias else None
        if disp is None:
            all_mom[key] = None
            all_above[key] = False
            continue
        all_mom[key] = round(disp[0] * 100, 2)
        all_above[key] = disp[2]
        eligible = [r for r in above_rows if not (exclude_keys and key in exclude_keys)]
        if eligible:
            best = max(eligible, key=lambda r: r[0])
            chosen[key] = (best[0], best[1])

    if covered < 3 or not chosen:
        return None
    pick_key = max(chosen, key=lambda k: chosen[k][0])
    mom, pick_ts = chosen[pick_key]
    mp = etf_close.get(pick_ts) or {}
    ds = days_by_ts.get(pick_ts) or []
    i = bisect.bisect_right(ds, as_of) - 1
    close = mp[ds[i]]
    ma200 = sum(mp[ds[j]] for j in range(i - MA_WINDOW + 1, i + 1)) / MA_WINDOW
    return {
        "key": pick_key,
        "ts": pick_ts,
        "symbol": f"ETF:{pick_ts.split('.')[0]}",
        "name": NAMES.get(pick_key, pick_key),
        "mom60": round(mom * 100, 2),
        "close": round(close, 3),
        "ma200": round(ma200, 3),
        "above_ma200": True,
        "all_mom": all_mom,
        "all_above": all_above,
    }


def held_mom(
    etf_close: dict[str, dict[str, float]],
    ts: str | None,
    as_of: str,
    *,
    days_by_ts: dict[str, list[str]] | None = None,
) -> float | None:
    """The held ts's own mom60 as of ``as_of`` (single source).

    Mirrors the ``pick_parking`` momentum formula on the *actual held alias*
    (not the display alias), so the Live decision and the backtest agree on
    the hysteresis gap even across the NASDAQ 513100/513110 aliases.
    """
    if not ts:
        return None
    mp = etf_close.get(ts) or {}
    ds = (days_by_ts or {}).get(ts) or sorted(mp)
    i = bisect.bisect_right(ds, as_of) - 1
    if i < LOOKBACK or not mp.get(ds[i - LOOKBACK]):
        return None
    return mp[ds[i]] / mp[ds[i - LOOKBACK]] - 1.0


def _last_close_on_or_before(
    etf_close: dict[str, dict[str, float]],
    days_by_ts: dict[str, list[str]],
    ts: str | None,
    as_of: str,
) -> float | None:
    """Last available close for ``ts`` on or before ``as_of`` (suspension carry).

    The replay calendar is the union of all ETF sessions, so a held ETF can
    have no bar on a calendar day (halt, or a split/listing gap). Its
    valuation on such a day carries the last available close; returns ``None``
    when the series has no bar on or before ``as_of`` yet.
    """
    if not ts:
        return None
    mp = etf_close.get(ts) or {}
    ds = days_by_ts.get(ts) or []
    j = bisect.bisect_right(ds, as_of) - 1
    if j < 0:
        return None
    return mp.get(ds[j])


def parking_replay(
    etf_close: dict[str, dict[str, float]],
    calendar: list[str],
    *,
    idle_by_day: dict[str, float] | None = None,
    stock_mom_by_day: dict[str, float | None] | None = None,
    min_idle_pct: float = 0.0,
    stock_gate: bool = False,
    bond_ungated: bool = False,
    trail_pct: float = TRAIL_PCT,
    cooldown_days: int = 0,
    hyst_band: float = 0.0,
) -> list[dict[str, Any]]:
    """Harbor parking state machine (the ONE implementation).

    Live order: trail the held leg first (a trail day goes to REPO, no same-day
    re-entry), then rotate on a TS change (an alias switch is a different fund
    -> fresh peak). Non-session days (holidays in the engine calendar) are
    dropped. ``parking_ret`` is the held leg's close-to-close return, NOT
    idle-scaled (callers multiply by the idle fraction).

    ``hyst_band`` (H2): a rotation to a different leg requires the challenger's
    mom60 to lead the incumbent's own mom60 by at least ``band``; otherwise the
    rotation is *blocked* and the incumbent leg stays (no sell, no REPO gap,
    peak keeps trailing). Product code passes ``harbor.HYST_BAND`` (2pt); the
    default 0.0 reproduces the historical canonical “rotate on any change”.
    Missing incumbent momentum fails open (rotate).

    Optional robustness gates (research arms only; default off = P1):
    ``min_idle_pct`` (fresh-entry floor), ``stock_gate`` (skip when the S-3
    stock basket mom >= ETF mom), ``bond_ungated`` (BOND10 eligible below MA).

    ``cooldown_days`` (H-PARK-C, default 0 = incumbent): after a trail exit,
    the exited *key* is ineligible for ``cooldown_days`` sessions (by key, so
    NASDAQ aliases share the cooldown).
    """
    sessions = {d for mp in etf_close.values() for d in mp}
    cal = [d for d in calendar if d in sessions]
    days_by_ts = {ts: sorted(mp.keys()) for ts, mp in etf_close.items()}
    cooldown_days = max(0, int(cooldown_days))
    cooldown_until: dict[str, int] = {}
    out: list[dict[str, Any]] = []
    held_key: str | None = None
    held_ts: str | None = None
    peak = 0.0
    for i in range(1, len(cal)):
        day, prev = cal[i], cal[i - 1]
        active_exclude = {k for k, until in cooldown_until.items() if i <= until}
        want = pick_parking(
            etf_close,
            prev,
            bond_ungated=bond_ungated,
            days_by_ts=days_by_ts,
            exclude_keys=active_exclude or None,
        )
        want_key = want["key"] if want else None
        want_ts = want["ts"] if want else None
        if want and stock_gate and stock_mom_by_day is not None:
            sm = stock_mom_by_day.get(prev)
            if sm is not None and want["mom60"] / 100.0 <= sm:
                want_key = want_ts = None
        if want_ts and held_ts is None and min_idle_pct > 0:
            if (idle_by_day or {}).get(prev, 1.0) < min_idle_pct:
                want_key = want_ts = None

        sides = 0
        parking_ret = 0.0
        trail_exit = False
        # 1) trail the held leg at the prev close (exit -> REPO that day)
        if held_ts is not None:
            # If prev is a halt day for the held leg, evaluate on its last
            # available close (carried valuation) instead of skipping the trail.
            c = _last_close_on_or_before(etf_close, days_by_ts, held_ts, prev)
            if c:
                peak = max(peak, c)
                if peak > 0 and c < peak * (1.0 - trail_pct / 100.0):
                    if cooldown_days > 0 and held_key:
                        cooldown_until[held_key] = i + cooldown_days
                    held_key = held_ts = None
                    peak = 0.0
                    sides += 1
                    trail_exit = True
        # 2) rotate on a TS change, gated by ``hyst_band`` (H2). A blocked
        #    rotation keeps the incumbent leg: no sell, no REPO gap, peak
        #    keeps trailing (prereg 2026-09-16; unified product rule 2026-09-18).
        blocked = False
        if not trail_exit and (held_key != want_key or held_ts != want_ts):
            if want is not None and hyst_band > 0 and held_ts is not None:
                hm = held_mom(etf_close, held_ts, prev, days_by_ts=days_by_ts)
                gap = (want["mom60"] / 100.0 - hm) if hm is not None else None
                blocked = gap is not None and gap < hyst_band
            if blocked:
                want_key, want_ts = held_key, held_ts
            else:
                sides += int(held_ts is not None) + int(want_ts is not None)
                held_key, held_ts = want_key, want_ts
                # Initialise the trail peak from the new leg's last available
                # close on/before prev (not 0.0 if prev is a halt day for it).
                peak = (
                    (_last_close_on_or_before(etf_close, days_by_ts, held_ts, prev) or 0.0)
                    if held_ts
                    else 0.0
                )
        # 3) day return of the (possibly new) held leg. If the held ETF has no
        #    bar on ``day`` (suspension), its valuation carries the last close
        #    (normally 0 move). On a resumption day ``prev`` may be a halt day,
        #    so c0 is the last available close on/before prev: the whole move
        #    since the last tradable close is booked once on the resumption day
        #    (the halt day(s) carried 0), never dropped and never double-counted.
        if held_ts is not None:
            held_mp = etf_close.get(held_ts) or {}
            c0 = _last_close_on_or_before(etf_close, days_by_ts, held_ts, prev)
            c1 = held_mp.get(day)
            if not c1:
                c1 = _last_close_on_or_before(etf_close, days_by_ts, held_ts, day)
            parking_ret = c1 / c0 - 1.0 if c0 and c1 else 0.0
        out.append(
            {
                "date": day,
                "prev": prev,
                "pick_key": held_key or "REPO",
                "pick_ts": held_ts or "GC001",
                "want_key": want_key,
                "want_ts": want_ts,
                "parking_ret": parking_ret,
                "sides": sides,
                "trail_exit": trail_exit,
                "cooldown_active": bool(active_exclude),
                "hyst_blocked": blocked,
            }
        )
    return out


def build_harbor_timeline(
    *,
    calendar: list[str],
    positions_by_day: list[dict[str, Any]],
    engine_nav_by_day: dict[str, float],
    etf_close: dict[str, dict[str, float]] | None = None,
) -> dict[str, Any]:
    """Replay Harbor NAV (engine + idle parking) with UI rows."""
    etf_close = etf_close or load_etf_closes()
    snap_by_day = {str(s.get("date")): s for s in positions_by_day}
    # Product timeline uses the unified H2 band (H-H2-UNIFY, 2026-09-18).
    records = parking_replay(etf_close, calendar, hyst_band=HYST_BAND)

    nav_base = 1.0
    nav_harbor = 1.0
    peak = 1.0
    max_dd = 0.0
    trail_exits = 0
    trades = 0
    rows: list[dict[str, Any]] = []
    prev_syms: set[str] = set()
    prev_map: dict[str, str] = {}

    for rec in records:
        day, prev = str(rec["date"]), str(rec["prev"])
        snap_prev = snap_by_day.get(prev) or {}
        stock_poses: list[dict[str, Any]] = []
        for pos in snap_prev.get("positions") or []:
            entry = str(pos.get("entry_date") or "")
            if entry and day <= entry:
                continue
            stock_poses.append(pos)

        deployed = sum(float(p.get("position_pct") or 0.0) for p in stock_poses)
        idle = max(0.0, 1.0 - min(1.0, deployed))

        cn_cnt = hk_cnt = 0
        stock_syms: list[str] = []
        for pos in stock_poses:
            ts = str(pos.get("ts_code") or "")
            sym = str(pos.get("symbol") or ts)
            # Full holding list (was capped at 3): the Timeline day table shows
            # every ticket so multi-leg views (星港/双子星) don't hide names.
            stock_syms.append(sym)
            if ts.endswith(".HK") or ts.startswith("HK"):
                hk_cnt += 1
            else:
                cn_cnt += 1

        parking_ret = float(rec["parking_ret"])
        sides = int(rec["sides"])
        if sides:
            trades += 1
        if rec["trail_exit"]:
            trail_exits += 1

        eng_prev = engine_nav_by_day.get(prev)
        eng_day = engine_nav_by_day.get(day)
        r_eng = eng_day / eng_prev - 1.0 if eng_prev and eng_day else 0.0
        nav_base *= 1.0 + r_eng
        nav_harbor *= 1.0 + r_eng + idle * (parking_ret - COST * sides)
        peak = max(peak, nav_harbor)
        max_dd = max(max_dd, (peak - nav_harbor) / peak if peak > 0 else 0.0)

        cur_snapshot = snap_by_day.get(day) or snap_prev
        cur_syms = {
            str(p.get("ts_code") or p.get("symbol") or "")
            for p in (cur_snapshot.get("positions") or [])
        }
        cur_syms = {s for s in cur_syms if s}
        sold = sorted(prev_syms - cur_syms)
        sold_labels = [prev_map.get(ts, ts) for ts in sold]
        prev_syms = cur_syms
        prev_map = {}
        for pos in cur_snapshot.get("positions") or []:
            ts = str(pos.get("ts_code") or pos.get("symbol") or "")
            if ts:
                prev_map[ts] = str(pos.get("symbol") or ts)

        if cn_cnt and hk_cnt:
            stock_market = "A+H"
        elif hk_cnt:
            stock_market = "HK"
        elif cn_cnt:
            stock_market = "A股"
        else:
            stock_market = "空仓"

        rows.append(
            {
                "date": day,
                "prev": prev,
                "deployedPct": round(min(1.0, deployed) * 100, 1),
                "idlePct": round(idle * 100, 1),
                "positions": len(stock_poses),
                "cnPositions": cn_cnt,
                "hkPositions": hk_cnt,
                "stockMarket": stock_market,
                "stockSymbols": stock_syms,
                "exits": sold_labels,
                "exitsCount": len(sold_labels),
                "pick": rec["pick_key"],
                "pickTs": rec["pick_ts"],
                "stockMom": None,
                # Per-day parking trade markers (same contract as the starship
                # parked rows): sides>0 = 建仓/换仓/清仓, trail = 回撤出场.
                # ``pick``/``pickTs`` already name the held parking ETF.
                "parkedSides": sides,
                "parkedRetPct": round(parking_ret * 100, 2),
                "parkedTrail": bool(rec["trail_exit"]),
                "parkingPct": round(idle * parking_ret * 100, 2),
                "navBase": round(nav_base, 6),
                "navSingle": round(nav_harbor, 6),
                "navMulti": round(nav_harbor, 6),
                "navBaseReturnPct": round((nav_base - 1) * 100, 2),
                "navSingleReturnPct": round((nav_harbor - 1) * 100, 2),
                "navMultiReturnPct": round((nav_harbor - 1) * 100, 2),
            }
        )

    # Parking-leg audit trail (same contract as starship's parked display):
    # ETF buys/sells + the leg held at the window end, so every Harbor-family
    # Timeline (港湾/母港/星港/双子星) can render the parking detail panel.
    # Lazy import: state_bucket_track must stay import-light at module load.
    from data_sync_service.service.state_bucket_track import parked_blotter

    parked_events, parked_held = parked_blotter(records, etf_close, names=NAMES)
    if parked_held is not None and rows:
        # The held ETF applies to the idle fraction (no idle floor in P1).
        parked_held["weight"] = round(rows[-1]["idlePct"] / 100.0, 4)

    return {
        "ok": True,
        "mode": MODE,
        "strategy": STRATEGY_LABEL,
        "lookback": LOOKBACK,
        "maWindow": MA_WINDOW,
        "trailPct": TRAIL_PCT,
        "trailExits": trail_exits,
        "parkingTrades": trades,
        "rows": rows,
        "parkedBlotter": parked_events,
        "parkedHeld": parked_held,
        "summary": {
            "fusedPct": round((nav_harbor - 1) * 100, 2),
            "basePct": round((nav_base - 1) * 100, 2),
            "maxDdFusedPct": round(max_dd * 100, 1),
            "parkingTrades": trades,
            "trailExits": trail_exits,
            "parkedTrades": len(parked_events),
            "parkedTrailExits": trail_exits,
        },
    }
