#!/usr/bin/env python3
"""Forward paper log for the 2-state regime switch (read-only, no orders).

Rule (2-state):
  - month-end 000300 close > MA200 -> starship_robust (H2-a25)
  - otherwise -> starport (w=0.2)

The script records the signal and the strategy's daily NAV from the frozen
timeline (not a real account). Run daily after close, or weekly; it fills the
gap from the last logged date.

Usage:
  PYTHONPATH=src python3 scripts/regime_switch_paper.py --status
  PYTHONPATH=src python3 scripts/regime_switch_paper.py --seed
  PYTHONPATH=src python3 scripts/regime_switch_paper.py --append
"""

from __future__ import annotations

import argparse
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
LOG_DEFAULT = ROOT / "data" / "backtest_reports" / "regime_paper" / "paper_log.csv"
COST = 0.0010  # 10bp per switch


def _index(start: str, end: str) -> pd.Series:
    import psycopg

    from data_sync_service.config import get_settings

    s = get_settings()
    with psycopg.connect(s.database_url) as conn:
        df = pd.read_sql(
            "select trade_date, close from index_daily "
            "where ts_code='000300.SH' and trade_date between %s and %s order by trade_date",
            conn,
            params=(start, end),
        )
    df["trade_date"] = pd.to_datetime(df["trade_date"])
    return df.set_index("trade_date")["close"].astype(float)


def _states(idx: pd.Series) -> pd.Series:
    ma200 = idx.rolling(200).mean()
    return pd.Series(np.where(idx > ma200, "bull", "bear"), index=idx.index)


def _month_target(st: pd.Series, dates: pd.DatetimeIndex) -> pd.Series:
    ser = pd.Series(dates, index=dates)
    me = set(ser.groupby([ser.dt.year, ser.dt.month]).last().values)
    out, last = [], None
    for d in dates:
        if d in me:
            last = st.loc[d]
        out.append(last)
    return pd.Series(out, index=dates).ffill()


def _timeline(start: str, end: str, strategy: str) -> pd.DataFrame:
    from data_sync_service.api import backtest_routes as br
    from data_sync_service.service.starport import blend_starport_timeline

    if strategy == "starport":
        hp, _ = br._get_or_build_timeline(start, end, strategy="homeport")
        sat, _ = br._get_or_build_timeline(start, end, strategy="starship")
        r = blend_starport_timeline(hp, sat, sat_weight=0.2)
    else:
        r, _ = br._get_or_build_timeline(start, end, strategy=strategy)
    rows = r.get("rows") or []
    return (
        pd.DataFrame(
            {
                "date": pd.to_datetime([x.get("date") for x in rows if x.get("date")]),
                "nav": [float(x.get("navSingle") or 1.0) for x in rows if x.get("date")],
            }
        )
        .set_index("date")
        .sort_index()
    )


def _target_for_state(state: object) -> str | None:
    if state == "bull":
        return "starship_robust"
    if state == "bear":
        return "starport"
    return None


def _turnover(prev_target: str | None, target: str | None) -> float:
    """One-way turnover (0..1) between the two mutually exclusive sleeves."""
    if not prev_target or not target or prev_target == target:
        return 0.0
    return 1.0


def _daily_return(series: pd.Series, pos: int) -> float:
    if pos <= 0:
        return 0.0
    a = series.iloc[pos]
    b = series.iloc[pos - 1]
    if b and np.isfinite(a) and np.isfinite(b):
        return float(a / b - 1.0)
    return 0.0


def append_paper_log(
    log_path: Path | str,
    *,
    asof: pd.Timestamp | None = None,
    load_index=None,
    load_timeline=None,
) -> dict[str, object]:
    """Fill the paper log from the last row through the last closed session.

    Idempotent: dates already in the file are skipped, and a second call
    appends nothing. ``load_index`` / ``load_timeline`` default to the frozen
    readers. This function does not write settings or place orders.

    Calendar -> target is causal: the month-end state decided at close of day T
    applies to day T+1's return, never day T's return. A full switch between
    the two sleeves deducts one-way turnover (1.0) * ``COST`` (10bp).
    """
    index_fn = load_index or _index
    timeline_fn = load_timeline or _timeline
    asof_ts = (
        pd.Timestamp(asof).normalize() if asof is not None else pd.Timestamp.today().normalize()
    )
    path = Path(log_path)
    if not path.exists():
        raise FileNotFoundError(f"log not found: {path}; run --seed first")

    log = pd.read_csv(path, parse_dates=["date"]).sort_values("date")
    last = log.date.iloc[-1]
    start = (last - pd.Timedelta(days=10)).strftime("%Y-%m-%d")
    end = asof_ts.strftime("%Y-%m-%d")
    nav = float(log.nav.iloc[-1])
    m30_nav = float(log.m30_nav.iloc[-1])
    h2a25_nav = float(log.h2a25_nav.iloc[-1]) if "h2a25_nav" in log.columns else 1.0
    prev_target = str(log.target.iloc[-1])
    summary = {
        "appended": 0,
        "nav": nav,
        "m30": m30_nav,
        "h2a25": h2a25_nav,
        "target": prev_target,
    }
    if pd.Timestamp(start) > asof_ts:
        return summary

    # State/decision history is loaded far enough back to see the prior
    # month-end; the lagged effective state for day d is the state decided at
    # the close of the previous trading session.
    lookback = (asof_ts - pd.Timedelta(days=500)).strftime("%Y-%m-%d")
    idx_full = index_fn(lookback, end).sort_index()
    decision_states = _month_target(_states(idx_full), idx_full.index)
    effective_states = decision_states.shift(1)
    idx2 = idx_full.loc[(idx_full.index >= pd.Timestamp(start)) & (idx_full.index <= asof_ts)]

    nav_m = timeline_fn(start, end, "homeport_m30")
    nav_h2 = timeline_fn(start, end, "starship_robust")
    nav_starport = timeline_fn(start, end, "starport")
    nav_by_target = {
        "starport": nav_starport["nav"].reindex(idx2.index).ffill(),
        "starship_robust": nav_h2["nav"].reindex(idx2.index).ffill(),
    }
    if prev_target not in nav_by_target:
        prev_target = "starport"
    m30 = nav_m["nav"].reindex(idx2.index).ffill()
    h2a25 = nav_h2["nav"].reindex(idx2.index).ffill()

    rows = []
    for pos, d in enumerate(idx2.index):
        if d <= last:
            continue
        effective_state = effective_states.get(d)
        tgt = _target_for_state(effective_state)
        if tgt is None:
            tgt = prev_target
            state_d = "bull" if tgt == "starship_robust" else "bear"
        else:
            state_d = str(effective_state)
        r = _daily_return(nav_by_target[tgt], pos)
        mr = _daily_return(m30, pos)
        hr = _daily_return(h2a25, pos)
        switch = int(tgt != prev_target)
        cost = _turnover(prev_target, tgt) * COST
        r_net = r - cost
        nav *= 1.0 + r_net
        m30_nav *= 1.0 + mr
        h2a25_nav *= 1.0 + hr
        rows.append(
            {
                "date": d,
                "state": state_d,
                "target": tgt,
                "ret": r_net,
                "nav": nav,
                "m30_ret": mr,
                "m30_nav": m30_nav,
                "h2a25_ret": hr,
                "h2a25_nav": h2a25_nav,
                "switch": switch,
                "note": "",
            }
        )
        prev_target = tgt
        last = d

    if rows:
        pd.concat([log, pd.DataFrame(rows)], ignore_index=True).to_csv(path, index=False)
    summary["appended"] = len(rows)
    summary["nav"] = nav
    summary["m30"] = m30_nav
    summary["h2a25"] = h2a25_nav
    summary["target"] = prev_target
    return summary


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--asof", default=None)
    ap.add_argument("--log", default=str(LOG_DEFAULT))
    ap.add_argument("--status", action="store_true")
    ap.add_argument("--seed", action="store_true")
    ap.add_argument("--append", action="store_true")
    args = ap.parse_args()

    asof = pd.Timestamp(args.asof) if args.asof else pd.Timestamp.today().normalize()
    log_path = Path(args.log)
    log_path.parent.mkdir(parents=True, exist_ok=True)

    lookback = (asof - pd.Timedelta(days=500)).strftime("%Y-%m-%d")
    end = asof.strftime("%Y-%m-%d")
    idx = _index(lookback, end)
    st = _states(idx)
    dates = idx.index
    tg = _month_target(st, dates)
    state = tg.iloc[-1]
    target = "starship_robust" if state == "bull" else "starport"

    if args.status:
        print(
            f"asof={end} 000300={idx.iloc[-1]:.2f} MA200={idx.rolling(200).mean().iloc[-1]:.2f} "
            f"state={state} target={target}"
        )
        if log_path.exists():
            log = pd.read_csv(log_path, parse_dates=["date"])
            print(f"log rows={len(log)} last={log.date.iloc[-1].date()} nav={log.nav.iloc[-1]:.4f}")
        return

    if args.seed:
        log_path.write_text(
            "date,state,target,ret,nav,m30_ret,m30_nav,h2a25_ret,h2a25_nav,switch,note\n"
            f"{end},{state},{target},0,1.0,0,1.0,0,1.0,0,seed\n"
        )
        print(f"seeded {log_path} at {end} state={state} target={target}")
        return

    if not args.append:
        ap.error("use --status / --seed / --append")

    try:
        summary = append_paper_log(log_path, asof=asof)
    except FileNotFoundError as exc:
        ap.error(str(exc))
    print(
        f"appended {summary['appended']} rows; nav={summary['nav']:.4f} "
        f"m30={summary['m30']:.4f} h2a25={summary['h2a25']:.4f} target={summary['target']}"
    )


if __name__ == "__main__":
    main()
