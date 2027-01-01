#!/usr/bin/env python3
"""Execution slippage audit (执行滑点体检) for 母港 M30 (homeport_m30) and S-3.

READ-ONLY. Reads Postgres through docker exec karios-postgres psql (SELECT only),
the frozen timeline export data/backtest_reports/regime_navs/homeport_m30.json,
the adjusted ETF panel data/etf/etf_daily.csv and optional vendor full-day 5-min
yearly zips. Runs the frozen S-3 engine in-process (simulate) to obtain the trade
list, daily NAV and position snapshots. Writes nothing to the DB; never calls the API.

Usage:
  cd services/data-sync-service
  PYTHONPATH=src python3 scripts/audit_execution_slippage.py \
      --vendor-5min ~/Downloads/2024_5min.zip --vendor-5min ~/Downloads/2025_5min.zip \
      --out-dir ../../docs/backtests/execution
"""
from __future__ import annotations

import argparse
import csv
import io
import json
import math
import statistics
import subprocess
import zipfile
from collections import Counter, defaultdict
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
TIMELINE = ROOT / "data" / "backtest_reports" / "regime_navs" / "homeport_m30.json"
ETF_CSV = ROOT / "data" / "etf" / "etf_daily.csv"

START, END = "2021-08-02", "2026-08-07"
FULL_END = "2026-12-31"
BASE_SIDE = 0.0005
STRESS_BP = (10, 20, 30)
ETFS = ("511260.SH", "510300.SH", "510500.SH", "518880.SH", "513100.SH", "513350.SH", "513110.SH")
TIMES = ("0935", "0940", "1000", "1430", "1435", "1440", "1500")
STOP_REASONS = ("trailing_stop", "stop_hit")


def psql_csv(sql: str) -> list[dict[str, str]]:
    assert sql.lstrip().lower().startswith("select"), "read-only"
    out = subprocess.run(
        ["docker", "exec", "karios-postgres", "psql", "-U", "admin", "-d", "karios-desktop",
         "-v", "ON_ERROR_STOP=1", "-c", "copy (" + sql + ") to stdout with csv header"],
        capture_output=True, text=True, check=True,
    )
    return list(csv.DictReader(io.StringIO(out.stdout)))


def fnum(x: Any) -> float | None:
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def ts_of(sym: str) -> str:
    c = sym.split(":")[-1]
    if "." in c:
        return c
    return c + (".SH" if c.startswith(("6", "5")) else ".SZ")


def perf(nav: list[float]) -> dict[str, float]:
    rets = [nav[i] / nav[i - 1] - 1.0 for i in range(1, len(nav)) if nav[i - 1] > 0]
    n = len(rets)
    total = nav[-1] / nav[0] - 1.0
    cagr = (nav[-1] / nav[0]) ** (252.0 / n) - 1.0 if n and nav[-1] > 0 else float("nan")
    sd = statistics.pstdev(rets) if n > 1 else 0.0
    sharpe = (statistics.mean(rets) / sd * math.sqrt(252)) if sd > 0 else 0.0
    peak, mdd = nav[0], 0.0
    for v in nav:
        peak = max(peak, v)
        mdd = min(mdd, v / peak - 1.0)
    return {"total_pct": round(total * 100, 2), "cagr_pct": round(cagr * 100, 2),
            "sharpe": round(sharpe, 3), "mdd_pct": round(mdd * 100, 2), "days": n}


def q(vals: list[float], p: float) -> float:
    s = sorted(vals)
    k = (len(s) - 1) * p
    lo, hi = math.floor(k), math.ceil(k)
    return s[lo] + (s[hi] - s[lo]) * (k - lo)


def dist(vals: list[float]) -> dict[str, Any]:
    if not vals:
        return {"n": 0}
    return {"n": len(vals), "mean_bp": round(statistics.mean(vals) * 1e4, 1),
            "median_bp": round(statistics.median(vals) * 1e4, 1),
            "p10_bp": round(q(vals, 0.10) * 1e4, 1), "p90_bp": round(q(vals, 0.90) * 1e4, 1),
            "worst_bp": round(min(vals) * 1e4, 1), "best_bp": round(max(vals) * 1e4, 1),
            "pct_negative": round(100.0 * sum(1 for v in vals if v < 0) / len(vals), 1)}


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--vendor-5min", action="append", default=[])
    ap.add_argument("--out-dir", default=str(ROOT / "data" / "backtest_reports" / "execution_slippage"))
    args = ap.parse_args()
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    R: dict[str, Any] = {"window": [START, END], "base_side_bp": BASE_SIDE * 1e4}

    from data_sync_service.service.backtest_engine import BacktestConfig, simulate
    from data_sync_service.service.strategy_config import S3_CONFIG
    from data_sync_service.service.harbor import load_etf_closes, parking_replay, HYST_BAND
    from data_sync_service.service.homeport import risk_budget_run, blend_monthly_nav, load_risk_closes

    cfg = BacktestConfig(**{**S3_CONFIG, "start_date": START, "end_date": FULL_END})
    run = simulate(cfg)
    trades = [t.to_dict() for t in run.trades]
    snaps = run.positions_by_day
    cal = [str(s["date"]) for s in snaps]
    nav_eng = list(run.nav_curve)
    if len(nav_eng) == len(cal) + 1:
        nav_eng = nav_eng[:-1]
    assert len(nav_eng) == len(cal), (len(nav_eng), len(cal))
    cidx = {d: i for i, d in enumerate(cal)}
    R["s3_engine"] = {"trades": len(trades), "reasons": dict(Counter(t["close_reason"] for t in trades)),
                      "markets": dict(Counter(t["market"] for t in trades)),
                      "entry_mode": S3_CONFIG.get("entry_mode"),
                      "first_entry": min(t["entry_date"] for t in trades),
                      "last_exit": max(t["close_date"] for t in trades)}

    inv: dict[str, Any] = {}
    codes = ",".join("'" + c + "'" for c in ETFS)
    inv["etf_daily_db"] = psql_csv(
        "select ts_code, count(*) n, count(open) n_open, min(trade_date)::text mn, max(trade_date)::text mx "
        "from daily where ts_code in (" + codes + ") group by 1 order by 1")
    inv["bar_5min_by_source_time"] = psql_csv(
        "select source, trade_time, count(*) n, count(distinct ts_code) codes, min(trade_date) mn, "
        "max(trade_date) mx, count(distinct trade_date) days from bar_5min group by 1,2 order by 1,2")
    inv["bar_5min_etf"] = psql_csv(
        "select ts_code, source, trade_time, count(*) n, min(trade_date) mn, max(trade_date) mx, "
        "count(distinct trade_date) days from bar_5min where ts_code in (" + codes + ") group by 1,2,3 order by 1,2,3")
    inv["bar_minute"] = psql_csv(
        "select ts_code, count(*) n, min(trade_date) mn, max(trade_date) mx from bar_minute group by 1 order by 1")
    s3_codes = sorted({ts_of(t["symbol"]) for t in trades})
    inv["s3_symbols"] = len(s3_codes)
    R["inventory"] = inv

    sc = ",".join("'" + c + "'" for c in s3_codes)
    sd: dict[str, dict[str, dict[str, float]]] = defaultdict(dict)
    for r in psql_csv("select ts_code, trade_date::text d, open, high, low, close, pre_close from daily "
                      "where ts_code in (" + sc + ") and trade_date >= '2021-01-01' order by 1,2"):
        sd[r["ts_code"]][r["d"]] = {k: fnum(r[k]) for k in ("open", "high", "low", "close", "pre_close")}

    bars: dict[tuple[str, str], dict[str, float]] = defaultdict(dict)
    tlist = "(" + ",".join("'" + t + "'" for t in TIMES) + ")"
    for r in psql_csv("select ts_code, trade_date, trade_time, open, close from bar_5min "
                      "where ts_code in (" + sc + ") and trade_time in " + tlist + " order by 1,2,3"):
        k = (r["ts_code"], r["trade_date"])
        bars[k][r["trade_time"]] = fnum(r["close"])
        if r["trade_time"] == "0935" and fnum(r["open"]):
            bars[k]["open0935"] = fnum(r["open"])
    vendor_cov = {}
    for zp in args.vendor_5min:
        p = Path(zp).expanduser()
        zf = zipfile.ZipFile(p)
        names = set(zf.namelist())
        year = p.name[:4]
        hit = 0
        days = set()
        for ts in s3_codes:
            code, ex = ts.split(".")
            nm = year + "_5min/" + ex.lower() + code + "_" + year + ".csv"
            if nm not in names:
                continue
            hit += 1
            for r in csv.DictReader(io.StringIO(zf.read(nm).decode("utf-8-sig"))):
                dt = r["datetime"]
                tm = dt[11:16].replace(":", "")
                if tm in TIMES:
                    k = (ts, dt[:10])
                    bars[k][tm] = float(r["close"])
                    if tm == "0935":
                        bars[k]["open0935"] = float(r["open"])
                    days.add(dt[:10])
        vendor_cov[p.name] = {"symbols_found": hit, "symbols_needed": len(s3_codes),
                              "days": len(days), "mn": min(days) if days else None, "mx": max(days) if days else None}
    inv["vendor_5min"] = vendor_cov

    etf: dict[str, dict[str, dict[str, float]]] = defaultdict(dict)
    last_f: dict[str, float] = {}
    with ETF_CSV.open(newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            ts = r["ts_code"]
            if ts not in ETFS:
                continue
            d = r["trade_date"]
            d = d[:4] + "-" + d[4:6] + "-" + d[6:8]
            f = fnum(r["adj_factor"]) or 1.0
            etf[ts][d] = {"open": float(r["open"]) * f, "close": float(r["close"]) * f,
                          "pre_close": float(r["pre_close"]) * f, "raw_close": float(r["close"])}
            last_f[ts] = f
    for r in psql_csv("select ts_code, trade_date::text d, open, close, pre_close from daily "
                      "where ts_code in (" + codes + ") order by 1,2"):
        ts, d = r["ts_code"], r["d"]
        if d in etf[ts]:
            continue
        f = last_f.get(ts, 1.0)
        etf[ts][d] = {"open": float(r["open"]) * f, "close": float(r["close"]) * f,
                      "pre_close": float(r["pre_close"]) * f, "raw_close": float(r["close"])}
    etf_days = {ts: sorted(m) for ts, m in etf.items()}
    inv["etf_panel"] = {ts: {"n": len(etf_days[ts]), "mn": etf_days[ts][0], "mx": etf_days[ts][-1]} for ts in ETFS}
    etf1430: dict[tuple[str, str], float] = {}
    for r in psql_csv("select ts_code, trade_date, trade_time, close from bar_5min "
                      "where ts_code in (" + codes + ") order by 1,2"):
        if r["trade_time"] == "1430":
            etf1430[(r["ts_code"], r["trade_date"])] = float(r["close"])

    def stock_ratio(ts: str, d: str | None, tm: str) -> float | None:
        if not d:
            return None
        b = bars.get((ts, d))
        if not b or not b.get(tm) or not b.get("1500"):
            return None
        return b[tm] / b["1500"]

    def etf_px(ts: str, d: str, field: str) -> float | None:
        v = etf.get(ts, {}).get(d)
        return v[field] if v else None

    # ===== Part A. homeport_m30 reconstruction =====
    tl = json.loads(TIMELINE.read_text())
    rows = tl["rows"]
    tcal = [rows[0]["prev"]] + [r["date"] for r in rows]
    assert tcal[0] == START and tcal[-1] == END
    px_close = load_etf_closes()
    park = parking_replay(px_close, tcal, hyst_band=HYST_BAND)
    mism = sum(1 for rec, r in zip(park, rows)
               if rec["pick_ts"] != r["pickTs"] or int(rec["sides"]) != int(r["parkedSides"]))
    snap_by = {str(s["date"]): s for s in snaps}
    idle = []
    for r in rows:
        s = snap_by.get(r["prev"]) or {}
        dep = sum(float(p.get("position_pct") or 0.0) for p in (s.get("positions") or [])
                  if not (p.get("entry_date") and r["date"] <= str(p["entry_date"])))
        idle.append(max(0.0, 1.0 - min(1.0, dep)))
    eng_ret = {cal[i]: (nav_eng[i] / nav_eng[i - 1] - 1.0 if nav_eng[i - 1] else 0.0) for i in range(1, len(cal))}

    def parking_leg(clock: str, extra: float = 0.0) -> tuple[list[float], list[dict]]:
        held_prev = None
        out: list[float] = []
        events: list[dict] = []
        for k, rec in enumerate(park):
            day, prev = rec["date"], rec["prev"]
            held = rec["pick_ts"] if rec["pick_ts"] != "GC001" else None
            sides = int(rec["sides"])
            pret = 0.0
            if clock == "close" or held_prev == held:
                if held:
                    c0, c1 = etf_px(held, prev, "close"), etf_px(held, day, "close")
                    pret = c1 / c0 - 1.0 if c0 and c1 else 0.0
            else:
                if held_prev:
                    c0, o1 = etf_px(held_prev, prev, "close"), etf_px(held_prev, day, "open")
                    pret += (o1 / c0 - 1.0) if c0 and o1 else 0.0
                if held:
                    o1, c1 = etf_px(held, day, "open"), etf_px(held, day, "close")
                    pret += (c1 / o1 - 1.0) if o1 and c1 else 0.0
            if held_prev != held:
                events.append({"day": day, "prev": prev, "from": held_prev, "to": held,
                               "sides": sides, "trail": bool(rec["trail_exit"]), "idle": idle[k]})
            out.append(idle[k] * (pret - (BASE_SIDE + extra) * sides))
            held_prev = held
        return out, events

    def harbor_nav(park_contrib: list[float], s3_adj: dict[str, float] | None = None) -> list[float]:
        nav = [1.0]
        for k, rec in enumerate(park):
            r = eng_ret.get(rec["date"], 0.0) + park_contrib[k]
            if s3_adj:
                r += s3_adj.get(rec["date"], 0.0)
            nav.append(nav[-1] * (1.0 + r))
        return nav

    px_risk = load_risk_closes()

    def b3_nav(clock: str, extra: float = 0.0) -> tuple[list[float], list[dict]]:
        rb = risk_budget_run(px_risk, tcal)
        w = rb["weights"]
        nav = [1.0]
        events = []
        for i in range(1, len(tcal)):
            d, p = tcal[i], tcal[i - 1]
            if clock == "next_open" and w[i] != w[i - 1]:
                r_on = sum(w[i - 1][ts] * (etf_px(ts, d, "open") / etf_px(ts, p, "close") - 1.0) for ts in w[i - 1])
                r_id = sum(w[i][ts] * (etf_px(ts, d, "close") / etf_px(ts, d, "open") - 1.0) for ts in w[i])
                turn = sum(abs(w[i][ts] - w[i - 1][ts]) for ts in w[i]) / 2
                nav.append(nav[-1] * (1 + r_on) * (1 + r_id) * (1 - (BASE_SIDE + extra) * turn))
                events.append({"day": d, "turnover": turn})
                continue
            r = 0.0
            for ts in w[i - 1]:
                c0, c1 = etf_px(ts, p, "close"), etf_px(ts, d, "close")
                if c0 and c1:
                    r += w[i - 1][ts] * (c1 / c0 - 1.0)
            nav.append(nav[-1] * (1.0 + r))
            if w[i] != w[i - 1]:
                turn = sum(abs(w[i][ts] - w[i - 1][ts]) for ts in w[i]) / 2
                nav[-1] *= 1.0 - (BASE_SIDE + extra) * turn
                events.append({"day": d, "turnover": round(turn, 4)})
        return nav, events

    def m30(h: list[float], b: list[float], extra: float = 0.0) -> list[float]:
        return blend_monthly_nav(h, b, tcal, w_harbor=0.7, cost=BASE_SIDE + extra)

    pc_close, park_events = parking_leg("close")
    pc_open, _ = parking_leg("next_open")
    hb_close, hb_open = harbor_nav(pc_close), harbor_nav(pc_open)
    b3_close, b3_events = b3_nav("close")
    b3_open, _ = b3_nav("next_open")
    m30_close = m30(hb_close, b3_close)
    m30_open = m30(hb_open, b3_open)
    R["m30_recon"] = {"parking_replay_mismatch_vs_timeline": mism,
                      "timeline_navMulti_end": float(rows[-1]["navMulti"]),
                      "timeline_total_pct": round((float(rows[-1]["navMulti"]) - 1) * 100, 2),
                      "recon_close_end": round(m30_close[-1], 6),
                      "parking_switch_events": len(park_events),
                      "parking_sides": sum(e["sides"] for e in park_events),
                      "parking_trail_exits": sum(1 for e in park_events if e["trail"]),
                      "b3_rebalances": len(b3_events)}

    def nxt(d: str) -> str | None:
        i = cidx.get(d)
        return cal[i + 1] if i is not None and i + 1 < len(cal) else None

    ev_entry, ev_exit = [], []
    for t in trades:
        ts = ts_of(t["symbol"])
        f = nxt(t["entry_date"])
        x = t["close_date"]
        x1 = nxt(x)
        e = {"ts": ts, "signal": t["entry_date"], "fill": f, "w": float(t["position_pct"]),
             "base": float(t["entry_price"])}
        dd = sd.get(ts, {}).get(f) if f else None
        for tm in ("0935", "0940", "1000", "1430"):
            rr = stock_ratio(ts, f, tm)
            e[tm] = dd["close"] * rr if (rr and dd and dd["close"]) else None
        b = bars.get((ts, f)) if f else None
        e["open_check_ok"] = None
        if b and b.get("open0935") and b.get("1500") and dd and dd["open"] and dd["close"]:
            e["open_check_ok"] = abs((b["open0935"] * dd["close"] / b["1500"]) / dd["open"] - 1) < 0.003
        e["base_is_open"] = bool(dd and dd["open"] and abs(dd["open"] / e["base"] - 1) < 0.002)
        ds = sd.get(ts, {}).get(t["entry_date"])
        e["is_add"] = bool(ds and ds["close"] and abs(ds["close"] / e["base"] - 1) < 0.002 and not e["base_is_open"])
        # pyramid adds fill at the signal-day close; executable alternative = next-session open
        e["add_next_open"] = dd["open"] if (e["is_add"] and dd) else None
        ev_entry.append(e)
        xr = {"ts": ts, "exit": x, "next": x1, "w": float(t["position_pct"]), "reason": t["close_reason"],
              "base_close": float(t["close_price"]), "entry_price": float(t["entry_price"])}
        dd = sd.get(ts, {}).get(x)
        for tm in ("1430", "1435", "1440"):
            rr = stock_ratio(ts, x, tm)
            xr[tm] = dd["close"] * rr if (rr and dd and dd["close"]) else None
        dn = sd.get(ts, {}).get(x1) if x1 else None
        xr["next_open"] = dn["open"] if dn else None
        for tm in ("0935", "0940", "1000"):
            rr = stock_ratio(ts, x1, tm) if x1 else None
            xr["next_" + tm] = dn["close"] * rr if (rr and dn and dn["close"]) else None
        ev_exit.append(xr)
    R["s3_engine"]["entry_price_equals_fill_open"] = sum(1 for e in ev_entry if e["base_is_open"])

    s3_nav_base = [nav_eng[cidx[d]] for d in tcal]

    def s3_overlay(entry_key: str | None, exit_key: str | None, extra: float = 0.0,
                   exit_filter=None) -> tuple[list[float], dict]:
        adj: dict[str, float] = defaultdict(float)
        n_ent = n_ex = 0
        for e in ev_entry:
            if not e["fill"]:
                continue
            px = e["base"]
            if entry_key and not e.get("is_add") and e.get(entry_key):
                px = e[entry_key]
                n_ent += 1
            if entry_key == "next_open_all" and e.get("is_add") and e.get("add_next_open"):
                px = e["add_next_open"]
                n_ent += 1
            adj[e["fill"]] -= e["w"] * (px / e["base"] - 1.0)
            adj[e["fill"]] -= e["w"] * extra
        for xr in ev_exit:
            if exit_key is not None and (exit_filter is None or exit_filter(xr)):
                px = xr.get(exit_key)
                if px:
                    n_ex += 1
                    day = xr["exit"] if exit_key in ("1430", "1435", "1440") else (xr["next"] or xr["exit"])
                    adj[day] += xr["w"] * (px / xr["base_close"] - 1.0)
            adj[xr["exit"]] -= xr["w"] * extra
        nav = [s3_nav_base[0]]
        for i in range(1, len(tcal)):
            r = s3_nav_base[i] / s3_nav_base[i - 1] - 1.0
            nav.append(nav[-1] * (1.0 + r + adj.get(tcal[i], 0.0)))
        return nav, {"entries_repriced": n_ent, "exits_repriced": n_ex}

    def delta_adj(nav: list[float]) -> dict[str, float]:
        return {tcal[i]: (nav[i] / nav[i - 1]) - (s3_nav_base[i] / s3_nav_base[i - 1]) for i in range(1, len(tcal))}

    # ===== Part B. delayed-open sensitivity =====
    B: dict[str, Any] = {}
    base_nav, _ = s3_overlay(None, None)
    base_p = perf(base_nav)
    s3_rows = [{"scenario": "baseline: entry T+1 open / exit exit-day close", **base_p, "d_total_pp": 0.0,
                "d_cagr_pp": 0.0}]
    for key, lab in (("0935", "entry T+1 09:35"), ("0940", "entry T+1 09:40"), ("1000", "entry T+1 10:00"),
                     ("1430", "entry T+1 14:30")):
        nav, info = s3_overlay(key, None)
        p = perf(nav)
        s3_rows.append({"scenario": lab, **p, "d_total_pp": round(p["total_pct"] - base_p["total_pct"], 2),
                        "d_cagr_pp": round(p["cagr_pct"] - base_p["cagr_pct"], 2), **info})
    nav, info = s3_overlay("next_open_all", None)
    p = perf(nav)
    s3_rows.append({"scenario": "pyramid adds (baseline: add-day close) moved to next open", **p,
                    "d_total_pp": round(p["total_pct"] - base_p["total_pct"], 2),
                    "d_cagr_pp": round(p["cagr_pct"] - base_p["cagr_pct"], 2), **info})
    for bp in STRESS_BP:
        nav, info = s3_overlay(None, None, extra=bp / 1e4)
        p = perf(nav)
        s3_rows.append({"scenario": "stress +" + str(bp) + "bp/side (total " + str(5 + bp) + "bp/side)", **p,
                        "d_total_pp": round(p["total_pct"] - base_p["total_pct"], 2),
                        "d_cagr_pp": round(p["cagr_pct"] - base_p["cagr_pct"], 2)})
    B["s3"] = s3_rows
    drift = {}
    B["s3_pyramid_adds"] = sum(1 for e in ev_entry if e.get("is_add"))
    B["s3_next_open_entries"] = sum(1 for e in ev_entry if e.get("base_is_open"))
    for key in ("0935", "0940", "1000", "1430"):
        cov = [e for e in ev_entry if e.get(key) and e["base"] and not e.get("is_add")]
        drift[key] = dist([e[key] / e["base"] - 1.0 for e in cov])
        drift[key]["years"] = dict(sorted(Counter(e["fill"][:4] for e in cov).items()))
    drift["open_check_failed"] = sum(1 for e in ev_entry if e["open_check_ok"] is False)
    drift["open_check_ok"] = sum(1 for e in ev_entry if e["open_check_ok"] is True)
    B["s3_entry_drift_vs_open"] = drift
    matched = [e for e in ev_entry if e.get("0935") and e.get("0940") and e.get("1000") and not e.get("is_add")]
    mm = {key: dist([e[key] / e["base"] - 1.0 for e in matched]) for key in ("0935", "0940", "1000")}
    mm["n_trades"] = len(matched)
    mm["years"] = dict(sorted(Counter(e["fill"][:4] for e in matched).items()))
    B["s3_entry_drift_matched"] = mm

    m_rows = []
    p0 = perf(m30_close)
    m_rows.append({"scenario": "engine baseline (close-to-close; ETF legs filled at signal close)", **p0,
                   "d_total_pp": 0.0, "d_cagr_pp": 0.0})
    po = perf(m30_open)
    m_rows.append({"scenario": "ETF legs (parking + B3) filled at next open", **po,
                   "d_total_pp": round(po["total_pct"] - p0["total_pct"], 2),
                   "d_cagr_pp": round(po["cagr_pct"] - p0["cagr_pct"], 2)})
    for key, lab in (("0935", "09:35"), ("0940", "09:40"), ("1000", "10:00")):
        nav, info = s3_overlay(key, None)
        h = harbor_nav(pc_open, delta_adj(nav))
        p = perf(m30(h, b3_open))
        m_rows.append({"scenario": "ETF legs next open + S-3 entries at " + lab + " (covered trades only)", **p,
                       "d_total_pp": round(p["total_pct"] - po["total_pct"], 2),
                       "d_vs_engine_pp": round(p["total_pct"] - p0["total_pct"], 2), **info})
    for bp in STRESS_BP:
        pc, _ = parking_leg("next_open", extra=bp / 1e4)
        b, _ = b3_nav("next_open", extra=bp / 1e4)
        nav_s3, _ = s3_overlay(None, None, extra=bp / 1e4)
        h = harbor_nav(pc, delta_adj(nav_s3))
        p = perf(m30(h, b, extra=bp / 1e4))
        m_rows.append({"scenario": "next open + stress +" + str(bp) + "bp/side on all legs", **p,
                       "d_total_pp": round(p["total_pct"] - po["total_pct"], 2),
                       "d_cagr_pp": round(p["cagr_pct"] - po["cagr_pct"], 2)})
    for bp in STRESS_BP:
        pc, _ = parking_leg("close", extra=bp / 1e4)
        b, _ = b3_nav("close", extra=bp / 1e4)
        nav_s3, _ = s3_overlay(None, None, extra=bp / 1e4)
        h = harbor_nav(pc, delta_adj(nav_s3))
        p = perf(m30(h, b, extra=bp / 1e4))
        m_rows.append({"scenario": "engine close baseline + stress +" + str(bp) + "bp/side on all legs", **p,
                       "d_total_pp": round(p["total_pct"] - p0["total_pct"], 2)})
    B["m30"] = m_rows
    B["m30_legs"] = {"harbor_close": perf(hb_close), "harbor_next_open": perf(hb_open),
                     "b3_close": perf(b3_close), "b3_next_open": perf(b3_open),
                     "s3_engine": perf(s3_nav_base)}
    R["delayed_open"] = B

    # ===== Part C. 14:30 hybrid =====
    C: dict[str, Any] = {}
    ex_stop = [x for x in ev_exit if x["reason"] in STOP_REASONS]
    comp = {}
    for key in ("1430", "1435", "1440", "next_open", "next_0935", "next_0940", "next_1000"):
        comp[key] = dist([x[key] / x["base_close"] - 1.0 for x in ex_stop if x.get(key)])
    C["stop_exit_price_vs_close"] = comp
    comp_all = {}
    for key in ("1430", "1435", "1440", "next_open", "next_0935", "next_0940", "next_1000"):
        comp_all[key] = dist([x[key] / x["base_close"] - 1.0 for x in ev_exit if x.get(key)])
    C["all_exit_price_vs_close"] = comp_all
    C["stop_exits"] = len(ex_stop)
    C["stop_exits_by_reason"] = dict(Counter(x["reason"] for x in ex_stop))
    C["stop_exit_years_with_1430"] = dict(sorted(Counter(x["exit"][:4] for x in ex_stop if x.get("1430")).items()))

    hard, trail = -5.0, -8.0
    trig_1430 = rec_close = trig_close_only = confirmed = scan_days = 0
    false_next: list[float] = []
    for t in trades:
        ts = ts_of(t["symbol"])
        i0 = cidx[t["entry_date"]] + 1
        j = cidx[t["close_date"]]
        peak = float(t["entry_price"])
        entry = float(t["entry_price"])
        for k in range(i0, j + 1):
            d = cal[k]
            dd = sd.get(ts, {}).get(d)
            if not dd or not dd["close"]:
                continue
            c = dd["close"]
            line_trail = peak * (1 + trail / 100)
            line_hard = entry * (1 + hard / 100)
            rr = stock_ratio(ts, d, "1430")
            if rr:
                p1430 = c * rr
                scan_days += 1
                hit1430 = p1430 <= line_trail or p1430 <= line_hard
                hitclose = c <= line_trail or c <= line_hard
                if hit1430:
                    trig_1430 += 1
                    if not hitclose:
                        rec_close += 1
                        nd = nxt(d)
                        dn = sd.get(ts, {}).get(nd) if nd else None
                        if dn and dn["close"]:
                            false_next.append(dn["close"] / c - 1.0)
                if hitclose:
                    confirmed += 1
                    if not hit1430:
                        trig_close_only += 1
            peak = max(peak, c)
    C["fixed_line_scan"] = {"holding_days_with_1430": scan_days, "triggered_at_1430": trig_1430,
                            "false_trigger_1430_recovered_close": rec_close,
                            "false_trigger_rate_pct": round(100 * rec_close / trig_1430, 1) if trig_1430 else None,
                            "close_triggered_days": confirmed, "triggered_only_at_close": trig_close_only,
                            "false_trigger_next_day_close_vs_close": dist(false_next),
                            "note": "fixed lines hard -5% vs entry / trail -8% vs prior peak; strong-regime ATR lines not reconstructed"}

    c_rows = []
    for key, lab in ((None, "baseline engine: exit at exit-day close"),
                     ("1435", "all exits at exit-day 14:35"),
                     ("1440", "all exits at exit-day 14:40"),
                     ("next_open", "all exits at next open"),
                     ("next_0935", "all exits at next day 09:35"),
                     ("next_0940", "all exits at next day 09:40")):
        nav, info = (base_nav, {}) if key is None else s3_overlay(None, key)
        p = perf(nav)
        c_rows.append({"scenario": lab, **p, "d_total_pp": round(p["total_pct"] - base_p["total_pct"], 2), **info})

    # Fixed-line reconstruction of the stop line on each stop-exit day.
    line_of: dict[tuple[str, str], tuple[float, float]] = {}
    for t in trades:
        ts = ts_of(t["symbol"])
        i0 = cidx[t["entry_date"]] + 1
        j = cidx[t["close_date"]]
        peak = float(t["entry_price"])
        for k in range(i0, j + 1):
            dd = sd.get(ts, {}).get(cal[k])
            if k == j:
                line_of[(ts, cal[k], t["entry_date"])] = (peak * (1 + trail / 100), float(t["entry_price"]) * (1 + hard / 100))
            if dd and dd["close"]:
                peak = max(peak, dd["close"])

    def breached_at_1430(x: dict) -> bool | None:
        if x.get("1430") is None:
            return None
        cands = [v for kk, v in line_of.items() if kk[0] == x["ts"] and kk[1] == x["exit"]]
        if not cands:
            return None
        lt, lh = cands[0]
        if x["reason"] == "trailing_stop":
            return x["1430"] <= lt
        return x["1430"] <= lh or x["1430"] <= lt

    def hybrid_nav(afternoon_key: str) -> tuple[list[float], dict]:
        """Stop exit already breached at 14:30 -> sell afternoon_key same day;
        stop exit only breached at the close -> next open; non-stop exits -> next open."""
        adj: dict[str, float] = defaultdict(float)
        cnt: Counter = Counter()
        for x in ev_exit:
            px, day = x.get("next_open"), x["next"]
            if x["reason"] in STOP_REASONS:
                b = breached_at_1430(x)
                if b is None:
                    px, day = x["base_close"], x["exit"]
                    cnt["stop_no_1430_keep_close"] += 1
                elif b and x.get(afternoon_key):
                    px, day = x[afternoon_key], x["exit"]
                    cnt["stop_breached_1430_sell_afternoon"] += 1
                else:
                    cnt["stop_only_breached_close_sell_next_open"] += 1
            else:
                cnt["nonstop_next_open"] += 1
            if px and day:
                adj[day] += x["w"] * (px / x["base_close"] - 1.0)
        nav = [s3_nav_base[0]]
        for i in range(1, len(tcal)):
            r = s3_nav_base[i] / s3_nav_base[i - 1] - 1.0
            nav.append(nav[-1] * (1.0 + r + adj.get(tcal[i], 0.0)))
        return nav, dict(cnt)

    for ak in ("1435", "1440"):
        nav, cnt = hybrid_nav(ak)
        p = perf(nav)
        c_rows.append({"scenario": "hybrid: stop exits already breached at 14:30 -> sell " + ak + "; otherwise next open; non-stop exits next open",
                       **p, "d_total_pp": round(p["total_pct"] - base_p["total_pct"], 2), **cnt})
    nav, info = s3_overlay(None, "next_open", exit_filter=lambda x: x["reason"] in STOP_REASONS)
    p = perf(nav)
    c_rows.append({"scenario": "only stop exits moved to next open (other exits at close)", **p,
                   "d_total_pp": round(p["total_pct"] - base_p["total_pct"], 2), **info})
    nav, info = s3_overlay(None, "1435", exit_filter=lambda x: x["reason"] in STOP_REASONS)
    p = perf(nav)
    c_rows.append({"scenario": "only stop exits moved to exit-day 14:35 (other exits at close)", **p,
                   "d_total_pp": round(p["total_pct"] - base_p["total_pct"], 2), **info})
    C["s3_exit_scenarios"] = c_rows
    C["stop_exit_overnight_to_next_open"] = dist([x["next_open"] / x["base_close"] - 1.0 for x in ex_stop if x.get("next_open")])

    m_c = []
    for key, lab in ((None, "S-3 exits at close (engine)"), ("next_open", "S-3 exits at next open"),
                     ("1435", "S-3 exits at 14:35")):
        nav = base_nav if key is None else s3_overlay(None, key)[0]
        h = harbor_nav(pc_open, delta_adj(nav))
        p = perf(m30(h, b3_open))
        m_c.append({"scenario": lab, **p})
    nav_h, _ = hybrid_nav("1435")
    p = perf(m30(harbor_nav(pc_open, delta_adj(nav_h)), b3_open))
    m_c.append({"scenario": "S-3 hybrid 14:35/next open", **p})
    C["m30_exit_clock"] = m_c

    C["etf_1430_days"] = dict(Counter(ts for ts, d in etf1430))
    if etf1430:
        ds = sorted({d for _, d in etf1430})
        C["etf_1430_range"] = [ds[0], ds[-1], len(ds)]
        park_full = parking_replay(px_close, cal, hyst_band=HYST_BAND)
        C["parking_events_in_etf_1430_window"] = [
            {"day": r["date"], "signal_close": r["prev"], "to": r["pick_ts"], "sides": r["sides"], "trail": r["trail_exit"]}
            for r in park_full if r["sides"] and r["prev"] >= ds[0]]
        C["parking_state_in_window"] = dict(Counter(r["pick_ts"] for r in park_full if r["date"] >= ds[0]))
    drift_e = {}
    for ts in ETFS:
        vals = [etf[ts][d]["raw_close"] / p - 1.0 for (t2, d), p in etf1430.items() if t2 == ts and d in etf[ts] and p]
        drift_e[ts] = dist(vals)
    C["etf_1430_to_close_drift"] = drift_e
    R["hybrid_1430"] = C

    # ===== Part D. per-instrument gaps =====
    Dd: dict[str, Any] = {}
    park_rows = []
    held_prev = None
    for rec in park:
        held = rec["pick_ts"] if rec["pick_ts"] != "GC001" else None
        if rec["trail_exit"] and held_prev:
            ts, day = held_prev, rec["date"]
            o, pc, c = etf_px(ts, day, "open"), etf_px(ts, day, "pre_close"), etf_px(ts, day, "close")
            park_rows.append({"ts": ts, "signal": rec["prev"], "exec_day": day,
                              "gap": o / pc - 1.0 if o and pc else None,
                              "open_to_close": c / o - 1.0 if o and c else None})
        held_prev = held
    by: dict[str, list[float]] = defaultdict(list)
    for r in park_rows:
        if r["gap"] is not None:
            by[r["ts"]].append(r["gap"])
    Dd["parking_trail_exits"] = {"n": len(park_rows), "by_ts": {ts: dist(v) for ts, v in by.items()},
                                 "all": dist([r["gap"] for r in park_rows if r["gap"] is not None]),
                                 "events": park_rows}
    sell_gap: dict[str, list[float]] = defaultdict(list)
    buy_gap: dict[str, list[float]] = defaultdict(list)
    held_prev = None
    for rec in park:
        held = rec["pick_ts"] if rec["pick_ts"] != "GC001" else None
        if held_prev != held and rec["sides"]:
            day = rec["date"]
            if held_prev:
                o, pc = etf_px(held_prev, day, "open"), etf_px(held_prev, day, "pre_close")
                if o and pc:
                    sell_gap[held_prev].append(o / pc - 1.0)
            if held:
                o, pc = etf_px(held, day, "open"), etf_px(held, day, "pre_close")
                if o and pc:
                    buy_gap[held].append(o / pc - 1.0)
        held_prev = held
    Dd["parking_sell_gap_all_switches"] = {ts: dist(v) for ts, v in sell_gap.items()}
    Dd["parking_buy_gap_all_switches"] = {ts: dist(v) for ts, v in buy_gap.items()}

    unc = {}
    for ts in ETFS:
        vals = []
        for d in etf_days[ts]:
            if START <= d <= END:
                v = etf[ts][d]
                if v["open"] and v["pre_close"]:
                    vals.append(v["open"] / v["pre_close"] - 1.0)
        unc[ts] = dist(vals)
        if vals:
            unc[ts]["p05_bp"] = round(q(vals, 0.05) * 1e4, 1)
            unc[ts]["pct_gap_below_-1pct"] = round(100 * sum(1 for v in vals if v < -0.01) / len(vals), 2)
            unc[ts]["pct_gap_below_-2pct"] = round(100 * sum(1 for v in vals if v < -0.02) / len(vals), 2)
    Dd["etf_unconditional_overnight_gap"] = unc

    s3d = {}
    groups: dict[str, list] = defaultdict(list)
    for x in ex_stop:
        code = x["ts"].split(".")[0]
        board = "STAR 688" if code.startswith("688") else ("ChiNext 30x" if code.startswith("30") else "Main board")
        if x.get("next_open"):
            g = x["next_open"] / x["base_close"] - 1.0
            groups["ALL"].append((g, x))
            groups[x["reason"]].append((g, x))
            groups[board].append((g, x))
    for gname, lst in groups.items():
        dd_ = dist([g for g, _ in lst])
        dd_["next_open_to_0935"] = dist([x["next_0935"] / x["next_open"] - 1.0 for _, x in lst if x.get("next_0935") and x.get("next_open")])
        dd_["next_open_to_0940"] = dist([x["next_0940"] / x["next_open"] - 1.0 for _, x in lst if x.get("next_0940") and x.get("next_open")])
        dd_["close_to_next_0935"] = dist([x["next_0935"] / x["base_close"] - 1.0 for _, x in lst if x.get("next_0935")])
        s3d[gname] = dd_
    Dd["s3_stop_exit_gap"] = s3d
    Dd["s3_nonstop_exit_gap"] = dist([x["next_open"] / x["base_close"] - 1.0 for x in ev_exit
                                      if x["reason"] not in STOP_REASONS and x.get("next_open")])
    ent_gap = []
    for t in trades:
        ts = ts_of(t["symbol"])
        f = nxt(t["entry_date"])
        dd0 = sd.get(ts, {}).get(f) if f else None
        if dd0 and dd0["open"] and dd0["pre_close"]:
            ent_gap.append(dd0["open"] / dd0["pre_close"] - 1.0)
    Dd["s3_entry_overnight_gap"] = dist(ent_gap)
    R["per_instrument"] = Dd

    (out_dir / "execution_slippage_audit_results.json").write_text(
        json.dumps(R, ensure_ascii=False, indent=1, default=str))
    print(json.dumps({k: R[k] for k in ("s3_engine", "m30_recon")}, ensure_ascii=False, indent=1))
    print("written", out_dir / "execution_slippage_audit_results.json")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
