#!/usr/bin/env python3
"""Intraday stop-buffer audit (盘中触线即卖 vs 收盘确认→次日开盘 vs 双层防线).

READ-ONLY. Replays the frozen S-3 engine in-process to get the trade list, reads
daily OHLC from Postgres (SELECT only) and full-day 5-min bars from Postgres
bar_5min plus the vendor yearly zips. ETF shadow-piercing uses daily OHLC.
Writes only the JSON result under --out-dir. Never calls the API, never orders.

Usage:
  cd services/data-sync-service
  PYTHONPATH=src .venv/bin/python scripts/audit_intraday_stop_buffer.py \
      --vendor-5min ~/Downloads/2024_5min.zip --vendor-5min ~/Downloads/2025_5min.zip \
      --etf-csv /path/to/data/etf/etf_daily.csv \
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
START, END = "2021-08-02", "2026-12-31"
BUFFERS = (0.010, 0.015, 0.020, 0.030)
BASE_SIDE = 0.0005
SENS_SIDE = 0.0015  # 5bp base + 10bp sensitivity
STOP_REASONS = ("stop_hit", "trailing_stop")
ETFS = ("511260.SH", "510300.SH", "510500.SH", "518880.SH", "513350.SH")


def psql_csv(sql: str) -> list[dict[str, str]]:
    assert sql.lstrip().lower().startswith("select"), "read-only"
    out = subprocess.run(
        ["docker", "exec", "karios-postgres", "psql", "-U", "admin", "-d", "karios-desktop",
         "-v", "ON_ERROR_STOP=1", "-c", "copy (" + sql + ") to stdout with csv header"],
        capture_output=True, text=True, check=True,
    )
    return list(csv.DictReader(io.StringIO(out.stdout)))


def ts_of(sym: str) -> str:
    c = sym.split(":")[-1]
    if "." in c:
        return c
    return c + (".SH" if c.startswith(("6", "5")) else ".SZ")


def q(vals: list[float], p: float) -> float | None:
    if not vals:
        return None
    s = sorted(vals)
    k = (len(s) - 1) * p
    lo, hi = math.floor(k), math.ceil(k)
    return s[lo] + (s[hi] - s[lo]) * (k - lo)


def perf(nav: list[float]) -> dict[str, float]:
    rets = [nav[i] / nav[i - 1] - 1.0 for i in range(1, len(nav)) if nav[i - 1] > 0]
    n = len(rets)
    total = nav[-1] / nav[0] - 1.0
    cagr = (nav[-1] / nav[0]) ** (252.0 / n) - 1.0 if n and nav[-1] > 0 else float("nan")
    peak, mdd = nav[0], 0.0
    for v in nav:
        peak = max(peak, v)
        mdd = min(mdd, v / peak - 1.0)
    return {"total_pct": round(total * 100, 2), "cagr_pct": round(cagr * 100, 2), "mdd_pct": round(mdd * 100, 2)}


def limit_pct(ts: str) -> float:
    code = ts.split(".")[0]
    return 0.2 if code.startswith(("300", "301", "688")) else 0.1


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--vendor-5min", action="append", default=[])
    ap.add_argument("--etf-csv", default=str(ROOT / "data" / "etf" / "etf_daily.csv"))
    ap.add_argument("--out-dir", default=str(ROOT / "data" / "backtest_reports" / "intraday_stop_buffer"))
    args = ap.parse_args()
    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)

    from data_sync_service.service import backtest_engine as be
    from data_sync_service.service.backtest_engine import BacktestConfig, simulate
    from data_sync_service.service.strategy_config import S3_CONFIG

    cfg = BacktestConfig(**{**S3_CONFIG, "start_date": START, "end_date": END})
    run = simulate(cfg)
    trades = [t.to_dict() for t in run.trades]
    cal = [str(s["date"]) for s in run.positions_by_day]
    ci = {d: i for i, d in enumerate(cal)}
    regime = be._load_regime_by_day(cfg, cal)

    codes = sorted({ts_of(t["symbol"]) for t in trades})
    sc = ",".join("'" + c + "'" for c in codes)
    sd: dict[str, dict[str, dict[str, float]]] = defaultdict(dict)
    for r in psql_csv("select ts_code, trade_date::text d, open, high, low, close, pre_close from daily "
                      "where ts_code in (" + sc + ") and trade_date >= '2021-01-01' order by 1,2"):
        sd[r["ts_code"]][r["d"]] = {k: float(r[k]) for k in ("open", "high", "low", "close", "pre_close")}

    bars: dict[tuple[str, str], list] = defaultdict(list)
    src_of: dict[tuple[str, str], str] = {}
    for r in psql_csv("select ts_code, trade_date, trade_time, open, high, low, close from bar_5min "
                      "where ts_code in (" + sc + ") order by 1,2,3"):
        k = (r["ts_code"], r["trade_date"])
        bars[k].append((r["trade_time"], float(r["open"] or r["close"]), float(r["high"] or r["close"]),
                        float(r["low"] or r["close"]), float(r["close"])))
        src_of[k] = "db"
    db_full = {k for k, v in bars.items() if len(v) >= 40 and any(b[0] == "1005" for b in v)}
    for k in list(bars):
        if k not in db_full:
            del bars[k]
            src_of.pop(k, None)
    for zp in args.vendor_5min:
        p = Path(zp).expanduser()
        zf = zipfile.ZipFile(p)
        names = set(zf.namelist())
        year = p.name[:4]
        for ts in codes:
            c, ex = ts.split(".")
            nm = year + "_5min/" + ex.lower() + c + "_" + year + ".csv"
            if nm not in names:
                continue
            tmp: dict[str, list] = defaultdict(list)
            for r in csv.DictReader(io.StringIO(zf.read(nm).decode("utf-8-sig"))):
                dt = r["datetime"]
                tmp[dt[:10]].append((dt[11:16].replace(":", ""), float(r["open"]), float(r["high"]),
                                     float(r["low"]), float(r["close"])))
            for d, lst in tmp.items():
                k = (ts, d)
                if k in bars:
                    continue
                if len(lst) >= 40:
                    bars[k] = sorted(lst)
                    src_of[k] = "vendor"

    scaled: dict[tuple[str, str], list] = {}
    scale_bad = 0
    for k, lst in bars.items():
        dd = sd.get(k[0], {}).get(k[1])
        last = [b for b in lst if b[0] == "1500"]
        if not dd or not last or last[-1][4] <= 0:
            scale_bad += 1
            continue
        f = dd["close"] / last[-1][4]
        scaled[k] = [(b[0], b[1] * f, b[2] * f, b[3] * f, b[4] * f) for b in sorted(lst)]
    cov = set(scaled)

    groups: dict[tuple[str, str], list] = defaultdict(list)
    for t in trades:
        groups[(t["symbol"], t["close_date"])].append(t)
    mains, adds_of = [], {}
    for k, lst in groups.items():
        lst.sort(key=lambda t: t["entry_date"])
        mains.append(lst[0])
        adds_of[id(lst[0])] = lst[1:]

    def atr_pct(ts: str, day: str) -> float:
        ds = sorted(d for d in sd[ts] if d <= day)[-15:]
        if len(ds) < 8:
            return 0.0
        trs, prev = [], None
        for d in ds:
            b = sd[ts][d]
            if prev is None:
                prev = b["high"]
                continue
            trs.append(max(b["high"] - b["low"], abs(b["high"] - prev), abs(b["low"] - prev)))
            prev = b["high"]
        px = sd[ts][day]["close"]
        return (sum(trs) / len(trs)) / px * 100.0 if trs and px > 0 else 0.0

    def is_limit_down_close(ts: str, d: str) -> bool:
        b = sd[ts].get(d)
        if not b or not b["pre_close"]:
            return False
        lim = limit_pct(ts)
        return b["close"] <= b["pre_close"] * (1 - lim) * 1.005 and abs(b["close"] - b["low"]) < 1e-9

    legs = []
    recon_ok = Counter()
    for t in mains:
        ts = ts_of(t["symbol"])
        i0, i1 = ci[t["entry_date"]], ci[t["close_date"]]
        fill_i = i0 + 1
        if fill_i >= len(cal):
            continue
        fd = cal[fill_i]
        ent = sd[ts].get(fd, {}).get("open")
        if not ent:
            continue
        a = atr_pct(ts, t["entry_date"])
        cost = float(t["costs_pct"])
        peak = ent
        lines = {}
        first, kind = None, None
        for i in range(fill_i + 1, i1 + 1):
            d = cal[i]
            b = sd[ts].get(d)
            if not b:
                continue
            strong = regime.get(d) == "Strong" and a > 0
            hs = 0.05 if not strong else 2 * a / 100.0
            tr_ = 0.08 if not strong else 2 * a / 100.0
            hard = ent * (1 - hs + cost / 100.0)
            trail = peak * (1 - tr_)
            reg = max(hard, trail)
            lines[d] = {"hard": hard, "trail": trail, "reg": reg, "bind": "hard" if hard >= trail else "trail",
                        "hs": hs, "tr": tr_, "peak": peak}
            c = b["close"]
            if is_limit_down_close(ts, d):
                peak = max(peak, c)
                continue
            net = (c / ent - 1) * 100 - cost
            if first is None:
                if net <= -hs * 100:
                    first, kind = d, "stop_hit"
                elif (c - peak) / peak * 100 <= -tr_ * 100:
                    first, kind = d, "trailing_stop"
            peak = max(peak, c)
        ok = (first == t["close_date"]) if t["close_reason"] in STOP_REASONS else (first is None)
        recon_ok[(t["close_reason"], ok)] += 1
        chk = cal[fill_i + 1:i1 + 1]
        full = all((ts, d) in cov for d in chk)
        legs.append({"t": t, "ts": ts, "i0": i0, "i1": i1, "fill_i": fill_i, "ent": ent, "lines": lines,
                     "full": full, "adds": adds_of[id(t)], "recon_ok": ok, "atr": a})

    sample = [L for L in legs if L["full"]]
    coverage = {
        "engine_trades_total": len(trades),
        "main_legs": len(legs),
        "pyramid_add_legs": sum(len(L["adds"]) for L in legs),
        "sample_main_legs_full_5min": len(sample),
        "sample_by_reason": dict(Counter(L["t"]["close_reason"] for L in sample)),
        "sample_first_fill": min(cal[L["fill_i"]] for L in sample),
        "sample_last_exit": max(L["t"]["close_date"] for L in sample),
        "sample_holding_days_checked": sum(len(cal[L["fill_i"] + 1:L["i1"] + 1]) for L in sample),
        "sample_by_entry_year": dict(sorted(Counter(L["t"]["entry_date"][:4] for L in sample).items())),
        "sample_recon_mismatch": sum(1 for L in sample if not L["recon_ok"]),
        "recon_all_main_legs": {f"{k[0]}|{'match' if k[1] else 'mismatch'}": v for k, v in sorted(recon_ok.items())},
        "five_min_sources": dict(Counter(src_of[k] for k in scaled)),
        "scale_skipped_days": scale_bad,
    }

    def nxt_open(ts: str, i: int):
        if i + 1 >= len(cal):
            return None
        d = cal[i + 1]
        o = sd[ts].get(d, {}).get("open")
        return (i + 1, o) if o else None

    def first_touch(ts: str, d: str, level_fn):
        for tm, o, h, lo, c in scaled[(ts, d)]:
            lv = level_fn()
            if o <= lv:
                return o, tm
            if lo <= lv:
                return lv, tm
        return None

    def simulate_leg(L: dict, rule: str, buf: float = 0.0) -> dict:
        t, ts = L["t"], L["ts"]
        i1 = L["i1"]
        exit_i = exit_px = None
        kind = None
        trig = None
        for i in range(L["fill_i"] + 1, i1 + 1):
            d = cal[i]
            ln = L["lines"].get(d)
            if ln is None:
                continue
            locked = is_limit_down_close(ts, d)
            if rule == "touch":
                hit = None if locked else first_touch(ts, d, lambda ln=ln: ln["reg"])
                if hit:
                    exit_i, exit_px, kind = i, hit[0], "intraday_touch"
                    c = sd[ts][d]["close"]
                    trig = {"day": d, "time": hit[1], "false": c > ln["reg"], "bind": ln["bind"]}
                    break
            elif rule == "two_layer":
                def guard(ln=ln):
                    gh = L["ent"] * (1 - ln["hs"] - buf + t["costs_pct"] / 100.0)
                    gt = ln["peak"] * (1 - ln["tr"] - buf)
                    return max(gh, gt)
                hit = None if locked else first_touch(ts, d, guard)
                if hit:
                    exit_i, exit_px, kind = i, hit[0], "crash_guard"
                    c = sd[ts][d]["close"]
                    trig = {"day": d, "time": hit[1], "false": c > ln["reg"], "bind": ln["bind"]}
                    break
            if t["close_reason"] in STOP_REASONS and i == i1:
                no = nxt_open(ts, i)
                if no:
                    exit_i, exit_px, kind = no[0], no[1], "close_next_open"
                else:
                    exit_i, exit_px, kind = i, t["close_price"], "close"
                break
        if exit_i is None:
            exit_i, exit_px, kind = i1, float(t["close_price"]), "engine_" + t["close_reason"]
        return {"exit_i": exit_i, "exit_px": exit_px, "kind": kind, "trig": trig}

    rules = [("touch", 0.0), ("close_next_open", 0.0)] + [("two_layer", b) for b in BUFFERS]
    results: dict[str, Any] = {}
    per_leg: dict[str, list] = {}
    for rule, buf in rules:
        name = rule if rule != "two_layer" else "two_layer_" + format(buf * 100, ".1f") + "%"
        rows = []
        for L in sample:
            r = simulate_leg(L, rule, buf)
            t = L["t"]
            rows.append({"ts": L["ts"], "entry": t["entry_date"], "engine_exit": t["close_date"],
                         "reason": t["close_reason"], "w": float(t["position_pct"]), "ent": L["ent"],
                         "exit_i": r["exit_i"], "exit_day": cal[r["exit_i"]], "exit_px": r["exit_px"],
                         "kind": r["kind"], "trig": r["trig"], "ret": r["exit_px"] / L["ent"] - 1,
                         "adds": [{"entry": a["entry_date"], "px": float(a["entry_price"]),
                                   "w": float(a["position_pct"])} for a in L["adds"]],
                         "fill_i": L["fill_i"], "engine_i": L["i1"]})
        per_leg[name] = rows

    w_start = min(L["fill_i"] for L in sample)
    w_end = max(max(r["exit_i"] for r in per_leg[n]) for n in per_leg)
    pcal = cal[w_start:w_end + 1]

    def close_of(ts: str, d: str):
        return sd[ts].get(d, {}).get("close")

    def portfolio(rows: list[dict], side: float) -> list[float]:
        nav = [1.0]
        for j in range(1, len(pcal)):
            d, p = pcal[j], pcal[j - 1]
            gi = ci[d]
            pnl = 0.0
            for r in rows:
                pieces = [(r["w"], r["ent"], r["fill_i"])] + [
                    (a["w"], a["px"], ci[a["entry"]] + 1) for a in r["adds"]]
                for w, ent, fi in pieces:
                    xi = r["exit_i"]
                    if gi <= fi or gi > xi:
                        continue
                    start = ent if gi - 1 == fi else close_of(r["ts"], p)
                    if gi == xi:
                        pnl += w * ((r["exit_px"] / start - 1) if start else 0.0) - w * side
                        continue
                    if gi - 1 == fi:
                        c = close_of(r["ts"], d)
                        pnl += w * (c / ent - 1) - w * side
                    else:
                        c0, c1 = close_of(r["ts"], p), close_of(r["ts"], d)
                        pnl += w * (c1 / c0 - 1) if c0 and c1 else 0.0
            nav.append(nav[-1] * (1 + pnl))
        return nav

    base_rows = per_leg["close_next_open"]
    table = []
    for name, rows in per_leg.items():
        rec: dict[str, Any] = {"rule": name}
        for lab, side in (("5bp", BASE_SIDE), ("15bp", SENS_SIDE)):
            pf = perf(portfolio(rows, side))
            rec["total_" + lab] = pf["total_pct"]
            rec["cagr_" + lab] = pf["cagr_pct"]
            rec["mdd_" + lab] = pf["mdd_pct"]
        rets = [r["ret"] - 2 * BASE_SIDE for r in rows]
        stop_rows = [r for r in rows if r["reason"] in STOP_REASONS]
        rec["worst_trade_pct"] = round(min(rets) * 100, 2)
        rec["p10_trade_pct"] = round(q(rets, 0.10) * 100, 2)
        rec["p05_trade_pct"] = round(q(rets, 0.05) * 100, 2)
        srets = [r["ret"] - 2 * BASE_SIDE for r in stop_rows]
        rec["stop_exits_worst_pct"] = round(min(srets) * 100, 2) if srets else None
        rec["stop_exits_p10_pct"] = round(q(srets, 0.10) * 100, 2) if srets else None
        rec["stop_exits_p05_pct"] = round(q(srets, 0.05) * 100, 2) if srets else None
        trig = [r for r in rows if r["trig"]]
        rec["intraday_triggers"] = len(trig)
        rec["false_triggers"] = sum(1 for r in trig if r["trig"]["false"])
        rec["false_trigger_rate_pct"] = round(100 * rec["false_triggers"] / len(trig), 1) if trig else None
        rec["trigger_times"] = dict(sorted(Counter(r["trig"]["time"] for r in trig).items()))
        killed = []
        for r, b in zip(rows, base_rows):
            if r["trig"] and (r["exit_day"] < b["exit_day"] or r["kind"] != b["kind"]):
                killed.append((r, b))
        rec["early_exits_vs_baseline"] = len(killed)
        rec["winners_killed"] = sum(1 for r, b in killed if b["ret"] > 0)
        rec["big_winners_killed_ge20pct"] = sum(1 for r, b in killed if b["ret"] >= 0.20)
        rec["false_trigger_winners_killed"] = sum(1 for r, b in killed if r["trig"]["false"] and b["ret"] > 0)
        diffs = [(r["ret"] - b["ret"]) * 1e4 for r, b in zip(rows, base_rows)]
        rec["mean_trade_diff_vs_baseline_bp"] = round(statistics.mean(diffs), 1)
        rec["sum_weighted_diff_vs_baseline_pp"] = round(
            sum((r["ret"] - b["ret"]) * r["w"] for r, b in zip(rows, base_rows)) * 100, 2)
        worse = sorted(((r["ret"] - b["ret"]) * 1e4, r["ts"], r["entry"]) for r, b in zip(rows, base_rows))[:3]
        better = sorted((((r["ret"] - b["ret"]) * 1e4, r["ts"], r["entry"]) for r, b in zip(rows, base_rows)),
                        reverse=True)[:3]
        rec["worst3_vs_baseline_bp"] = [(round(x[0], 1), x[1], x[2]) for x in worse]
        rec["best3_vs_baseline_bp"] = [(round(x[0], 1), x[1], x[2]) for x in better]
        table.append(rec)
    results["coverage"] = coverage
    results["portfolio_window"] = [pcal[0], pcal[-1]]
    results["rules"] = table

    ref = [float(L["t"]["close_price"]) / L["ent"] - 1 - 2 * BASE_SIDE for L in sample]
    results["reference_engine_close_stop"] = {"worst_trade_pct": round(min(ref) * 100, 2),
                                              "p10_trade_pct": round(q(ref, 0.10) * 100, 2),
                                              "p05_trade_pct": round(q(ref, 0.05) * 100, 2)}

    proxy = {}
    for b_ in (0.0,) + BUFFERS:
        n_touch = n_false = 0
        legs_touch = legs_false = 0
        for L in legs:
            ts = L["ts"]
            lt = lf = False
            for i in range(L["fill_i"] + 1, L["i1"] + 1):
                d = cal[i]
                ln = L["lines"].get(d)
                bb = sd[ts].get(d)
                if not ln or not bb:
                    continue
                if b_ == 0:
                    lv = ln["reg"]
                else:
                    lv = max(L["ent"] * (1 - ln["hs"] - b_ + L["t"]["costs_pct"] / 100.0),
                             ln["peak"] * (1 - ln["tr"] - b_))
                if bb["low"] <= lv:
                    n_touch += 1
                    lt = True
                    if bb["close"] > ln["reg"]:
                        n_false += 1
                        lf = True
            legs_touch += lt
            legs_false += lf
        key = "regular" if b_ == 0 else "guard_" + format(b_ * 100, ".1f") + "%"
        proxy[key] = {"touch_days": n_touch, "false_days_close_above_regular": n_false,
                      "false_rate_pct": round(100 * n_false / n_touch, 1) if n_touch else None,
                      "legs_with_touch": legs_touch, "legs_with_false": legs_false}
    results["s3_daily_low_proxy_all_main_legs"] = {"main_legs": len(legs), **proxy}

    from data_sync_service.service.harbor import load_etf_closes, parking_replay, HYST_BAND
    from data_sync_service.service.homeport import risk_budget_run, load_risk_closes

    etf: dict[str, dict[str, dict[str, float]]] = defaultdict(dict)
    lastf: dict[str, float] = {}
    with Path(args.etf_csv).expanduser().open(newline="", encoding="utf-8") as fh:
        for r in csv.DictReader(fh):
            ts = r["ts_code"]
            if ts not in ETFS:
                continue
            d = r["trade_date"]
            d = d[:4] + "-" + d[4:6] + "-" + d[6:8]
            f = float(r["adj_factor"] or 1.0)
            etf[ts][d] = {"open": float(r["open"]) * f, "high": float(r["high"]) * f,
                          "low": float(r["low"]) * f, "close": float(r["close"]) * f}
            lastf[ts] = f
    ecodes = ",".join("'" + c + "'" for c in ETFS)
    for r in psql_csv("select ts_code, trade_date::text d, open, high, low, close from daily "
                      "where ts_code in (" + ecodes + ") order by 1,2"):
        ts, d = r["ts_code"], r["d"]
        if d in etf[ts] or not r["low"]:
            continue
        f = lastf.get(ts, 1.0)
        etf[ts][d] = {"open": float(r["open"]) * f, "high": float(r["high"]) * f,
                      "low": float(r["low"]) * f, "close": float(r["close"]) * f}

    tl_cal = [d for d in cal if START <= d <= "2026-08-07"]
    px_close = load_etf_closes()
    park = parking_replay(px_close, tl_cal, hyst_band=HYST_BAND)
    rb = risk_budget_run(load_risk_closes(), tl_cal)
    bw = rb["weights"]

    parking_spells: dict[str, list] = defaultdict(list)
    cur: list = []
    cur_ts = None
    for rec in park:
        held = rec["pick_ts"] if rec["pick_ts"] != "GC001" else None
        if held != cur_ts:
            if cur_ts and cur:
                parking_spells[cur_ts].append(cur)
            cur, cur_ts = [], held
        if held:
            cur.append(rec["date"])
    if cur_ts and cur:
        parking_spells[cur_ts].append(cur)

    b3_spells: dict[str, list] = defaultdict(list)
    for ts in ("510300.SH", "510500.SH"):
        cur = []
        for i in range(1, len(tl_cal)):
            w = bw[i].get(ts, 0.0) if i < len(bw) else 0.0
            if w > 1e-9:
                cur.append(tl_cal[i])
            elif cur:
                b3_spells[ts].append(cur)
                cur = []
        if cur:
            b3_spells[ts].append(cur)

    def shadow_episodes(ts: str, days: list, hard: bool) -> dict:
        days = [d for d in days if d in etf[ts]]
        episodes = 0
        held = 0
        low_touch = close_breach = shadow_cnt = 0
        guard_touch = {b: 0 for b in BUFFERS}
        guard_false = {b: 0 for b in BUFFERS}
        depths = []
        k = 0
        while k < len(days):
            entry_px = etf[ts][days[k]]['open']
            peak = entry_px
            episodes += 1
            exited = False
            while k < len(days):
                d = days[k]
                b = etf[ts][d]
                held += 1
                trail = peak * 0.92
                reg = max(trail, entry_px * 0.95) if hard else trail
                if b['low'] <= reg:
                    low_touch += 1
                    depths.append((b['low'] / reg - 1) * 100)
                    if b['close'] > reg:
                        shadow_cnt += 1
                    else:
                        close_breach += 1
                for bf in BUFFERS:
                    g = peak * (1 - 0.08 - bf)
                    if hard:
                        g = max(g, entry_px * (1 - 0.05 - bf))
                    if b['low'] <= g:
                        guard_touch[bf] += 1
                        if b['close'] > reg:
                            guard_false[bf] += 1
                peak = max(peak, b['close'])
                k += 1
                if b['close'] <= reg:
                    exited = True
                    break
            if not exited:
                break
        return {'episodes': episodes, 'days': held, 'low_pierced_regular': low_touch,
                'close_confirmed_breach': close_breach, 'shadow_pierce_recovered': shadow_cnt,
                'shadow_rate_of_pierces_pct': round(100 * shadow_cnt / low_touch, 1) if low_touch else None,
                'shadow_rate_of_days_pct': round(100 * shadow_cnt / held, 2) if held else None,
                'deepest_low_below_line_pct': round(min(depths), 2) if depths else None,
                'guards': {format(bf * 100, '.1f') + '%': {'low_pierced_guard': guard_touch[bf],
                                                           'guard_pierce_but_close_above_regular': guard_false[bf]}
                           for bf in BUFFERS}}

    etf_res = {}
    for ts in ETFS:
        alld = sorted(d for d in etf[ts] if tl_cal[0] <= d <= tl_cal[-1])
        etf_res[ts + ' | continuous, trail 8%'] = shadow_episodes(ts, alld, hard=False)
        etf_res[ts + ' | continuous, trail 8% + hard -5%'] = shadow_episodes(ts, alld, hard=True)
        sp_days = [d for sp in parking_spells.get(ts, []) for d in sp]
        if sp_days:
            etf_res[ts + ' | parking-leg held days, trail 8%'] = shadow_episodes(ts, sorted(sp_days), hard=False)

    results["etf_daily_low_shadow"] = {"window": [tl_cal[0], tl_cal[-1]],
                                       "parking_spell_counts": {k: len(v) for k, v in parking_spells.items()},
                                       "by_leg": etf_res}

    results["per_leg"] = {n: [{k: v for k, v in r.items() if k != "adds"} for r in rows] for n, rows in per_leg.items()}
    (out_dir / "intraday_stop_buffer_results.json").write_text(json.dumps(results, ensure_ascii=False, indent=1, default=str))
    print(json.dumps({k: results[k] for k in ("coverage", "portfolio_window", "rules", "reference_engine_close_stop",
                                               "s3_daily_low_proxy_all_main_legs", "etf_daily_low_shadow")},
                     ensure_ascii=False, indent=1, default=str))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

