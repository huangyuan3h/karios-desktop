"""Full 母港 M30 order-book legs: Harbor parking + S-3 stock core + B3 bond.

母港 M30 = 0.7 × Harbor + 0.3 × B3 (frozen research definition:
``service/homeport.py`` + ``apps/desktop-ui/src/lib/m30-follow.ts``).
The Harbor parking leg is composed by ``daily_adjust._sleeve_lines``; this
module builds the two remaining legs from injected, read-only facts and
composes the full adjustment list.  Every helper is pure/injectable; live
loaders are fail-open and never write settings, orders or paper rows.
"""

from __future__ import annotations

from typing import Any

# Frozen M30 weights/constants (mirror m30-follow.ts + homeport.py).
M30_HARBOR_WEIGHT = 0.7
M30_B3_WEIGHT = 0.3
# Each S-3 stock leg is 10% of the Harbor leg → 7% of total.
M30_STOCK_LEG_PCT_TOTAL = 7.0
M30_S3_MAX_LEGS = 10
# Minimum trade size as % of total assets (dust guard).
M30_MIN_TRADE_PCT = 0.5
M30_LOT = 100


def _float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def _price_from(row: dict[str, Any] | None, *keys: str) -> float | None:
    if not isinstance(row, dict):
        return None
    for key in keys:
        value = _float(row.get(key))
        if value is not None and value > 0:
            return value
    return None


def _upper(value: Any) -> str:
    return str(value or "").strip().upper()


def ts_code_for_symbol(symbol: Any) -> str:
    """Best-effort exchange ts_code for a book symbol (``ETF:`` / ``CN:``)."""
    raw = _upper(symbol)
    if not raw:
        return ""
    if "." in raw:
        return raw.split(":", 1)[-1]
    if raw.startswith("CN:"):
        code = raw.split(":", 1)[1]
        if code.startswith(("6", "9")):
            return f"{code}.SH"
        if code.startswith(("0", "2", "3")):
            return f"{code}.SZ"
        if code.startswith(("4", "8")):
            return f"{code}.BJ"
        return f"{code}.SH"
    if raw.startswith("ETF:"):
        code = raw.split(":", 1)[1]
        return f"{code}.SH" if code.startswith(("5", "6")) else f"{code}.SZ"
    if raw.isdigit():
        return f"{raw}.SH" if raw.startswith(("5", "6")) else f"{raw}.SZ"
    return ""


def b3_order_symbol(symbol: Any) -> str:
    """Normalize a B3 ts_code / bare code to the parking symbol shape.

    Other book orders use ``ETF:<code>`` / ``CN:<code>``; B3 ETFs therefore
    use ``ETF:<6-digit code>`` (e.g. ``510300.SH`` → ``ETF:510300``) so a
    frontend can resolve them with the same symbol helpers as Harbor parking.
    """
    raw = _upper(symbol)
    if not raw:
        return ""
    if raw.startswith("ETF:"):
        code = raw.split(":", 1)[1].split(".", 1)[0]
    elif ":" in raw:
        code = raw.split(":", 1)[1].split(".", 1)[0]
    else:
        code = raw.split(".", 1)[0]
    return f"ETF:{code}" if code else ""


def _lookup_price(
    row: dict[str, Any],
    prices: dict[str, float] | None,
    *keys: str,
) -> float | None:
    """Raw close override from ``prices`` first, then the row's own fields."""
    if isinstance(prices, dict) and prices:
        norm = {str(k).upper(): v for k, v in prices.items() if _float(v) is not None}
        candidates = [
            _upper(row.get("symbol")),
            _upper(row.get("ts_code")),
            _upper(row.get("tsCode")),
            ts_code_for_symbol(row.get("symbol")),
        ]
        for key in list(candidates):
            if ":" in key:
                candidates.append(_upper(ts_code_for_symbol(key)))
                candidates.append(key.split(":", 1)[1])
        for key in candidates:
            if not key:
                continue
            value = _float(norm.get(key))
            if value is not None and value > 0:
                return value
    return _price_from(row, *keys)


def b3_adjustments(
    b3: dict[str, Any] | None,
    *,
    weight: float = M30_B3_WEIGHT,
    min_pct: float = M30_MIN_TRADE_PCT,
    prices: dict[str, float] | None = None,
) -> list[dict[str, Any]]:
    """B3 monthly rebalance trades scaled from % within leg to % of total.

    ``strategy_today.b3_state()`` reports ``deltaPct`` inside the B3 leg;
    M30's B3 leg is 30% of total, so the order weight is ``deltaPct × 0.3``.
    Dust below ``min_pct`` of total is suppressed (mirrors M30_MIN_TRADE_PCT).
    """
    if not isinstance(b3, dict) or b3.get("ok") is False:
        return []
    universe = {
        _upper(u.get("symbol")): u
        for u in (b3.get("universe") or [])
        if isinstance(u, dict) and u.get("symbol")
    }
    trades = b3.get("trades")
    if trades is None:
        trades = [
            {
                "symbol": u.get("symbol"),
                "side": "BUY" if (_float(u.get("deltaPct")) or 0) > 0 else "SELL",
                "deltaPct": u.get("deltaPct"),
            }
            for u in universe.values()
            if abs(_float(u.get("deltaPct")) or 0) > 0
        ]
    rows: list[dict[str, Any]] = []
    for trade in trades or []:
        if not isinstance(trade, dict):
            continue
        delta = _float(trade.get("deltaPct"))
        if delta is None or delta == 0:
            continue
        total_pct = delta * weight
        if abs(total_pct) < min_pct:
            continue
        ts = _upper(trade.get("symbol"))
        symbol = b3_order_symbol(ts)
        if not symbol:
            continue
        side = _upper(trade.get("side"))
        if side not in ("BUY", "SELL"):
            side = "BUY" if delta > 0 else "SELL"
        unit = universe.get(ts) or universe.get(symbol) or {}
        px = _lookup_price(trade, prices, "px", "price", "close", "lastClose")
        if px is None:
            px = _lookup_price(unit, prices, "px", "price", "close", "lastClose")
        rows.append(
            {
                "symbol": symbol,
                "side": side,
                "pct": round(abs(total_pct), 2),
                "px": px,
                "leg": "b3_bond",
                "reasonCode": "b3_rebalance",
                "reason": (f"B3 月频再平衡（腿内 {delta:+.1f}% × {weight:.1f}）"),
                "executeHint": "月频再平衡",
            }
        )
    return rows


def _is_cn_symbol(symbol: Any) -> bool:
    return _upper(symbol).startswith("CN:")


def _is_exit_holding(row: dict[str, Any]) -> bool:
    action = _upper(row.get("action"))
    if action in ("EXIT", "SELL", "SELL_TO_REPO"):
        return True
    if row.get("hardExit") or row.get("trailExit") or row.get("pendingOpenSell"):
        return True
    if row.get("mustAct") and _upper(row.get("side")) in ("", "SELL"):
        return True
    reason = f"{row.get('reason') or ''} {row.get('why') or ''}".lower()
    return any(
        token in reason
        for token in ("stop_loss", "trailing_stop", "max_hold", "止损", "回撤", "硬退出")
    )


def cn_gate_open(health: dict[str, Any] | None) -> bool:
    """Whether CN S-3 entries are allowed by the health/gate facts."""
    if not isinstance(health, dict):
        return False
    explicit = health.get("gateOpen")
    if isinstance(explicit, bool):
        return explicit
    if health.get("cnGateOpen") is not None:
        return bool(health.get("cnGateOpen"))
    for key in (
        "circuitBlocked",
        "circuit_blocked",
        "redBlocked",
        "lightRedBlock",
        "lightRedBlocked",
        "S3_LIGHT_RED_BLOCK",
        "blockNewEntries",
    ):
        if health.get(key):
            return False
    panic = health.get("panicCooldown")
    if panic is True or (isinstance(panic, dict) and panic.get("active")):
        return False
    if health.get("panicCooldownActive"):
        return False
    regime = health.get("regime")
    if isinstance(regime, dict):
        regime = regime.get("regime")
    if regime is not None and str(regime) != "":
        return str(regime).strip().lower() in ("strong", "diverging")
    return True


def s3_adjustments(
    *,
    holdings: list[dict[str, Any]] | None = None,
    candidates: list[dict[str, Any]] | None = None,
    gate_open: bool = True,
    max_legs: int = M30_S3_MAX_LEGS,
    leg_pct: float = M30_STOCK_LEG_PCT_TOTAL,
    prices: dict[str, float] | None = None,
) -> list[dict[str, Any]]:
    """CN-only S-3 stock-core exits + recommended entries.

    - Held CN S-3 legs flagged EXIT / trail / hard stop → SELL ``s3_exit``
      with ``pct`` = current position % of total (or 7 when unknown).
    - Recommended CN candidates while the gate is open and slots remain →
      BUY ``s3_entry`` at 7% of total.
    HK names are never part of M30's Harbor leg and never emitted here.
    """
    holdings = [h for h in (holdings or []) if isinstance(h, dict)]
    candidates = [c for c in (candidates or []) if isinstance(c, dict)]
    cn_holdings = [h for h in holdings if _is_cn_symbol(h.get("symbol"))]
    rows: list[dict[str, Any]] = []

    for h in cn_holdings:
        if not _is_exit_holding(h):
            continue
        raw_pos = _float(h.get("positionPct"))
        if raw_pos is not None and raw_pos <= 0:
            continue
        pct = abs(raw_pos) if raw_pos is not None and raw_pos > 0 else leg_pct
        px = _lookup_price(
            h,
            prices,
            "px",
            "lastClose",
            "close",
            "price",
            "evaluatedPrice",
        )
        rows.append(
            {
                "symbol": _upper(h.get("symbol")),
                "side": "SELL",
                "pct": round(pct, 2),
                "px": px,
                "leg": "s3_stock",
                "reasonCode": "s3_exit",
                "reason": str(h.get("reason") or h.get("why") or "S-3 核心腿退出"),
                "executeHint": "次日开盘卖出",
                "mustAct": True,
            }
        )

    if not gate_open:
        return rows

    active = [h for h in cn_holdings if not _is_exit_holding(h)]
    slots = max(0, int(max_legs) - len(active))
    if slots <= 0:
        return rows
    seen = {_upper(h.get("symbol")) for h in cn_holdings if h.get("symbol")}
    for cand in candidates:
        if slots <= 0:
            break
        symbol = _upper(cand.get("symbol"))
        if not symbol:
            ts = _upper(cand.get("ts_code") or cand.get("tsCode"))
            if ts.endswith((".SH", ".SZ", ".BJ")):
                symbol = f"CN:{ts.split('.', 1)[0]}"
        if not _is_cn_symbol(symbol):
            continue
        if symbol in seen:
            continue
        px = _lookup_price(
            cand,
            prices,
            "px",
            "price",
            "lastClose",
            "close",
        )
        rows.append(
            {
                "symbol": symbol,
                "side": "BUY",
                "pct": round(float(leg_pct), 2),
                "px": px,
                "leg": "s3_stock",
                "reasonCode": "s3_entry",
                "reason": f"S-3 核心腿入场（{cand.get('name') or symbol}）",
                "executeHint": "次日开盘买入",
            }
        )
        seen.add(symbol)
        slots -= 1
    return rows


def s3_adjustments_from_health(
    health: dict[str, Any] | None,
    *,
    prices: dict[str, float] | None = None,
    gate_open: bool | None = None,
    max_legs: int = M30_S3_MAX_LEGS,
    leg_pct: float = M30_STOCK_LEG_PCT_TOTAL,
) -> list[dict[str, Any]]:
    """Build S-3 adjustments from a ``portfolio_health``-shaped fact dict."""
    facts = health if isinstance(health, dict) else {}
    return s3_adjustments(
        holdings=list(facts.get("holdings") or []),
        candidates=list(facts.get("s3Candidates") or []),
        gate_open=cn_gate_open(facts) if gate_open is None else bool(gate_open),
        max_legs=max_legs,
        leg_pct=leg_pct,
        prices=prices,
    )


def compose_m30_adjustments(
    harbor: list[dict[str, Any]] | None = None,
    s3: list[dict[str, Any]] | None = None,
    b3: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    """Order full M30 adjustments: exits/SELL first, then B3, then buys."""
    harbor_rows = [r for r in (harbor or []) if isinstance(r, dict)]
    s3_rows = [r for r in (s3 or []) if isinstance(r, dict)]
    b3_rows = [r for r in (b3 or []) if isinstance(r, dict)]
    exits = [r for r in harbor_rows if _upper(r.get("side")) == "SELL"] + [
        r for r in s3_rows if _upper(r.get("side")) == "SELL"
    ]
    buys = [r for r in harbor_rows if _upper(r.get("side")) == "BUY"] + [
        r for r in s3_rows if _upper(r.get("side")) == "BUY"
    ]
    return exits + b3_rows + buys


def enrich_harbor_adjustments(
    rows: list[dict[str, Any]] | None,
    *,
    holdings: list[dict[str, Any]] | None = None,
    prices: dict[str, float] | None = None,
) -> list[dict[str, Any]]:
    """Backfill raw px/pct on tagged Harbor parking rows (in place copy).

    Only rows already tagged ``leg="harbor_parking"`` are touched so legacy
    adjustment payloads stay byte-compatible for older callers/tests.
    """
    positions: dict[str, float] = {}
    for h in holdings or []:
        if not isinstance(h, dict):
            continue
        pos = _float(h.get("positionPct"))
        if pos is None or pos <= 0:
            continue
        sym = _upper(h.get("symbol"))
        if sym:
            positions[sym] = pos
            if sym.startswith(("ETF:", "CN:")):
                positions[sym.split(":", 1)[1]] = pos
        ts = _upper(h.get("ts_code"))
        if ts:
            positions[ts] = pos
    out: list[dict[str, Any]] = []
    for row in rows or []:
        if not isinstance(row, dict):
            continue
        if _upper(row.get("leg")) != "HARBOR_PARKING":
            out.append(row)
            continue
        item = dict(row)
        sym = _upper(item.get("symbol"))
        side = _upper(item.get("side"))
        px = _float(item.get("px"))
        if (px is None or px <= 0) and prices:
            norm = {str(k).upper(): v for k, v in prices.items() if _float(v) is not None}
            for key in (sym, ts_code_for_symbol(sym), sym.split(":", 1)[-1]):
                value = _float(norm.get(key))
                if value is not None and value > 0:
                    px = value
                    break
        if px is not None and px > 0:
            item["px"] = px
        if side == "SELL":
            held = positions.get(sym)
            if held is None and sym.startswith(("ETF:", "CN:")):
                held = positions.get(sym.split(":", 1)[1])
            if held is not None and held > 0:
                item["pct"] = round(held, 2)
        out.append(item)
    return out


def _norm_prices(prices: dict[str, float] | None) -> dict[str, float]:
    out: dict[str, float] = {}
    for key, value in (prices or {}).items():
        v = _float(value)
        if v is None or v <= 0:
            continue
        k = _upper(key)
        out[k] = v
        if "." in k:
            out.setdefault(k.split(".", 1)[0], v)
    return out


def load_raw_closes(ts_codes: list[str], *, as_of: str | None = None) -> dict[str, float]:
    """Latest tradable raw close per ts_code (``daily`` qfq → raw, ETFs raw).

    Best-effort read-only helper; returns {} on any failure.
    """
    codes = sorted({_upper(c) for c in ts_codes if _upper(c)})
    if not codes:
        return {}
    try:
        from data_sync_service.db import get_connection

        where_d = "d.trade_date <= %s" if as_of else "TRUE"
        where_a = "trade_date <= %s" if as_of else "TRUE"
        params: list[Any] = [codes]
        if as_of:
            params.append(as_of)
        params.append(codes)
        if as_of:
            params.append(as_of)
        sql = f"""
            SELECT DISTINCT ON (d.ts_code)
                d.ts_code,
                d.close * COALESCE(adj.adj_latest / NULLIF(d.adj_factor, 0), 1.0)
            FROM daily d
            LEFT JOIN (
                SELECT DISTINCT ON (ts_code)
                    ts_code, adj_factor AS adj_latest
                FROM daily
                WHERE ts_code = ANY(%s)
                  AND adj_factor IS NOT NULL AND adj_factor > 0
                  AND {where_a}
                ORDER BY ts_code, trade_date DESC
            ) adj ON adj.ts_code = d.ts_code
            WHERE d.ts_code = ANY(%s)
              AND {where_d}
            ORDER BY d.ts_code, d.trade_date DESC
        """
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(sql, params)
                rows = cur.fetchall()
    except Exception:  # noqa: BLE001 — fresh book stays fail-open
        return {}
    out: dict[str, float] = {}
    for row in rows:
        try:
            ts = _upper(row[0])
            px = float(row[1])
        except (TypeError, ValueError, IndexError):
            continue
        if ts and px > 0:
            out[ts] = px
    return out


def _load_health(day: str) -> dict[str, Any]:
    try:
        from data_sync_service.service.portfolio_health import build_portfolio_health

        health = build_portfolio_health(trade_date=day, markets=("CN",))
        return health if isinstance(health, dict) else {}
    except Exception:  # noqa: BLE001
        return {}


def _load_b3() -> dict[str, Any]:
    try:
        from data_sync_service.service.strategy_today import b3_state

        state = b3_state()
        return state if isinstance(state, dict) else {}
    except Exception:  # noqa: BLE001
        return {}


def live_m30_adjustments(
    day: str,
    *,
    harbor: list[dict[str, Any]] | None = None,
    health: dict[str, Any] | None = None,
    b3: dict[str, Any] | None = None,
    prices: dict[str, float] | None = None,
) -> list[dict[str, Any]]:
    """Compose full M30 adjustments from live read-only facts (fail-open)."""
    facts = health if isinstance(health, dict) else _load_health(day)
    b3_state = b3 if isinstance(b3, dict) else _load_b3()
    holdings = [h for h in (facts.get("holdings") or []) if isinstance(h, dict)]
    multi = [h for h in (facts.get("multiAssetHoldings") or []) if isinstance(h, dict)]
    candidates = [c for c in (facts.get("s3Candidates") or []) if isinstance(c, dict)]
    price_map = prices
    if price_map is None:
        ts_codes: set[str] = set()
        for row in holdings + multi + candidates:
            ts = _upper(row.get("ts_code") or row.get("tsCode"))
            if not ts:
                ts = ts_code_for_symbol(row.get("symbol"))
            if ts:
                ts_codes.add(ts)
        for trade in (b3_state.get("trades") or []) if isinstance(b3_state, dict) else []:
            if isinstance(trade, dict):
                ts = _upper(trade.get("symbol"))
                if ts:
                    ts_codes.add(ts)
        for row in harbor or []:
            if isinstance(row, dict):
                ts = ts_code_for_symbol(row.get("symbol"))
                if ts:
                    ts_codes.add(ts)
        price_map = _norm_prices(load_raw_closes(sorted(ts_codes), as_of=day))
    else:
        price_map = _norm_prices(price_map)

    harbor_rows = enrich_harbor_adjustments(harbor, holdings=holdings + multi, prices=price_map)
    s3_rows = s3_adjustments(
        holdings=holdings,
        candidates=candidates,
        gate_open=cn_gate_open(facts),
        prices=price_map,
    )
    b3_rows = b3_adjustments(b3_state, prices=price_map)
    return compose_m30_adjustments(harbor_rows, s3_rows, b3_rows)
