"""Read-only operator book for the decision agent (OPT-249).

One payload: today's 母港 M30 instructions, a five-column scoreboard, and
whether those instructions are fresh enough to execute. The stored strategy
mode and the month-end regime target never select the book. This module does
not write settings, logs, or orders.
"""

from __future__ import annotations

import csv
from datetime import timedelta
from pathlib import Path
from typing import Any

BOOK = "homeport_m30"
REVIEWS = ("2026-12-15", "2027-02-15", "2027-05-15")
# paper_log more than this many sessions behind the last close is not tradable.
STALE_AFTER = 2
_ROOT = Path(__file__).resolve().parents[3]
PAPER_LOG = _ROOT / "data" / "backtest_reports" / "regime_paper" / "paper_log.csv"
CHOICE_LOG = _ROOT / "data" / "backtest_reports" / "regime_paper" / "choice_paper_log.csv"
_LOT = 100


def next_review(today: str) -> str:
    day = str(today)[:10]
    for review in REVIEWS:
        if review >= day:
            return review
    return REVIEWS[-1]


def session_lag(log_date: str | None, sessions: list[str]) -> int | None:
    """Trading sessions strictly after ``log_date`` and inside ``sessions``."""
    if not log_date or not sessions:
        return None
    day = str(log_date)[:10]
    return sum(1 for session in sessions if session > day)


def orders_from_adjustments(
    adjustments: list[dict[str, Any]],
    *,
    capital: float | None = None,
) -> list[dict[str, Any]]:
    """Map the homeport daily-adjust rows onto the operator order shape.

    ``lots`` is filled only when capital, a price and a weight are all known.
    """
    orders: list[dict[str, Any]] = []
    for row in adjustments:
        if not isinstance(row, dict):
            continue
        side = str(row.get("side") or "").upper()
        if side not in ("BUY", "SELL"):
            continue
        pct = _float(row.get("pct") if row.get("pct") is not None else row.get("positionPct"))
        price = _float(row.get("px") if row.get("px") is not None else row.get("price"))
        orders.append(
            {
                "symbol": str(row.get("symbol") or ""),
                "side": side,
                "pct": pct,
                "lots": _lots(pct, capital, price),
                "deadline": str(row.get("executeHint") or "14:30"),
                "reasonCode": _reason_code(row),
            }
        )
    return orders


def build_operator_book(
    *,
    today: str,
    as_of: str,
    sessions: list[str],
    paper_rows: list[dict[str, Any]],
    choice_rows: list[dict[str, Any]],
    adjustments: list[dict[str, Any]],
    regime: dict[str, Any] | None = None,
    capital: float | None = None,
    instructions_ok: bool = True,
    chain: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Assemble the operator book from already-loaded facts.

    ``sessions`` are closed sessions through ``as_of``, ascending. A paper log
    more than ``STALE_AFTER`` sessions behind ``as_of``, or any close-chain
    check in ``chain``, yields ``fresh=false`` and an empty order list.
    ``chain`` omitted means the panel, pool and parking mirror are treated as
    healthy so pure order tests do not touch the database. ``load_operator_book``
    always reads the live chain.
    """
    paper = paper_rows[-1] if paper_rows else {}
    choice = choice_rows[-1] if choice_rows else {}
    day = as_of[:10]
    log_date = str(paper.get("date") or "")[:10] or None
    health = assess_close_chain(
        as_of=day,
        sessions=sessions,
        paper_date=log_date,
        chain=chain if chain is not None else _healthy_chain(day),
    )
    reason = _first_health_failure(health)
    fresh = True
    idle: str | None = None
    if not instructions_ok:
        fresh = False
        idle = "母港指令不可用"
    elif not sessions:
        fresh = False
        idle = "看不到最近收盘日"
    elif reason:
        fresh = False
        idle = reason
    orders = orders_from_adjustments(adjustments, capital=capital) if fresh else []
    if fresh and not orders:
        idle = "今日无需调整"
    return {
        "ok": True,
        "book": BOOK,
        "asOf": day,
        "fresh": fresh,
        "idleReason": idle,
        "orders": orders,
        "scoreboard": _scoreboard(paper, choice, regime),
        "nextReview": next_review(today),
        "health": health,
    }


def load_operator_book(
    *,
    today: str | None = None,
    sessions: list[str] | None = None,
    paper_rows: list[dict[str, Any]] | None = None,
    choice_rows: list[dict[str, Any]] | None = None,
    adjustments: list[dict[str, Any]] | None = None,
    regime: dict[str, Any] | None = None,
    capital: float | None = None,
    chain: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Load files and the homeport adjust list, then build the book.

    The stored strategy mode is read and discarded. Callers may pass rows to
    keep tests off the real logs.
    """
    _stored_mode()
    if today is None:
        from data_sync_service.service.trade_calendar_utils import shanghai_today_iso

        today = shanghai_today_iso()
    if sessions is None:
        as_of, sessions = _closed_sessions(today)
    else:
        as_of = sessions[-1] if sessions else today[:10]
    instructions_ok = True
    if adjustments is None:
        adjustments, instructions_ok = _homeport_adjustments(as_of)
    if regime is None:
        regime = _regime(as_of)
    if chain is None:
        chain = read_close_chain(as_of)
    return build_operator_book(
        today=today,
        as_of=as_of,
        sessions=sessions,
        paper_rows=paper_rows if paper_rows is not None else _read_csv(PAPER_LOG),
        choice_rows=choice_rows if choice_rows is not None else _read_csv(CHOICE_LOG),
        adjustments=adjustments,
        regime=regime,
        capital=capital,
        instructions_ok=instructions_ok,
        chain=chain,
    )


def assess_close_chain(
    *,
    as_of: str,
    sessions: list[str],
    paper_date: str | None,
    chain: dict[str, Any],
) -> dict[str, Any]:
    """Fill the four close-chain checks. The first failure becomes ``idleReason``."""
    from data_sync_service.service.state_bucket_track import MIN_BREADTH_COVERAGE

    panel = chain.get("panel") if isinstance(chain.get("panel"), dict) else None
    pool = chain.get("pool") if isinstance(chain.get("pool"), dict) else None
    return {
        "panel1430": _panel_check(as_of, panel, float(MIN_BREADTH_COVERAGE)),
        "pool": _pool_check(pool),
        "parking": _parking_check(bool(chain.get("parking_aligned"))),
        "paperLog": _paper_check(paper_date, sessions, as_of),
    }


def read_close_chain(as_of: str) -> dict[str, Any]:
    """Live facts for the four checks. A reader error is that check failing."""
    return {
        "panel": _panel_snapshot(),
        "pool": _pool_snapshot(as_of),
        "parking_aligned": _parking_aligned(as_of),
    }


def _healthy_chain(as_of: str) -> dict[str, Any]:
    return {
        "panel": {"date": as_of, "coverage": 1.0},
        "pool": {"skipped": False, "applied": True},
        "parking_aligned": True,
    }


def _first_health_failure(health: dict[str, Any]) -> str | None:
    for key in ("panel1430", "pool", "parking", "paperLog"):
        item = health.get(key) or {}
        if not item.get("ok"):
            return str(item.get("detail") or key)
    return None


def _panel_check(as_of: str, panel: dict[str, Any] | None, minimum: float) -> dict[str, Any]:
    date = str((panel or {}).get("date") or "")[:10] or None
    coverage = _float((panel or {}).get("coverage")) if panel else None
    base = {"date": date, "coverage": coverage, "minCoverage": minimum}
    if panel is None or not date:
        return {**base, "ok": False, "detail": "14:30 面板缺失"}
    if date != as_of:
        return {
            **base,
            "ok": False,
            "detail": f"14:30 面板日期不是今日（面板 {date}，收盘 {as_of}）",
        }
    if coverage is None or coverage < minimum:
        shown = "缺失" if coverage is None else f"{coverage:.4g}"
        return {
            **base,
            "ok": False,
            "detail": f"14:30 面板覆盖率 {shown} 低于全市场门槛 {minimum:.4g}",
        }
    return {**base, "ok": True, "detail": f"14:30 面板 {date} 覆盖率 {coverage:.4g}"}


def _pool_check(pool: dict[str, Any] | None) -> dict[str, Any]:
    skipped = bool((pool or {}).get("skipped"))
    applied = bool((pool or {}).get("applied"))
    if pool is None or not applied:
        detail = "自选池运行被跳过" if skipped else "自选池没有已应用的运行"
        return {"ok": False, "detail": detail, "skipped": skipped, "applied": False}
    return {
        "ok": True,
        "detail": "自选池来自一次已应用且未跳过的运行",
        "skipped": False,
        "applied": True,
    }


def _parking_check(aligned: bool) -> dict[str, Any]:
    if aligned:
        return {"ok": True, "detail": "停车镜像已对齐", "aligned": True}
    return {"ok": False, "detail": "停车镜像未对齐", "aligned": False}


def _paper_check(paper_date: str | None, sessions: list[str], as_of: str) -> dict[str, Any]:
    if not paper_date:
        return {"ok": False, "detail": "paper_log 没有记录", "date": None}
    if not sessions:
        return {"ok": False, "detail": "看不到最近收盘日", "date": paper_date}
    lag = session_lag(paper_date, sessions)
    if lag is not None and lag > STALE_AFTER:
        return {
            "ok": False,
            "detail": f"paper_log 落后最近收盘日 {lag} 个交易日（最后 {paper_date}，收盘 {as_of}）",
            "date": paper_date,
        }
    return {"ok": True, "detail": f"paper_log 最后 {paper_date}", "date": paper_date}


def _panel_snapshot() -> dict[str, Any] | None:
    try:
        from data_sync_service.service.satellite_live import load_live_panel

        panel = load_live_panel()
    except Exception:  # noqa: BLE001
        return None
    if not isinstance(panel, dict):
        return None
    return {
        "date": str(panel.get("tradeDate") or "")[:10] or None,
        "coverage": _float(panel.get("coverage")),
    }


def _pool_snapshot(as_of: str) -> dict[str, Any] | None:
    try:
        from data_sync_service.db.watchlist_automation import (
            automation_applied_on,
            get_latest_run,
        )

        applied = automation_applied_on(as_of)
        run = get_latest_run() or {}
        same_day = str(run.get("tradeDate") or run.get("trade_date") or "")[:10] == as_of
        skipped = bool(same_day and run.get("skipped")) and not applied
        return {"skipped": skipped, "applied": applied}
    except Exception:  # noqa: BLE001
        return None


def _parking_aligned(as_of: str) -> bool:
    try:
        from data_sync_service.service.sleeve_paper_recon import sleeve_paper_recon

        recon = sleeve_paper_recon(day=as_of)
    except Exception:  # noqa: BLE001
        return False
    return bool(isinstance(recon, dict) and recon.get("ok"))


def _stored_mode() -> str:
    try:
        from data_sync_service.api.settings_routes import selected_strategy_mode

        return selected_strategy_mode()
    except Exception:  # noqa: BLE001 — display setting must not block the book
        return ""


def _closed_sessions(today: str) -> tuple[str, list[str]]:
    from datetime import date

    from data_sync_service.db.trade_calendar import get_open_dates
    from data_sync_service.service.trade_calendar_utils import last_open_date_on_or_before

    day = date.fromisoformat(today[:10])
    try:
        last = last_open_date_on_or_before(day) or day
        opens = get_open_dates("SSE", last - timedelta(days=40), last)
        sessions = [d.isoformat() for d in opens]
        return last.isoformat(), sessions
    except Exception:  # noqa: BLE001
        return day.isoformat(), []


def _homeport_adjustments(as_of: str) -> tuple[list[dict[str, Any]], bool]:
    try:
        from data_sync_service.service.daily_adjust import compose_daily_adjust

        payload = compose_daily_adjust("homeport", trade_date=as_of)
        rows = payload.get("adjustments") if isinstance(payload, dict) else None
        return [r for r in (rows or []) if isinstance(r, dict)], True
    except Exception:  # noqa: BLE001
        return [], False


def _regime(as_of: str) -> dict[str, Any]:
    try:
        from data_sync_service.service.regime_switch import get_regime_target

        target = get_regime_target(as_of)
        return target if isinstance(target, dict) else {}
    except Exception:  # noqa: BLE001
        return {}


def _read_csv(path: Path) -> list[dict[str, Any]]:
    try:
        with path.open(encoding="utf-8", newline="") as handle:
            return [dict(row) for row in csv.DictReader(handle)]
    except OSError:
        return []


def _scoreboard(
    paper: dict[str, Any],
    choice: dict[str, Any],
    regime: dict[str, Any] | None,
) -> dict[str, Any]:
    paper_date = str(paper.get("date") or "")[:10] or None
    choice_date = str(choice.get("date") or "")[:10] or None
    regime = regime or {}
    return {
        "live": _point(choice, "live_nav", choice_date),
        "followM30": _point(
            choice if _float(choice.get("m30_follow_nav")) is not None else paper,
            "m30_follow_nav" if _float(choice.get("m30_follow_nav")) is not None else "m30_nav",
            choice_date if _float(choice.get("m30_follow_nav")) is not None else paper_date,
        ),
        "twoState": _point(
            choice if _float(choice.get("two_state_nav")) is not None else paper,
            "two_state_nav" if _float(choice.get("two_state_nav")) is not None else "nav",
            choice_date if _float(choice.get("two_state_nav")) is not None else paper_date,
        ),
        "harbor": _point(choice, "harbor_nav", choice_date),
        "h2a25": _point(
            choice if _float(choice.get("h2a25_nav")) is not None else paper,
            "h2a25_nav",
            choice_date if _float(choice.get("h2a25_nav")) is not None else paper_date,
        ),
        "regimeTarget": {
            "target": regime.get("target"),
            "state": regime.get("state"),
            "label": regime.get("targetLabel"),
        },
    }


def _point(row: dict[str, Any], key: str, day: str | None) -> dict[str, Any]:
    value = _float(row.get(key))
    return {"nav": value, "date": day if value is not None else None}


def _reason_code(row: dict[str, Any]) -> str:
    if row.get("conditional"):
        return "trail_watch"
    explicit = str(row.get("reasonCode") or "").strip()
    if explicit:
        return explicit
    side = str(row.get("side") or "").upper()
    dest = str(row.get("to") or "")
    reason = str(row.get("reason") or "")
    if side == "SELL" and "逆回购" in dest:
        return "parking_trail_exit"
    if side == "SELL" and "股票" in dest:
        return "parking_to_core"
    if side == "SELL" and "轮动" in reason:
        return "parking_rotate_out"
    if side == "BUY" and "轮动" in reason:
        return "parking_rotate_in"
    if side == "BUY":
        return "parking_entry"
    return "sleeve_adjust"


def _lots(pct: float | None, capital: float | None, price: float | None) -> int | None:
    if pct is None or capital is None or price is None or price <= 0 or capital <= 0:
        return None
    frac = pct / 100.0 if pct > 1 else pct
    return int((capital * frac / price) // _LOT) * _LOT


def _float(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None
