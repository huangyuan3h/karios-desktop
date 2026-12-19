"""Read-only operator book for the decision agent (OPT-249).

One payload: today's 母港 M30 instructions, a five-column scoreboard, and
whether those instructions are fresh enough to execute. The stored strategy
mode and the month-end regime target never select the book. This module does
not write settings, logs, or orders.
"""

from __future__ import annotations

import csv
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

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
        order: dict[str, Any] = {
            "symbol": str(row.get("symbol") or ""),
            "side": side,
            "pct": pct,
            "lots": _lots(pct, capital, price),
            "deadline": str(row.get("executeHint") or "14:30"),
            "reasonCode": _reason_code(row),
        }
        leg = str(row.get("leg") or "").strip()
        if leg:
            # New M30 legs carry their sleeve tag (+ raw price for display);
            # legacy rows without `leg` keep the exact old order shape.
            order["leg"] = leg
            order["px"] = price
        orders.append(order)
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
    context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Assemble the operator book from already-loaded facts.

    ``orders`` is always the homeport adjustment list. A close-chain problem
    sets ``fresh=false`` and may move non-exit rows into ``withheld``, but a
    trail or hard exit stays in ``orders`` and ``executable``. Before 14:30 a
    panel dated on the previous close is healthy. ``chain`` omitted means the
    panel, pool and parking mirror are treated as healthy.
    """
    paper = _latest_row(paper_rows)
    choice = _latest_row(choice_rows)
    day = as_of[:10]
    log_date = str(paper.get("date") or "")[:10] or None
    choice_date = str(choice.get("date") or "")[:10] or None
    facts = chain if chain is not None else _healthy_chain(day)
    health = assess_close_chain(
        as_of=day,
        sessions=sessions,
        paper_date=log_date,
        choice_date=choice_date,
        chain=facts,
    )
    scoreboard_stale = bool((health.get("scoreboard") or {}).get("stale"))
    warnings = list(health.get("warnings") or [])
    reason = _first_health_failure(health)
    fresh = bool(instructions_ok and sessions and not reason)
    orders, protected_flags = _tagged_orders(adjustments, capital)
    protected = [order for order, flag in zip(orders, protected_flags, strict=True) if flag]
    protected_ids = {id(order) for order in protected}
    if fresh:
        executable = orders
        withheld_orders: list[dict[str, Any]] = []
        withhold_reason = None
    else:
        executable = protected
        withheld_orders = [order for order in orders if id(order) not in protected_ids]
        withhold_reason = _chain_sentence(instructions_ok, sessions, reason)
    action, idle = _action_state(
        fresh=fresh,
        orders=orders,
        executable=executable,
        instructions_ok=instructions_ok,
        sessions=sessions,
        reason=reason,
    )
    return {
        "ok": True,
        "book": BOOK,
        "asOf": day,
        "fresh": fresh,
        "action": action,
        "idleReason": idle,
        "orders": orders,
        "executable": executable,
        "withheld": {"reason": withhold_reason, "orders": withheld_orders},
        "scoreboard": _scoreboard(
            paper,
            choice,
            regime,
            choice_date=choice_date,
            stale=scoreboard_stale,
        ),
        "scoreboardAsOf": choice_date,
        "scoreboardStale": scoreboard_stale,
        "warnings": warnings,
        "nextReview": next_review(today),
        "health": health,
        "context": context if context is not None else _default_context(),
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
    context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Load files and the homeport adjust list, then build the book.

    The stored strategy mode is display context, not the order book. Callers
    may pass rows to keep tests off the real logs.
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
    payload: dict[str, Any] = {}
    if adjustments is None:
        adjustments, instructions_ok, payload = _homeport_adjustments(as_of)
    if capital is None:
        try:
            from data_sync_service.api.portfolio_routes import resolve_total_assets

            capital = resolve_total_assets(None)[0]
        except Exception:  # noqa: BLE001 — sizing stays optional
            capital = None
    if regime is None:
        regime = _regime(as_of)
    if chain is None:
        chain = read_close_chain(as_of)
        chain = {**chain, "schedule": _schedule(today, sessions)}
    if context is None:
        context = _default_context(
            mode=_stored_mode(),
            payload=payload,
            latest=_latest_confirm(),
        )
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
        context=context,
    )


def assess_close_chain(
    *,
    as_of: str,
    sessions: list[str],
    paper_date: str | None,
    chain: dict[str, Any],
    choice_date: str | None = None,
    paper_ledger: Any = None,
) -> dict[str, Any]:
    """Fill the close-chain checks plus the scoreboard staleness check.

    Before each job's clock, yesterday's artifact is healthy. A skipped pool
    run is a failure even before 17:30. Coverage still uses
    ``MIN_BREADTH_COVERAGE``. The scoreboard check is a warning signal and
    never hides/protects orders: order freshness stays driven by the four
    close-chain checks.
    """
    from data_sync_service.service.state_bucket_track import MIN_BREADTH_COVERAGE

    schedule = chain.get("schedule") if isinstance(chain.get("schedule"), dict) else {}
    previous = str(schedule.get("previousClose") or "")[:10] or _previous_close(as_of, sessions)
    panel = chain.get("panel") if isinstance(chain.get("panel"), dict) else None
    pool = chain.get("pool") if isinstance(chain.get("pool"), dict) else None
    expected_paper = as_of if schedule.get("paperDue", True) else previous
    paper_sessions = (
        sessions
        if schedule.get("paperDue", True)
        else [session for session in sessions if session <= previous]
    )
    scoreboard_ref = max([d for d in (paper_date, expected_paper) if d], default=None)
    scoreboard = _scoreboard_check(choice_date, scoreboard_ref)
    ledger_fact = paper_ledger if paper_ledger is not None else chain.get("paper_ledger")
    paper_ledger_check = _paper_ledger_check(ledger_fact, paper_sessions, expected_paper)
    health = {
        "panel1430": _panel_check(
            as_of,
            panel,
            float(MIN_BREADTH_COVERAGE),
            expected=as_of if schedule.get("panelDue", True) else previous,
            panel_due=bool(schedule.get("panelDue", True)),
        ),
        "pool": _pool_check(pool, pool_due=bool(schedule.get("poolDue", True))),
        "parking": _parking_check(
            bool(chain.get("parking_aligned")),
            parking_due=bool(schedule.get("parkingDue", True)),
        ),
        "paperLog": _paper_check(paper_date, paper_sessions, expected_paper),
        "paperLedger": paper_ledger_check,
        "scoreboard": scoreboard,
    }
    warnings: list[str] = []
    if not scoreboard.get("ok"):
        warnings.append(str(scoreboard.get("detail")))
    if paper_ledger_check.get("stale"):
        warnings.append(str(paper_ledger_check.get("detail")))
    health["warnings"] = warnings
    return health


def read_close_chain(as_of: str) -> dict[str, Any]:
    """Live facts for the four checks. A reader error is that check failing."""
    return {
        "panel": _panel_snapshot(),
        "pool": _pool_snapshot(as_of),
        "parking_aligned": _parking_aligned(as_of),
        "paper_ledger": _paper_ledger_snapshot(),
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


def _panel_check(
    as_of: str,
    panel: dict[str, Any] | None,
    minimum: float,
    *,
    expected: str,
    panel_due: bool,
) -> dict[str, Any]:
    date = str((panel or {}).get("date") or "")[:10] or None
    coverage = _float((panel or {}).get("coverage")) if panel else None
    base = {"date": date, "coverage": coverage, "minCoverage": minimum}
    if panel is None or not date:
        return {**base, "ok": False, "detail": "14:30 面板缺失"}
    if date != expected:
        if panel_due:
            detail = f"14:30 面板日期不是今日（面板 {date}，收盘 {as_of}）"
        else:
            detail = f"14:30 面板日期不可用（面板 {date}，上一收盘日 {expected}）"
        return {**base, "ok": False, "detail": detail}
    if coverage is None or coverage < minimum:
        shown = "缺失" if coverage is None else f"{coverage:.4g}"
        return {
            **base,
            "ok": False,
            "detail": f"14:30 面板覆盖率 {shown} 低于全市场门槛 {minimum:.4g}",
        }
    if not panel_due and date != as_of:
        detail = f"14:30 前沿用上一收盘日面板 {date}"
    else:
        detail = f"14:30 面板 {date} 覆盖率 {coverage:.4g}"
    return {**base, "ok": True, "detail": detail}


def _pool_check(pool: dict[str, Any] | None, *, pool_due: bool) -> dict[str, Any]:
    skipped = bool((pool or {}).get("skipped"))
    applied = bool((pool or {}).get("applied"))
    if skipped:
        return {"ok": False, "detail": "自选池运行被跳过", "skipped": True, "applied": False}
    if not pool_due and not applied:
        return {
            "ok": True,
            "detail": "自选池尚未到盘后应用时点",
            "skipped": False,
            "applied": False,
        }
    if pool is None or not applied:
        return {
            "ok": False,
            "detail": "自选池没有已应用的运行",
            "skipped": False,
            "applied": False,
        }
    return {
        "ok": True,
        "detail": "自选池来自一次已应用且未跳过的运行",
        "skipped": False,
        "applied": True,
    }


def _parking_check(aligned: bool, *, parking_due: bool) -> dict[str, Any]:
    if not parking_due:
        return {"ok": True, "detail": "停车镜像尚未到盘后对齐时点", "aligned": aligned}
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


def _paper_ledger_check(ledger: Any, sessions: list[str], as_of: str) -> dict[str, Any]:
    """Freshness of the automated S-3 / S3HK / Harbor parking paper ledger.

    Unknown/empty DB facts are skipped (ok, no warning) so tests and a cold DB
    never look like a stale ledger or change order freshness.
    """
    info = ledger if isinstance(ledger, dict) else {"date": ledger}
    date_value = _iso_date(
        info.get("date")
        or info.get("ledgerDate")
        or info.get("jobDate")
        or info.get("updatedAt")
        or info.get("updated_at")
    )
    ledger_date = _iso_date(info.get("ledgerDate"))
    job_date = _iso_date(info.get("jobDate"))
    base = {
        "date": date_value,
        "expectedDate": as_of,
        "ledgerDate": ledger_date,
        "jobDate": job_date,
        "stale": False,
    }
    if not date_value:
        return {
            **base,
            "ok": True,
            "skipped": True,
            "detail": "自动 paper_trades 账本无记录（跳过检查）",
        }
    if not sessions:
        return {
            **base,
            "ok": True,
            "skipped": True,
            "detail": f"自动 paper_trades 账本最后 {date_value}（无收盘日可比较）",
        }
    lag = session_lag(date_value, sessions)
    if lag is not None and lag > STALE_AFTER:
        return {
            **base,
            "ok": False,
            "stale": True,
            "skipped": False,
            "detail": (
                f"自动 paper_trades 账本落后最近收盘日 {lag} 个交易日"
                f"（最后 {date_value}，收盘 {as_of}）"
            ),
        }
    return {
        **base,
        "ok": True,
        "skipped": False,
        "detail": f"自动 paper_trades 账本最后 {date_value}",
    }


def _scoreboard_check(choice_date: str | None, reference: str | None) -> dict[str, Any]:
    """Staleness check for choice_paper_log (the live/harbor scoreboard)."""
    ref = str(reference)[:10] if reference else None
    if not choice_date:
        stale = bool(ref)
        detail = f"choice_paper_log 没有记录（期望 {ref}）" if ref else "choice_paper_log 没有记录"
        return {
            "ok": not stale,
            "detail": detail,
            "date": None,
            "expectedDate": ref,
            "stale": stale,
        }
    stale = bool(ref and choice_date < ref)
    if stale:
        return {
            "ok": False,
            "detail": f"choice_paper_log 落后（scoreboard {choice_date}，期望 {ref}）",
            "date": choice_date,
            "expectedDate": ref,
            "stale": True,
        }
    return {
        "ok": True,
        "detail": f"choice_paper_log 最后 {choice_date}",
        "date": choice_date,
        "expectedDate": ref,
        "stale": False,
    }


def _latest_row(rows: list[dict[str, Any]]) -> dict[str, Any]:
    latest: dict[str, Any] = {}
    latest_date = ""
    for row in rows:
        if not isinstance(row, dict):
            continue
        row_date = str(row.get("date") or "")[:10]
        if row_date >= latest_date:
            latest = row
            latest_date = row_date
    return latest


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


def _paper_ledger_snapshot() -> dict[str, Any] | None:
    ledger_date = _paper_trades_activity_date()
    job_date = _paper_update_job_date()
    dates = [d for d in (ledger_date, job_date) if d]
    if not dates:
        return None
    return {
        "date": max(dates),
        "ledgerDate": ledger_date,
        "jobDate": job_date,
    }


def _paper_trades_activity_date() -> str | None:
    try:
        from data_sync_service.db import get_connection

        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT MAX(updated_at), MAX(created_at) FROM paper_trades "
                    "WHERE source IN ('S3', 'S3HK')"
                )
                row = cur.fetchone()
    except Exception:  # noqa: BLE001 — health surface must not break the book
        return None
    if not row:
        return None
    dates = [_iso_date(value) for value in row if value is not None]
    dates = [value for value in dates if value]
    return max(dates) if dates else None


def _paper_update_job_date() -> str | None:
    try:
        from data_sync_service.db.sync_job_record import get_last_success

        record = get_last_success("paper_trading_update")
    except Exception:  # noqa: BLE001
        return None
    if not record:
        return None
    return _iso_date(record.get("sync_at"))


def _iso_date(value: Any) -> str | None:
    if value is None or value == "":
        return None
    if isinstance(value, str):
        try:
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            text = value[:10]
            return text or None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(ZoneInfo("Asia/Shanghai"))
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    text = str(value)[:10]
    return text or None


def _tagged_orders(
    adjustments: list[dict[str, Any]], capital: float | None
) -> tuple[list[dict[str, Any]], list[bool]]:
    orders: list[dict[str, Any]] = []
    flags: list[bool] = []
    for row in adjustments:
        if not isinstance(row, dict):
            continue
        built = orders_from_adjustments([row], capital=capital)
        if not built:
            continue
        orders.append(built[0])
        flags.append(_protected_exit(built[0], row))
    return orders, flags


def _protected_exit(order: dict[str, Any], row: dict[str, Any]) -> bool:
    """Trail and hard exits stay visible when the close chain is stale."""
    if order.get("side") != "SELL":
        return False
    if order.get("reasonCode") in {"parking_trail_exit", "trail_watch", "s3_exit"}:
        return True
    if row.get("mustAct") or row.get("pendingOpenSell") or row.get("trailExit"):
        return True
    text = f"{row.get('reason') or ''} {row.get('why') or ''}"
    return any(token in text for token in ("止损", "回撤", "硬退出", "移动止损"))


def _chain_sentence(instructions_ok: bool, sessions: list[str], reason: str | None) -> str:
    if not instructions_ok:
        return "链路未就绪：母港指令不可用"
    if not sessions:
        return "链路未就绪：看不到最近收盘日"
    if reason:
        return f"链路未就绪：{reason}"
    return "链路未就绪"


def _action_state(
    *,
    fresh: bool,
    orders: list[dict[str, Any]],
    executable: list[dict[str, Any]],
    instructions_ok: bool,
    sessions: list[str],
    reason: str | None,
) -> tuple[str, str | None]:
    if executable:
        if fresh:
            return "pending", "有待执行的买卖"
        return "pending", _chain_sentence(instructions_ok, sessions, reason)
    if not fresh:
        return "not_ready", _chain_sentence(instructions_ok, sessions, reason)
    if orders:
        return "pending", "有待执行的买卖"
    return "no_adjustment", "今日无需调整"


def _previous_close(as_of: str, sessions: list[str]) -> str:
    earlier = [session for session in sessions if session < as_of]
    return earlier[-1] if earlier else as_of


def _schedule(today: str, sessions: list[str]) -> dict[str, Any]:
    from datetime import datetime
    from zoneinfo import ZoneInfo

    now = datetime.now(ZoneInfo("Asia/Shanghai"))
    minutes = now.hour * 60 + now.minute
    day = today[:10]
    return {
        "panelDue": minutes >= 14 * 60 + 30,
        "poolDue": minutes >= 17 * 60 + 30,
        "parkingDue": minutes >= 18 * 60 + 20,
        "paperDue": minutes >= 19 * 60 + 25,
        "previousClose": _previous_close(day, sessions),
    }


def _default_context(
    *,
    mode: str | None = None,
    payload: dict[str, Any] | None = None,
    latest: dict[str, Any] | None = None,
) -> dict[str, Any]:
    from data_sync_service.service.harbor import TRAIL_PCT

    body = payload or {}
    risk = body.get("riskGates") if isinstance(body.get("riskGates"), dict) else {}
    sleeve = body.get("sleeve") if isinstance(body.get("sleeve"), dict) else {}
    pick = sleeve.get("pick") if isinstance(sleeve.get("pick"), dict) else {}
    return {
        "judgmentBrief": "GET /v1/agent/judgment-brief",
        "decisionContract": "GET /v1/agent/decision-contract",
        "decisionLog": "GET /v1/agent/decision-log?lookback=3",
        "note": "判断以判断包为准。本对象只摘要今天做什么，不替代判断包。",
        "mode": mode or None,
        "timeline": "homeport_m30",
        "orderBook": "homeport",
        "sleeve": {
            "action": sleeve.get("action"),
            "idlePct": sleeve.get("idlePct"),
            "parkPct": sleeve.get("parkPct"),
            "symbol": sleeve.get("symbol") or pick.get("symbol"),
            "pickKey": pick.get("key") or sleeve.get("pickKey"),
            "trailExit": sleeve.get("action") == "SELL_TO_REPO",
            "pendingOpenSell": sleeve.get("pendingOpenSell"),
            "summary": body.get("summary"),
        },
        "fillClock": _fill_clock_label(sleeve),
        "stops": {
            "trailPct": TRAIL_PCT,
            "cooldownSessions": 0,
            "note": "冻结出场和跟踪止损出场保留在 orders 里，不被新鲜度检查藏掉。",
        },
        "whip": risk.get("sameKeyRebuy"),
        "gates": "A股/港股闸门见判断包 gate.cn / gate.hk，两市分开读。",
        "latestConfirm": latest,
        "priceBasis": {
            "researchClose": "daily 前复权收盘，只用于研究和净值",
            "tradable": "涨停价、一字判定和成交价用未复权。研究收盘价不能直接当可成交净价。",
        },
    }


def _fill_clock_label(sleeve: dict[str, Any]) -> str:
    pending = bool(sleeve.get("pendingOpenSell"))
    action = str(sleeve.get("action") or "").upper()
    hint = str(sleeve.get("executeHint") or "").strip()
    if pending or action == "SELL_TO_REPO":
        return hint or "次日开盘卖出。paper 收盘不是成交价。"
    if action in {"", "HOLD", "NONE"} and not hint:
        return "无需操作。研究收盘价不是可成交净价。"
    return hint or "见 GET /v1/agent/decision-contract 的 fillClock。paper 收盘不是成交价。"


def _latest_confirm() -> dict[str, Any] | None:
    from data_sync_service.service.agent_decision_log import latest_confirm_ref

    return latest_confirm_ref()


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


def _homeport_adjustments(
    as_of: str,
    *,
    health: dict[str, Any] | None = None,
    b3: dict[str, Any] | None = None,
    prices: dict[str, float] | None = None,
) -> tuple[list[dict[str, Any]], bool, dict[str, Any]]:
    try:
        from data_sync_service.service.daily_adjust import compose_daily_adjust

        payload = compose_daily_adjust("homeport", trade_date=as_of)
        if not isinstance(payload, dict):
            return [], False, {}
        rows = [r for r in (payload.get("adjustments") or []) if isinstance(r, dict)]
        try:
            from data_sync_service.service.m30_book import live_m30_adjustments

            rows = live_m30_adjustments(
                as_of,
                harbor=rows,
                health=health,
                b3=b3,
                prices=prices,
            )
            payload = {**payload, "adjustments": rows}
        except Exception:  # noqa: BLE001 — extra legs fail open
            pass
        return rows, True, payload
    except Exception:  # noqa: BLE001
        return [], False, {}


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
    *,
    choice_date: str | None = None,
    stale: bool = False,
) -> dict[str, Any]:
    paper_date = str(paper.get("date") or "")[:10] or None
    if choice_date is None:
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
        "asOf": choice_date,
        "stale": stale,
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
