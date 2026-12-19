"""OPT-249: the operator book stays on homeport M30 and goes idle when the log is stale."""

from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient

from data_sync_service.main import app
from data_sync_service.service import m30_book as mb
from data_sync_service.service import operator_book as ob

SESSIONS = ["2026-12-04", "2026-12-07", "2026-12-08", "2026-12-09", "2026-12-10"]
HOMEPORT = [
    {
        "symbol": "ETF:511260",
        "side": "SELL",
        "to": "逆回购",
        "reason": "峰值回撤触发",
        "executeHint": "次日开盘卖出",
        "px": 135.9,
    }
]
CHOICE = [
    {
        "date": "2026-12-10",
        "live_nav": "1.002",
        "m30_follow_nav": "0.998",
        "two_state_nav": "0.951",
        "harbor_nav": "0.934",
        "h2a25_nav": "0.925",
    }
]
REGIME = {"target": "starport", "state": "bear", "targetLabel": "星港 0.2", "side": "BUY"}


def _paper(day: str) -> list[dict[str, str]]:
    return [{"date": day, "nav": "0.951", "m30_nav": "0.998", "h2a25_nav": "0.925"}]


def _book(day: str, **kwargs: Any) -> dict[str, Any]:
    return ob.build_operator_book(
        today="2026-12-10",
        as_of="2026-12-10",
        sessions=SESSIONS,
        paper_rows=_paper(day),
        choice_rows=CHOICE,
        adjustments=HOMEPORT,
        regime=REGIME,
        **kwargs,
    )


def test_fresh_book_matches_homeport_list() -> None:
    book = _book("2026-12-10", capital=100_000)
    assert book["book"] == "homeport_m30"
    assert book["fresh"] is True
    assert book["orders"] == [
        {
            "symbol": "ETF:511260",
            "side": "SELL",
            "pct": None,
            "lots": None,
            "deadline": "次日开盘卖出",
            "reasonCode": "parking_trail_exit",
        }
    ]
    assert book["scoreboard"]["h2a25"]["nav"] == pytest.approx(0.925)
    assert book["scoreboard"]["twoState"]["nav"] == pytest.approx(0.951)
    assert book["scoreboard"]["live"]["nav"] == pytest.approx(1.002)
    assert set(book["scoreboard"]["regimeTarget"]) == {"target", "state", "label"}
    assert book["nextReview"] == "2026-12-15"
    assert book["health"]["panel1430"]["ok"] is True
    assert book["health"]["paperLog"]["date"] == "2026-12-10"


def test_three_sessions_behind_is_not_tradable() -> None:
    book = _book("2026-12-07")
    assert book["fresh"] is False
    assert book["orders"][0]["symbol"] == "ETF:511260"
    assert book["executable"][0]["reasonCode"] == "parking_trail_exit"
    assert book["action"] == "pending"
    assert book["idleReason"]
    assert "3" in book["idleReason"]
    assert "今日不动作" not in book["idleReason"]
    assert book["scoreboard"]["harbor"]["nav"] == pytest.approx(0.934)


def test_two_sessions_behind_stays_fresh() -> None:
    book = _book("2026-12-08")
    assert book["fresh"] is True
    assert book["orders"][0]["symbol"] == "ETF:511260"


def test_lots_when_capital_and_price_are_known() -> None:
    orders = ob.orders_from_adjustments(
        [{"symbol": "ETF:511260", "side": "BUY", "pct": 10, "px": 10, "reason": "闲置现金停车"}],
        capital=100_000,
    )
    assert orders[0]["lots"] == 1000
    assert orders[0]["reasonCode"] == "parking_entry"


def test_load_ignores_stored_starport(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, str] = {}
    writes: list[Any] = []

    monkeypatch.setattr(
        "data_sync_service.api.settings_routes.selected_strategy_mode",
        lambda: "starport",
    )
    monkeypatch.setattr(
        "data_sync_service.db.app_settings.set_setting",
        lambda *args, **kwargs: writes.append(args),
    )

    def _compose(mode: str, **kwargs: Any) -> dict[str, Any]:
        seen["mode"] = mode
        seen["day"] = str(kwargs.get("trade_date"))
        return {"adjustments": HOMEPORT}

    monkeypatch.setattr("data_sync_service.service.daily_adjust.compose_daily_adjust", _compose)
    monkeypatch.setattr(
        "data_sync_service.service.regime_switch.get_regime_target",
        lambda as_of: REGIME,
    )

    book = ob.load_operator_book(
        today="2026-12-10",
        sessions=SESSIONS,
        paper_rows=_paper("2026-12-10"),
        choice_rows=CHOICE,
        chain={
            "panel": {"date": "2026-12-10", "coverage": 1.0},
            "pool": {"skipped": False, "applied": True},
            "parking_aligned": True,
        },
    )
    assert seen["mode"] == "homeport"
    assert book["book"] == "homeport_m30"
    assert book["orders"][0]["symbol"] == "ETF:511260"
    assert writes == []


def test_missing_instructions_are_not_an_empty_tradable_day(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "data_sync_service.api.settings_routes.selected_strategy_mode",
        lambda: "homeport",
    )

    def _boom(mode: str, **kwargs: Any) -> dict[str, Any]:
        del mode, kwargs
        raise RuntimeError("sleeve down")

    monkeypatch.setattr("data_sync_service.service.daily_adjust.compose_daily_adjust", _boom)
    book = ob.load_operator_book(
        today="2026-12-10",
        sessions=SESSIONS,
        paper_rows=_paper("2026-12-10"),
        choice_rows=CHOICE,
        regime=REGIME,
        chain={
            "panel": {"date": "2026-12-10", "coverage": 1.0},
            "pool": {"skipped": False, "applied": True},
            "parking_aligned": True,
        },
    )
    assert book["fresh"] is False
    assert book["orders"] == []
    assert book["action"] == "not_ready"
    assert book["idleReason"] == "链路未就绪：母港指令不可用"


def test_calendar_or_log_gap_does_not_invent_orders(
    monkeypatch: pytest.MonkeyPatch, tmp_path
) -> None:
    monkeypatch.setattr(
        "data_sync_service.api.settings_routes.selected_strategy_mode",
        lambda: "homeport",
    )
    monkeypatch.setattr(
        "data_sync_service.service.trade_calendar_utils.last_open_date_on_or_before",
        lambda day, **kwargs: (_ for _ in ()).throw(RuntimeError("calendar")),
    )
    missing = ob._read_csv(tmp_path / "absent.csv")
    assert missing == []
    book = ob.load_operator_book(
        today="2026-12-10",
        paper_rows=_paper("2026-12-10"),
        choice_rows=CHOICE,
        adjustments=HOMEPORT,
        regime=REGIME,
        chain={
            "panel": {"date": "2026-12-10", "coverage": 1.0},
            "pool": {"skipped": False, "applied": True},
            "parking_aligned": True,
        },
    )
    assert book["fresh"] is False
    assert book["orders"][0]["symbol"] == "ETF:511260"
    assert book["action"] == "pending"
    assert "看不到最近收盘日" in book["idleReason"]
    assert "今日不动作" not in book["idleReason"]


def test_load_uses_the_close_chain_readers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "data_sync_service.api.settings_routes.selected_strategy_mode",
        lambda: "homeport",
    )
    monkeypatch.setattr(
        ob,
        "read_close_chain",
        lambda as_of: {
            "panel": {"date": "2026-12-09", "coverage": 0.9},
            "pool": {"skipped": False, "applied": True},
            "parking_aligned": True,
        },
    )
    # Freeze the post-14:30 schedule; otherwise this test depends on wall-clock
    # time and fails before 14:30 when yesterday's panel is legitimately due.
    monkeypatch.setattr(
        ob,
        "_schedule",
        lambda today, sessions: {
            "panelDue": True,
            "poolDue": True,
            "parkingDue": True,
            "paperDue": True,
            "previousClose": ob._previous_close(today, sessions),
        },
    )
    book = ob.load_operator_book(
        today="2026-12-10",
        sessions=SESSIONS,
        paper_rows=_paper("2026-12-10"),
        choice_rows=CHOICE,
        adjustments=HOMEPORT,
        regime=REGIME,
    )
    assert book["orders"][0]["symbol"] == "ETF:511260"
    assert "面板" in book["idleReason"]
    assert "今日不动作" not in book["idleReason"]


def test_panel_from_another_day_keeps_the_exit() -> None:
    book = _book(
        "2026-12-10",
        chain={
            "panel": {"date": "2026-12-09", "coverage": 0.9},
            "pool": {"skipped": False, "applied": True},
            "parking_aligned": True,
        },
    )
    assert book["fresh"] is False
    assert book["orders"][0]["side"] == "SELL"
    assert book["executable"][0]["reasonCode"] == "parking_trail_exit"
    assert book["withheld"]["orders"] == []
    assert (
        book["idleReason"]
        == "链路未就绪：14:30 面板日期不是今日（面板 2026-12-09，收盘 2026-12-10）"
    )
    assert "今日不动作" not in book["idleReason"]
    assert book["health"]["panel1430"]["minCoverage"] == pytest.approx(0.2)


def test_intraday_previous_close_panel_keeps_the_next_open_sell() -> None:
    sessions = SESSIONS + ["2026-12-11"]
    book = ob.build_operator_book(
        today="2026-12-11",
        as_of="2026-12-11",
        sessions=sessions,
        paper_rows=_paper("2026-12-10"),
        choice_rows=CHOICE,
        adjustments=HOMEPORT,
        regime=REGIME,
        chain={
            "panel": {"date": "2026-12-10", "coverage": 0.8},
            "pool": {"skipped": False, "applied": False},
            "parking_aligned": False,
            "schedule": {
                "panelDue": False,
                "poolDue": False,
                "parkingDue": False,
                "paperDue": False,
                "previousClose": "2026-12-10",
            },
        },
    )
    assert book["fresh"] is True
    assert book["action"] == "pending"
    assert book["orders"][0]["deadline"] == "次日开盘卖出"
    assert book["executable"][0]["symbol"] == "ETF:511260"
    assert "今日不动作" not in (book["idleReason"] or "")
    assert "上一收盘日" in book["health"]["panel1430"]["detail"]
    assert book["context"]["judgmentBrief"] == "GET /v1/agent/judgment-brief"
    assert book["context"]["timeline"] == "homeport_m30"
    assert book["context"]["stops"]["trailPct"] == pytest.approx(8.0)


def test_stale_chain_withholds_a_buy_but_names_it() -> None:
    book = ob.build_operator_book(
        today="2026-12-10",
        as_of="2026-12-10",
        sessions=SESSIONS,
        paper_rows=_paper("2026-12-10"),
        choice_rows=CHOICE,
        adjustments=[
            {"symbol": "ETF:511260", "side": "BUY", "pct": 10, "px": 10, "reason": "闲置现金停车"}
        ],
        regime=REGIME,
        chain={
            "panel": {"date": "2026-12-09", "coverage": 0.9},
            "pool": {"skipped": False, "applied": True},
            "parking_aligned": True,
        },
    )
    assert book["fresh"] is False
    assert book["orders"][0]["side"] == "BUY"
    assert book["executable"] == []
    assert book["withheld"]["orders"][0]["symbol"] == "ETF:511260"
    assert book["withheld"]["reason"]
    assert "今日不动作" not in book["withheld"]["reason"]


def test_skipped_pool_run_keeps_the_exit() -> None:
    book = _book(
        "2026-12-10",
        chain={
            "panel": {"date": "2026-12-10", "coverage": 0.9},
            "pool": {"skipped": True, "applied": False},
            "parking_aligned": True,
        },
    )
    assert book["fresh"] is False
    assert book["orders"][0]["symbol"] == "ETF:511260"
    assert book["idleReason"] == "链路未就绪：自选池运行被跳过"
    assert book["health"]["pool"]["skipped"] is True


def test_operator_book_route_shape(monkeypatch: pytest.MonkeyPatch) -> None:
    payload = _book("2026-12-10")
    monkeypatch.setattr(
        "data_sync_service.api.v1_agent_routes.load_operator_book",
        lambda: payload,
    )
    resp = TestClient(app).get("/v1/agent/operator-book")
    assert resp.status_code == 200
    body = resp.json()
    assert set(body) >= {
        "ok",
        "book",
        "asOf",
        "fresh",
        "idleReason",
        "orders",
        "executable",
        "action",
        "context",
        "scoreboard",
        "nextReview",
        "health",
    }
    assert body["book"] == "homeport_m30"
    assert body["orders"][0]["symbol"] == "ETF:511260"
    assert body["health"]["panel1430"]["ok"] is True
    assert body["health"]["paperLog"]["date"] == "2026-12-10"
    assert body["scoreboard"]["regimeTarget"]["target"] == "starport"
    assert "side" not in body["scoreboard"]["regimeTarget"]


SCOREBOARD_SESSIONS = ["2026-12-15", "2026-12-16", "2026-12-17", "2026-12-18"]


def _scoreboard_book(paper_day: str, choice_day: str | None) -> dict[str, Any]:
    choice_rows = (
        []
        if choice_day is None
        else [
            {
                "date": choice_day,
                "live_nav": "1.050",
                "m30_follow_nav": "1.040",
                "two_state_nav": "0.990",
                "harbor_nav": "0.980",
                "h2a25_nav": "0.960",
            }
        ]
    )
    return ob.build_operator_book(
        today="2026-12-18",
        as_of="2026-12-18",
        sessions=SCOREBOARD_SESSIONS,
        paper_rows=_paper(paper_day),
        choice_rows=choice_rows,
        adjustments=HOMEPORT,
        regime=REGIME,
    )


def test_fresh_choice_paper_log_is_not_stale() -> None:
    book = _scoreboard_book("2026-12-18", "2026-12-18")
    assert book["fresh"] is True
    assert book["scoreboardAsOf"] == "2026-12-18"
    assert book["scoreboardStale"] is False
    assert book["scoreboard"]["asOf"] == "2026-12-18"
    assert book["scoreboard"]["stale"] is False
    assert book["scoreboard"]["live"]["date"] == "2026-12-18"
    assert book["scoreboard"]["harbor"]["date"] == "2026-12-18"
    assert book["health"]["scoreboard"]["ok"] is True
    assert book["health"]["scoreboard"]["stale"] is False
    assert book["health"]["warnings"] == []
    assert book["warnings"] == []


def test_stale_choice_paper_log_is_surfaced_even_when_book_fresh() -> None:
    book = _scoreboard_book("2026-12-18", "2026-12-09")
    assert book["fresh"] is True
    assert book["scoreboardAsOf"] == "2026-12-09"
    assert book["scoreboardStale"] is True
    assert book["scoreboard"]["asOf"] == "2026-12-09"
    assert book["scoreboard"]["stale"] is True
    assert book["scoreboard"]["live"]["date"] == "2026-12-09"
    assert book["scoreboard"]["harbor"]["date"] == "2026-12-09"
    assert book["health"]["scoreboard"]["ok"] is False
    assert book["health"]["scoreboard"]["stale"] is True
    assert book["health"]["scoreboard"]["date"] == "2026-12-09"
    assert book["health"]["scoreboard"]["expectedDate"] == "2026-12-18"
    assert book["health"]["paperLog"]["ok"] is True
    assert any("choice_paper_log" in w and "落后" in w for w in book["health"]["warnings"])
    assert any("choice_paper_log" in w for w in book["warnings"])


def test_missing_choice_paper_log_is_marked_stale() -> None:
    book = _scoreboard_book("2026-12-18", None)
    assert book["scoreboardAsOf"] is None
    assert book["scoreboardStale"] is True
    assert book["scoreboard"]["asOf"] is None
    assert book["scoreboard"]["stale"] is True
    assert book["health"]["scoreboard"]["ok"] is False
    assert book["health"]["scoreboard"]["stale"] is True


def test_stale_automated_paper_ledger_warns_without_blocking_fresh() -> None:
    book = _book(
        "2026-12-10",
        chain={
            "panel": {"date": "2026-12-10", "coverage": 1.0},
            "pool": {"skipped": False, "applied": True},
            "parking_aligned": True,
            "paper_ledger": {"date": "2026-12-04", "ledgerDate": "2026-12-04"},
        },
    )
    assert book["fresh"] is True
    assert book["health"]["paperLedger"]["ok"] is False
    assert book["health"]["paperLedger"]["stale"] is True
    assert book["health"]["paperLedger"]["date"] == "2026-12-04"
    assert any("paper_trades" in w and "落后" in w for w in book["health"]["warnings"])
    assert any("paper_trades" in w for w in book["warnings"])


def test_fresh_automated_paper_ledger_is_ok_with_no_warning() -> None:
    book = _book(
        "2026-12-10",
        chain={
            "panel": {"date": "2026-12-10", "coverage": 1.0},
            "pool": {"skipped": False, "applied": True},
            "parking_aligned": True,
            "paper_ledger": {"date": "2026-12-10"},
        },
    )
    assert book["fresh"] is True
    assert book["health"]["paperLedger"]["ok"] is True
    assert book["health"]["paperLedger"]["stale"] is False
    assert book["health"]["warnings"] == []
    assert book["warnings"] == []


def test_missing_or_empty_paper_ledger_is_skipped_gracefully() -> None:
    missing = _book("2026-12-10")
    assert missing["fresh"] is True
    assert missing["health"]["paperLedger"]["ok"] is True
    assert missing["health"]["paperLedger"]["skipped"] is True
    assert missing["health"]["warnings"] == []

    empty = _book(
        "2026-12-10",
        chain={
            "panel": {"date": "2026-12-10", "coverage": 1.0},
            "pool": {"skipped": False, "applied": True},
            "parking_aligned": True,
            "paper_ledger": None,
        },
    )
    assert empty["fresh"] is True
    assert empty["health"]["paperLedger"]["ok"] is True
    assert empty["health"]["warnings"] == []


def test_paper_ledger_snapshot_takes_latest_of_activity_and_job(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(ob, "_paper_trades_activity_date", lambda: "2026-12-09")
    monkeypatch.setattr(ob, "_paper_update_job_date", lambda: "2026-12-10")
    assert ob._paper_ledger_snapshot() == {
        "date": "2026-12-10",
        "ledgerDate": "2026-12-09",
        "jobDate": "2026-12-10",
    }


def test_m30_defend_mode_harbor_and_b3_carry_pct_px_lots() -> None:
    from data_sync_service.service.daily_adjust import _sleeve_lines

    _, harbor = _sleeve_lines(
        {
            "action": "BUY",
            "symbol": "ETF:513350",
            "message": "闲置现金停车",
            "idlePct": 30,
            "parkPct": 30,
            "executeHint": "次日开盘买入",
            "pick": {"symbol": "ETF:513350", "close": 1.5},
        }
    )
    assert harbor[0]["leg"] == "harbor_parking"
    assert harbor[0]["pct"] == pytest.approx(30)
    assert harbor[0]["px"] == pytest.approx(1.5)

    health = {
        "regime": "Weak",
        "panicCooldown": {"active": True},
        "circuitBlocked": True,
        "holdings": [],
        "s3Candidates": [{"symbol": "CN:600519", "name": "贵州茅台"}],
    }
    b3 = {
        "ok": True,
        "universe": [{"symbol": "510300.SH", "px": 4.0, "deltaPct": 8.0}],
        "trades": [{"symbol": "510300.SH", "side": "BUY", "deltaPct": 8.0}],
    }
    rows = mb.live_m30_adjustments(
        "2026-12-10",
        harbor=harbor,
        health=health,
        b3=b3,
        prices={},
    )
    orders = ob.orders_from_adjustments(rows, capital=100_000)
    assert all(o["side"] == "BUY" for o in orders)
    assert not any(o.get("leg") == "s3_stock" for o in orders)
    by_symbol = {o["symbol"]: o for o in orders}
    park = by_symbol["ETF:513350"]
    assert park["leg"] == "harbor_parking"
    assert park["pct"] == pytest.approx(30)
    assert park["px"] == pytest.approx(1.5)
    assert park["lots"] == 20_000
    bond = by_symbol["ETF:510300"]
    assert bond["leg"] == "b3_bond"
    assert bond["pct"] == pytest.approx(2.4)
    assert bond["px"] == pytest.approx(4.0)
    assert bond["lots"] == 600


def test_s3_exit_and_candidate_entry_become_stock_leg_orders() -> None:
    health = {
        "regime": "Strong",
        "panicCooldown": {"active": False},
        "circuitBlocked": False,
        "holdings": [
            {
                "symbol": "CN:300628",
                "positionPct": 8.0,
                "lastClose": 40.0,
                "action": "EXIT",
                "reason": "trailing_stop（峰值回撤9.0%）",
            },
            {
                "symbol": "CN:600519",
                "positionPct": 7.0,
                "lastClose": 1500.0,
                "action": "HOLD",
            },
        ],
        "s3Candidates": [{"symbol": "CN:600111", "ts_code": "600111.SH", "name": "北方稀土"}],
    }
    rows = mb.live_m30_adjustments(
        "2026-12-10",
        harbor=[],
        health=health,
        b3={"ok": True, "universe": [], "trades": []},
        prices={"300628.SZ": 20.0, "600111.SH": 10.0},
    )
    orders = ob.orders_from_adjustments(rows, capital=100_000)
    assert [o["side"] for o in orders] == ["SELL", "BUY"]
    sell, buy = orders
    assert sell["symbol"] == "CN:300628"
    assert sell["leg"] == "s3_stock"
    assert sell["pct"] == pytest.approx(8.0)
    assert sell["px"] == pytest.approx(20.0)
    assert sell["lots"] == 400
    assert sell["reasonCode"] == "s3_exit"
    assert buy["symbol"] == "CN:600111"
    assert buy["leg"] == "s3_stock"
    assert buy["pct"] == pytest.approx(7.0)
    assert buy["px"] == pytest.approx(10.0)
    assert buy["lots"] == 700
    assert buy["reasonCode"] == "s3_entry"


def test_b3_rebalance_scales_leg_pct_and_suppresses_dust() -> None:
    b3 = {
        "ok": True,
        "universe": [
            {"symbol": "510300.SH", "px": 4.0, "deltaPct": 10.0},
            {"symbol": "510500.SH", "px": 5.0, "deltaPct": 1.0},
        ],
        "trades": [
            {"symbol": "510300.SH", "side": "BUY", "deltaPct": 10.0},
            {"symbol": "510500.SH", "side": "BUY", "deltaPct": 1.0},
        ],
    }
    rows = mb.b3_adjustments(b3)
    assert len(rows) == 1
    assert rows[0]["symbol"] == "ETF:510300"
    assert rows[0]["side"] == "BUY"
    assert rows[0]["leg"] == "b3_bond"
    assert rows[0]["pct"] == pytest.approx(3.0)
    assert rows[0]["px"] == pytest.approx(4.0)
    assert rows[0]["reasonCode"] == "b3_rebalance"
    orders = ob.orders_from_adjustments(rows, capital=100_000)
    assert orders[0]["lots"] == 700


def test_orders_from_adjustments_copies_leg_and_keeps_legacy_shape() -> None:
    with_leg = ob.orders_from_adjustments(
        [
            {
                "symbol": "CN:600519",
                "side": "BUY",
                "pct": 7,
                "px": 10,
                "leg": "s3_stock",
                "reasonCode": "s3_entry",
            }
        ],
        capital=100_000,
    )
    assert with_leg[0]["leg"] == "s3_stock"
    assert with_leg[0]["px"] == pytest.approx(10.0)
    assert with_leg[0]["lots"] == 700
    legacy = ob.orders_from_adjustments(
        [{"symbol": "ETF:511260", "side": "SELL", "px": 135.9}], capital=100_000
    )
    assert "leg" not in legacy[0]
    assert "px" not in legacy[0]


def test_load_operator_book_uses_resolved_capital_for_lots(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "data_sync_service.api.settings_routes.selected_strategy_mode",
        lambda: "homeport",
    )
    monkeypatch.setattr(
        "data_sync_service.api.portfolio_routes.resolve_total_assets",
        lambda explicit: (100_000.0, "env"),
    )
    harbor = [
        {
            "symbol": "ETF:513350",
            "side": "BUY",
            "pct": 30,
            "px": 2.0,
            "leg": "harbor_parking",
            "reason": "闲置现金停车",
            "executeHint": "次日开盘买入",
        }
    ]

    def _compose(mode: str, **kwargs: Any) -> dict[str, Any]:
        return {"adjustments": harbor}

    monkeypatch.setattr("data_sync_service.service.daily_adjust.compose_daily_adjust", _compose)
    monkeypatch.setattr(
        "data_sync_service.service.m30_book.live_m30_adjustments",
        lambda day, **kwargs: kwargs.get("harbor") or [],
    )
    book = ob.load_operator_book(
        today="2026-12-10",
        sessions=SESSIONS,
        paper_rows=_paper("2026-12-10"),
        choice_rows=CHOICE,
        regime=REGIME,
        chain={
            "panel": {"date": "2026-12-10", "coverage": 1.0},
            "pool": {"skipped": False, "applied": True},
            "parking_aligned": True,
        },
    )
    assert book["orders"][0]["lots"] == 15_000
    assert book["orders"][0]["leg"] == "harbor_parking"
