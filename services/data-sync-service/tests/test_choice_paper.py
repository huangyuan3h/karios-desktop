"""OPT-248: a rejected oil follow splits live from m30_follow and does not duplicate the day."""

from __future__ import annotations

from typing import Any

import pytest
from fastapi.testclient import TestClient

from data_sync_service.main import app
from data_sync_service.service.agent_daily_confirm import confirm_operator_book
from data_sync_service.service.choice_paper import read_choice_log

PAPER = [
    {
        "date": "2026-12-10",
        "ret": "-0.01",
        "nav": "0.951",
        "h2a25_ret": "-0.02",
        "h2a25_nav": "0.925",
    }
]


def _record(store: dict[str, dict[str, Any]]):
    def record(**kwargs: Any) -> dict[str, Any]:
        store[kwargs["trade_date"]] = kwargs
        return {"ok": True, "mode": kwargs["mode"], "item": {"id": len(store)}}

    return record


def test_rejecting_oil_splits_live_from_follow_and_copies_paper(tmp_path) -> None:
    path = tmp_path / "choice_paper_log.csv"
    store: dict[str, dict[str, Any]] = {}
    first = confirm_operator_book(
        trade_date="2026-12-10",
        decision="rejected",
        note="不跟原油 ETF:99OIL",
        decision_lines=[{"symbol": "ETF:99BOND", "side": "HOLD"}],
        choice_path=path,
        paper_rows=PAPER,
        live_ret=0.001,
        follow_ret=-0.02,
        record=_record(store),
    )
    assert first["book"] == "homeport_m30"
    assert first["choice"]["liveNav"] == pytest.approx(1.001)
    assert first["choice"]["followM30Nav"] == pytest.approx(0.98)
    assert first["choice"]["liveNav"] != pytest.approx(first["choice"]["followM30Nav"])
    assert first["choice"]["twoStateNav"] == pytest.approx(0.951)
    assert first["choice"]["h2a25Nav"] == pytest.approx(0.925)
    assert store["2026-12-10"]["mode"] == "homeport"

    second = confirm_operator_book(
        trade_date="2026-12-10",
        decision="rejected",
        note="不跟原油 ETF:99OIL",
        choice_path=path,
        paper_rows=PAPER,
        live_ret=0.001,
        follow_ret=-0.02,
        record=_record(store),
    )
    assert second["choice"]["liveNav"] == pytest.approx(1.001)
    rows = read_choice_log(path)
    assert len(rows) == 1
    assert len(store) == 1
    assert "不跟原油" in rows[0]["note"]


def test_confirm_does_not_write_settings(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    writes: list[Any] = []
    monkeypatch.setattr(
        "data_sync_service.db.app_settings.set_setting",
        lambda *args, **kwargs: writes.append(args),
    )
    confirm_operator_book(
        trade_date="2026-12-10",
        decision="rejected",
        note="不跟原油",
        choice_path=tmp_path / "choice.csv",
        paper_rows=PAPER,
        live_ret=0.0,
        follow_ret=-0.01,
        record=lambda **kwargs: {"ok": True, "mode": "homeport"},
    )
    assert writes == []


def test_confirmed_without_a_live_return_follows_m30(tmp_path) -> None:
    out = confirm_operator_book(
        trade_date="2026-12-10",
        decision="confirmed",
        choice_path=tmp_path / "choice.csv",
        paper_rows=PAPER,
        follow_ret=-0.02,
        record=lambda **kwargs: {"ok": True, "mode": kwargs["mode"]},
    )
    assert out["choice"]["liveNav"] == pytest.approx(out["choice"]["followM30Nav"])
    assert out["choice"]["twoStateNav"] == pytest.approx(0.951)


def test_unclosed_session_and_missing_rate_are_zero(tmp_path) -> None:
    path = tmp_path / "choice.csv"
    closed = confirm_operator_book(
        trade_date="2026-12-10",
        decision="confirmed",
        choice_path=path,
        paper_rows=PAPER,
        live_ret=0.05,
        follow_ret=0.05,
        session_closed=False,
        record=lambda **kwargs: {"ok": True},
    )
    assert closed["choice"]["liveNav"] == pytest.approx(1.0)
    assert "未收盘" in closed["choice"]["note"]

    missing = confirm_operator_book(
        trade_date="2026-12-10",
        decision="confirmed",
        choice_path=path,
        paper_rows=PAPER,
        live_ret=0.05,
        follow_ret=0.05,
        rate_known=False,
        record=lambda **kwargs: {"ok": True},
    )
    assert missing["choice"]["followM30Nav"] == pytest.approx(1.0)
    assert "缺利率" in missing["choice"]["note"]
    assert len(read_choice_log(path)) == 1


def test_confirm_route_uses_a_temp_log(monkeypatch: pytest.MonkeyPatch, tmp_path) -> None:
    choice = tmp_path / "choice_paper_log.csv"
    paper = tmp_path / "paper_log.csv"
    paper.write_text(
        "date,ret,nav,h2a25_ret,h2a25_nav\n2026-12-10,-0.01,0.951,-0.02,0.925\n",
        encoding="utf-8",
    )
    monkeypatch.setattr("data_sync_service.service.operator_book.CHOICE_LOG", choice)
    monkeypatch.setattr("data_sync_service.service.operator_book.PAPER_LOG", paper)
    monkeypatch.setattr(
        "data_sync_service.service.agent_daily_confirm.record_daily_confirm",
        lambda **kwargs: {"ok": True, "mode": kwargs["mode"]},
    )
    monkeypatch.setattr(
        "data_sync_service.db.app_settings.set_setting",
        lambda *args, **kwargs: (_ for _ in ()).throw(AssertionError("settings write")),
    )
    client = TestClient(app)
    body = {
        "tradeDate": "2026-12-10",
        "decision": "rejected",
        "note": "不跟原油 ETF:99OIL",
        "liveRet": 0.001,
        "followRet": -0.02,
    }
    first = client.post("/v1/agent/operator-book/confirm", json=body)
    second = client.post("/v1/agent/operator-book/confirm", json=body)
    assert first.status_code == 200
    assert second.status_code == 200
    payload = second.json()
    assert payload["book"] == "homeport_m30"
    assert payload["choice"]["twoStateNav"] == pytest.approx(0.951)
    assert payload["choice"]["liveNav"] != pytest.approx(payload["choice"]["followM30Nav"])
    assert len(read_choice_log(choice)) == 1
    bad = client.post(
        "/v1/agent/operator-book/confirm",
        json={"tradeDate": "2026-12-10", "decision": "maybe"},
    )
    assert bad.status_code == 422
