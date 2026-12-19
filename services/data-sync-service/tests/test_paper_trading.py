"""OPT-049 tests: paper_trades db CRUD + service intake/update/stats + /v1 API.

DB-touching tests are marked ``@pytest.mark.requires_postgres`` and will be
skipped when no Postgres is reachable. Service-level tests mock the DB layer
and the upstream journal / daily table so they run everywhere.
"""

from __future__ import annotations

from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient  # type: ignore[import-not-found]

from data_sync_service.main import app  # type: ignore[import-not-found]

client = TestClient(app)


@pytest.fixture(autouse=True)
def _reset_settings_cache() -> None:
    from data_sync_service import config

    config.get_settings.cache_clear()
    yield
    config.get_settings.cache_clear()


# ---------------------------------------------------------------------------
# Fixtures: pure-data dicts returned by the mocked DB layer.
# ---------------------------------------------------------------------------


_OPEN_ROW = {
    "id": "row-1",
    "symbol": "CN:000001",
    "entryDate": "2026-08-01",
    "side": "BUY",
    "entryPrice": 12.0,
    "scoreAtEntry": 88.0,
    "whyAtEntry": "MAINLINE_OK",
    "sleevePct": 5.0,
    "status": "open",
    "closeDate": None,
    "closePrice": None,
    "pnlPct": None,
    "grossPnlPct": None,
    "costsPct": None,
    "holdingDays": None,
    "closeReason": None,
    "source": "TV",
    "market": "CN",
    "createdAt": "2026-08-01T09:40:00+00:00",
    "updatedAt": "2026-08-01T09:40:00+00:00",
}

_CLOSED_ROW = {
    **_OPEN_ROW,
    "id": "row-2",
    "status": "closed",
    "closeDate": "2026-08-04",
    "closePrice": 12.6,
    "pnlPct": 4.7,
    "grossPnlPct": 5.0,
    "costsPct": 0.3,
    "holdingDays": 3,
    "closeReason": "max_hold",
}

_HK_ROW = {
    **_OPEN_ROW,
    "id": "row-3",
    "symbol": "HK:00700",
    "entryDate": "2026-08-02",
    "entryPrice": 480.0,
    "market": "HK",
}


# ---------------------------------------------------------------------------
# /v1/paper-trades list
# ---------------------------------------------------------------------------


def test_paper_trades_list_shape() -> None:
    with patch(
        "data_sync_service.api.v1_business_routes.pt_db.list_paper_trades",
        return_value=[_OPEN_ROW, _CLOSED_ROW, _HK_ROW],
    ):
        body = client.get("/v1/paper-trades").json()
    assert set(body.keys()) == {"asOfDate", "count", "items"}
    assert body["count"] == 3
    assert len(body["items"]) == 3
    first = body["items"][0]
    assert set(first.keys()) >= {
        "id",
        "symbol",
        "entryDate",
        "side",
        "entryPrice",
        "scoreAtEntry",
        "whyAtEntry",
        "status",
        "closeDate",
        "closePrice",
        "pnlPct",
        "grossPnlPct",
        "costsPct",
        "holdingDays",
        "closeReason",
        "market",
    }
    assert first["market"] == "CN"


def test_paper_trades_list_includes_market_field() -> None:
    with patch(
        "data_sync_service.api.v1_business_routes.pt_db.list_paper_trades",
        return_value=[_HK_ROW],
    ):
        body = client.get("/v1/paper-trades").json()
    assert body["items"][0]["market"] == "HK"


def test_paper_trades_list_passes_filters() -> None:
    with patch(
        "data_sync_service.api.v1_business_routes.pt_db.list_paper_trades",
        return_value=[_OPEN_ROW],
    ) as mock:
        resp = client.get("/v1/paper-trades?status=open&since=2026-08-01&limit=10&market=CN")
    assert resp.status_code == 200
    assert mock.call_args.kwargs == {
        "status": "open",
        "since": "2026-08-01",
        "limit": 10,
        "market": "CN",
    }


def test_paper_trades_list_rejects_bad_status() -> None:
    resp = client.get("/v1/paper-trades?status=banana")
    assert resp.status_code == 422


def test_paper_trades_list_rejects_bad_market() -> None:
    with patch(
        "data_sync_service.api.v1_business_routes.pt_db.list_paper_trades",
        side_effect=ValueError("market must be one of ('CN', 'HK')"),
    ):
        resp = client.get("/v1/paper-trades?market=US")
    assert resp.status_code == 422


def test_paper_trades_list_caps_limit() -> None:
    resp = client.get("/v1/paper-trades?limit=9999")
    assert resp.status_code == 422


# ---------------------------------------------------------------------------
# /v1/paper-trades/stats
# ---------------------------------------------------------------------------


def test_paper_trades_stats_shape() -> None:
    with patch(
        "data_sync_service.api.v1_business_routes.pt_compute_stats",
        return_value={
            "since": "2026-08-01",
            "closedCount": 10,
            "winningCount": 7,
            "winRate": 0.7,
            "avgPnlPct": 1.23,
            "byMarket": {
                "CN": {"closedCount": 8, "winningCount": 6, "winRate": 0.75, "avgPnlPct": 1.5},
                "HK": {"closedCount": 2, "winningCount": 1, "winRate": 0.5, "avgPnlPct": 0.1},
            },
        },
    ):
        body = client.get("/v1/paper-trades/stats?since=2026-08-01").json()
    assert set(body.keys()) == {
        "since",
        "closedCount",
        "winningCount",
        "winRate",
        "avgPnlPct",
        "byMarket",
    }
    assert body["closedCount"] == 10
    assert body["winRate"] == 0.7
    assert body["byMarket"]["HK"]["winRate"] == 0.5


def test_paper_trades_stats_passes_market_filter() -> None:
    with patch(
        "data_sync_service.api.v1_business_routes.pt_compute_stats",
        return_value={
            "since": "2026-08-01",
            "closedCount": 2,
            "winningCount": 1,
            "winRate": 0.5,
            "avgPnlPct": 0.1,
            "byMarket": {
                "HK": {"closedCount": 2, "winningCount": 1, "winRate": 0.5, "avgPnlPct": 0.1},
            },
        },
    ) as mock:
        body = client.get("/v1/paper-trades/stats?since=2026-08-01&market=HK").json()
    assert mock.call_args.kwargs == {"since_iso": "2026-08-01", "market": "HK"}
    assert body["closedCount"] == 2
    assert body["byMarket"]["HK"]["winRate"] == 0.5


def test_paper_trades_stats_handles_empty_window() -> None:
    with patch(
        "data_sync_service.api.v1_business_routes.pt_compute_stats",
        return_value={
            "since": "2026-08-01",
            "closedCount": 0,
            "winningCount": 0,
            "winRate": None,
            "avgPnlPct": None,
            "byMarket": {},
        },
    ):
        body = client.get("/v1/paper-trades/stats?since=2026-08-01").json()
    assert body["winRate"] is None
    assert body["avgPnlPct"] is None
    assert body["byMarket"] == {}


def test_paper_trades_stats_requires_since() -> None:
    resp = client.get("/v1/paper-trades/stats")
    assert resp.status_code == 422


# ---------------------------------------------------------------------------
# Service: run_intake idempotency + filters
# ---------------------------------------------------------------------------


def test_run_intake_filters_out_of_scope_symbols() -> None:
    """An ETF decision journal change must be skipped, not inserted."""
    fake_journal = [
        {
            "symbol": "HK:00700",
            "field": "action",
            "newValue": "BUY",
            "why": "MAINLINE_OK",
            "score": 80,
            "sleevePct": 5.0,
        },
        {
            "symbol": "ETF:510300",
            "field": "action",
            "newValue": "BUY",
            "why": "MAINLINE_OK",
            "score": 80,
            "sleevePct": 5.0,
        },
    ]
    with (
        patch(
            "data_sync_service.service.paper_trading.ej_db.list_changes",
            return_value=fake_journal,
        ),
        patch(
            "data_sync_service.db.watchlist_automation.list_registry",
            return_value=[],
        ),
        patch(
            "data_sync_service.service.paper_trading.fetch_last_ohlcv_batch",
            return_value={"00700.HK": [("2026-08-01", 480.0, 481.0, 479.0, 480.0, 10000)]},
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.resolve_next_open_fill",
            side_effect=lambda ts, day, signal_close=None: {
                "entry_date": "2026-08-04",
                "entry_price": float(signal_close or 0),
                "pending_open_fill": True,
                "signal_snapshot": {
                    "entryMode": "next_open",
                    "signalDate": day,
                    "pendingOpenFill": True,
                },
            },
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.insert_paper_trade",
            return_value={"id": "x"},
        ) as mock_insert,
    ):
        from data_sync_service.service.paper_trading import run_intake

        summary = run_intake(trade_date="2026-08-01")
    # ETF is out of scope (skipped with 'out-of-scope'); HK is now accepted
    # (v0.2) and inserted with market='HK'.
    assert summary["candidates"] == 1
    assert summary["inserted"] == 1
    assert summary["skipped"] == 1
    assert summary["skippedReasons"].get("out-of-scope") == 1
    mock_insert.assert_called_once()
    assert mock_insert.call_args.kwargs["market"] == "HK"


def test_run_intake_skips_already_positioned_symbols() -> None:
    """If the user has already taken a real position, we don't paper-trade
    on top of it — that would double-count."""
    fake_journal = [
        {
            "symbol": "CN:000001",
            "field": "action",
            "newValue": "BUY",
            "why": "MAINLINE_OK",
            "score": 80,
            "sleevePct": 5.0,
        },
    ]
    fake_registry = [
        {"symbol": "CN:000001", "positionPct": 8.5},
    ]
    with (
        patch(
            "data_sync_service.service.paper_trading.ej_db.list_changes",
            return_value=fake_journal,
        ),
        patch(
            "data_sync_service.db.watchlist_automation.list_registry",
            return_value=fake_registry,
        ),
        patch(
            "data_sync_service.service.paper_trading.fetch_last_ohlcv_batch",
            return_value={"000001.SZ": [("2026-08-01", 12.0, 12.0, 11.9, 12.0, 1000)]},
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.insert_paper_trade",
            return_value={"id": "x"},
        ) as mock_insert,
    ):
        from data_sync_service.service.paper_trading import run_intake

        summary = run_intake(trade_date="2026-08-01")
    assert summary["candidates"] == 0
    mock_insert.assert_not_called()


def test_run_intake_inserts_only_unfollowed() -> None:
    fake_journal = [
        {
            "symbol": "CN:000001",
            "field": "action",
            "newValue": "BUY",
            "why": "MAINLINE_OK",
            "score": 80,
            "sleevePct": 5.0,
        },
        {
            "symbol": "CN:600519",
            "field": "action",
            "newValue": "BUY",
            "why": "MAINLINE_OK",
            "score": 70,
            "sleevePct": 5.0,
        },
    ]
    fake_registry = [
        {"symbol": "CN:000001", "positionPct": 8.5},  # already followed
        {"symbol": "CN:600519", "positionPct": None},  # NOT followed
    ]
    with (
        patch(
            "data_sync_service.service.paper_trading.ej_db.list_changes",
            return_value=fake_journal,
        ),
        patch(
            "data_sync_service.db.watchlist_automation.list_registry",
            return_value=fake_registry,
        ),
        patch(
            "data_sync_service.service.paper_trading.fetch_last_ohlcv_batch",
            return_value={
                "000001.SZ": [("2026-08-01", 12.0, 12.0, 11.9, 12.0, 1000)],
                "600519.SH": [("2026-08-01", 1700.0, 1700.0, 1699.0, 1700.0, 100)],
            },
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.resolve_next_open_fill",
            side_effect=lambda ts, day, signal_close=None: {
                "entry_date": "2026-08-04",
                "entry_price": float(signal_close or 0),
                "pending_open_fill": True,
                "signal_snapshot": {
                    "entryMode": "next_open",
                    "signalDate": day,
                    "pendingOpenFill": True,
                },
            },
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.insert_paper_trade",
            return_value={"id": "x"},
        ) as mock_insert,
    ):
        from data_sync_service.service.paper_trading import run_intake

        summary = run_intake(trade_date="2026-08-01")
    assert summary["candidates"] == 1  # only 600519 is unfollowed
    assert summary["inserted"] == 1
    # Insert was called with 600519, not 000001.
    assert mock_insert.call_args.kwargs["symbol"] == "CN:600519"
    assert mock_insert.call_args.kwargs["entry_price"] == 1700.0
    assert mock_insert.call_args.kwargs["entry_date"] == "2026-08-04"
    assert mock_insert.call_args.kwargs["signal_snapshot"]["entryMode"] == "next_open"


def test_run_intake_treats_idempotent_insert_as_skip() -> None:
    """If pt_db.insert_paper_trade returns None, the (symbol, date, side)
    row already exists — count it as skipped, not inserted."""
    fake_journal = [
        {
            "symbol": "CN:600519",
            "field": "action",
            "newValue": "BUY",
            "why": "MAINLINE_OK",
            "score": 70,
            "sleevePct": 5.0,
        },
    ]
    with (
        patch(
            "data_sync_service.service.paper_trading.ej_db.list_changes",
            return_value=fake_journal,
        ),
        patch(
            "data_sync_service.db.watchlist_automation.list_registry",
            return_value=[],
        ),
        patch(
            "data_sync_service.service.paper_trading.fetch_last_ohlcv_batch",
            return_value={"600519.SH": [("2026-08-01", 1700.0, 1700.0, 1699.0, 1700.0, 100)]},
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.resolve_next_open_fill",
            side_effect=lambda ts, day, signal_close=None: {
                "entry_date": "2026-08-04",
                "entry_price": float(signal_close or 0),
                "pending_open_fill": True,
                "signal_snapshot": {
                    "entryMode": "next_open",
                    "signalDate": day,
                    "pendingOpenFill": True,
                },
            },
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.insert_paper_trade",
            return_value=None,  # already exists
        ),
    ):
        from data_sync_service.service.paper_trading import run_intake

        summary = run_intake(trade_date="2026-08-01")
    assert summary["inserted"] == 0
    assert summary["skipped"] == 1
    assert summary["skippedReasons"].get("duplicate") == 1


# ---------------------------------------------------------------------------
# Service: run_update close conditions
# ---------------------------------------------------------------------------


def _patched_run_update(open_rows, bars_by_ts, today_iso="2026-08-06", registry=None, score=99.0):
    if registry is None:
        registry = [{"symbol": t.get("symbol") or ""} for t in open_rows]
    return (
        patch(
            "data_sync_service.service.paper_trading.pt_db.get_open_paper_trades",
            return_value=open_rows,
        ),
        patch(
            "data_sync_service.service.paper_trading.fetch_last_ohlcv_batch",
            return_value=bars_by_ts,
        ),
        patch(
            "data_sync_service.db.watchlist_automation.list_registry",
            return_value=registry,
        ),
        patch(
            "data_sync_service.service.paper_trading.wa_db.fetch_latest_score_since",
            return_value=score,
        ),
    )


def test_run_update_closes_on_stop_loss() -> None:
    """pnl_pct <= -5% must close with reason 'stop_hit'."""
    open_rows = [{**_OPEN_ROW, "entryPrice": 10.0, "entryDate": "2026-08-01"}]
    bars = {"000001.SZ": [("2026-08-06", 9.4, 9.4, 9.3, 9.4, 1000)]}  # -6% drawdown
    p1, p2, p3, p4 = _patched_run_update(open_rows, bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.close_paper_trade",
            return_value={**_OPEN_ROW, "status": "closed", "close_reason": "stop_hit"},
        ) as mock_close,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"
        ) as mock_update,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["closed"] == 1
    assert summary["closeReasons"].get("stop_hit") == 1
    assert mock_close.call_args.kwargs["close_reason"] == "stop_hit"
    mock_update.assert_not_called()


def test_run_update_closes_on_max_hold(monkeypatch) -> None:
    """holding_days >= MAX_HOLD_DAYS must close with reason 'max_hold'."""
    import data_sync_service.db.paper_trading as pt_db_mod

    monkeypatch.setattr(pt_db_mod, "MAX_HOLD_DAYS", 5)
    # 5 SSE trading days: 07-31, 08-03, 08-04, 08-05, 08-06 (entry 07-30).
    open_rows = [{**_OPEN_ROW, "entryPrice": 10.0, "entryDate": "2026-07-30"}]
    bars = {"000001.SZ": [("2026-08-06", 10.3, 10.3, 10.2, 10.3, 1000)]}  # +3% (no stop)
    p1, p2, p3, p4 = _patched_run_update(open_rows, bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.close_paper_trade",
            return_value={**_OPEN_ROW, "status": "closed", "close_reason": "max_hold"},
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"
        ) as mock_update,
    ):
        from data_sync_service.service.paper_trading import run_update

        # today is 5 days after entry → triggers max_hold.
        summary = run_update(today_iso="2026-08-06")
    assert summary["closed"] == 1
    assert summary["closeReasons"].get("max_hold") == 1
    mock_update.assert_not_called()


def test_run_update_updates_without_closing_when_within_bounds() -> None:
    """Day 2 with -2% drawdown: just update, no close."""
    open_rows = [{**_OPEN_ROW, "entryPrice": 10.0, "entryDate": "2026-08-04"}]
    bars = {"000001.SZ": [("2026-08-06", 9.8, 9.8, 9.7, 9.8, 1000)]}
    p1, p2, p3, p4 = _patched_run_update(open_rows, bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price",
            return_value={**_OPEN_ROW, "pnl_pct": -2.0, "holding_days": 2},
        ) as mock_update,
        patch("data_sync_service.service.paper_trading.pt_db.close_paper_trade") as mock_close,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["updated"] == 1
    assert summary["closed"] == 0
    mock_close.assert_not_called()
    # holding_days = 2, pnl_pct ≈ -2.0
    assert mock_update.call_args.kwargs["holding_days"] == 2
    assert abs(mock_update.call_args.kwargs["pnl_pct"] + 2.0) < 0.01


def test_run_update_skips_symbols_without_fresh_close() -> None:
    """If the daily table hasn't closed yet, skip without erroring."""
    open_rows = [{**_OPEN_ROW, "entryPrice": 10.0, "entryDate": "2026-08-04"}]
    bars: dict[str, list] = {}  # nothing
    p1, p2, p3, p4 = _patched_run_update(open_rows, bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"
        ) as mock_update,
        patch("data_sync_service.service.paper_trading.pt_db.close_paper_trade") as mock_close,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["scanned"] == 1
    assert summary["updated"] == 0
    assert summary["closed"] == 0
    mock_update.assert_not_called()
    mock_close.assert_not_called()


# ---------------------------------------------------------------------------
# Service: run_update v0.1 close conditions (target_hit / score_floor / pool_exit)
# ---------------------------------------------------------------------------


def test_run_update_closes_on_target_hit_even_with_max_hold(monkeypatch) -> None:
    """pnl_pct >= TARGET_PNL_PCT must close with 'target_hit' — and beat 'max_hold'."""
    import data_sync_service.db.paper_trading as pt_db_mod

    monkeypatch.setattr(pt_db_mod, "TARGET_PNL_PCT", 10.0)
    open_rows = [{**_OPEN_ROW, "entryPrice": 10.0, "entryDate": "2026-08-01"}]
    bars = {"000001.SZ": [("2026-08-06", 11.2, 11.2, 11.1, 11.2, 1000)]}  # +12%
    p1, p2, p3, p4 = _patched_run_update(open_rows, bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.close_paper_trade",
            return_value={**_OPEN_ROW, "status": "closed", "close_reason": "target_hit"},
        ) as mock_close,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"
        ) as mock_update,
    ):
        from data_sync_service.service.paper_trading import run_update

        # holding_days would be 5 (max_hold) but target beats it.
        summary = run_update(today_iso="2026-08-06")
    assert summary["closed"] == 1
    assert summary["closeReasons"].get("target_hit") == 1
    assert mock_close.call_args.kwargs["close_reason"] == "target_hit"
    mock_update.assert_not_called()


def test_run_update_stop_beats_target_on_high_volatility() -> None:
    """A -6% day must close as 'stop_hit', never 'target_hit'."""
    open_rows = [{**_OPEN_ROW, "entryPrice": 10.0, "entryDate": "2026-08-01"}]
    bars = {"000001.SZ": [("2026-08-06", 9.4, 9.4, 9.3, 9.4, 1000)]}  # -6%
    p1, p2, p3, p4 = _patched_run_update(open_rows, bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.close_paper_trade",
            return_value={**_OPEN_ROW, "status": "closed", "close_reason": "stop_hit"},
        ) as mock_close,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"
        ) as mock_update,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["closeReasons"].get("stop_hit") == 1
    assert mock_close.call_args.kwargs["close_reason"] == "stop_hit"
    mock_update.assert_not_called()


# ---------------------------------------------------------------------------
# Service: run_update v0.2 net-of-costs close semantics (OPT-062)
# ---------------------------------------------------------------------------


def test_run_update_stop_triggers_on_net_not_gross() -> None:
    """Gross -4.8% does NOT stop by itself, but net (-5.1% after CN 0.3%
    round-trip cost) DOES — stop/target conditions are net-of-costs (v0.2)."""
    open_rows = [{**_OPEN_ROW, "entryPrice": 10.0, "entryDate": "2026-08-04"}]
    bars = {"000001.SZ": [("2026-08-06", 9.52, 9.52, 9.5, 9.52, 1000)]}  # gross -4.8%
    p1, p2, p3, p4 = _patched_run_update(open_rows, bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.close_paper_trade",
            return_value={**_OPEN_ROW, "status": "closed", "close_reason": "stop_hit"},
        ) as mock_close,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"
        ) as mock_update,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["closed"] == 1
    assert summary["closeReasons"].get("stop_hit") == 1
    assert abs(mock_close.call_args.kwargs["pnl_pct"] - (-5.1)) < 0.05  # net
    assert abs(mock_close.call_args.kwargs["gross_pnl_pct"] - (-4.8)) < 0.05
    assert abs(mock_close.call_args.kwargs["costs_pct"] - 0.3279) < 0.01
    mock_update.assert_not_called()


def test_run_update_gross_within_bounds_net_within_bounds_stays_open() -> None:
    """Gross +0.5% / net +0.2% (CN) — no close, and open rows keep the
    GROSS pnl (costs land once at close time)."""
    open_rows = [{**_OPEN_ROW, "entryPrice": 10.0, "entryDate": "2026-08-04"}]
    bars = {"000001.SZ": [("2026-08-06", 10.05, 10.05, 10.0, 10.05, 1000)]}  # +0.5%
    p1, p2, p3, p4 = _patched_run_update(open_rows, bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price",
            return_value={**_OPEN_ROW, "pnl_pct": 0.5, "holding_days": 2},
        ) as mock_update,
        patch("data_sync_service.service.paper_trading.pt_db.close_paper_trade") as mock_close,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["updated"] == 1
    assert summary["closed"] == 0
    mock_close.assert_not_called()
    # Open rows show GROSS pnl until closed.
    assert abs(mock_update.call_args.kwargs["pnl_pct"] - 0.5) < 0.01


def test_run_update_hk_trade_uses_hk_cost_model() -> None:
    """A HK open trade resolves via its own market: cost model 0.9% round
    trip (OPT-154), close written with net/gross/costs split, score_floor fails open."""
    open_rows = [{**_HK_ROW, "entry_price": 480.0, "entryDate": "2026-08-04"}]
    bars = {"00700.HK": [("2026-08-06", 484.8, 485.0, 484.0, 484.8, 5000)]}  # +1%
    p1, p2, p3, p4 = _patched_run_update(open_rows, bars, score=None)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price",
            return_value={**_HK_ROW, "pnl_pct": 1.0, "holding_days": 2},
        ) as mock_update,
        patch("data_sync_service.service.paper_trading.pt_db.close_paper_trade") as mock_close,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["updated"] == 1
    assert summary["closed"] == 0
    assert abs(mock_update.call_args.kwargs["pnl_pct"] - 1.0) < 0.01  # gross on open
    mock_close.assert_not_called()


def test_run_update_hk_trade_closes_with_hk_costs() -> None:
    """HK -7% gross closes as stop_hit with 0.9% round-trip cost (OPT-154):
    net -7.9%, split written to the row."""
    open_rows = [{**_HK_ROW, "entry_price": 480.0, "entryDate": "2026-08-04"}]
    bars = {"00700.HK": [("2026-08-06", 446.4, 447.0, 445.0, 446.4, 5000)]}  # -7%
    p1, p2, p3, p4 = _patched_run_update(open_rows, bars, score=None)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.close_paper_trade",
            return_value={**_HK_ROW, "status": "closed", "close_reason": "stop_hit"},
        ) as mock_close,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"
        ) as mock_update,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["closed"] == 1
    assert summary["closeReasons"].get("stop_hit") == 1
    assert abs(mock_close.call_args.kwargs["gross_pnl_pct"] - (-7.0)) < 0.05
    assert abs(mock_close.call_args.kwargs["costs_pct"] - 0.9254) < 0.01
    assert abs(mock_close.call_args.kwargs["pnl_pct"] - (-7.9)) < 0.05
    mock_update.assert_not_called()


def test_run_update_closes_on_score_floor(monkeypatch) -> None:
    """Latest TrendOK score < SCORE_FLOOR must close with 'score_floor'."""
    import data_sync_service.db.paper_trading as pt_db_mod

    monkeypatch.setattr(pt_db_mod, "SCORE_FLOOR", 30.0)
    open_rows = [{**_OPEN_ROW, "entryPrice": 10.0, "entryDate": "2026-08-04"}]
    bars = {"000001.SZ": [("2026-08-06", 10.1, 10.1, 10.0, 10.1, 1000)]}  # +1%
    p1, p2, p3, p4 = _patched_run_update(open_rows, bars, score=18.0)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.close_paper_trade",
            return_value={**_OPEN_ROW, "status": "closed", "close_reason": "score_floor"},
        ) as mock_close,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"
        ) as mock_update,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["closed"] == 1
    assert summary["closeReasons"].get("score_floor") == 1
    assert mock_close.call_args.kwargs["close_reason"] == "score_floor"
    mock_update.assert_not_called()


def test_run_update_score_floor_fails_open_without_score_data() -> None:
    """Missing score data never closes a trade (fail-open)."""
    open_rows = [{**_OPEN_ROW, "entryPrice": 10.0, "entryDate": "2026-08-04"}]
    bars = {"000001.SZ": [("2026-08-06", 10.1, 10.1, 10.0, 10.1, 1000)]}
    p1, p2, p3, p4 = _patched_run_update(open_rows, bars, score=None)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price",
            return_value={**_OPEN_ROW, "pnl_pct": 1.0, "holding_days": 2},
        ),
        patch("data_sync_service.service.paper_trading.pt_db.close_paper_trade") as mock_close,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["updated"] == 1
    assert summary["closed"] == 0
    mock_close.assert_not_called()


def test_run_update_closes_on_pool_exit() -> None:
    """Symbol purged from the watchlist registry must close with 'pool_exit'."""
    open_rows = [{**_OPEN_ROW, "entryPrice": 10.0, "entryDate": "2026-08-04"}]
    bars = {"000001.SZ": [("2026-08-06", 10.1, 10.1, 10.0, 10.1, 1000)]}
    # Registry contains the symbol → not a pool exit... then without it → exit.
    p1, p2, p3, p4 = _patched_run_update(open_rows, bars, registry=[{"symbol": "CN:999999"}])
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.close_paper_trade",
            return_value={**_OPEN_ROW, "status": "closed", "close_reason": "pool_exit"},
        ) as mock_close,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"
        ) as mock_update,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["closed"] == 1
    assert summary["closeReasons"].get("pool_exit") == 1
    assert mock_close.call_args.kwargs["close_reason"] == "pool_exit"
    mock_update.assert_not_called()


def test_run_update_pool_exit_fails_open_when_registry_unreadable() -> None:
    """A registry read failure must never close a trade (fail-open)."""
    open_rows = [{**_OPEN_ROW, "entryPrice": 10.0, "entryDate": "2026-08-04"}]
    bars = {"000001.SZ": [("2026-08-06", 10.1, 10.1, 10.0, 10.1, 1000)]}
    p1, p2 = _patched_run_update(open_rows, bars)[:2]
    with (
        p1,
        p2,
        patch(
            "data_sync_service.db.watchlist_automation.list_registry",
            side_effect=RuntimeError("db down"),
        ),
        patch(
            "data_sync_service.service.paper_trading.wa_db.fetch_latest_score_since",
            return_value=90.0,
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price",
            return_value={**_OPEN_ROW, "pnl_pct": 1.0, "holding_days": 2},
        ),
        patch("data_sync_service.service.paper_trading.pt_db.close_paper_trade") as mock_close,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["updated"] == 1
    assert summary["closed"] == 0
    mock_close.assert_not_called()


# ---------------------------------------------------------------------------
# Service: compute_stats passthrough
# ---------------------------------------------------------------------------


def test_compute_stats_passes_since() -> None:
    with (
        patch(
            "data_sync_service.service.paper_trading.pt_db.count_since",
            return_value=(10, 7),
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.avg_pnl_pct_since",
            return_value=1.23,
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.count_by_market_since",
            return_value={
                "CN": {"closedCount": 8, "winningCount": 6, "winRate": 0.75, "avgPnlPct": 1.5},
                "HK": {"closedCount": 2, "winningCount": 1, "winRate": 0.5, "avgPnlPct": 0.1},
            },
        ),
    ):
        from data_sync_service.service.paper_trading import compute_stats

        out = compute_stats(since_iso="2026-08-01")
    assert out["closedCount"] == 10
    assert out["winningCount"] == 7
    assert out["winRate"] == 0.7
    assert out["avgPnlPct"] == 1.23
    assert out["byMarket"]["HK"]["winRate"] == 0.5


def test_compute_stats_narrows_to_market() -> None:
    by_market = {
        "CN": {"closedCount": 8, "winningCount": 6, "winRate": 0.75, "avgPnlPct": 1.5},
        "HK": {"closedCount": 2, "winningCount": 1, "winRate": 0.5, "avgPnlPct": 0.1},
    }
    with (
        patch(
            "data_sync_service.service.paper_trading.pt_db.count_since",
            return_value=(10, 7),
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.avg_pnl_pct_since",
            return_value=1.23,
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.count_by_market_since",
            return_value=by_market,
        ),
    ):
        from data_sync_service.service.paper_trading import compute_stats

        out = compute_stats(since_iso="2026-08-01", market="HK")
    assert out["closedCount"] == 2
    assert out["winningCount"] == 1
    assert out["winRate"] == 0.5
    assert out["avgPnlPct"] == 0.1
    # Headline narrowing never mutates the full byMarket breakdown.
    assert out["byMarket"] == by_market


def test_compute_stats_market_with_no_trades_is_empty() -> None:
    with (
        patch(
            "data_sync_service.service.paper_trading.pt_db.count_since",
            return_value=(10, 7),
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.avg_pnl_pct_since",
            return_value=1.23,
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.count_by_market_since",
            return_value={
                "CN": {"closedCount": 10, "winningCount": 7, "winRate": 0.7, "avgPnlPct": 1.23}
            },
        ),
    ):
        from data_sync_service.service.paper_trading import compute_stats

        out = compute_stats(since_iso="2026-08-01", market="HK")
    assert out["closedCount"] == 0
    assert out["winRate"] is None
    assert out["avgPnlPct"] is None


def test_compute_stats_handles_empty() -> None:
    with (
        patch(
            "data_sync_service.service.paper_trading.pt_db.count_since",
            return_value=(0, 0),
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.avg_pnl_pct_since",
            return_value=None,
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.count_by_market_since",
            return_value={},
        ),
    ):
        from data_sync_service.service.paper_trading import compute_stats

        out = compute_stats(since_iso="2026-08-01")
    assert out["winRate"] is None
    assert out["avgPnlPct"] is None
    assert out["byMarket"] == {}


# ---------------------------------------------------------------------------
# DB layer: helper functions tested directly
# ---------------------------------------------------------------------------


def test_holding_days_for_calendar_diff(monkeypatch) -> None:
    from datetime import date

    from data_sync_service.db import trade_calendar
    from data_sync_service.service.paper_trading import _holding_days_for

    def _fake_opens(*, exchange, start_date, end_date):
        assert exchange == "SSE"
        all_days = [
            date(2026, 8, 3),
            date(2026, 8, 4),
            date(2026, 8, 5),
            date(2026, 8, 6),
        ]
        return [d for d in all_days if start_date <= d <= end_date]

    monkeypatch.setattr(trade_calendar, "get_open_dates", _fake_opens)
    # Weekend 08-01 → 08-06: four SSE sessions after entry.
    assert _holding_days_for("2026-08-01", "2026-08-06") == 4
    assert _holding_days_for("2026-08-04", "2026-08-06") == 2
    assert _holding_days_for("2026-08-06", "2026-08-06") == 0
    # Bad inputs are clamped to 0 instead of raising.
    assert _holding_days_for("not-a-date", "2026-08-06") == 0


def test_resolve_ts_code_accepts_cn_and_hk() -> None:
    from data_sync_service.service.paper_trading import _resolve_ts_code

    assert _resolve_ts_code("CN:000001") == ("CN", "000001.SZ")
    assert _resolve_ts_code("CN:600519") == ("CN", "600519.SH")
    assert _resolve_ts_code("HK:00700") == ("HK", "00700.HK")
    assert _resolve_ts_code("HK:0001") == ("HK", "00001.HK")
    # ETF / unknown stay out of scope (v0.2).
    assert _resolve_ts_code("ETF:510300") is None
    assert _resolve_ts_code("unknown") is None


def test_resolve_fill_ts_code_accepts_etf_but_strict_does_not() -> None:
    from data_sync_service.service.paper_trading import (
        _resolve_fill_ts_code,
        _resolve_ts_code,
    )

    assert _resolve_fill_ts_code("ETF:518880") == ("ETF", "518880.SH")
    assert _resolve_fill_ts_code("CN:600519") == ("CN", "600519.SH")
    assert _resolve_fill_ts_code("unknown") is None
    # The generic close-condition path must keep rejecting ETFs.
    assert _resolve_ts_code("ETF:518880") is None


def test_run_update_patches_etf_pending_open_fill() -> None:
    """ETF sleeve rows must get the real T+1 open (previously never patched)."""
    row = {
        "id": "etf-1",
        "symbol": "ETF:518880",
        "entryDate": "2026-08-21",
        "entryPrice": 1.0,
        "sleevePct": 50.0,
        "signalSnapshot": {
            "entryMode": "next_open",
            "signalDate": "2026-08-20",
            "pendingOpenFill": True,
        },
    }
    with (
        patch(
            "data_sync_service.service.paper_trading.pt_db.get_open_paper_trades",
            return_value=[row],
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.try_resolve_pending_open",
            return_value=1.25,
        ) as mock_resolve,
        patch(
            "data_sync_service.service.paper_trading.pt_db.patch_paper_entry_fill",
            return_value={**row, "entryPrice": 1.25},
        ) as mock_patch,
        patch(
            "data_sync_service.db.watchlist_automation.list_registry",
            return_value=[],
        ),
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-21")
    assert summary["pendingOpenFilled"] == 1
    assert mock_resolve.call_args.kwargs["ts_code"] == "518880.SH"
    assert mock_patch.call_args.kwargs["entry_price"] == 1.25


def test_run_update_patches_pending_etf_exit_fill() -> None:
    """Closed sleeve exits must replace the signal-close placeholder with the
    realized T+1 open once the bar lands (runs even with an empty open book)."""
    row = {
        "id": "etf-exit-1",
        "symbol": "ETF:518880",
        "entryDate": "2026-08-01",
        "entryPrice": 1.0,
        "closeDate": "2026-08-21",
        "closePrice": 1.02,
        "costsPct": 0.1,
        "closeReason": "sleeve_exit",
        "signalSnapshot": {
            "exitPendingOpenFill": True,
            "exitSignalDate": "2026-08-20",
            "exitPlaceholderClose": 1.02,
        },
    }

    def _patch_exit(**kwargs):
        return {**row, "closePrice": kwargs["close_price"], "pnlPct": kwargs["pnl_pct"]}

    with (
        patch(
            "data_sync_service.service.paper_trading.pt_db.get_open_paper_trades",
            return_value=[],
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.list_pending_exit_fills",
            return_value=[row],
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.try_resolve_pending_open",
            return_value=1.10,
        ) as mock_resolve,
        patch(
            "data_sync_service.service.paper_trading.pt_db.patch_paper_exit_fill",
            side_effect=_patch_exit,
        ) as mock_patch,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-21")
    assert summary["pendingExitFilled"] == 1
    assert mock_resolve.call_args.kwargs["ts_code"] == "518880.SH"
    assert mock_resolve.call_args.kwargs["entry_date"] == "2026-08-21"
    assert mock_patch.call_args.kwargs["close_price"] == pytest.approx(1.10)
    assert mock_patch.call_args.kwargs["gross_pnl_pct"] == pytest.approx(10.0)
    assert mock_patch.call_args.kwargs["pnl_pct"] == pytest.approx(9.9)


def test_run_intake_insert_side_not_leaked_from_last_change() -> None:
    """Regression (H2 smoke 2026-08-08): `action` is function-scoped in the
    filter loop; a trailing WATCH/TRIM change used to leak into every insert
    (`side=action` in the insert loop), failing or mislabelling all inserts."""
    fake_journal = [
        {"symbol": "CN:000001", "field": "action", "newValue": "BUY", "source": "TV"},
        {"symbol": "CN:000002", "field": "action", "newValue": "WATCH_SILENT", "source": "TV"},
    ]
    inserted: list[dict] = []

    def fake_insert(**kwargs):
        inserted.append(kwargs)
        return {"id": "x"}

    with (
        patch(
            "data_sync_service.service.paper_trading.ej_db.list_changes",
            return_value=fake_journal,
        ),
        patch(
            "data_sync_service.db.watchlist_automation.list_registry",
            return_value=[],
        ),
        patch(
            "data_sync_service.service.paper_trading.fetch_last_ohlcv_batch",
            return_value={"000001.SZ": [("2026-08-01", 12.0, 12.0, 11.9, 12.0, 1000)]},
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.resolve_next_open_fill",
            side_effect=lambda ts, day, signal_close=None: {
                "entry_date": "2026-08-04",
                "entry_price": float(signal_close or 0),
                "pending_open_fill": True,
                "signal_snapshot": {
                    "entryMode": "next_open",
                    "signalDate": day,
                    "pendingOpenFill": True,
                },
            },
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.insert_paper_trade",
            side_effect=fake_insert,
        ),
    ):
        from data_sync_service.service.paper_trading import run_intake

        summary = run_intake(trade_date="2026-08-01")
    assert summary["inserted"] == 1
    assert inserted and inserted[0]["side"] == "BUY"


def test_holding_days_calendar_semantics(monkeypatch) -> None:
    """_holding_days_for counts SSE trading days; calendar days only when the
    trade_calendar lookup fails or returns empty."""
    from datetime import date

    from data_sync_service.db import trade_calendar
    from data_sync_service.service.paper_trading import _holding_days_for

    def _fake_opens(*, exchange, start_date, end_date):
        all_days = [
            date(2026, 8, 3),
            date(2026, 8, 4),
            date(2026, 8, 5),
            date(2026, 8, 6),
            date(2026, 8, 7),
            date(2026, 8, 10),
        ]
        return [d for d in all_days if start_date <= d <= end_date]

    monkeypatch.setattr(trade_calendar, "get_open_dates", _fake_opens)
    # Same day → 0
    assert _holding_days_for("2026-08-03", "2026-08-03") == 0
    # Next trading day → 1
    assert _holding_days_for("2026-08-03", "2026-08-04") == 1
    # Cross-weekend: Friday → Monday counts 1 trading session (not 3 calendar)
    assert _holding_days_for("2026-08-07", "2026-08-10") == 1
    # Cross-month: 07-31 → 08-03 = 1 trading session
    assert _holding_days_for("2026-07-31", "2026-08-03") == 1
    # Invalid dates → 0 (no crash)
    assert _holding_days_for("", "2026-08-03") == 0
    assert _holding_days_for("2026-08-03", "garbage") == 0
    assert _holding_days_for(None, "2026-08-03") == 0
    # Reverse order → clamped to 0
    assert _holding_days_for("2026-08-10", "2026-08-03") == 0


def test_holding_days_falls_back_to_calendar_on_lookup_failure(monkeypatch) -> None:
    from data_sync_service.db import trade_calendar
    from data_sync_service.service.paper_trading import _holding_days_for

    def _boom(*, exchange, start_date, end_date):
        raise RuntimeError("calendar down")

    monkeypatch.setattr(trade_calendar, "get_open_dates", _boom)
    assert _holding_days_for("2026-08-03", "2026-08-06") == 3

    monkeypatch.setattr(trade_calendar, "get_open_dates", lambda **_kw: [])
    assert _holding_days_for("2026-08-03", "2026-08-06") == 3


# ---------------------------------------------------------------------------
# Failure / resilience paths (coverage wave 1)
# ---------------------------------------------------------------------------


def test_run_intake_handles_list_changes_failure() -> None:
    from data_sync_service.service.paper_trading import run_intake

    with patch(
        "data_sync_service.service.paper_trading.ej_db.list_changes",
        side_effect=RuntimeError("db down"),
    ):
        summary = run_intake(trade_date="2026-08-01")
    assert summary["error"] == "ej_db.list_changes failed: db down"
    assert summary["candidates"] == 0


def test_run_intake_handles_registry_failure() -> None:
    """Registry read failure must not abort intake (fail open, no positions known)."""
    fake_journal = [
        {"symbol": "CN:000001", "field": "action", "newValue": "BUY"},
    ]
    with (
        patch(
            "data_sync_service.service.paper_trading.ej_db.list_changes",
            return_value=fake_journal,
        ),
        patch(
            "data_sync_service.db.watchlist_automation.list_registry",
            side_effect=RuntimeError("db down"),
        ),
        patch(
            "data_sync_service.service.paper_trading.fetch_last_ohlcv_batch",
            return_value={"000001.SZ": [("2026-08-01", 12.0, 12.0, 11.9, 12.0, 1000)]},
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.resolve_next_open_fill",
            side_effect=lambda ts, day, signal_close=None: {
                "entry_date": "2026-08-04",
                "entry_price": float(signal_close or 0),
                "pending_open_fill": True,
                "signal_snapshot": {
                    "entryMode": "next_open",
                    "signalDate": day,
                    "pendingOpenFill": True,
                },
            },
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.insert_paper_trade",
            return_value={"id": "x"},
        ) as mock_insert,
    ):
        from data_sync_service.service.paper_trading import run_intake

        summary = run_intake(trade_date="2026-08-01")
    assert summary["inserted"] == 1
    assert "error" not in summary
    mock_insert.assert_called_once()


def test_run_intake_skips_candidates_without_close_price() -> None:
    fake_journal = [
        {"symbol": "CN:000001", "field": "action", "newValue": "BUY"},
    ]
    with (
        patch(
            "data_sync_service.service.paper_trading.ej_db.list_changes",
            return_value=fake_journal,
        ),
        patch(
            "data_sync_service.db.watchlist_automation.list_registry",
            return_value=[],
        ),
        patch(
            "data_sync_service.service.paper_trading.fetch_last_ohlcv_batch",
            return_value={},  # no bars at all → no close price
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.insert_paper_trade",
            return_value={"id": "x"},
        ) as mock_insert,
    ):
        from data_sync_service.service.paper_trading import run_intake

        summary = run_intake(trade_date="2026-08-01")
    assert summary["candidates"] == 1
    assert summary["inserted"] == 0
    assert summary["skippedReasons"].get("no-close-price") == 1
    mock_insert.assert_not_called()


def test_run_intake_counts_insert_errors_as_skipped() -> None:
    fake_journal = [
        {"symbol": "CN:000001", "field": "action", "newValue": "BUY"},
    ]
    with (
        patch(
            "data_sync_service.service.paper_trading.ej_db.list_changes",
            return_value=fake_journal,
        ),
        patch(
            "data_sync_service.db.watchlist_automation.list_registry",
            return_value=[],
        ),
        patch(
            "data_sync_service.service.paper_trading.fetch_last_ohlcv_batch",
            return_value={"000001.SZ": [("2026-08-01", 12.0, 12.0, 11.9, 12.0, 1000)]},
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.resolve_next_open_fill",
            side_effect=lambda ts, day, signal_close=None: {
                "entry_date": "2026-08-04",
                "entry_price": float(signal_close or 0),
                "pending_open_fill": True,
                "signal_snapshot": {
                    "entryMode": "next_open",
                    "signalDate": day,
                    "pendingOpenFill": True,
                },
            },
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.insert_paper_trade",
            side_effect=RuntimeError("constraint"),
        ),
    ):
        from data_sync_service.service.paper_trading import run_intake

        summary = run_intake(trade_date="2026-08-01")
    assert summary["skipped"] == 1
    assert summary["skippedReasons"].get("insert-error") == 1


def test_run_update_handles_open_trades_failure() -> None:
    from data_sync_service.service.paper_trading import run_update

    with patch(
        "data_sync_service.service.paper_trading.pt_db.get_open_paper_trades",
        side_effect=RuntimeError("db down"),
    ):
        summary = run_update()
    assert summary["error"] == "get_open_paper_trades failed: db down"
    assert summary["updated"] == 0


def test_run_update_registry_failure_never_pool_exits() -> None:
    """Fail-open: when the registry read fails, pool_exit must not close anything."""
    from data_sync_service.service.paper_trading import run_update

    open_row = {**_OPEN_ROW, "closeReason": None, "entryDate": "2026-08-08"}
    with (
        patch(
            "data_sync_service.service.paper_trading.pt_db.get_open_paper_trades",
            return_value=[open_row],
        ),
        patch(
            "data_sync_service.service.paper_trading.fetch_last_ohlcv_batch",
            return_value={"000001.SZ": [("2026-08-08", 12.0, 12.0, 11.9, 12.0, 1000)]},
        ),
        patch(
            "data_sync_service.db.watchlist_automation.list_registry",
            side_effect=RuntimeError("db down"),
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.close_paper_trade",
            return_value={"id": "row-1"},
        ) as mock_close,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price",
            return_value=None,
        ),
    ):
        summary = run_update(today_iso="2026-08-08")
    # symbol not in registry (None) → must not hit the pool_exit branch
    assert summary["updated"] == 1
    mock_close.assert_not_called()


def test_s3_close_thresholds_pinned() -> None:
    """S-3 backtest params are the live defaults (evidence: backtest-strategy.md).

    Any change here must first be re-validated on the validation window.
    """
    import data_sync_service.db.paper_trading as pt_db_mod

    assert pt_db_mod.MAX_HOLD_DAYS == 60
    assert pt_db_mod.TARGET_PNL_PCT == 100.0
    assert pt_db_mod.SCORE_FLOOR == 0.0
    assert pt_db_mod.STOP_LOSS_PCT == -5.0


def test_run_update_trailing_peaks_on_close_not_high() -> None:
    """C4 alignment (2026-08-12): the live trailing stop peaks on CLOSES,
    exactly like the backtest engine — an intraday high spike that closes
    flat must NOT trigger the trailing stop."""
    open_rows = [{**_OPEN_ROW, "entryPrice": 10.0, "entryDate": "2026-08-01"}]
    bars = {
        # 08-04: intraday high 11.5 (+15%) but close 10.2 → close-peak stays 10.2
        "000001.SZ": [
            ("2026-08-04", 10.0, 11.5, 10.0, 10.2, 1000),
            ("2026-08-05", 10.2, 10.3, 10.0, 10.0, 1000),
            ("2026-08-06", 10.0, 10.1, 9.9, 10.0, 1000),  # close 10.0 = peak 10.2 → -2%
        ],
    }
    p1, p2, p3, p4 = _patched_run_update(open_rows, bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.close_paper_trade",
            return_value={**_OPEN_ROW, "status": "closed", "close_reason": "trailing_stop"},
        ) as mock_close,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"
        ) as mock_update,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    # High-based peak (11.5) would show -13% pullback → close; close-based
    # peak (10.2) shows only -2% → HOLD.
    assert summary["closed"] == 0
    mock_update.assert_called()
    mock_close.assert_not_called()


def test_run_update_trailing_fires_on_close_peak_pullback() -> None:
    """Close-based peak that pulls back >= trailing pct still closes."""
    open_rows = [{**_OPEN_ROW, "entryPrice": 10.0, "entryDate": "2026-08-01"}]
    bars = {
        "000001.SZ": [
            ("2026-08-04", 10.0, 10.1, 9.9, 10.6, 1000),  # close peak 10.6
            ("2026-08-05", 10.6, 10.7, 10.5, 11.0, 1000),  # close peak 11.0
            ("2026-08-06", 11.0, 11.1, 9.9, 10.0, 1000),  # close 10.0 → -9.1% from 11.0
        ],
    }
    p1, p2, p3, p4 = _patched_run_update(open_rows, bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.close_paper_trade",
            return_value={**_OPEN_ROW, "status": "closed", "close_reason": "trailing_stop"},
        ) as mock_close,
        patch("data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"),
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["closed"] == 1
    assert summary["closeReasons"].get("trailing_stop") == 1
    assert mock_close.call_args.kwargs["close_reason"] == "trailing_stop"


def test_run_update_env_shorten_closes_s3_uptrend_at_45(monkeypatch) -> None:
    """D2: S3 entry with entryEnv=uptrend force-closes after
    MAX_HOLD_DAYS_ENV_SHORTEN (45), not MAX_HOLD_DAYS (60)."""
    import data_sync_service.db.paper_trading as pt_db_mod

    monkeypatch.setattr(pt_db_mod, "MAX_HOLD_DAYS", 60)
    monkeypatch.setattr(pt_db_mod, "MAX_HOLD_DAYS_ENV_SHORTEN", 3)
    row = {
        **_OPEN_ROW,
        "source": "S3",
        "market": "CN",
        "entryPrice": 10.0,
        "entryDate": "2026-08-01",
        "signal_snapshot": {"entryEnv": "uptrend"},
    }
    # +5% price (no stop), day 4 after entry → env-shortened 3 days < 60
    bars = {"000001.SZ": [("2026-08-05", 10.5, 10.5, 10.4, 10.5, 1000)]}
    p1, p2, p3, p4 = _patched_run_update([row], bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.close_paper_trade",
            return_value={**row, "status": "closed", "close_reason": "max_hold"},
        ),
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"
        ) as mock_update,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-05")
    assert summary["closed"] == 1
    assert summary["closeReasons"].get("max_hold") == 1
    mock_update.assert_not_called()


def test_run_update_env_shorten_ignores_non_uptrend(monkeypatch) -> None:
    """D2: S3 entry with entryEnv=fork stays on MAX_HOLD_DAYS (no early close)."""
    import data_sync_service.db.paper_trading as pt_db_mod

    monkeypatch.setattr(pt_db_mod, "MAX_HOLD_DAYS", 60)
    monkeypatch.setattr(pt_db_mod, "MAX_HOLD_DAYS_ENV_SHORTEN", 3)
    row = {
        **_OPEN_ROW,
        "source": "S3",
        "market": "CN",
        "entryPrice": 10.0,
        "entryDate": "2026-08-01",
        "signal_snapshot": {"entryEnv": "fan"},
    }
    bars = {"000001.SZ": [("2026-08-05", 10.5, 10.5, 10.4, 10.5, 1000)]}
    p1, p2, p3, p4 = _patched_run_update([row], bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch("data_sync_service.service.paper_trading.pt_db.close_paper_trade") as mock_close,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"
        ) as mock_update,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-05")
    assert summary["closed"] == 0
    mock_close.assert_not_called()
    mock_update.assert_called_once()


# ---------------------------------------------------------------------------
# Audit 2 regressions: S-3 exit alignment (T+1 / limit-down / cascade),
# stale bars, ATR window + regime date.
# ---------------------------------------------------------------------------


def test_run_update_cn_t1_blocks_same_day_exit() -> None:
    """A CN leg cannot be sold on its entry/fill day (A-share T+1)."""
    row = {
        **_OPEN_ROW,
        "source": "S3",
        "market": "CN",
        "entryDate": "2026-08-06",
        "entryPrice": 10.0,
    }
    bars = {"000001.SZ": [("2026-08-06", 9.0, 9.0, 9.0, 9.0, 1000)]}
    p1, p2, p3, p4 = _patched_run_update([row], bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch("data_sync_service.service.paper_trading.pt_db.close_paper_trade") as mock_close,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"
        ) as mock_update,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["closed"] == 0
    mock_close.assert_not_called()
    assert mock_update.called
    assert mock_update.call_args.kwargs["holding_days"] == 0


def test_run_update_cn_limit_down_defers_exit() -> None:
    """Limit-down close (10% board) is unexecutable: roll the exit forward."""
    row = {
        **_OPEN_ROW,
        "source": "S3",
        "market": "CN",
        "entryDate": "2026-08-01",
        "entryPrice": 10.0,
    }
    bars = {
        "000001.SZ": [
            ("2026-08-05", 10.0, 10.0, 10.0, 10.0, 1000),
            ("2026-08-06", 9.0, 9.0, 9.0, 9.0, 1000),  # -10% limit-down
        ]
    }
    p1, p2, p3, p4 = _patched_run_update([row], bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch("data_sync_service.service.paper_trading.pt_db.close_paper_trade") as mock_close,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"
        ) as mock_update,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["closed"] == 0
    mock_close.assert_not_called()
    assert mock_update.called


def test_run_update_cn_limit_down_20pct_board() -> None:
    """300 board has a 20% limit: a -15% close is still sellable (stop fires)."""
    row = {
        **_OPEN_ROW,
        "symbol": "CN:300001",
        "source": "S3",
        "market": "CN",
        "entryDate": "2026-08-01",
        "entryPrice": 10.0,
    }
    bars = {
        "300001.SZ": [
            ("2026-08-05", 10.0, 10.0, 10.0, 10.0, 1000),
            ("2026-08-06", 8.5, 8.5, 8.5, 8.5, 1000),  # -15%, beyond 10% but not 20%
        ]
    }
    p1, p2, p3, p4 = _patched_run_update([row], bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.close_paper_trade",
            return_value={**row, "status": "closed", "close_reason": "stop_hit"},
        ) as mock_close,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["closed"] == 1
    assert mock_close.call_args.kwargs["close_reason"] == "stop_hit"


def test_run_update_cn_st_limit_down_defers_exit() -> None:
    """ST names have a 5% limit-down: a -5% close defers the exit."""
    row = {
        **_OPEN_ROW,
        "source": "S3",
        "market": "CN",
        "entryDate": "2026-08-01",
        "entryPrice": 10.0,
    }
    bars = {
        "000001.SZ": [
            ("2026-08-05", 10.0, 10.0, 10.0, 10.0, 1000),
            ("2026-08-06", 9.5, 9.5, 9.5, 9.5, 1000),  # -5% ST limit-down
        ]
    }
    p1, p2, p3, p4 = _patched_run_update([row], bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.db.stock_basic.fetch_names",
            return_value={"000001.SZ": "ST某某"},
        ),
        patch("data_sync_service.service.paper_trading.pt_db.close_paper_trade") as mock_close,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"
        ) as mock_update,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["closed"] == 0
    mock_close.assert_not_called()
    assert mock_update.called


def test_run_update_skips_stale_bar_rows() -> None:
    """bars[-1] older than today (stale/suspended) must not update or close."""
    row = {
        **_OPEN_ROW,
        "source": "S3",
        "market": "CN",
        "entryDate": "2026-08-01",
        "entryPrice": 10.0,
    }
    bars = {"000001.SZ": [("2026-08-05", 9.0, 9.0, 9.0, 9.0, 1000)]}  # yesterday
    p1, p2, p3, p4 = _patched_run_update([row], bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch("data_sync_service.service.paper_trading.pt_db.close_paper_trade") as mock_close,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"
        ) as mock_update,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["updated"] == 0 and summary["closed"] == 0
    mock_update.assert_not_called()
    mock_close.assert_not_called()


def test_run_update_cascades_pyramid_add_child_on_parent_exit() -> None:
    """When the main S-3 leg closes, its open pyramid-add child closes too."""
    main = {
        **_OPEN_ROW,
        "id": "main-1",
        "source": "S3",
        "market": "CN",
        "entryDate": "2026-08-01",
        "entryPrice": 10.0,
        "whyAtEntry": "S-3 score 90",
    }
    add = {
        **_OPEN_ROW,
        "id": "add-1",
        "source": "S3",
        "market": "CN",
        "entryDate": "2026-08-02",
        "entryPrice": 10.5,
        "whyAtEntry": "S-3 pyramid-add (main leg +5%)",
    }
    bars = {"000001.SZ": [("2026-08-06", 9.0, 9.0, 9.0, 9.0, 1000)]}
    p1, p2, p3, p4 = _patched_run_update([main, add], bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.close_paper_trade",
            return_value={"status": "closed"},
        ) as mock_close,
        patch(
            "data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"
        ) as mock_update,
    ):
        from data_sync_service.service.paper_trading import run_update

        summary = run_update(today_iso="2026-08-06")
    assert summary["closed"] == 2
    assert summary["closeReasons"]["stop_hit"] == 2
    mock_update.assert_not_called()
    by_id = {c.kwargs["trade_id"]: c.kwargs for c in mock_close.call_args_list}
    assert set(by_id) == {"main-1", "add-1"}
    assert by_id["add-1"]["close_price"] == by_id["main-1"]["close_price"]
    assert by_id["add-1"]["close_date"] == by_id["main-1"]["close_date"]
    assert by_id["add-1"]["close_reason"] == by_id["main-1"]["close_reason"]


def test_run_update_fetches_enough_bars_for_late_atr_window(monkeypatch) -> None:
    """P2-2: lookback covers MAX_HOLD + 15 pre-entry ATR bars (+ buffer)."""
    import data_sync_service.db.paper_trading as pt_db_mod

    captured: dict = {}

    def _fake_fetch(ts_codes, days):
        captured["days"] = days
        return {}

    monkeypatch.setattr(
        pt_db_mod,
        "get_open_paper_trades",
        lambda: [
            {
                **_OPEN_ROW,
                "source": "S3",
                "market": "CN",
                "entryPrice": 10.0,
                "entryDate": "2026-06-01",
            }
        ],
    )
    monkeypatch.setattr(
        "data_sync_service.service.paper_trading.fetch_last_ohlcv_batch",
        _fake_fetch,
    )
    monkeypatch.setattr(
        "data_sync_service.db.watchlist_automation.list_registry",
        lambda: [],
    )
    from data_sync_service.service.paper_trading import run_update

    run_update(today_iso="2026-08-06")
    assert captured["days"] >= max(pt_db_mod.MAX_HOLD_DAYS, 60) + 15


def test_run_update_passes_today_to_regime_lookup(monkeypatch) -> None:
    seen: list = []
    pre = [(f"2026-07-{20 + i:02d}", 10.0, 10.2, 9.7, 10.0, 100) for i in range(8)]
    bars = {
        "000001.SZ": pre
        + [
            ("2026-08-05", 10.0, 10.1, 9.9, 10.0, 100),
            ("2026-08-06", 9.5, 9.6, 9.3, 9.4, 100),
        ]
    }
    row = {
        **_OPEN_ROW,
        "source": "S3",
        "market": "CN",
        "entryPrice": 10.0,
        "entryDate": "2026-08-05",
    }
    monkeypatch.setattr(
        "data_sync_service.service.paper_trading._cn_regime_today",
        lambda day=None: seen.append(day) or "Weak",
    )
    p1, p2, p3, p4 = _patched_run_update([row], bars)
    with (
        p1,
        p2,
        p3,
        p4,
        patch(
            "data_sync_service.service.paper_trading.pt_db.close_paper_trade",
            return_value={"status": "closed"},
        ),
        patch("data_sync_service.service.paper_trading.pt_db.update_paper_trade_price"),
    ):
        from data_sync_service.service.paper_trading import run_update

        run_update(today_iso="2026-08-06")
    assert seen == ["2026-08-06"]


def test_cn_regime_today_uses_passed_date(monkeypatch) -> None:
    from data_sync_service.service import backtest_engine
    from data_sync_service.service.paper_trading import _cn_regime_today

    captured: dict = {}

    def _fake_load(cfg, days):
        captured["start"] = cfg.start_date
        captured["end"] = cfg.end_date
        captured["days"] = days
        return {"2026-08-06": "Strong"}

    monkeypatch.setattr(backtest_engine, "_load_regime_by_day", _fake_load)
    assert _cn_regime_today("2026-08-06") == "Strong"
    assert captured == {"start": "2026-08-06", "end": "2026-08-06", "days": ["2026-08-06"]}
