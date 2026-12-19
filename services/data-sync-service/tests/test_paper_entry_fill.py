"""Unit tests for paper next_open fill helper (no DB required)."""

from __future__ import annotations

from unittest.mock import patch

from data_sync_service.service.paper_entry_fill import (
    merge_entry_snapshot,
    resolve_next_open_fill,
    try_resolve_pending_open,
)


def test_resolve_uses_next_session_open_when_bar_exists() -> None:
    with (
        patch(
            "data_sync_service.service.paper_entry_fill._next_session_after",
            return_value="2026-08-08",
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.fetch_ohlcv_batch_between",
            return_value={
                "600000.SH": [("2026-08-08", "10.5", "11", "10", "10.8", "1")],
            },
        ),
    ):
        fill = resolve_next_open_fill("600000.SH", "2026-08-07", signal_close=10.0)
    assert fill is not None
    assert fill["entry_date"] == "2026-08-08"
    assert fill["entry_price"] == 10.5
    assert fill["pending_open_fill"] is False
    assert fill["signal_snapshot"]["entryMode"] == "next_open"
    assert fill["signal_snapshot"]["pendingOpenFill"] is False


def test_resolve_placeholder_when_open_missing() -> None:
    with (
        patch(
            "data_sync_service.service.paper_entry_fill._next_session_after",
            return_value="2026-08-08",
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.fetch_ohlcv_batch_between",
            return_value={"600000.SH": []},
        ),
    ):
        fill = resolve_next_open_fill("600000.SH", "2026-08-07", signal_close=9.9)
    assert fill is not None
    assert fill["entry_date"] == "2026-08-08"
    assert fill["entry_price"] == 9.9
    assert fill["pending_open_fill"] is True
    assert fill["signal_snapshot"]["pendingOpenFill"] is True


def test_merge_preserves_entry_env() -> None:
    out = merge_entry_snapshot(
        {"entryEnv": "uptrend"},
        {"signal_snapshot": {"entryMode": "next_open", "pendingOpenFill": True}},
    )
    assert out["entryEnv"] == "uptrend"
    assert out["entryMode"] == "next_open"


def test_try_resolve_pending_open() -> None:
    with patch(
        "data_sync_service.service.paper_entry_fill.fetch_ohlcv_batch_between",
        return_value={"600000.SH": [("2026-08-08", "11.2", "12", "11", "11.5", "1")]},
    ):
        px = try_resolve_pending_open(
            ts_code="600000.SH",
            entry_date="2026-08-08",
            signal_snapshot={"entryMode": "next_open", "pendingOpenFill": True},
        )
    assert px == 11.2


def test_resolve_next_open_rejects_limit_up_cn_open() -> None:
    """CN next-session open pinned at +10% limit-up is unfillable → None."""
    with (
        patch(
            "data_sync_service.service.paper_entry_fill._next_session_after",
            return_value="2026-08-08",
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.fetch_ohlcv_batch_between",
            return_value={
                "600000.SH": [("2026-08-08", "11.0", "11.0", "11.0", "11.0", "1")],
            },
        ),
    ):
        fill = resolve_next_open_fill("600000.SH", "2026-08-07", signal_close=10.0)
    assert fill is None


def test_resolve_next_open_allows_20pct_board_below_limit() -> None:
    """300/688 board limit is 20%: +10% open is fillable, +20% is not."""
    bars = {"300001.SZ": [("2026-08-08", "11.0", "11.0", "11.0", "11.0", "1")]}
    with (
        patch(
            "data_sync_service.service.paper_entry_fill._next_session_after",
            return_value="2026-08-08",
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.fetch_ohlcv_batch_between",
            return_value=bars,
        ),
    ):
        fill = resolve_next_open_fill("300001.SZ", "2026-08-07", signal_close=10.0)
    assert fill is not None and fill["entry_price"] == 11.0

    bars["300001.SZ"] = [("2026-08-08", "12.0", "12.0", "12.0", "12.0", "1")]
    with (
        patch(
            "data_sync_service.service.paper_entry_fill._next_session_after",
            return_value="2026-08-08",
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.fetch_ohlcv_batch_between",
            return_value=bars,
        ),
    ):
        fill = resolve_next_open_fill("300001.SZ", "2026-08-07", signal_close=10.0)
    assert fill is None


def test_resolve_next_open_st_limit_up_is_5pct() -> None:
    with (
        patch(
            "data_sync_service.db.stock_basic.fetch_names",
            return_value={"600000.SH": "ST某某"},
        ),
        patch(
            "data_sync_service.service.paper_entry_fill._next_session_after",
            return_value="2026-08-08",
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.fetch_ohlcv_batch_between",
            return_value={
                "600000.SH": [("2026-08-08", "10.5", "10.5", "10.5", "10.5", "1")],
            },
        ),
    ):
        fill = resolve_next_open_fill("600000.SH", "2026-08-07", signal_close=10.0)
    assert fill is None


def test_resolve_next_open_hk_has_no_price_limit() -> None:
    with (
        patch(
            "data_sync_service.service.paper_entry_fill._next_session_after",
            return_value="2026-08-08",
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.fetch_ohlcv_batch_between",
            return_value={
                "00700.HK": [("2026-08-08", "20.0", "20.0", "20.0", "20.0", "1")],
            },
        ),
    ):
        fill = resolve_next_open_fill("00700.HK", "2026-08-07", signal_close=10.0)
    assert fill is not None and fill["entry_price"] == 20.0


def test_try_resolve_pending_open_rejects_limit_up_fill() -> None:
    with patch(
        "data_sync_service.service.paper_entry_fill.fetch_ohlcv_batch_between",
        return_value={"600000.SH": [("2026-08-08", "11.0", "11.0", "11.0", "11.0", "1")]},
    ):
        px = try_resolve_pending_open(
            ts_code="600000.SH",
            entry_date="2026-08-08",
            signal_snapshot={
                "entryMode": "next_open",
                "pendingOpenFill": True,
                "signalDate": "2026-08-07",
                "placeholderClose": 10.0,
            },
        )
    assert px is None


def test_run_update_voids_pending_entry_that_opened_limit_up() -> None:
    """P1-2: a pending next_open entry whose fill session opened at limit-up is
    voided (engine skips the buy) instead of lingering open at the placeholder."""
    from unittest.mock import patch

    from data_sync_service.service import paper_trading as pt_svc

    pending = {
        "id": "pend-1",
        "symbol": "CN:600000",
        "status": "open",
        "source": "S3",
        "market": "CN",
        "entryDate": "2026-08-08",
        "entryPrice": 10.0,
        "signalSnapshot": {
            "entryMode": "next_open",
            "pendingOpenFill": True,
            "signalDate": "2026-08-07",
            "placeholderClose": 10.0,
        },
    }
    fill_bar = {"600000.SH": [("2026-08-08", 11.0, 11.0, 11.0, 11.0, 1)]}
    with (
        patch.object(pt_svc.pt_db, "get_open_paper_trades", return_value=[pending]),
        patch.object(pt_svc.pt_db, "list_pending_exit_fills", return_value=[]),
        patch.object(pt_svc.pt_db, "void_unfilled_paper_trade", return_value=True) as void,
        patch.object(pt_svc.pt_db, "patch_paper_entry_fill") as patch_fill,
        patch.object(pt_svc.pt_db, "close_paper_trade") as close,
        patch(
            "data_sync_service.service.paper_entry_fill.fetch_ohlcv_batch_between",
            return_value=fill_bar,
        ),
        patch.object(pt_svc, "fetch_last_ohlcv_batch", return_value=fill_bar),
    ):
        summary = pt_svc.run_update(today_iso="2026-08-08")
    assert summary["pendingOpenVoidedLimitUp"] == 1, summary
    void.assert_called_once_with("pend-1")
    patch_fill.assert_not_called()
    close.assert_not_called()
