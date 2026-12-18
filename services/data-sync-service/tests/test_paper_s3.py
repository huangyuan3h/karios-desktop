"""G4 tests: S-3 paper intake (service/paper_s3.py).

Unit tests patch the DB/service seams so they run anywhere:

- ``_load_today_scores`` (DB read) is patched per test.
- ``_load_regime_by_day`` / ``_load_flow_mainline_data`` / ``_load_rs_ranks``
  are backtest-engine DB loaders — patched with in-memory maps.
- ``get_panic_cooldown`` / ``get_cn_sentiment`` patched to control the
  panic protection; ``_live_held_symbols`` / ``_open_paper_symbols`` patched.
- ``insert_paper_trade`` patched to record calls (no DB writes).
"""

from __future__ import annotations

from unittest.mock import patch

import pytest

from data_sync_service.service import paper_s3

CN_A = "CN:600001"
CN_B = "CN:600002"


@pytest.fixture(autouse=True)
def _patch_loaders():
    with (
        patch.object(paper_s3, "_load_today_scores", return_value={}),
        patch.object(paper_s3, "_live_held_symbols", return_value=set()),
        patch.object(paper_s3, "_open_paper_symbols", return_value=set()),
        patch.object(
            paper_s3,
            "get_panic_cooldown",
            return_value={"lastPanicDate": None, "cooldownEndDate": None, "active": False},
        ),
        patch.object(paper_s3, "get_cn_sentiment", return_value={"items": []}),
        patch.object(paper_s3, "BacktestConfig", wraps=paper_s3.BacktestConfig),
        patch(
            "data_sync_service.service.allocation.week_weights",
            return_value={"weekStart": "2026-08-03", "decision": {"w_cn": 1.0, "w_hk": 1.0}},
        ),
    ):
        yield


def _patch_day_gates(*, regime="Strong", flow_ok=True, mainline=None):
    day = "2026-08-07"
    return patch.multiple(
        paper_s3,
        _load_regime_by_day=lambda cfg, cal: {day: regime},
        _load_flow_mainline_data=lambda cfg, cal: (
            {day: flow_ok},
            {day: set(mainline or ["计算机"])},
            {},
        ),
        _load_rs_ranks=lambda cfg, cal, universe: {day: {ts: 0.8 for ts in universe}},
        _load_industries=lambda ts_codes: {ts: "计算机" for ts in ts_codes},
        _load_avg_amount=lambda cfg, cal, universe: {day: {ts: 10.0 for ts in universe}},
        # Circuit reads live paper rows — neutralize here (dedicated circuit
        # tests cover it with mocked ledgers); these tests target other gates.
        _circuit_blocked=lambda **kwargs: False,
        # Open paper rows are a DB seam; the budget tests override this.
        _s3_open_holds=lambda **kwargs: [],
    )


def test_build_s3_candidates_basic() -> None:
    """Score + RS + mainline + non-Weak regime => candidates in score order."""
    with _patch_day_gates():
        paper_s3._load_today_scores.return_value = {CN_A: 90.0, CN_B: 70.0}
        out = paper_s3.build_s3_candidates(trade_date="2026-08-07")
    assert [c["symbol"] for c in out] == [CN_A, CN_B]
    assert out[0]["score"] == 90.0
    assert out[0]["regime"] == "Strong"


def test_build_s3_candidates_excludes_chinext_board() -> None:
    """300xxx symbols are excluded (S3_EXCLUDE_BOARDS=('300',) — user-approved
    A4 focus-pool fix 2026-08-09); main-board and STAR pass."""
    chi_next = "CN:300001"
    with _patch_day_gates():
        paper_s3._load_today_scores.return_value = {
            CN_A: 90.0,
            CN_B: 80.0,
            chi_next: 95.0,
        }
        out = paper_s3.build_s3_candidates(trade_date="2026-08-07")
    assert sorted(c["symbol"] for c in out) == [CN_A, CN_B]


def test_build_s3_candidates_blocks_weak_regime() -> None:
    with _patch_day_gates(regime="Weak"):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        assert paper_s3.build_s3_candidates(trade_date="2026-08-07") == []


def test_build_s3_candidates_blocks_red_light_by_default() -> None:
    """Live keeps the OPT-094 red-light defence ON (S3_LIGHT_RED_BLOCK=True)
    until a dedicated pre-registered re-freeze writes ``light_red_block``
    into the frozen S3_CONFIG."""
    assert paper_s3.S3_LIGHT_RED_BLOCK is True
    with _patch_day_gates():
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        with patch("data_sync_service.service.paper_s3._index_light_red", return_value=True):
            assert paper_s3.build_s3_candidates(trade_date="2026-08-07", market="CN") == []
        # HK ignores the CN red-light check entirely.
        paper_s3._load_today_scores.return_value = {"HK:00622": 90.0}
        with patch("data_sync_service.service.paper_s3._index_light_red", return_value=True):
            assert paper_s3.build_s3_candidates(trade_date="2026-08-07", market="HK") != []


def test_index_light_red_helper() -> None:
    with patch(
        "data_sync_service.service.market_regime.get_index_signals",
        return_value=[
            {"name": "沪深300", "signal": "green"},
            {"name": "中证500", "signal": "red"},
            {"name": "创业板指", "signal": "yellow"},
        ],
    ):
        assert paper_s3._index_light_red(as_of="2026-08-07") is True
    with patch(
        "data_sync_service.service.market_regime.get_index_signals",
        return_value=[
            {"name": "沪深300", "signal": "green"},
            {"name": "中证500", "signal": "green"},
        ],
    ):
        assert paper_s3._index_light_red(as_of="2026-08-07") is False


def test_circuit_blocked_losing_streak() -> None:
    """Drawdown circuit (2026-08-12): trailing 30d realized net pnl <= -25%
    (>= 3 trades) blocks new CN S-3 entries — the long-window bear-market
    defence (2022/2023), mirroring backtest drawdown_circuit_pct=-25."""

    closed = [
        {
            "symbol": "CN:600001",
            "status": "closed",
            "closeDate": "2026-07-20",
            "close_date": "2026-07-20",
            "pnlPct": -6.0,
            "pnl_pct": -6.0,
        },
        {
            "symbol": "CN:600002",
            "status": "closed",
            "closeDate": "2026-07-25",
            "close_date": "2026-07-25",
            "pnlPct": -5.5,
            "pnl_pct": -5.5,
        },
        {
            "symbol": "CN:600003",
            "status": "closed",
            "closeDate": "2026-08-01",
            "close_date": "2026-08-01",
            "pnlPct": -14.0,
            "pnl_pct": -14.0,
        },
    ]
    with patch("data_sync_service.service.paper_s3.list_paper_trades", return_value=closed):
        assert paper_s3._circuit_blocked(as_of="2026-08-07") is True


def test_circuit_not_blocked_fresh_profit() -> None:
    """A healthy (profitable) recent window must NOT block entries."""
    closed = [
        {
            "symbol": "CN:600001",
            "status": "closed",
            "closeDate": "2026-07-20",
            "close_date": "2026-07-20",
            "pnlPct": 8.0,
            "pnl_pct": 8.0,
        },
        {
            "symbol": "CN:600002",
            "status": "closed",
            "closeDate": "2026-07-25",
            "close_date": "2026-07-25",
            "pnlPct": 12.0,
            "pnl_pct": 12.0,
        },
    ]
    with patch("data_sync_service.service.paper_s3.list_paper_trades", return_value=closed):
        assert paper_s3._circuit_blocked(as_of="2026-08-07") is False


def test_circuit_ignores_stale_trades() -> None:
    """Trades older than the 30d window must not count."""
    closed = [
        {
            "symbol": "CN:600001",
            "status": "closed",
            "closeDate": "2026-06-01",
            "close_date": "2026-06-01",
            "pnlPct": -30.0,
            "pnl_pct": -30.0,
        },
        {
            "symbol": "CN:600002",
            "status": "closed",
            "closeDate": "2026-06-02",
            "close_date": "2026-06-02",
            "pnlPct": -30.0,
            "pnl_pct": -30.0,
        },
    ]
    with patch("data_sync_service.service.paper_s3.list_paper_trades", return_value=closed):
        assert paper_s3._circuit_blocked(as_of="2026-08-07") is False


def test_build_s3_candidates_blocked_by_circuit() -> None:
    """End-to-end: circuit on → build_s3_candidates returns [] for CN."""
    with (
        _patch_day_gates(regime="Strong"),
        patch("data_sync_service.service.paper_s3._circuit_blocked", return_value=True),
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        assert paper_s3.build_s3_candidates(trade_date="2026-08-07") == []


def test_build_s3_candidates_blocks_flow_outflow() -> None:
    with _patch_day_gates(flow_ok=False):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        assert paper_s3.build_s3_candidates(trade_date="2026-08-07") == []


def test_build_s3_candidates_hk_rs_floor_06() -> None:
    """HK line RS floor is 0.6 (HK backtest baseline rs_rank_min) — names with
    RS in [0.5, 0.6) are excluded on the HK line but would pass the CN floor."""
    hk_a = "HK:00700"
    hk_b = "HK:01277"
    with (
        patch.multiple(
            paper_s3,
            _load_regime_by_day=lambda cfg, cal: {"2026-08-07": "Strong"},
            _load_rs_ranks=lambda cfg, cal, universe: {
                "2026-08-07": {ts: (0.55 if ts.startswith("00700") else 0.7) for ts in universe}
            },
            # Circuit reads live paper rows — neutralize (dedicated tests
            # cover it with mocked ledgers); this test targets the RS floor.
            _circuit_blocked=lambda **kwargs: False,
        ),
        patch.object(paper_s3, "_load_today_scores", return_value={hk_a: 90.0, hk_b: 88.0}),
    ):
        out = paper_s3.build_s3_candidates(trade_date="2026-08-07", market="HK")
    assert [c["symbol"] for c in out] == [hk_b]


def test_build_s3_candidates_blocks_low_rs() -> None:
    with patch.multiple(
        paper_s3,
        _load_regime_by_day=lambda cfg, cal: {"2026-08-07": "Strong"},
        _load_flow_mainline_data=lambda cfg, cal: (
            {"2026-08-07": True},
            {"2026-08-07": {"计算机"}},
            {},
        ),
        _load_rs_ranks=lambda cfg, cal, universe: {"2026-08-07": {ts: 0.3 for ts in universe}},
        _load_industries=lambda ts_codes: {ts: "计算机" for ts in ts_codes},
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        assert paper_s3.build_s3_candidates(trade_date="2026-08-07") == []


def test_build_s3_candidates_rs_fallback_intraday() -> None:
    """Intraday (before 17:10 close_sync): today's daily bars are absent so
    the RS percentile falls back to the latest available RS day (previous
    session's close) — the intraday S-3 surface must not be empty. The EOD
    chain re-evaluates with today's close."""
    day = "2026-08-07"
    prev = "2026-08-06"

    def fake_rs(cfg, cal, universe):
        if cfg.end_date == day:
            return {}  # no daily rows for today yet (intraday)
        assert cfg.end_date == prev
        return {prev: {ts: 0.75 for ts in universe}}

    with (
        _patch_day_gates(),
        patch.object(paper_s3, "_load_rs_ranks", side_effect=fake_rs),
        patch.object(paper_s3, "_latest_daily_date_before", return_value=prev),
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        out = paper_s3.build_s3_candidates(trade_date=day)
    assert [c["symbol"] for c in out] == [CN_A]
    assert out[0]["rs"] == 0.75


def test_build_s3_candidates_rs_fallback_missing_blocks() -> None:
    """No RS for today AND no fallback day available → stay fail-closed."""
    day = "2026-08-07"
    with (
        _patch_day_gates(),
        patch.object(paper_s3, "_load_rs_ranks", return_value={}),
        patch.object(paper_s3, "_latest_daily_date_before", return_value=None),
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        assert paper_s3.build_s3_candidates(trade_date=day) == []


def test_build_s3_candidates_blocks_panic_cooldown() -> None:
    with _patch_day_gates():
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        paper_s3.get_panic_cooldown.return_value = {
            "lastPanicDate": "2026-08-05",
            "cooldownEndDate": "2026-08-11",
            "active": True,
        }
        assert paper_s3.build_s3_candidates(trade_date="2026-08-07") == []


def test_build_s3_candidates_blocks_held_and_open() -> None:
    with _patch_day_gates():
        paper_s3._load_today_scores.return_value = {CN_A: 90.0, CN_B: 70.0}
        paper_s3._live_held_symbols.return_value = {CN_A}
        out = paper_s3.build_s3_candidates(trade_date="2026-08-07")
        assert [c["symbol"] for c in out] == [CN_B]


def test_run_intake_s3_inserts_with_s3_source() -> None:
    fill = {
        "entry_date": "2026-08-08",
        "entry_price": 10.6,
        "pending_open_fill": False,
        "signal_snapshot": {
            "entryMode": "next_open",
            "signalDate": "2026-08-07",
            "pendingOpenFill": False,
        },
    }
    with (
        _patch_day_gates(),
        patch.object(paper_s3, "_lookup_stock_basic", return_value=({"600001.SH": "测试A"}, {})),
        patch.object(
            paper_s3,
            "fetch_last_ohlcv_batch",
            return_value={"600001.SH": [("2026-08-07", 10, 10, 10, 10.5, 1000)]},
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.resolve_next_open_fill",
            return_value=fill,
        ),
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        inserted: list[dict] = []

        def fake_insert(**kw):
            inserted.append(kw)
            return {"symbol": kw["symbol"]}

        with patch.object(paper_s3, "insert_paper_trade", side_effect=fake_insert):
            summary = paper_s3.run_intake_s3(trade_date="2026-08-07")
    assert summary["inserted"] == 1
    row = inserted[0]
    assert row["symbol"] == CN_A
    assert row["side"] == "BUY"
    assert row["source"] == "S3"
    assert row["score_at_entry"] == 90.0
    assert row["entry_date"] == "2026-08-08"
    assert row["entry_price"] == 10.6
    assert row["sleeve_pct"] == paper_s3.S3_POSITION_PCT
    assert "S-3" in row["why_at_entry"]
    assert row["signal_snapshot"]["entryMode"] == "next_open"


def test_run_intake_s3_idempotent_duplicate() -> None:
    fill = {
        "entry_date": "2026-08-08",
        "entry_price": 10.6,
        "pending_open_fill": False,
        "signal_snapshot": {"entryMode": "next_open", "pendingOpenFill": False},
    }
    with (
        _patch_day_gates(),
        patch.object(
            paper_s3,
            "fetch_last_ohlcv_batch",
            return_value={"600001.SH": [("2026-08-07", 10, 10, 10, 10.5, 1000)]},
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.resolve_next_open_fill",
            return_value=fill,
        ),
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        with patch.object(paper_s3, "insert_paper_trade", return_value=None):
            summary = paper_s3.run_intake_s3(trade_date="2026-08-07")
    assert summary["inserted"] == 0
    assert summary["skippedReasons"].get("duplicate") == 1


def test_run_intake_s3_missing_close_skipped() -> None:
    with _patch_day_gates(), patch.object(paper_s3, "fetch_last_ohlcv_batch", return_value={}):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        summary = paper_s3.run_intake_s3(trade_date="2026-08-07")
    assert summary["inserted"] == 0
    assert summary["skippedReasons"].get("no-close-price") == 1


# ---------------------------------------------------------------------------
# RS rotation swap (2026-08-09 · user-approved S-3 enhancement)
# ---------------------------------------------------------------------------


def _patch_swap_env(holds, candidates, rs_map, closes):
    """Patch the seams _swap_holds_for_candidates relies on (pure function
    calling close_paper_trade via the module import)."""

    patchers = [
        patch.object(paper_s3, "close_paper_trade"),
        patch.object(paper_s3, "insert_paper_trade"),
        patch.object(paper_s3, "_holding_days_for", lambda e, d: 20),
        patch.object(paper_s3, "round_trip_cost_pct_at", lambda m, e, x: 0.003),
    ]
    return patchers


def test_swap_holds_replaces_weak_with_strong() -> None:
    """A weak-RS held S-3 trade is closed (swapped) and the strong candidate
    is returned for insertion; the candidate is removed from the rest."""
    holds = [
        {
            "id": "h1",
            "symbol": CN_A,
            "source": "S3",
            "tsCode": "600001.SH",
            "entryDate": "2026-07-01",
            "entryPrice": 10.0,
        }
    ]
    cands = [
        {
            "symbol": CN_B,
            "ts_code": "600002.SH",
            "score": 90.0,
            "rs": 0.9,
            "regime": "Strong",
            "industry": "计算机",
        }
    ]
    with (
        patch.object(paper_s3, "close_paper_trade") as close,
        patch.object(paper_s3, "_holding_days_for", lambda e, d: 20),
        patch.object(paper_s3, "round_trip_cost_pct_at", lambda m, e, x: 0.003),
    ):
        swapped, rest = paper_s3._swap_holds_for_candidates(
            day="2026-08-07",
            holds=holds,
            candidates=cands,
            rs_by_ts={"600001.SH": 0.1, "600002.SH": 0.9},
            closes={"600001.SH": 9.5, "600002.SH": 12.0},
        )
    assert len(swapped) == 1
    assert swapped[0]["symbol"] == CN_B
    assert swapped[0]["entry_price"] == 12.0
    assert rest == []
    close.assert_called_once()
    kwargs = close.call_args.kwargs
    assert kwargs["close_reason"] == "swapped"
    assert kwargs["close_date"] == "2026-08-07"
    assert abs(kwargs["pnl_pct"] - (-5.0 - 0.3)) < 1e-6  # -5% gross - 0.3% cost


def test_swap_keeps_candidate_when_held_rs_not_weak() -> None:
    """Held RS >= SWAP_WEAK_RS_BELOW => no swap, candidate stays in rest."""
    holds = [
        {
            "id": "h1",
            "symbol": CN_A,
            "source": "S3",
            "tsCode": "600001.SH",
            "entryDate": "2026-07-01",
            "entryPrice": 10.0,
        }
    ]
    cands = [
        {
            "symbol": CN_B,
            "ts_code": "600002.SH",
            "score": 90.0,
            "rs": 0.9,
            "regime": "Strong",
            "industry": "计算机",
        }
    ]
    with (
        patch.object(paper_s3, "close_paper_trade") as close,
        patch.object(paper_s3, "_holding_days_for", lambda e, d: 20),
    ):
        swapped, rest = paper_s3._swap_holds_for_candidates(
            day="2026-08-07",
            holds=holds,
            candidates=cands,
            rs_by_ts={"600001.SH": 0.5, "600002.SH": 0.9},
            closes={"600001.SH": 9.5, "600002.SH": 12.0},
        )
    assert swapped == []
    assert [c["symbol"] for c in rest] == [CN_B]
    close.assert_not_called()


def test_swap_respects_min_hold_days() -> None:
    """Held below SWAP_MIN_HOLD_DAYS (mock returns 5) => no swap."""
    holds = [
        {
            "id": "h1",
            "symbol": CN_A,
            "source": "S3",
            "tsCode": "600001.SH",
            "entryDate": "2026-08-01",
            "entryPrice": 10.0,
        }
    ]
    cands = [
        {
            "symbol": CN_B,
            "ts_code": "600002.SH",
            "score": 90.0,
            "rs": 0.9,
            "regime": "Strong",
            "industry": "计算机",
        }
    ]
    with (
        patch.object(paper_s3, "close_paper_trade") as close,
        patch.object(paper_s3, "_holding_days_for", lambda e, d: 5),
    ):
        swapped, rest = paper_s3._swap_holds_for_candidates(
            day="2026-08-07",
            holds=holds,
            candidates=cands,
            rs_by_ts={"600001.SH": 0.1, "600002.SH": 0.9},
            closes={"600001.SH": 9.5, "600002.SH": 12.0},
        )
    assert swapped == []
    close.assert_not_called()


def test_swap_requires_strong_rs_candidate() -> None:
    """Candidate RS below SWAP_STRONG_RS_AT_LEAST cannot swap in."""
    holds = [
        {
            "id": "h1",
            "symbol": CN_A,
            "source": "S3",
            "tsCode": "600001.SH",
            "entryDate": "2026-07-01",
            "entryPrice": 10.0,
        }
    ]
    cands = [
        {
            "symbol": CN_B,
            "ts_code": "600002.SH",
            "score": 90.0,
            "rs": 0.5,
            "regime": "Strong",
            "industry": "计算机",
        }
    ]
    with (
        patch.object(paper_s3, "close_paper_trade") as close,
        patch.object(paper_s3, "_holding_days_for", lambda e, d: 20),
    ):
        swapped, rest = paper_s3._swap_holds_for_candidates(
            day="2026-08-07",
            holds=holds,
            candidates=cands,
            rs_by_ts={"600001.SH": 0.1, "600002.SH": 0.5},
            closes={"600001.SH": 9.5, "600002.SH": 12.0},
        )
    assert swapped == []
    close.assert_not_called()


def test_swap_caps_per_day_and_skips_missing_close() -> None:
    """Max SWAP_MAX_PER_DAY pairs per day; a hold without a close is skipped."""
    holds = [
        {
            "id": "h1",
            "symbol": CN_A,
            "source": "S3",
            "tsCode": "600001.SH",
            "entryDate": "2026-07-01",
            "entryPrice": 10.0,
        },
        {
            "id": "h2",
            "symbol": "CN:600003",
            "source": "S3",
            "tsCode": "600003.SH",
            "entryDate": "2026-07-01",
            "entryPrice": 10.0,
        },
        {
            "id": "h3",
            "symbol": "CN:600004",
            "source": "S3",
            "tsCode": "600004.SH",
            "entryDate": "2026-07-01",
            "entryPrice": 10.0,
        },
    ]
    cands = [
        {
            "symbol": "CN:000001",
            "ts_code": "000001.SZ",
            "score": 90.0,
            "rs": 0.9,
            "regime": "Strong",
            "industry": "计算机",
        },
        {
            "symbol": "CN:000002",
            "ts_code": "000002.SZ",
            "score": 88.0,
            "rs": 0.85,
            "regime": "Strong",
            "industry": "计算机",
        },
        {
            "symbol": "CN:000003",
            "ts_code": "000003.SZ",
            "score": 86.0,
            "rs": 0.82,
            "regime": "Strong",
            "industry": "计算机",
        },
    ]
    with (
        patch.object(paper_s3, "close_paper_trade") as close,
        patch.object(paper_s3, "_holding_days_for", lambda e, d: 20),
    ):
        swapped, rest = paper_s3._swap_holds_for_candidates(
            day="2026-08-07",
            holds=holds,
            candidates=cands,
            rs_by_ts={"600001.SH": 0.1, "600003.SH": 0.2, "600004.SH": 0.25},
            closes={
                "600003.SH": 9.5,
                "600004.SH": 12.0,  # h1 skipped: no close
                "000001.SZ": 12.0,
                "000002.SZ": 12.0,
                "000003.SZ": 12.0,
            },
        )
    assert len(swapped) == 2  # h1 skipped (no close), h2+h3 swapped, capped at 2
    assert len(rest) == 1
    assert close.call_count == 2


# ---------------------------------------------------------------------------
# Pyramiding (2026-08-09 · user-approved, §19.2 step 8)
# ---------------------------------------------------------------------------


def _s3_hold(symbol, ts, entry, why=""):
    return {
        "id": f"h-{symbol}",
        "symbol": symbol,
        "source": "S3",
        "tsCode": ts,
        "entryDate": "2026-07-01",
        "entryPrice": entry,
        "status": "open",
        "whyAtEntry": why,
    }


def test_pyramid_adds_half_sleeve_on_plus_10() -> None:
    """Main leg +10% -> one add leg at the same-day close, half sleeve."""
    holds = [_s3_hold("CN:600001", "600001.SH", 10.0)]
    with (
        patch.object(paper_s3, "insert_paper_trade") as insert,
        patch.object(paper_s3, "PYRAMID_ENABLED", True),
    ):
        n = paper_s3._pyramid_adds(
            day="2026-08-07",
            holds=holds,
            closes={"600001.SH": 11.0},  # +10%
        )
    assert n == 1
    kw = insert.call_args.kwargs
    assert kw["symbol"] == "CN:600001"
    assert kw["entry_date"] == "2026-08-07"
    assert kw["entry_price"] == 11.0
    assert abs(kw["sleeve_pct"] - 0.05) < 1e-9  # 10% * 0.5 (2026-08-11: paper = backtest 10%)
    assert "pyramid-add" in kw["why_at_entry"]


def test_pyramid_skips_below_trigger() -> None:
    """Main leg below +2.5% -> no add."""
    holds = [_s3_hold("CN:600001", "600001.SH", 10.0)]
    with (
        patch.object(paper_s3, "insert_paper_trade") as insert,
        patch.object(paper_s3, "PYRAMID_ENABLED", True),
    ):
        n = paper_s3._pyramid_adds(
            day="2026-08-07",
            holds=holds,
            closes={"600001.SH": 10.2},  # +2%
        )
    assert n == 0
    insert.assert_not_called()


def test_pyramid_skips_when_already_added() -> None:
    """A symbol with an existing pyramid-add leg is not added again."""
    holds = [
        _s3_hold("CN:600001", "600001.SH", 10.0),
        _s3_hold("CN:600001", "600001.SH", 10.8, why="S-3 pyramid-add (main leg +8%)"),
    ]
    with (
        patch.object(paper_s3, "insert_paper_trade") as insert,
        patch.object(paper_s3, "PYRAMID_ENABLED", True),
    ):
        n = paper_s3._pyramid_adds(
            day="2026-08-07",
            holds=holds,
            closes={"600001.SH": 12.0},  # +20%
        )
    assert n == 0
    insert.assert_not_called()


def test_pyramid_disabled_by_switch() -> None:
    holds = [_s3_hold("CN:600001", "600001.SH", 10.0)]
    with (
        patch.object(paper_s3, "insert_paper_trade") as insert,
        patch.object(paper_s3, "PYRAMID_ENABLED", False),
    ):
        n = paper_s3._pyramid_adds(
            day="2026-08-07",
            holds=holds,
            closes={"600001.SH": 12.0},
        )
    assert n == 0
    insert.assert_not_called()


def test_run_intake_s3_zero_allocation_skips_new_positions() -> None:
    """T4: a 0-weight market opens no NEW positions (existing holdings keep
    their exit management — handled by paper_trading_update, not intake)."""
    with (
        _patch_day_gates(),
        patch(
            "data_sync_service.service.allocation.week_weights",
            return_value={"weekStart": "2026-08-03", "decision": {"w_cn": 0.0, "w_hk": 1.0}},
        ),
        patch.object(
            paper_s3,
            "fetch_last_ohlcv_batch",
            return_value={"600001.SH": [("2026-08-07", 10, 10, 10, 10.5, 1000)]},
        ),
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        summary = paper_s3.run_intake_s3(trade_date="2026-08-07")
    assert summary["inserted"] == 0
    assert summary["allocation"] == 0.0
    assert summary["skippedReasons"].get("allocation-zero") == 1


def test_run_intake_s3_sleeve_scaled_by_allocation() -> None:
    """T4: sleeve = 10% * week weight (here 0.4 → 4%)."""
    fill = {
        "entry_date": "2026-08-08",
        "entry_price": 10.6,
        "pending_open_fill": False,
        "signal_snapshot": {"entryMode": "next_open", "pendingOpenFill": False},
    }
    with (
        _patch_day_gates(),
        patch(
            "data_sync_service.service.allocation.week_weights",
            return_value={"weekStart": "2026-08-03", "decision": {"w_cn": 0.4, "w_hk": 1.0}},
        ),
        patch.object(
            paper_s3,
            "fetch_last_ohlcv_batch",
            return_value={"600001.SH": [("2026-08-07", 10, 10, 10, 10.5, 1000)]},
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.resolve_next_open_fill",
            return_value=fill,
        ),
        patch.object(paper_s3, "insert_paper_trade", return_value={"id": "x"}) as ins,
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        summary = paper_s3.run_intake_s3(trade_date="2026-08-07")
    assert summary["inserted"] == 1
    assert summary["allocation"] == 0.4
    kw = ins.call_args.kwargs
    assert kw["sleeve_pct"] == pytest.approx(0.04)  # 0.10 * 0.4


def test_run_intake_s3_sleeve_env_scaled_uptrend_day() -> None:
    """D3: uptrend day → sleeve 10% * 1.25 = 12.5%."""
    fill = {
        "entry_date": "2026-08-08",
        "entry_price": 10.6,
        "pending_open_fill": False,
        "signal_snapshot": {"entryMode": "next_open", "pendingOpenFill": False},
    }
    with (
        _patch_day_gates(),
        patch.object(
            paper_s3,
            "get_cn_sentiment",
            return_value={
                "items": [
                    {
                        "riskMode": "hot",
                        "upCount": 300,
                        "downCount": 100,
                        "yesterdayLimitupPremium": 1.0,
                    }
                ]
            },
        ),
        patch.object(
            paper_s3,
            "_ret5_for",
            return_value=10.0,
        ),
        patch.object(
            paper_s3,
            "fetch_last_ohlcv_batch",
            return_value={"600001.SH": [("2026-08-07", 10, 10, 10, 10.5, 1000)]},
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.resolve_next_open_fill",
            return_value=fill,
        ),
        patch.object(paper_s3, "insert_paper_trade", return_value={"id": "x"}) as ins,
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        summary = paper_s3.run_intake_s3(trade_date="2026-08-07")
    assert summary["inserted"] == 1
    kw = ins.call_args.kwargs
    assert kw["sleeve_pct"] == pytest.approx(0.125)  # 0.10 * 1.25


def test_run_intake_s3_sleeve_env_scaled_fan_day() -> None:
    """D3: fan day → sleeve 10% * 0.75 = 7.5%."""
    fill = {
        "entry_date": "2026-08-08",
        "entry_price": 10.6,
        "pending_open_fill": False,
        "signal_snapshot": {"entryMode": "next_open", "pendingOpenFill": False},
    }
    with (
        _patch_day_gates(),
        patch.object(
            paper_s3,
            "get_cn_sentiment",
            return_value={
                "items": [
                    {
                        "riskMode": "normal",
                        "upCount": 100,
                        "downCount": 100,
                        "yesterdayLimitupPremium": 0.0,
                    }
                ]
            },
        ),
        patch.object(
            paper_s3,
            "_ret5_for",
            return_value=-5.0,
        ),
        patch.object(
            paper_s3,
            "fetch_last_ohlcv_batch",
            return_value={"600001.SH": [("2026-08-07", 10, 10, 10, 10.5, 1000)]},
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.resolve_next_open_fill",
            return_value=fill,
        ),
        patch.object(paper_s3, "insert_paper_trade", return_value={"id": "x"}) as ins,
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        summary = paper_s3.run_intake_s3(trade_date="2026-08-07")
    assert summary["inserted"] == 1
    kw = ins.call_args.kwargs
    assert kw["sleeve_pct"] == pytest.approx(0.075)  # 0.10 * 0.75


def test_env_position_scale_for_mapping() -> None:
    """D3: env → sleeve scale mapping (uptrend 1.25 / fan 0.75 / others 1.0)."""
    assert (
        paper_s3._env_position_scale_for(
            [{"riskMode": "hot", "upCount": 300, "downCount": 100, "yesterdayLimitupPremium": 1.0}]
        )
        == 1.25
    )
    assert (
        paper_s3._env_position_scale_for(
            [
                {
                    "riskMode": "normal",
                    "upCount": 100,
                    "downCount": 100,
                    "yesterdayLimitupPremium": 0.0,
                }
            ]
        )
        == 0.75
    )
    assert (
        paper_s3._env_position_scale_for(
            [
                {
                    "riskMode": "extreme_caution",
                    "upCount": 100,
                    "downCount": 100,
                    "yesterdayLimitupPremium": 0.0,
                }
            ]
        )
        == 1.0
    )  # weak env not mapped
    assert paper_s3._env_position_scale_for([]) == 1.0


def test_signal_snapshot_for_captures_flow_and_alpha(monkeypatch) -> None:
    """C4 seed: entry snapshot carries industry flow rank + alpha count."""
    from data_sync_service.service import portfolio_health as ph

    monkeypatch.setattr(
        ph,
        "_industry_flow_map",
        lambda day: {
            "通信": {"industry": "通信", "netInflow5d": -47.69, "rank5d": 26, "total": 31},
        },
    )
    monkeypatch.setattr(
        ph,
        "_alpha_events_for_symbols",
        lambda syms: {
            "CN:300628": [{"trend": "通信设备景气", "grade": "B"}],
        },
    )
    snap = paper_s3._signal_snapshot_for(
        symbol="CN:300628",
        industry="通信",
        trade_date="2026-08-12",
    )
    assert snap["industryRank5d"] == 26
    assert snap["industryTotal"] == 31
    assert snap["industryNetInflow5d"] == -47.69
    assert snap["alphaEvents"] == 1


def test_signal_snapshot_hk_normalizes_symbol(monkeypatch) -> None:
    from data_sync_service.service import portfolio_health as ph

    monkeypatch.setattr(ph, "_industry_flow_map", lambda day: {})
    monkeypatch.setattr(
        ph,
        "_alpha_events_for_symbols",
        lambda syms: {
            "HK:02099": [{"trend": "黄金牛市", "grade": "A"}],
        },
    )
    snap = paper_s3._signal_snapshot_for(
        symbol="HK:2099",
        industry=None,
        trade_date="2026-08-12",
    )
    assert snap["alphaEvents"] == 1


def test_signal_snapshot_none_when_no_data(monkeypatch) -> None:
    from data_sync_service.service import portfolio_health as ph

    monkeypatch.setattr(ph, "_industry_flow_map", lambda day: {})
    monkeypatch.setattr(ph, "_alpha_events_for_symbols", lambda syms: {})
    assert (
        paper_s3._signal_snapshot_for(
            symbol="CN:300628",
            industry="通信",
            trade_date="2026-08-12",
        )
        is None
    )


def test_build_s3_candidates_blocks_implicit_weak_breadth() -> None:
    """TIP-014: up/down < 0.5 with normal risk_mode blocks CN candidates."""
    with _patch_day_gates():
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        paper_s3.get_cn_sentiment.return_value = {
            "items": [
                {
                    "riskMode": "normal",
                    "upCount": 800,
                    "downCount": 3200,
                }
            ]
        }
        assert paper_s3.build_s3_candidates(trade_date="2026-08-07") == []


def test_build_s3_candidates_allows_balanced_breadth() -> None:
    """up/down = 1.0 with normal risk_mode → fan day; a pullback strong
    stock (RS>=0.7, 5d <= -3%) passes the dip filter."""
    with (
        _patch_day_gates(),
        patch.object(
            paper_s3,
            "fetch_last_ohlcv_batch",
            return_value={
                "600001.SH": [
                    ("2026-07-31", 11.0, 11.0, 11.0, 11.0, 1000),
                    ("2026-08-03", 11.0, 11.0, 11.0, 11.0, 1000),
                    ("2026-08-04", 11.0, 11.0, 11.0, 11.0, 1000),
                    ("2026-08-05", 11.0, 11.0, 11.0, 11.0, 1000),
                    ("2026-08-06", 11.0, 11.0, 11.0, 11.0, 1000),
                    ("2026-08-07", 10.5, 10.5, 10.5, 10.5, 1000),
                ]
            },
        ),
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        paper_s3.get_cn_sentiment.return_value = {
            "items": [
                {
                    "riskMode": "normal",
                    "upCount": 2000,
                    "downCount": 2000,
                    "yesterdayLimitupPremium": 0.5,
                }
            ]
        }
        out = paper_s3.build_s3_candidates(trade_date="2026-08-07")
        # 5d return = 10.5/11 - 1 = -4.5% <= -3% → dip passes
        assert [c["symbol"] for c in out] == [CN_A]


def test_build_s3_candidates_fan_day_rejects_momentum_names() -> None:
    """Fan day: a strong stock WITHOUT a pullback (5d >= -3%) is rejected."""
    with (
        _patch_day_gates(),
        patch.object(
            paper_s3,
            "fetch_last_ohlcv_batch",
            return_value={
                "600001.SH": [
                    ("2026-07-31", 10.0, 10.0, 10.0, 10.0, 1000),
                    ("2026-08-03", 10.0, 10.0, 10.0, 10.0, 1000),
                    ("2026-08-04", 10.0, 10.0, 10.0, 10.0, 1000),
                    ("2026-08-05", 10.0, 10.0, 10.0, 10.0, 1000),
                    ("2026-08-06", 10.0, 10.0, 10.0, 10.0, 1000),
                    ("2026-08-07", 10.6, 10.6, 10.6, 10.6, 1000),
                ]
            },
        ),
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        paper_s3.get_cn_sentiment.return_value = {
            "items": [
                {
                    "riskMode": "normal",
                    "upCount": 2000,
                    "downCount": 2000,
                    "yesterdayLimitupPremium": 0.5,
                }
            ]
        }
        out = paper_s3.build_s3_candidates(trade_date="2026-08-07")
        # 5d return = 10.6/10 - 1 = +6% → momentum name, fan day rejects
        assert out == []


def test_build_s3_candidates_uptrend_day_momentum_filter() -> None:
    """Uptrend day: a pullback strong stock (5d <= -3%) is rejected; a
    momentum stock (5d >= -3%) passes."""
    bars_pullback = {
        "600001.SH": [
            ("2026-07-31", 11.0, 11.0, 11.0, 11.0, 1000),
            ("2026-08-03", 11.0, 11.0, 11.0, 11.0, 1000),
            ("2026-08-04", 11.0, 11.0, 11.0, 11.0, 1000),
            ("2026-08-05", 11.0, 11.0, 11.0, 11.0, 1000),
            ("2026-08-06", 11.0, 11.0, 11.0, 11.0, 1000),
            ("2026-08-07", 10.5, 10.5, 10.5, 10.5, 1000),
        ]
    }
    with (
        _patch_day_gates(),
        patch.object(paper_s3, "fetch_last_ohlcv_batch", return_value=bars_pullback),
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        paper_s3.get_cn_sentiment.return_value = {
            "items": [
                {
                    "riskMode": "hot",
                    "upCount": 4000,
                    "downCount": 1000,
                    "yesterdayLimitupPremium": 2.0,
                }
            ]
        }
        # 5d = -4.5% → pullback → momentum filter rejects
        assert paper_s3.build_s3_candidates(trade_date="2026-08-07") == []


# ---------------------------------------------------------------------------
# OPT-148: HK T+2 settled-cash ledger + market-aware swap costs
# ---------------------------------------------------------------------------

HK_A = "HK:00001"
HK_TS = "00001.HK"


def test_swap_close_prices_hk_costs() -> None:
    """HK swap-out legs are priced at the HK round trip (0.90), not CN."""
    holds = [
        {
            "id": "h1",
            "symbol": HK_A,
            "source": "S3HK",
            "tsCode": HK_TS,
            "entryDate": "2026-07-01",
            "entryPrice": 10.0,
        }
    ]
    cands = [
        {
            "symbol": "HK:00002",
            "ts_code": "00002.HK",
            "score": 90.0,
            "rs": 0.9,
            "regime": "Strong",
            "industry": "银行",
        }
    ]
    with (
        patch.object(paper_s3, "close_paper_trade") as close,
        patch.object(paper_s3, "_holding_days_for", lambda e, d: 20),
    ):
        swapped, _ = paper_s3._swap_holds_for_candidates(
            day="2026-08-07",
            holds=holds,
            candidates=cands,
            rs_by_ts={HK_TS: 0.1, "00002.HK": 0.9},
            closes={HK_TS: 9.5, "00002.HK": 12.0},
            market="HK",
        )
    assert len(swapped) == 1
    kwargs = close.call_args.kwargs
    assert kwargs["costs_pct"] == pytest.approx(0.9754)
    assert kwargs["pnl_pct"] == pytest.approx(-5.0 - 0.9754)


def test_hk_settled_cash_empty_book() -> None:
    with (
        patch.object(paper_s3, "_s3_open_holds", return_value=[]),
        patch.object(paper_s3, "list_paper_trades", return_value=[]),
    ):
        out = paper_s3._hk_settled_cash(day="2026-08-07")
    assert out == {"ok": True, "settled": 1.0, "deployed": 0.0, "unsettled": 0.0}


def test_hk_settled_cash_freezes_recent_proceeds() -> None:
    opens = [{"symbol": HK_A, "source": "S3HK", "sleevePct": 0.10}]
    closes = [
        {
            "symbol": "HK:00002",
            "source": "S3HK",
            "sleevePct": 0.10,
            "entryPrice": 10.0,
            "closePrice": 10.0,
            "closeDate": "2026-08-06",
            "closeReason": "trailing_stop",
        },
        {
            "symbol": "HK:00003",
            "source": "S3HK",
            "sleevePct": 0.10,
            "entryPrice": 10.0,
            "closePrice": 11.0,
            "closeDate": "2026-08-06",
            "closeReason": "swapped",
        },
        {
            "symbol": "HK:00004",
            "source": "S3HK",
            "sleevePct": 0.10,
            "entryPrice": 10.0,
            "closePrice": 10.0,
            "closeDate": "2026-08-01",
            "closeReason": "max_hold",
        },
    ]
    with (
        patch.object(paper_s3, "_s3_open_holds", return_value=opens),
        patch.object(paper_s3, "list_paper_trades", return_value=closes),
        # 08-06 close is 1 session old, 08-01 close is 5 sessions old.
        patch.object(
            paper_s3, "_hk_session_count", side_effect=lambda a, b: 1 if a == "2026-08-06" else 5
        ),
    ):
        out = paper_s3._hk_settled_cash(day="2026-08-07")
    assert out["ok"] is True
    # swapped leg excluded, old leg settled: unsettled = 0.10 only.
    assert out["deployed"] == pytest.approx(0.10)
    assert out["unsettled"] == pytest.approx(0.10)
    assert out["settled"] == pytest.approx(0.80)


def test_hk_settled_cash_fails_open() -> None:
    with patch.object(paper_s3, "_s3_open_holds", side_effect=RuntimeError("db down")):
        out = paper_s3._hk_settled_cash(day="2026-08-07")
    assert out["ok"] is False


def _hk_intake(fill_px=10.5):
    fill = {
        "entry_date": "2026-08-08",
        "entry_price": fill_px,
        "pending_open_fill": False,
        "signal_snapshot": {"entryMode": "next_open"},
    }
    return (
        patch.object(
            paper_s3,
            "build_s3_candidates",
            return_value=[
                {
                    "symbol": HK_A,
                    "ts_code": HK_TS,
                    "score": 90.0,
                    "regime": "Strong",
                    "rs": 0.8,
                    "industry": "银行",
                }
            ],
        ),
        patch.object(paper_s3, "_s3_open_holds", return_value=[]),
        patch.object(paper_s3, "_lookup_stock_basic", return_value=({HK_TS: "测试H"}, {})),
        patch.object(
            paper_s3,
            "fetch_last_ohlcv_batch",
            return_value={HK_TS: [("2026-08-07", 10, 10, 10, 10.0, 1000)]},
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.resolve_next_open_fill", return_value=fill
        ),
        patch.object(paper_s3, "_signal_snapshot_for", return_value={}),
    )


def test_hk_session_count_escapes_like_wildcard() -> None:
    """psycopg uses %s placeholders: the LIKE pattern must be %%-escaped."""
    seen: dict[str, object] = {}

    class FakeCur:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, q, params):
            seen["q"] = q
            seen["params"] = params

        def fetchone(self):
            return [3]

    class FakeConn:
        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def cursor(self):
            return FakeCur()

    import data_sync_service.db as db_pkg

    with patch.object(db_pkg, "get_connection", return_value=FakeConn()):
        assert paper_s3._hk_session_count("2026-09-04", "2026-09-08") == 3
    assert "%%.HK" in str(seen["q"])
    assert seen["params"] == ("2026-09-04", "2026-09-08")


def test_hk_intake_skips_on_settle_lock() -> None:
    patches = _hk_intake() + (
        patch.object(
            paper_s3,
            "_hk_settled_cash",
            return_value={"ok": True, "settled": 0.0, "deployed": 1.0, "unsettled": 0.0},
        ),
        patch.object(paper_s3, "insert_paper_trade", side_effect=AssertionError("no insert")),
    )
    with (
        _patch_day_gates(),
        patches[0],
        patches[1],
        patches[2],
        patches[3],
        patches[4],
        patches[5],
        patches[6],
        patches[7],
    ):
        summary = paper_s3.run_intake_s3(trade_date="2026-08-07", market="HK")
    assert summary["inserted"] == 0
    assert summary["skippedReasons"].get("settle-lock") == 1


def test_hk_intake_inserts_when_settled() -> None:
    inserted: list[dict] = []

    def fake_insert(**kw):
        inserted.append(kw)
        return {"symbol": kw["symbol"]}

    patches = _hk_intake() + (
        patch.object(
            paper_s3,
            "_hk_settled_cash",
            return_value={"ok": True, "settled": 1.0, "deployed": 0.0, "unsettled": 0.0},
        ),
        patch.object(paper_s3, "insert_paper_trade", side_effect=fake_insert),
    )
    with (
        _patch_day_gates(),
        patches[0],
        patches[1],
        patches[2],
        patches[3],
        patches[4],
        patches[5],
        patches[6],
        patches[7],
    ):
        summary = paper_s3.run_intake_s3(trade_date="2026-08-07", market="HK")
    assert summary["inserted"] == 1
    assert inserted[0]["source"] == "S3HK"
    assert summary["settledCash"] == pytest.approx(1.0)


def test_circuit_blocked_hk_losing_streak() -> None:
    """TIP-016 B: HK book evaluated separately — HK losers block HK entries."""
    closed = [
        {
            "symbol": "HK:00001",
            "status": "closed",
            "closeDate": "2026-07-20",
            "close_date": "2026-07-20",
            "pnlPct": -6.0,
            "pnl_pct": -6.0,
        },
        {
            "symbol": "HK:00700",
            "status": "closed",
            "closeDate": "2026-07-25",
            "close_date": "2026-07-25",
            "pnlPct": -5.5,
            "pnl_pct": -5.5,
        },
        {
            "symbol": "HK:01801",
            "status": "closed",
            "closeDate": "2026-08-01",
            "close_date": "2026-08-01",
            "pnlPct": -14.0,
            "pnl_pct": -14.0,
        },
    ]
    with patch("data_sync_service.service.paper_s3.list_paper_trades", return_value=closed) as m:
        assert paper_s3._circuit_blocked(as_of="2026-08-07", market="HK") is True
        assert "source" not in m.call_args.kwargs


def test_circuit_hk_ignores_cn_book() -> None:
    """HK circuit reads only the HK book — CN losers must not block HK."""
    closed = [
        {
            "symbol": "CN:600001",
            "status": "closed",
            "closeDate": "2026-07-20",
            "close_date": "2026-07-20",
            "pnlPct": -30.0,
            "pnl_pct": -30.0,
        },
    ]
    with patch("data_sync_service.service.paper_s3.list_paper_trades", return_value=closed):
        # only 1 trade (< 3 min) and wrong book for HK -> open
        assert paper_s3._circuit_blocked(as_of="2026-08-07", market="HK") is False
        # default stays CN for existing callers
        assert paper_s3._circuit_blocked(as_of="2026-08-07") is False


class TestPoolCaliber:
    """OPT-209: gate-free observation pool (score≥65 & RS only, CN+HK)."""

    def test_pool_ignores_regime_flow_and_keeps_held(self) -> None:
        with _patch_day_gates(regime="Weak", flow_ok=False, mainline=[]):
            paper_s3._load_today_scores.return_value = {CN_A: 90.0, CN_B: 40.0}
            with patch.object(paper_s3, "_live_held_symbols", return_value={CN_A}):
                live = paper_s3.build_s3_candidates(trade_date="2026-08-07")
                pool = paper_s3.build_s3_candidates(trade_date="2026-08-07", gate_mode="pool")
        assert live == []
        assert [c["symbol"] for c in pool] == [CN_A]
        assert pool[0]["score"] == 90.0

    def test_pool_ranks_by_score_then_rs_and_caps(self) -> None:
        day = "2026-08-07"
        with _patch_day_gates():
            paper_s3._load_today_scores.return_value = {CN_A: 90.0, CN_B: 90.0}
            with patch.object(
                paper_s3,
                "_load_rs_ranks",
                lambda cfg, cal, universe: {
                    day: {ts: (0.7 if ts.startswith("600002") else 0.9) for ts in universe}
                },
            ):
                pool = paper_s3.build_s3_candidates(trade_date=day, gate_mode="pool")
                capped = paper_s3.build_s3_candidates(
                    trade_date=day, gate_mode="pool", max_positions=1
                )
        assert [c["symbol"] for c in pool] == [CN_A, CN_B]  # 0.9 RS first
        assert [c["symbol"] for c in capped] == [CN_A]

    def test_pool_respects_rs_floor_and_board_exclude(self) -> None:
        day = "2026-08-07"
        with _patch_day_gates():
            paper_s3._load_today_scores.return_value = {
                CN_A: 90.0,
                CN_B: 99.0,
                "CN:300001": 99.0,
            }
            with patch.object(
                paper_s3,
                "_load_rs_ranks",
                lambda cfg, cal, universe: {
                    day: {ts: (0.4 if ts.startswith("600002") else 0.9) for ts in universe}
                },
            ):
                pool = paper_s3.build_s3_candidates(trade_date=day, gate_mode="pool")
        assert [c["symbol"] for c in pool] == [CN_A]


def test_build_s3_candidates_enforces_liquidity_floor() -> None:
    day = "2026-08-07"
    with (
        _patch_day_gates(),
        patch.object(
            paper_s3,
            "_load_avg_amount",
            return_value={day: {"600001.SH": 0.4, "600002.SH": 0.8}},
        ),
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0, CN_B: 80.0}
        out = paper_s3.build_s3_candidates(trade_date=day)
    assert [c["symbol"] for c in out] == [CN_B]

    # Missing 60-day turnover is fail-closed (same as the engine).
    with (
        _patch_day_gates(),
        patch.object(
            paper_s3,
            "_load_avg_amount",
            return_value={day: {"600002.SH": 0.8}},
        ),
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0, CN_B: 80.0}
        out = paper_s3.build_s3_candidates(trade_date=day)
    assert [c["symbol"] for c in out] == [CN_B]


def test_s3_open_budget_counts_exposure_but_not_add_slots() -> None:
    holds = [
        {**_s3_hold(CN_A, "600001.SH", 10.0), "sleevePct": 0.10},
        {
            **_s3_hold(CN_A, "600001.SH", 10.0, why="S-3 pyramid-add (main leg +8%)"),
            "sleevePct": 0.05,
        },
        {**_s3_hold(CN_B, "600002.SH", 10.0), "sleevePct": 0.10},
    ]
    assert paper_s3._s3_main_leg_symbols(holds) == {CN_A, CN_B}
    assert paper_s3._s3_open_exposure(holds) == pytest.approx(0.25)


def test_s3_row_sleeve_pct_normalizes_percent_and_fraction() -> None:
    assert paper_s3._s3_row_sleeve_pct({"sleevePct": 10.0}) == pytest.approx(0.10)
    assert paper_s3._s3_row_sleeve_pct({"sleevePct": 0.10}) == pytest.approx(0.10)
    assert paper_s3._s3_row_sleeve_pct({"sleeve_pct": 5.0}) == pytest.approx(0.05)
    assert paper_s3._s3_row_sleeve_pct({}) == pytest.approx(paper_s3.S3_POSITION_PCT)


def test_pyramid_add_uses_stored_main_sleeve_and_respects_cash_cap() -> None:
    holds = [{**_s3_hold(CN_A, "600001.SH", 10.0), "sleevePct": 0.125}]
    with (
        patch.object(paper_s3, "insert_paper_trade") as insert,
        patch.object(paper_s3, "PYRAMID_ENABLED", True),
    ):
        n = paper_s3._pyramid_adds(
            day="2026-08-07",
            holds=holds,
            closes={"600001.SH": 11.0},
            sleeve_scale=0.4,
        )
    assert n == 1
    assert insert.call_args.kwargs["sleeve_pct"] == pytest.approx(0.0625)

    # 96% main + 48% add > 100%: no add.
    full_book = [{**_s3_hold(CN_A, "600001.SH", 10.0), "sleevePct": 0.96}]
    with (
        patch.object(paper_s3, "insert_paper_trade") as insert,
        patch.object(paper_s3, "PYRAMID_ENABLED", True),
    ):
        n = paper_s3._pyramid_adds(
            day="2026-08-07",
            holds=full_book,
            closes={"600001.SH": 11.0},
        )
    assert n == 0
    insert.assert_not_called()


def _intake_fill():
    return {
        "entry_date": "2026-08-08",
        "entry_price": 10.6,
        "pending_open_fill": False,
        "signal_snapshot": {"entryMode": "next_open", "pendingOpenFill": False},
    }


def test_run_intake_s3_stops_at_max_positions() -> None:
    holds = [
        {
            "symbol": f"CN:6001{i:02d}",
            "tsCode": f"6001{i:02d}.SH",
            "entryPrice": 10.0,
            "sleevePct": 0.05,
            "whyAtEntry": "",
        }
        for i in range(10)
    ]
    with (
        _patch_day_gates(),
        patch.object(paper_s3, "_s3_open_holds", return_value=holds),
        patch.object(paper_s3, "insert_paper_trade") as insert,
        patch.object(
            paper_s3,
            "fetch_last_ohlcv_batch",
            return_value={"600001.SH": [("2026-08-07", 10, 10, 10, 10.5, 1000)]},
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.resolve_next_open_fill",
            return_value=_intake_fill(),
        ),
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        summary = paper_s3.run_intake_s3(trade_date="2026-08-07")
    assert summary["inserted"] == 0
    assert summary["skippedReasons"]["sleeve"] == 1
    insert.assert_not_called()


def test_run_intake_s3_clamps_max_positions_to_s3_cap() -> None:
    scores = {f"CN:6001{i:02d}": 95.0 - i for i in range(15)}
    inserted: list[dict] = []

    def fake_insert(**kw):
        inserted.append(kw)
        return {"symbol": kw["symbol"]}

    with (
        _patch_day_gates(),
        patch.object(paper_s3, "insert_paper_trade", side_effect=fake_insert),
        patch.object(paper_s3, "_lookup_stock_basic", return_value=({}, {})),
        patch.object(
            paper_s3,
            "fetch_last_ohlcv_batch",
            side_effect=lambda ts_codes, days=2: {
                ts: [("2026-08-07", 10, 10, 10, 10.5, 1000)] for ts in ts_codes
            },
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.resolve_next_open_fill",
            return_value=_intake_fill(),
        ),
    ):
        paper_s3._load_today_scores.return_value = scores
        summary = paper_s3.run_intake_s3(trade_date="2026-08-07", max_positions=20)
    assert paper_s3.S3_MAX_POSITIONS == 10
    assert len(inserted) == 10
    assert summary["inserted"] == 10
    assert summary["candidates"] == 10


def test_s3_intake_route_defaults_to_s3_max_and_rejects_bypass() -> None:
    from fastapi.testclient import TestClient  # type: ignore[import-not-found]

    from data_sync_service.main import app  # type: ignore[import-not-found]

    client = TestClient(app)
    with patch(
        "data_sync_service.api.v1_business_routes.run_intake_s3",
        return_value={"inserted": 0},
    ) as m:
        resp = client.post("/v1/paper/s3-intake")
        assert resp.status_code == 200
        assert m.call_args.kwargs["max_positions"] == paper_s3.S3_MAX_POSITIONS == 10

        blocked = client.post("/v1/paper/s3-intake?maxPositions=20")
        assert blocked.status_code == 422


def test_run_intake_s3_stops_at_cash_cap() -> None:
    holds = [
        {
            **_s3_hold("CN:600099", "600099.SH", 10.0),
            "sleevePct": 0.95,
        }
    ]
    with (
        _patch_day_gates(),
        patch.object(paper_s3, "_s3_open_holds", return_value=holds),
        patch.object(paper_s3, "insert_paper_trade") as insert,
        patch.object(
            paper_s3,
            "fetch_last_ohlcv_batch",
            return_value={"600001.SH": [("2026-08-07", 10, 10, 10, 10.5, 1000)]},
        ),
        patch(
            "data_sync_service.service.paper_entry_fill.resolve_next_open_fill",
            return_value=_intake_fill(),
        ),
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        summary = paper_s3.run_intake_s3(trade_date="2026-08-07")
    assert summary["inserted"] == 0
    assert summary["skippedReasons"]["cash_cap"] == 1
    insert.assert_not_called()


def test_run_intake_s3_fails_closed_when_holdings_snapshot_fails() -> None:
    with (
        _patch_day_gates(),
        patch.object(paper_s3, "_s3_open_holds", side_effect=RuntimeError("db down")),
        patch.object(paper_s3, "insert_paper_trade") as insert,
    ):
        paper_s3._load_today_scores.return_value = {CN_A: 90.0}
        summary = paper_s3.run_intake_s3(trade_date="2026-08-07")
    assert summary["inserted"] == 0
    assert summary["skippedReasons"]["holdings-unavailable"] == 1
    insert.assert_not_called()


def test_circuit_reads_only_its_own_s3_source() -> None:
    with patch("data_sync_service.service.paper_s3.list_paper_trades", return_value=[]) as m:
        assert paper_s3._circuit_blocked(as_of="2026-08-07", market="HK") is False
    m.assert_called_once_with(status="closed", limit=None)


def test_circuit_ignores_parking_rows_tagged_source_s3() -> None:
    closed = [
        {
            "symbol": "ETF:511260",
            "status": "closed",
            "closeDate": "2026-08-01",
            "pnlPct": -30.0,
        }
    ] * 3
    with patch("data_sync_service.service.paper_s3.list_paper_trades", return_value=closed):
        assert paper_s3._circuit_blocked(as_of="2026-08-07") is False


def _legacy_closed_losers(symbol_prefix: str):
    return [
        {
            "symbol": f"{symbol_prefix}{i}",
            "source": None,
            "status": "closed",
            "closeDate": d,
            "pnlPct": pnl,
        }
        for i, (d, pnl) in enumerate(
            [
                ("2026-07-20", -8.0),
                ("2026-07-25", -8.0),
                ("2026-08-01", -9.0),
            ]
        )
    ]


def test_circuit_counts_legacy_null_source_rows_by_symbol_market() -> None:
    cn_rows = _legacy_closed_losers("CN:60090")
    with patch("data_sync_service.service.paper_s3.list_paper_trades", return_value=cn_rows):
        assert paper_s3._circuit_blocked(as_of="2026-08-07", market="CN") is True
        assert paper_s3._circuit_blocked(as_of="2026-08-07", market="HK") is False

    hk_rows = _legacy_closed_losers("HK:0009")
    with patch("data_sync_service.service.paper_s3.list_paper_trades", return_value=hk_rows):
        assert paper_s3._circuit_blocked(as_of="2026-08-07", market="HK") is True
        assert paper_s3._circuit_blocked(as_of="2026-08-07", market="CN") is False


def test_circuit_ignores_legacy_null_source_parking_etf_rows() -> None:
    closed = [
        {
            "symbol": sym,
            "source": None,
            "status": "closed",
            "closeDate": "2026-08-01",
            "pnlPct": -30.0,
        }
        for sym in ("ETF:513350", "511260.SH", "518880", "513110.SH", "513100")
    ]
    with patch("data_sync_service.service.paper_s3.list_paper_trades", return_value=closed):
        assert paper_s3._circuit_blocked(as_of="2026-08-07", market="CN") is False
        assert paper_s3._circuit_blocked(as_of="2026-08-07", market="HK") is False


def test_s3_open_holds_reads_full_source_book() -> None:
    rows = [
        {"symbol": CN_A, "source": "S3"},
        {"symbol": CN_B, "source": "S3HK"},
        {
            "symbol": "ETF:511260",
            "source": "S3",
            "whyAtEntry": "multi-sleeve: BOND10 mom60 1.19% 60/200+5d",
            "sleevePct": 100.0,
        },
    ]
    with patch("data_sync_service.db.paper_trading.list_paper_trades", return_value=rows) as m:
        assert paper_s3._s3_open_holds("S3") == [rows[0]]
    m.assert_called_once_with(status="open", source="S3", limit=None)
