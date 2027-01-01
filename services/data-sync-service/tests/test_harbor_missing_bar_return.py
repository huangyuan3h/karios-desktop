"""Missing-bar / suspension accounting in ``harbor.parking_replay``.

The replay calendar is the union of all ETF sessions, so a held ETF can have
no bar on a calendar day (halt, or a 1:5 split day that did not trade). Its
valuation must carry the last available close: the halt day books 0 and the
resumption day books the full move from the last tradable close. Pure unit
tests on synthetic panels; no DB / network.
"""

from __future__ import annotations

from datetime import date, timedelta

import pytest

from data_sync_service.service.harbor import (
    MULTI_TS,
    parking_replay,
)

GOLD = MULTI_TS["GOLD"]
OIL = MULTI_TS["OIL"]
BOND10 = MULTI_TS["BOND10"]
NASDAQ = "513100.SH"


def _days(n: int, start: date = date(2024, 1, 1)) -> list[str]:
    out: list[str] = []
    d = start
    while len(out) < n:
        if d.weekday() < 5:
            out.append(d.isoformat())
        d += timedelta(days=1)
    return out


def _rising_panel(days: list[str]) -> dict[str, dict[str, float]]:
    """Three steadily rising legs; GOLD has the strongest mom60 -> held."""
    n = len(days)
    return {
        GOLD: {d: 100.0 * (1.0005**i) for i, d in enumerate(days)},
        OIL: {d: 100.0 + 5.0 * i / (n - 1) for i, d in enumerate(days)},
        BOND10: {d: 100.0 + 1.5 * i / (n - 1) for i, d in enumerate(days)},
    }


class TestMissingBarReturn:
    def test_resumption_day_books_full_gap_move_once(self) -> None:
        days = _days(300)
        px = _rising_panel(days)
        gap = 260
        gap_day = days[gap]
        resumption = days[gap + 1]
        last_valid = days[gap - 1]
        px[GOLD].pop(gap_day)  # GOLD suspended while the union calendar trades

        recs = parking_replay(px, days)
        by_date = {r["date"]: r for r in recs}

        # Halt day: no bar -> carry last close, 0 return, still held.
        halt_rec = by_date[gap_day]
        assert halt_rec["pick_key"] == "GOLD"
        assert halt_rec["parking_ret"] == pytest.approx(0.0, abs=1e-15)

        # Resumption day: full move from the last valid close before the halt.
        expected = px[GOLD][resumption] / px[GOLD][last_valid] - 1.0
        assert expected > 0.0
        resume_rec = by_date[resumption]
        assert resume_rec["pick_key"] == "GOLD"
        assert resume_rec["parking_ret"] == pytest.approx(expected, rel=1e-12)

        # No double count: halt day (0) x resumption day factor == gap move.
        growth = (1.0 + halt_rec["parking_ret"]) * (1.0 + resume_rec["parking_ret"])
        assert growth == pytest.approx(px[GOLD][resumption] / px[GOLD][last_valid], rel=1e-12)

    def test_split_style_adjusted_series_with_suspension_gap(self) -> None:
        # 513100-style 1:5 split: raw price resets on the resumption day while
        # close_adj stays continuous; the split day itself has no bar. The
        # adjusted basis must still book the resumption move from the last
        # valid close instead of dropping it.
        days = _days(300)
        n = len(days)
        split_idx = 250
        split_day = days[split_idx]
        resumption = days[split_idx + 1]
        last_valid = days[split_idx - 1]

        base = [100.0 * (1.001**i) for i in range(n)]
        raw: dict[str, float] = {}
        adj: dict[str, float] = {}
        for i, d in enumerate(days):
            factor = 1.0 if i < split_idx else 5.0
            r = base[i] / 5.0 if i >= split_idx else base[i]
            raw[d] = r
            adj[d] = factor
        closes_adj = {d: raw[d] * adj[d] for i, d in enumerate(days) if i != split_idx}
        # Raw basis is discontinuous across the gap; adjusted basis is not.
        assert raw[resumption] / raw[last_valid] < 0.25
        assert closes_adj[resumption] / closes_adj[last_valid] > 1.0

        px = {
            GOLD: {d: 100.0 + 5.0 * i / (n - 1) for i, d in enumerate(days)},
            OIL: {d: 100.0 + 4.0 * i / (n - 1) for i, d in enumerate(days)},
            BOND10: {d: 100.0 + 3.0 * i / (n - 1) for i, d in enumerate(days)},
            NASDAQ: closes_adj,
        }
        assert split_day not in px[NASDAQ]

        recs = parking_replay(px, days)
        by_date = {r["date"]: r for r in recs}

        assert by_date[split_day]["pick_key"] == "NASDAQ"
        assert by_date[split_day]["parking_ret"] == pytest.approx(0.0, abs=1e-15)

        expected = closes_adj[resumption] / closes_adj[last_valid] - 1.0
        assert expected > 0.0
        resume_rec = by_date[resumption]
        assert resume_rec["pick_key"] == "NASDAQ"
        assert resume_rec["pick_ts"] == NASDAQ
        assert resume_rec["parking_ret"] == pytest.approx(expected, rel=1e-12)

    def test_no_missing_bars_matches_hand_computed_returns(self) -> None:
        days = _days(205)
        px = {
            GOLD: {d: 100.0 + i for i, d in enumerate(days)},
            OIL: {d: 100.0 + 0.5 * i for i, d in enumerate(days)},
            BOND10: {d: 100.0 + 0.1 * i for i, d in enumerate(days)},
        }
        recs = parking_replay(px, days)
        by_date = {r["date"]: r for r in recs}

        # Before 200 bars exist on the prev session the sleeve sits in REPO.
        for i in range(1, 200):
            rec = by_date[days[i]]
            assert rec["pick_key"] == "REPO"
            assert rec["parking_ret"] == 0.0

        expected_returns = {
            days[200]: 300.0 / 299.0 - 1.0,
            days[201]: 301.0 / 300.0 - 1.0,
            days[202]: 302.0 / 301.0 - 1.0,
            days[203]: 303.0 / 302.0 - 1.0,
            days[204]: 304.0 / 303.0 - 1.0,
        }
        for d, ret in expected_returns.items():
            rec = by_date[d]
            assert rec["pick_key"] == "GOLD"
            assert rec["trail_exit"] is False
            assert rec["parking_ret"] == pytest.approx(ret, rel=1e-12)
        assert by_date[days[200]]["sides"] == 1
        assert all(by_date[d]["sides"] == 0 for d in list(expected_returns)[1:])

        nav = 1.0
        for ret in expected_returns.values():
            nav *= 1.0 + ret
        assert nav == pytest.approx(304.0 / 299.0, rel=1e-12)


class TestMissingPrevBarPeak:
    def test_entry_peak_uses_last_available_close_when_prev_is_halt(self) -> None:
        # OIL becomes the pick only as of prev=day250: GOLD drops 6% on day250
        # (under the 8% trail), while OIL has no bar that day and its stale
        # day249 close leads. The rotation happens on day251; OIL then drops
        # 10% on day251, so the trail must fire on day252 from peak=day249
        # close, not from peak=0.0.
        days = _days(300)
        n = len(days)
        p_idx = 250
        p_day = days[p_idx]
        entry_day = days[p_idx + 1]
        next_day = days[p_idx + 2]

        gold: dict[str, float] = {}
        for i, d in enumerate(days):
            v = 100.0 * (1.002**i)
            if i == p_idx:
                v = gold[days[p_idx - 1]] * 0.94  # -6%, below 8% trail
            gold[d] = v

        oil: dict[str, float] = {}
        for i, d in enumerate(days):
            if i < 225:
                v = 100.0
            elif i <= 249:
                v = 100.0 + 9.5 * (i - 225) / 24.0
            elif i == 251:
                v = 100.0 + 9.5 * (249 - 225) / 24.0
                v *= 0.90  # -10% on the first bar after the halt
            else:
                v = 100.0 + 9.5 * (249 - 225) / 24.0
                v *= 0.90
            oil[d] = v
        # Halt day: no OIL bar at all.
        oil.pop(p_day)
        assert entry_day in oil and next_day in oil

        px = {
            GOLD: gold,
            OIL: oil,
            BOND10: {d: 100.0 + 3.0 * i / (n - 1) for i, d in enumerate(days)},
        }
        recs = parking_replay(px, days)
        by_date = {r["date"]: r for r in recs}

        assert by_date[days[p_idx - 1]]["pick_key"] == "GOLD"
        entry_rec = by_date[entry_day]
        assert entry_rec["pick_key"] == "OIL"
        assert entry_rec["sides"] == 2  # sell GOLD + buy OIL
        # Resumption-day return catches the full move from day249 to day251.
        expected_entry_ret = oil[entry_day] / oil[days[249]] - 1.0
        assert entry_rec["parking_ret"] == pytest.approx(expected_entry_ret, rel=1e-12)
        assert expected_entry_ret == pytest.approx(-0.10, abs=1e-12)

        # Trail uses the correctly initialised peak (day249 close).
        trail_rec = by_date[next_day]
        assert trail_rec["trail_exit"] is True
        assert trail_rec["pick_key"] == "REPO"
