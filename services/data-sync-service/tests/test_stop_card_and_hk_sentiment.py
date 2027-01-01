"""Regression: parking-leg stop cards in judgment-brief + HK rows in A-share sentiment."""

from __future__ import annotations

from datetime import date

from data_sync_service.service import agent_brief as ab
from data_sync_service.service import market_sentiment as ms


def _card(symbol: str, **kw):
    base = {"symbol": symbol, "action": "EXIT", "why": "HARD_STOP_HIT"}
    base.update(kw)
    return base


# --- Bug 1: parking legs ---------------------------------------------------


def test_511260_stop_equal_price_is_not_must_act() -> None:
    # 2027-01-01 07:22 snapshot: hardStop == currentPrice == 134.704.
    cards = [
        _card(
            "ETF:511260",
            hardStop=134.704,
            exitStop=134.704,
            peak=137.143,
            currentPrice=134.704,
            positionPct=92.65,
        )
    ]
    out = ab._reconcile_parking_stop_cards(cards)
    assert out[0]["action"] == "HOLD"
    assert out[0]["why"] == "PARKING_TRAIL_HOLD"
    assert out[0]["snapshotWhy"] == "HARD_STOP_HIT"
    assert out[0]["parkingTrailLine"] == round(137.143 * 0.92, 6)
    _, att = ab._rank_attention_cards(out, gate=None)
    assert not att.get("mustAct")


def test_518880_structural_stop_above_price_is_not_must_act() -> None:
    cards = [
        _card(
            "ETF:518880",
            hardStop=7.406963,
            exitStop=7.406963,
            peak=7.385,
            currentPrice=7.297,
            positionPct=2.29,
        )
    ]
    out = ab._reconcile_parking_stop_cards(cards)
    assert out[0]["action"] == "HOLD"
    _, att = ab._rank_attention_cards(out, gate=None)
    assert att["counts"]["mustAct"] == 0


def test_real_parking_trail_breach_stays_exit() -> None:
    cards = [
        _card(
            "ETF:518880",
            hardStop=7.4,
            peak=8.0,
            currentPrice=7.3,  # < 8.0 * 0.92 = 7.36
            positionPct=2.29,
        )
    ]
    out = ab._reconcile_parking_stop_cards(cards)
    assert out[0]["action"] == "EXIT"
    _, att = ab._rank_attention_cards(out, gate=None)
    assert att["counts"]["mustAct"] == 1


def test_non_parking_etf_stop_card_untouched() -> None:
    cards = [_card("ETF:510300", hardStop=4.2, peak=4.3, currentPrice=4.0, positionPct=2.0)]
    assert ab._reconcile_parking_stop_cards(cards) == cards


# --- Bug 2: HK rows in A-share sentiment ------------------------------------


class _Cur:
    def __init__(self, rows, log):
        self.rows = rows
        self.log = log

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def execute(self, sql, params=None):
        self.log.append((sql, params))

    def fetchall(self):
        return self.rows


class _Conn:
    def __init__(self, rows, log):
        self.rows = rows
        self.log = log

    def __enter__(self):
        return self

    def __exit__(self, *a):
        return False

    def cursor(self):
        return _Cur(self.rows, self.log)


def _patch_db(monkeypatch, rows):
    log: list = []
    monkeypatch.setattr(ms, "ensure_daily", lambda: None)
    monkeypatch.setattr(ms, "ensure_stock_basic", lambda: None)
    monkeypatch.setattr(ms, "get_connection", lambda: _Conn(rows, log))
    return log


# (ts_code, pre_close, high, close, pct_chg, name)
_ROWS = [
    # A-share: touched limit, closed at limit
    ("600001.SH", 10.0, 11.0, 11.0, 10.0, "A1"),
    # A-share: touched limit, closed below -> failed
    ("000001.SZ", 10.0, 11.0, 10.5, 5.0, "A2"),
    # HK: +12% high, closed +3% -> would count as touched-not-closed if mixed in
    ("00700.HK", 100.0, 112.0, 103.0, 3.0, "HK1"),
    ("09988.HK", 100.0, 115.0, 101.0, 1.0, "HK2"),
    ("01234.HK", 100.0, 111.0, 110.5, 10.5, "HK3"),
]


def test_daily_rows_for_sentiment_filters_hk_in_sql(monkeypatch) -> None:
    log = _patch_db(monkeypatch, _ROWS)
    rows = ms._daily_rows_for_date(date(2026, 12, 30))
    sql, params = log[0]
    assert "NOT LIKE" in sql and "%.HK" in params
    assert [r[0] for r in rows] == ["600001.SH", "000001.SZ"]


def test_failed_limitup_rate_excludes_hk(monkeypatch) -> None:
    _patch_db(monkeypatch, _ROWS)
    rate, ever, closed = ms._failed_limitup_rate_from_db(date(2026, 12, 30))
    assert (ever, closed) == (2, 1)
    assert rate == 50.0


def test_close_limit_up_pool_excludes_hk(monkeypatch) -> None:
    _patch_db(monkeypatch, _ROWS)
    pool = ms._close_limit_up_pool_codes(date(2026, 12, 29))
    assert pool == ["600001.SH"]


def test_is_cn_a_share_ts_code() -> None:
    assert ms._is_cn_a_share_ts_code("600001.SH")
    assert ms._is_cn_a_share_ts_code("830001.BJ")
    assert not ms._is_cn_a_share_ts_code("00700.HK")
    assert not ms._is_cn_a_share_ts_code("")
