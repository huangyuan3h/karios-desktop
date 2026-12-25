from datetime import date
from unittest.mock import patch

import data_sync_service.service.market_sentiment as ms


def test_intraday_breadth_cache_skips_second_quote_fetch() -> None:
    ms._INTRADAY_BREADTH_CACHE.clear()
    calls = {"n": 0}

    def _quotes(_part):
        calls["n"] += 1
        return {
            "ok": True,
            "items": [{"pct_chg": "1", "volume": "100", "amount": "1000"} for _ in range(1500)],
        }

    with patch.object(ms, "fetch_stock_ts_codes", return_value=["000001.SZ"] * 60):
        with patch.object(ms, "fetch_realtime_quotes", side_effect=_quotes):
            d = date(2026, 6, 18)
            first = ms.fetch_cn_market_breadth_intraday(d)
            second = ms.fetch_cn_market_breadth_intraday(d)
    assert first["date"] == "2026-06-18"
    assert first["total_count"] == 3000
    assert second["date"] == "2026-06-18"
    assert calls["n"] == 2
    ms._INTRADAY_BREADTH_CACHE.clear()


def test_intraday_breadth_cache_does_not_store_partial_snapshot() -> None:
    ms._INTRADAY_BREADTH_CACHE.clear()
    calls = {"n": 0}

    def _quotes(_part):
        calls["n"] += 1
        return {"ok": True, "items": [{"pct_chg": "1", "volume": "100", "amount": "1000"}]}

    with patch.object(ms, "fetch_stock_ts_codes", return_value=["000001.SZ"]):
        with patch.object(ms, "fetch_realtime_quotes", side_effect=_quotes):
            d = date(2026, 6, 18)
            first = ms.fetch_cn_market_breadth_intraday(d)
            second = ms.fetch_cn_market_breadth_intraday(d)
    assert first["total_count"] == 1 and second["total_count"] == 1
    assert calls["n"] == 2
    assert "2026-06-18" not in ms._INTRADAY_BREADTH_CACHE
