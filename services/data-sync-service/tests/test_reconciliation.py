"""Reconciliation service tests (2026-08-11): reconcile_day + run_and_persist."""

from __future__ import annotations

from unittest.mock import patch

from data_sync_service.service import reconciliation as recon


def _fake_run(**overrides):
    """A fake simulate() result: BacktestRun-like object with positions_by_day."""

    class _Run:
        positions_by_day = [
            {
                "date": "2026-08-07",
                "positions": [
                    {
                        "symbol": "CN:600001",
                        "market": "CN",
                        "ts_code": "600001.SH",
                        "entry_date": "2026-08-05",
                        "score_at_entry": 88.0,
                        "position_pct": 0.1,
                    },
                    {
                        "symbol": "CN:600002",
                        "market": "CN",
                        "ts_code": "600002.SH",
                        "entry_date": "2026-08-06",
                        "score_at_entry": 80.0,
                        "position_pct": 0.1,
                    },
                ],
            }
        ]

    for k, v in overrides.items():
        setattr(_Run, k, v)
    return _Run()


def test_reconcile_day_matches_paper(monkeypatch) -> None:
    paper = [
        {
            "symbol": "CN:600001",
            "status": "open",
            "entryDate": "2026-08-05",
            "market": "CN",
            "source": "S3",
        },
        # CN:600002 held per backtest but NOT in paper → missing.
    ]
    monkeypatch.setattr(recon, "list_paper_trades", lambda **_kwargs: paper)
    with (
        patch.object(recon, "simulate", return_value=_fake_run()),
        patch.object(recon, "BacktestData", return_value=None),
    ):
        out = recon.reconcile_day("2026-08-07")
    m = out["markets"]["CN"]
    assert m["expected"] == 2
    assert m["actual"] == 1
    assert m["aligned"] == 1
    assert m["missing"] == 1
    assert m["extra"] == 0
    assert m["alignedList"][0]["entrySkew"] is False
    assert m["missingList"][0]["symbol"] == "CN:600002"


def test_reconcile_day_entry_skew_and_extra(monkeypatch) -> None:
    paper = [
        {
            "symbol": "CN:600001",
            "status": "open",
            "entryDate": "2026-08-07",
            "market": "CN",
            "source": "S3",
        },  # entry skew vs backtest 08-05
        {
            "symbol": "CN:600003",
            "status": "open",
            "entryDate": "2026-08-06",
            "market": "CN",
            "source": "S3",
        },  # extra vs backtest
    ]
    monkeypatch.setattr(recon, "list_paper_trades", lambda **_kwargs: paper)
    with (
        patch.object(recon, "simulate", return_value=_fake_run()),
        patch.object(recon, "BacktestData", return_value=None),
    ):
        out = recon.reconcile_day("2026-08-07")
    m = out["markets"]["CN"]
    assert m["aligned"] == 1 and m["alignedList"][0]["entrySkew"] is True
    assert m["extra"] == 1 and m["extraList"][0]["source"] == "S3"
    assert m["missing"] == 1


def test_paper_holdings_excludes_other_sources_and_reads_full_book(monkeypatch) -> None:
    rows = [
        {"symbol": "CN:600001", "source": "S3", "status": "open", "entryDate": "2026-08-05"},
        {"symbol": "HK:00700", "source": "S3HK", "status": "open", "entryDate": "2026-08-05"},
        {"symbol": "CN:600002", "source": "TV", "status": "open", "entryDate": "2026-08-05"},
        {"symbol": "CN:600003", "source": "ALPHA", "status": "open", "entryDate": "2026-08-05"},
        {"symbol": "CN:600004", "source": "MANUAL", "status": "open", "entryDate": "2026-08-05"},
        {"symbol": "ETF:513350", "source": "S3", "status": "open", "entryDate": "2026-08-05"},
    ]
    seen: dict = {}

    def fake_list(**kwargs):
        seen.update(kwargs)
        return rows

    monkeypatch.setattr(recon, "list_paper_trades", fake_list)
    holds = recon._paper_holdings_on("2026-08-07")
    assert set(holds) == {"CN:600001", "HK:00700"}
    assert seen == {"limit": None}


def test_paper_holdings_includes_legacy_null_source_stock_rows(monkeypatch) -> None:
    rows = [
        {
            "symbol": "CN:600001",
            "source": None,
            "status": "open",
            "entryDate": "2026-08-05",
            "market": "CN",
        },
        {
            "symbol": "HK:00700",
            "source": None,
            "status": "open",
            "entryDate": "2026-08-05",
            "market": "CN",
        },
        {
            "symbol": "CN:600002",
            "source": "",
            "status": "open",
            "entryDate": "2026-08-05",
        },
        {
            "symbol": "ETF:513350",
            "source": None,
            "status": "open",
            "entryDate": "2026-08-05",
            "market": "CN",
        },
        {
            "symbol": "511260.SH",
            "source": None,
            "status": "open",
            "entryDate": "2026-08-05",
            "market": "CN",
        },
    ]
    monkeypatch.setattr(recon, "list_paper_trades", lambda **_kwargs: rows)
    holds = recon._paper_holdings_on("2026-08-07")
    assert set(holds) == {"CN:600001", "HK:00700", "CN:600002"}
    assert holds["CN:600001"]["source"] == "S3"
    assert holds["HK:00700"]["source"] == "S3HK"
    assert holds["HK:00700"]["market"] == "HK"
    assert holds["CN:600002"]["source"] == "S3"


def test_paper_holdings_includes_pending_next_open_on_signal_day(monkeypatch) -> None:
    """P1-10: next_open row (entryDate D+1) counts as held on signal day D."""
    rows = [
        {
            "symbol": "CN:600001",
            "source": "S3",
            "status": "open",
            "entryDate": "2026-08-08",  # fills T+1 after signal day 08-07
            "market": "CN",
            "signalSnapshot": {"entryMode": "next_open", "signalDate": "2026-08-07"},
        }
    ]
    monkeypatch.setattr(recon, "list_paper_trades", lambda **_kwargs: rows)
    assert set(recon._paper_holdings_on("2026-08-07")) == {"CN:600001"}
    # Before signal day: not held yet.
    assert recon._paper_holdings_on("2026-08-06") == {}
    # On/after entry day: normal open-row rule keeps it held.
    assert set(recon._paper_holdings_on("2026-08-08")) == {"CN:600001"}


def test_paper_holdings_excludes_next_open_closed_on_or_before_day(monkeypatch) -> None:
    rows = [
        {
            "symbol": "CN:600001",
            "source": "S3",
            "status": "closed",
            "entryDate": "2026-08-08",
            "closeDate": "2026-08-07",
            "market": "CN",
            "signalSnapshot": {"entryMode": "next_open", "signalDate": "2026-08-07"},
        },
        {
            "symbol": "CN:600002",
            "source": "S3",
            "status": "closed",
            "entryDate": "2026-08-08",
            "closeDate": "2026-08-10",
            "market": "CN",
            "signalSnapshot": {"entryMode": "next_open", "signalDate": "2026-08-07"},
        },
    ]
    monkeypatch.setattr(recon, "list_paper_trades", lambda **_kwargs: rows)
    holds = recon._paper_holdings_on("2026-08-07")
    assert set(holds) == {"CN:600002"}


def test_reconcile_day_ignores_parking_etf(monkeypatch) -> None:
    """Parking legs are a separate sleeve, not S-3 drift (2026-09-17 audit).

    The paper book tags sleeve ETF rows market='CN'; before the fix every
    parked day showed as extra=1 in the weekly CN recon.
    """
    paper = [
        {
            "symbol": "CN:600001",
            "status": "open",
            "entryDate": "2026-08-05",
            "market": "CN",
            "source": "S3",
        },
        {
            "symbol": "ETF:513350",
            "status": "open",
            "entryDate": "2026-08-05",
            "market": "CN",
            "source": "multi_sleeve",
        },
        {
            "symbol": "513110.SH",
            "status": "open",
            "entryDate": "2026-08-05",
            "market": "CN",
            "source": "multi_sleeve",
        },
    ]
    monkeypatch.setattr(recon, "list_paper_trades", lambda **_kwargs: paper)
    with (
        patch.object(recon, "simulate", return_value=_fake_run()),
        patch.object(recon, "BacktestData", return_value=None),
    ):
        out = recon.reconcile_day("2026-08-07")
    m = out["markets"]["CN"]
    assert m["expected"] == 2
    assert m["actual"] == 1  # CN:600001 only — both parking legs excluded
    assert m["extra"] == 0
    assert m["missing"] == 1


def test_reconcile_day_hk_market(monkeypatch) -> None:
    """HK line runs its own market block."""
    paper = [
        {
            "symbol": "HK:00700",
            "status": "open",
            "entryDate": "2026-08-05",
            "market": "HK",
            "source": "S3HK",
        },
    ]
    monkeypatch.setattr(recon, "list_paper_trades", lambda **_kwargs: paper)

    def _hk_run():
        r = _fake_run()
        r.positions_by_day = [
            {
                "date": "2026-08-07",
                "positions": [
                    {
                        "symbol": "HK:00700",
                        "market": "HK",
                        "ts_code": "00700.HK",
                        "entry_date": "2026-08-05",
                        "score_at_entry": 99.0,
                        "position_pct": 0.1,
                    },
                ],
            }
        ]
        return r

    with (
        patch.object(recon, "simulate", side_effect=[_fake_run(), _hk_run()]),
        patch.object(recon, "BacktestData", return_value=None),
    ):
        out = recon.reconcile_day("2026-08-07")
    assert out["markets"]["CN"]["expected"] == 2
    assert out["markets"]["HK"]["expected"] == 1
    assert out["markets"]["HK"]["aligned"] == 1


def test_reconcile_day_bad_window() -> None:
    try:
        recon.reconcile_day("2026-08-07", window="nope")
        raise AssertionError("expected ValueError")
    except ValueError:
        pass


def test_run_and_persist(monkeypatch) -> None:
    paper = [
        {
            "symbol": "CN:600001",
            "status": "open",
            "entryDate": "2026-08-05",
            "market": "CN",
            "source": "S3",
        }
    ]
    monkeypatch.setattr(recon, "list_paper_trades", lambda **_kwargs: paper)
    rows = []

    def _fake_insert(**kw):
        rows.append(kw)

    with (
        patch.object(recon, "simulate", return_value=_fake_run()),
        patch.object(recon, "BacktestData", return_value=None),
        patch("data_sync_service.db.reconciliation.insert_recon", side_effect=_fake_insert),
    ):
        out = recon.run_and_persist("2026-08-07")
    assert out["reconDate"] == "2026-08-07"
    assert len(rows) == 2  # CN + HK
    assert rows[0]["expected"] == 2
    assert rows[0]["detail"][0]["type"] == "missing"


def test_reconcile_registry_extra_kinds(monkeypatch) -> None:
    """OPT-106: registry holdings vs backtest — extra classified into
    'exited' (该卖没卖) vs 'never_entered' (买了不该买)."""

    class _Trade:
        symbol = "CN:600002"  # backtest entered 08-05, closed 08-06 → exited
        entry_date = "2026-08-05"
        close_date = "2026-08-06"

    def _fake_run_reg(**overrides):
        class _Run:
            positions_by_day = [
                {
                    "date": "2026-08-07",
                    "positions": [
                        {
                            "symbol": "CN:600001",
                            "market": "CN",
                            "ts_code": "600001.SH",
                            "entry_date": "2026-08-05",
                            "score_at_entry": 88.0,
                            "position_pct": 0.1,
                        },
                    ],
                }
            ]
            trades = [_Trade()]

        for k, v in overrides.items():
            setattr(_Run, k, v)
        return _Run()

    registry = [
        {
            "symbol": "CN:600001",
            "positionPct": 5.0,
            "entryDate": "2026-08-05",
            "name": "对齐票",
            "costPrice": 10.0,
        },  # aligned
        {
            "symbol": "CN:600002",
            "positionPct": 8.0,
            "entryDate": "2026-08-05",
            "name": "该卖没卖",
            "costPrice": 10.0,
        },  # backtest exited → exited
        {
            "symbol": "CN:600003",
            "positionPct": 8.0,
            "entryDate": "2026-08-06",
            "name": "不该买",
            "costPrice": 12.0,
        },  # never entered → never_entered
    ]
    monkeypatch.setattr("data_sync_service.db.watchlist_automation.list_registry", lambda: registry)
    with (
        patch.object(recon, "simulate", return_value=_fake_run_reg()),
        patch.object(recon, "BacktestData", return_value=None),
    ):
        # single_track locks the legacy all-S-3 behavior (no leg split).
        out = recon.reconcile_registry("2026-08-07", mode="single_track")
    m = out["markets"]["CN"]
    assert m["expected"] == 1
    assert m["actual"] == 3
    assert m["extra"] == 2
    by_sym = {e["symbol"]: e for e in m["extraList"]}
    assert by_sym["CN:600002"]["kind"] == "exited"  # 该卖没卖
    assert by_sym["CN:600003"]["kind"] == "never_entered"  # 买了不该买
    assert m["missing"] == 0
