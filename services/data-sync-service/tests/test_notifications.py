"""service/notifications.py + api/notifications_routes.py coverage."""

from __future__ import annotations

from data_sync_service.service import notifications as nf


def test_stop_trail_alerts_extracts_exit_and_near_line(monkeypatch) -> None:
    monkeypatch.setattr(
        nf,
        "_anchor_blocks",
        lambda: {
            "CN": {
                "holdings": [
                    {
                        "symbol": "CN:600000",
                        "name": "浦发银行",
                        "action": "EXIT",
                        "reason": "stop_loss",
                        "pnlPct": -6.0,
                        "stopLossLine": None,
                        "trailingLine": None,
                    },
                    {
                        "symbol": "CN:600519",
                        "name": "贵州茅台",
                        "action": "HOLD",
                        "pnlPct": 2.0,
                        "lastClose": 100,
                        "stopLossLine": 98.5,
                        "trailingLine": 92,
                        "nearStop": True,
                        "nearStopLabel": "止损",
                        "nearStopDistancePct": 1.5,
                    },
                ]
            }
        },
    )
    out = nf._stop_trail_alerts()
    types = [x["type"] for x in out]
    assert "exit" in types
    assert "near_line" in types
    exit_item = next(x for x in out if x["type"] == "exit")
    assert exit_item["severity"] == "high"
    assert exit_item["anchor"] == "holdings"
    assert "浦发银行" in exit_item["title"]
    near = [x for x in out if x["type"] == "near_line"]
    assert all(x["anchor"] == "holdings" for x in near)
    # Far-from-line holdings produce no alert.
    assert not any("far" in x["detail"] for x in out)


def test_line_update_and_expire_soon_alerts(monkeypatch) -> None:
    monkeypatch.setattr(
        nf,
        "_anchor_blocks",
        lambda: {
            "CN": {
                "holdings": [
                    {
                        "symbol": "CN:300628",
                        "name": "亿联网络",
                        "action": "HOLD",
                        "pnlPct": 5.0,
                        "stopLossLine": -5.0,
                        "trailingLine": -3.0,
                        "expireDate": "2026-10-03",
                        "lineOps": {
                            "trail_up": [36.828, 37.52],
                            "stop_up": [37.905, 38.1],
                            "expire_soon": 3,
                            "expireDate": "2026-10-03",
                        },
                    },
                ]
            }
        },
    )
    out = nf._stop_trail_alerts()
    by_type = {x["type"]: x for x in out}
    assert "line_update" in by_type
    lineups = [x for x in out if x["type"] == "line_update"]
    assert len(lineups) == 2
    trail = next(x for x in lineups if "移动线上调" in x["title"])
    assert "36.828 → 37.52" in trail["detail"]
    stop = next(x for x in lineups if "止损线上调" in x["title"])
    assert "37.905 → 38.1" in stop["detail"]
    assert "expire_soon" in by_type
    exp = by_type["expire_soon"]
    assert "剩 3 天" in exp["detail"]
    assert "2026-10-03" in exp["detail"]
    assert all(x["anchor"] == "holdings" for x in out)


def test_recon_alerts_only_when_missing(monkeypatch) -> None:
    monkeypatch.setattr(
        "data_sync_service.db.reconciliation.latest_recon",
        lambda limit=2: [
            {
                "reconDate": "2026-08-07",
                "market": "HK",
                "expected": 19,
                "actual": 0,
                "missing": 19,
                "extra": 0,
            },
            {
                "reconDate": "2026-08-07",
                "market": "CN",
                "expected": 0,
                "actual": 0,
                "missing": 0,
                "extra": 0,
            },
        ],
    )
    out = nf._recon_alerts()
    assert len(out) == 1
    assert out[0]["type"] == "recon_missing"
    assert out[0]["anchor"] == "recon"
    assert "港股缺 19 只" in out[0]["title"]


def test_cron_failures_filters_trading_jobs(monkeypatch) -> None:
    monkeypatch.setattr(
        "data_sync_service.db.sync_job_record.list_recent_failures",
        lambda hours=24: [
            {
                "job_type": "paper_trading_update",
                "sync_at": "2026-08-12T08:00:00Z",
                "error_message": "boom",
            },
            {
                "job_type": "some_other_job",
                "sync_at": "2026-08-12T08:00:00Z",
                "error_message": "ignore me",
            },
        ],
    )
    out = nf._cron_failures()
    assert len(out) == 1
    assert out[0]["type"] == "cron_failed"
    assert out[0]["severity"] == "high"
    assert "paper_trading_update" in out[0]["title"]


def test_trading_job_types_cover_sleeve_health() -> None:
    assert {
        "sleeve_etf_daily_sync",
        "stock_daily_basic_sync",
        "sleeve_paper_auto",
    } <= nf.TRADING_JOB_TYPES


def test_cron_failures_includes_sleeve_recon(monkeypatch) -> None:
    monkeypatch.setattr(
        "data_sync_service.db.sync_job_record.list_recent_failures",
        lambda hours=24: [
            {
                "job_type": "sleeve_paper_recon",
                "sync_at": "2026-09-02T04:35:00Z",
                "error_message": "recon_failed",
            },
        ],
    )
    out = nf._cron_failures()
    assert len(out) == 1
    assert out[0]["lane"] == "system"
    assert "sleeve_paper_recon" in out[0]["title"]


def test_rolling_oos_warning_reads_file(monkeypatch, tmp_path) -> None:
    import json

    p = tmp_path / "rolling_oos_latest.json"
    p.write_text(
        json.dumps(
            {
                "windowStart": "2026-05-13",
                "windowEnd": "2026-08-11",
                "warning": True,
                "warnings": ["HK: -8.5%"],
            }
        )
    )
    monkeypatch.setattr(nf, "REPORTS_DIR", tmp_path)
    out = nf._rolling_oos_warning()
    assert len(out) == 1
    assert out[0]["type"] == "oos_warning"
    assert "HK: -8.5%" in out[0]["detail"]

    p.write_text(json.dumps({"windowStart": "x", "warning": False}))
    assert nf._rolling_oos_warning() == []


def test_pyramid_trigger_alert_fires_when_close_crosses_line(monkeypatch) -> None:
    """A held symbol whose close crossed the +2.5% trigger and not added yet -> alert."""
    monkeypatch.setattr(
        nf,
        "_anchor_blocks",
        lambda: {
            "CN": {
                "holdings": [
                    {
                        "symbol": "CN:300628",
                        "name": "亿联网络",
                        "action": "HOLD",
                        "pyramidTriggerLine": 40.897,
                        "pyramidAdded": False,
                        "lastClose": 42.01,
                    },
                    {
                        "symbol": "CN:600000",
                        "name": "未触发",
                        "action": "HOLD",
                        "pyramidTriggerLine": 10.0,
                        "pyramidAdded": False,
                        "lastClose": 9.5,
                    },
                    {
                        "symbol": "CN:600001",
                        "name": "已加过",
                        "action": "HOLD",
                        "pyramidTriggerLine": 10.0,
                        "pyramidAdded": True,
                        "lastClose": 11.0,
                    },
                ]
            }
        },
    )
    out = nf._pyramid_trigger_alerts()
    assert len(out) == 1
    assert out[0]["type"] == "pyramid_trigger"
    assert "亿联网络" in out[0]["title"]
    assert "加半仓" in out[0]["detail"]


def test_build_notifications_sorts_high_first(monkeypatch) -> None:
    monkeypatch.setattr(
        nf,
        "_stop_trail_alerts",
        lambda ctx=None: [
            {
                "id": "a",
                "type": "near_line",
                "severity": "medium",
                "title": "m",
                "detail": "d",
                "anchor": "holdings",
                "createdAt": "x",
            },
        ],
    )
    monkeypatch.setattr(
        nf,
        "_cron_failures",
        lambda: [
            {
                "id": "b",
                "type": "cron_failed",
                "severity": "high",
                "title": "h",
                "detail": "d",
                "anchor": "scheduler",
                "createdAt": "x",
            },
        ],
    )
    monkeypatch.setattr(nf, "_recon_alerts", lambda: [])
    monkeypatch.setattr(nf, "_rolling_oos_warning", lambda: [])
    monkeypatch.setattr(nf, "_pyramid_trigger_alerts", lambda ctx=None: [])
    monkeypatch.setattr(nf, "_third_asset_notification", lambda: [])
    monkeypatch.setattr(nf, "_factor_monitor_alerts", lambda: [])
    monkeypatch.setattr(
        nf, "_load_health_ctx", lambda: {"blocks": {}, "pick": None, "tradeDate": None}
    )
    out = nf.build_notifications()
    assert [x["severity"] for x in out] == ["high", "medium"]


def test_third_asset_notification_active(monkeypatch) -> None:
    """Pick-strong sleeve hint becomes a core-book notification."""
    monkeypatch.setattr(
        "data_sync_service.service.portfolio_health.build_portfolio_health",
        lambda **k: {
            "multiAssetSleeve": {
                "active": True,
                "action": "BUY",
                "label": "建议买入 513100",
                "message": "闲置资金 90% → 建议买入",
                "pick": {"key": "NASDAQ"},
            }
        },
    )
    out = nf._third_asset_notification()
    assert len(out) == 1
    assert out[0]["type"] == "pick_strong"
    assert out[0]["book"] == "core"
    assert out[0]["lane"] == "trade"
    assert "建议买入 513100" in out[0]["title"]

    monkeypatch.setattr(
        "data_sync_service.service.portfolio_health.build_portfolio_health",
        lambda **k: {"multiAssetSleeve": {"active": False, "action": "NONE"}},
    )
    assert nf._third_asset_notification() == []


def test_route_ok(monkeypatch) -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    import data_sync_service.api.notifications_routes as nr
    from data_sync_service.api.notifications_routes import router

    calls: list[tuple] = []

    def _capture(*args, **kwargs) -> list[dict]:
        calls.append((args, kwargs))
        return [{"id": "x", "severity": "high"}]

    monkeypatch.setattr(nr, "build_notifications", _capture)
    app = FastAPI()
    app.include_router(router)
    r = TestClient(app).get("/api/notifications")
    assert r.status_code == 200
    assert r.json()["items"][0]["severity"] == "high"
    # OPT-246: the query mode is ignored; orders follow the fixed book.
    assert calls == [(("homeport",), {})]

    calls.clear()
    r2 = TestClient(app).get("/api/notifications?mode=starship")
    assert r2.status_code == 200
    assert calls == [(("homeport",), {})]


def test_build_notifications_includes_recon(monkeypatch) -> None:
    monkeypatch.setattr(nf, "_stop_trail_alerts", lambda ctx=None: [])
    monkeypatch.setattr(nf, "_pyramid_trigger_alerts", lambda ctx=None: [])
    monkeypatch.setattr(nf, "_cron_failures", lambda: [])
    monkeypatch.setattr(
        nf,
        "_recon_alerts",
        lambda: [
            {
                "id": "recon:x",
                "type": "recon_missing",
                "severity": "low",
                "title": "t",
                "detail": "d",
                "anchor": "recon",
            }
        ],
    )
    monkeypatch.setattr(nf, "_rolling_oos_warning", lambda: [])
    monkeypatch.setattr(nf, "_third_asset_notification", lambda: [])
    monkeypatch.setattr(nf, "_factor_monitor_alerts", lambda: [])
    monkeypatch.setattr(
        nf, "_load_health_ctx", lambda: {"blocks": {}, "pick": "STOCK", "tradeDate": None}
    )
    assert len(nf.build_notifications()) == 1


class TestSatelliteActionAlert:
    """OPT-223: today's 14:30 action item for the selected strategy."""

    PANEL = {
        "tradeDate": "2026-09-17",
        "decisionAvailable": True,
        "gateOpen": False,
        "breadth1430": 0.279,
        "exits": [{"ts": "000978.SZ", "exitDue": "2026-09-17"}],
        "heldLegs": [],
        "ranked": [
            {
                "ts": "002128.SZ",
                "inBucket": True,
                "skipReason": None,
                "fillable": True,
                "gapPct": 3.04,
                "amp1430Pct": 2.92,
                "px1430": 27.7,
                "ampRank": 3,
            },
        ],
    }

    def _patch(self, monkeypatch, panel) -> None:
        monkeypatch.setattr(
            "data_sync_service.service.satellite_live.load_live_panel", lambda: panel
        )
        monkeypatch.setattr(
            "data_sync_service.service.trade_calendar_utils.shanghai_today_iso",
            lambda: "2026-09-17",
        )

    def test_item_for_satellite_mode(self, monkeypatch) -> None:
        self._patch(monkeypatch, dict(self.PANEL))
        items = nf._satellite_action_alert("starship")
        assert len(items) == 1
        it = items[0]
        assert it["id"] == "satellite_action:2026-09-17:starship"
        assert it["type"] == "satellite_action" and it["anchor"] == "satellite-leg"
        assert it["severity"] == "high"  # exits are actionable
        assert "000978" in it["detail"] and "卖出资金停入 H2 停车腿" in it["detail"]
        assert it["lane"] == "trade"

    def test_item_for_robust_mode_mentions_a25_split(self, monkeypatch) -> None:
        self._patch(monkeypatch, dict(self.PANEL))
        items = nf._satellite_action_alert("starship_robust")
        assert len(items) == 1
        it = items[0]
        assert it["id"] == "satellite_action:2026-09-17:starship_robust"
        # The robust mode carries the satellite leg and spells out the a25 split.
        assert "卖出资金停入 H2 停车腿" in it["detail"]
        assert "25%" in it["detail"] and "B3" in it["detail"]

    def test_skips_legacy_modes_and_stale_panels(self, monkeypatch) -> None:
        self._patch(monkeypatch, dict(self.PANEL))
        assert nf._satellite_action_alert("single_track") == []
        assert nf._satellite_action_alert("harbor") == []
        stale = {**self.PANEL, "tradeDate": "2026-09-16"}
        self._patch(monkeypatch, stale)
        assert nf._satellite_action_alert("starship") == []
        self._patch(monkeypatch, {"tradeDate": "2026-09-17", "decisionAvailable": False})
        assert nf._satellite_action_alert("starship") == []


class TestFactorMonitorAlerts:
    """2026-10-25 必达 MVP: transitions file -> research-lane Hub stickies."""

    def _write(self, tmp_path, transitions) -> None:
        import json

        (tmp_path / "factor_vault_transitions.json").write_text(
            json.dumps({"transitions": transitions}), encoding="utf-8"
        )

    def test_research_stickies_for_recent_transitions(self, monkeypatch, tmp_path) -> None:
        from datetime import UTC, datetime

        today = datetime.now(UTC).date().isoformat()
        self._write(
            tmp_path,
            [
                {
                    "date": today,
                    "kind": "factor",
                    "event_type": "factor_status_up",
                    "factor_id": "starship_b",
                    "name": "星舰B默认",
                    "from": "cold",
                    "to": "watch",
                    "dedupe_key": f"factor_status_up:starship_b:watch:{today}",
                },
                {
                    "date": today,
                    "kind": "sgap",
                    "event_type": "sgap_revival",
                    "from": 10,
                    "to": 20,
                    "dedupe_key": f"sgap_revival:20:{today}",
                },
            ],
        )
        monkeypatch.setattr(nf, "REPORTS_DIR", tmp_path)
        out = nf._factor_monitor_alerts()
        assert len(out) == 2
        assert all(x["lane"] == "research" and x["book"] == "research" for x in out)
        assert all(x["anchor"] == "backtest" for x in out)
        by_type = {x["type"]: x for x in out}
        assert by_type["factor_status_up"]["severity"] == "medium"
        assert by_type["sgap_revival"]["severity"] == "high"
        assert by_type["factor_status_up"]["id"] == f"factor_status_up:starship_b:watch:{today}"
        assert "星舰B默认" in by_type["factor_status_up"]["title"]
        assert "10→20" in by_type["sgap_revival"]["title"]

    def test_old_and_missing_files_yield_nothing(self, monkeypatch, tmp_path) -> None:
        self._write(
            tmp_path,
            [
                {
                    "date": "2020-01-01",
                    "kind": "factor",
                    "event_type": "factor_revived",
                    "factor_id": "x",
                    "name": "X",
                    "from": "watch",
                    "to": "revived",
                    "dedupe_key": "factor_revived:x:2020-01-01",
                }
            ],
        )
        monkeypatch.setattr(nf, "REPORTS_DIR", tmp_path)
        assert nf._factor_monitor_alerts() == []
        monkeypatch.setattr(nf, "REPORTS_DIR", tmp_path / "nonexistent")
        assert nf._factor_monitor_alerts() == []

    def test_build_notifications_includes_factor_monitor(self, monkeypatch, tmp_path) -> None:
        from datetime import UTC, datetime

        today = datetime.now(UTC).date().isoformat()
        self._write(
            tmp_path,
            [
                {
                    "date": today,
                    "kind": "factor",
                    "event_type": "factor_revived",
                    "factor_id": "harbor",
                    "name": "港湾",
                    "from": "watch",
                    "to": "revived",
                    "dedupe_key": f"factor_revived:harbor:{today}",
                }
            ],
        )
        monkeypatch.setattr(nf, "REPORTS_DIR", tmp_path)
        monkeypatch.setattr(nf, "_stop_trail_alerts", lambda ctx=None: [])
        monkeypatch.setattr(nf, "_pyramid_trigger_alerts", lambda ctx=None: [])
        monkeypatch.setattr(nf, "_cron_failures", lambda: [])
        monkeypatch.setattr(nf, "_recon_alerts", lambda: [])
        monkeypatch.setattr(nf, "_rolling_oos_warning", lambda: [])
        monkeypatch.setattr(nf, "_third_asset_notification", lambda: [])
        monkeypatch.setattr(
            nf, "_load_health_ctx", lambda: {"blocks": {}, "pick": None, "tradeDate": None}
        )
        out = nf.build_notifications()
        assert [x["type"] for x in out] == ["factor_revived"]
