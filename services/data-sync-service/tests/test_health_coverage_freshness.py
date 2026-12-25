"""FIX 2: coverage-aware freshness for daily HK/CN bars and market sentiment."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from data_sync_service.api import health_routes as hr
from data_sync_service.service import agent_brief


def _recent_iso() -> str:
    return datetime.now(UTC).isoformat()


def _patch_health(
    monkeypatch: pytest.MonkeyPatch,
    *,
    hk_rows: list | Exception,
    cn_rows: list | Exception,
    sentiment_rows: list | Exception,
) -> None:
    monkeypatch.setattr(hr, "_job_last_success", lambda job_type: _recent_iso())
    monkeypatch.setattr(hr, "_last_table_timestamp", lambda *a, **k: _recent_iso())
    monkeypatch.setattr(hr, "_relax_extra_hours", lambda now: 0)
    monkeypatch.setattr(hr, "_alpha_radar_last_at", lambda: None)
    monkeypatch.setattr(
        hr,
        "_em_probe_source",
        lambda spec: {
            "source": spec["source"],
            "label": spec["label"],
            "lastSyncedAt": _recent_iso(),
            "ageMinutes": 0,
            "thresholdMinutes": spec["thresholdMinutes"],
            "stale": False,
        },
    )

    def fake_fetch(sql: str, params: tuple):
        if "market_cn_sentiment_daily" in sql:
            data = sentiment_rows
        elif "NOT LIKE" in sql:
            data = cn_rows
        else:
            data = hk_rows
        if isinstance(data, Exception):
            raise data
        return data

    monkeypatch.setattr(hr, "_fetch_rows_for_coverage", fake_fetch)


def _by_source() -> dict[str, dict]:
    return {s["source"]: s for s in hr.datasource_freshness()}


def test_hk_daily_low_coverage_1611_marks_stale_partial(monkeypatch) -> None:
    _patch_health(
        monkeypatch,
        hk_rows=[("2026-12-18", 1611), ("2026-12-17", 2800), ("2026-12-16", 2800)],
        cn_rows=[("2026-12-18", 5200)],
        sentiment_rows=[("2026-12-18", 3000, 1800, 100, 4900)],
    )
    src = _by_source()["hk_daily"]
    assert src["stale"] is True
    assert src["partial"] is True
    assert src["degraded"] is True
    assert src["coverageCount"] == 1611
    assert src["expectedCoverage"] >= hr.HK_DAILY_MIN_COVERAGE
    assert "1611" in src["degradedReason"]
    assert src["status"] == "partial"


def test_hk_daily_low_coverage_6_marks_partial(monkeypatch) -> None:
    _patch_health(
        monkeypatch,
        hk_rows=[("2026-12-18", 6)],
        cn_rows=[("2026-12-18", 5200)],
        sentiment_rows=[("2026-12-18", 3000, 1800, 100, 4900)],
    )
    src = _by_source()["hk_daily"]
    assert src["partial"] is True and src["stale"] is True
    assert src["coverageCount"] == 6


def test_hk_daily_healthy_coverage_not_stale(monkeypatch) -> None:
    _patch_health(
        monkeypatch,
        hk_rows=[("2026-12-18", 2800), ("2026-12-17", 2790), ("2026-12-16", 2780)],
        cn_rows=[("2026-12-18", 5200)],
        sentiment_rows=[("2026-12-18", 3000, 1800, 100, 4900)],
    )
    src = _by_source()["hk_daily"]
    assert src["partial"] is False
    assert src["stale"] is False
    assert src["coverageCount"] == 2800
    assert "degradedReason" not in src


def test_cn_daily_low_coverage_marks_stale_partial(monkeypatch) -> None:
    _patch_health(
        monkeypatch,
        hk_rows=[("2026-12-18", 2800)],
        cn_rows=[("2026-12-18", 1200), ("2026-12-17", 5200)],
        sentiment_rows=[("2026-12-18", 3000, 1800, 100, 4900)],
    )
    sources = _by_source()
    for key in ("market", "cn_daily"):
        src = sources[key]
        assert src["stale"] is True
        assert src["partial"] is True
        assert src["coverageCount"] == 1200
        assert src["expectedCoverage"] >= hr.CN_DAILY_MIN_COVERAGE
        assert src["degradedReason"]


def test_cn_daily_healthy_coverage_not_partial(monkeypatch) -> None:
    _patch_health(
        monkeypatch,
        hk_rows=[("2026-12-18", 2800)],
        cn_rows=[("2026-12-18", 5200)],
        sentiment_rows=[("2026-12-18", 3000, 1800, 100, 4900)],
    )
    src = _by_source()["cn_daily"]
    assert src["partial"] is False and src["stale"] is False
    assert src["coverageCount"] == 5200


@pytest.mark.parametrize(
    "sent_row",
    [
        ("2026-12-18", 0, 0, 0, 0),
        ("2026-12-18", 100, 50, 0, 150),
        ("2026-12-18", 0, 0, 0, 0),
    ],
)
def test_sentiment_low_or_zero_total_marks_stale_partial(monkeypatch, sent_row) -> None:
    _patch_health(
        monkeypatch,
        hk_rows=[("2026-12-18", 2800)],
        cn_rows=[("2026-12-18", 5200)],
        sentiment_rows=[sent_row],
    )
    src = _by_source()["sentiment"]
    assert src["stale"] is True
    assert src["partial"] is True
    assert src["expectedCoverage"] == hr.SENTIMENT_MIN_TOTAL_COUNT
    assert src["degradedReason"]


def test_sentiment_healthy_total_not_partial(monkeypatch) -> None:
    _patch_health(
        monkeypatch,
        hk_rows=[("2026-12-18", 2800)],
        cn_rows=[("2026-12-18", 5200)],
        sentiment_rows=[("2026-12-18", 3000, 1800, 100, 4900)],
    )
    src = _by_source()["sentiment"]
    assert src["partial"] is False and src["stale"] is False
    assert src["coverageCount"] == 4900


def test_coverage_db_unavailable_falls_back_gracefully(monkeypatch) -> None:
    _patch_health(
        monkeypatch,
        hk_rows=RuntimeError("no db"),
        cn_rows=RuntimeError("no db"),
        sentiment_rows=RuntimeError("no db"),
    )
    sources = _by_source()
    assert "hk_daily" in sources and "market" in sources and "sentiment" in sources
    src = sources["hk_daily"]
    assert src["stale"] is False  # timestamps were recent; no false coverage failure
    assert "partial" not in src
    assert "coverageCount" not in src


def test_agent_brief_freshness_surfaces_partial_coverage(monkeypatch) -> None:
    monkeypatch.setattr(
        "data_sync_service.api.health_routes.datasource_freshness",
        lambda: [
            {
                "source": "hk_daily",
                "label": "HK 日线",
                "lastSyncedAt": "2026-12-18T09:00:00+00:00",
                "ageMinutes": 5,
                "thresholdMinutes": 2880,
                "stale": True,
                "partial": True,
                "coverageCount": 1611,
                "expectedCoverage": 2000,
                "degradedReason": "覆盖不足: 最新交易日 2026-12-18 仅 1611/2000 只",
            },
            {
                "source": "sentiment",
                "label": "市场情绪",
                "lastSyncedAt": "2026-12-18T09:00:00+00:00",
                "ageMinutes": 5,
                "thresholdMinutes": 2880,
                "stale": False,
                "partial": True,
                "coverageCount": 0,
                "expectedCoverage": 3000,
                "degradedReason": "市场情绪覆盖不足: total_count=0/3000",
            },
        ],
    )
    block = agent_brief._freshness_block()
    assert block["available"] is True
    assert block["degraded"] is True
    assert block["degradedCount"] == 2
    assert set(block["degradedSources"]) == {"hk_daily", "sentiment"}
    assert "hk_daily" in block["staleSources"]
    assert "sentiment" in block["staleSources"]
    by_src = {s["source"]: s for s in block["sources"]}
    assert by_src["hk_daily"]["partial"] is True
    assert by_src["hk_daily"]["coverageCount"] == 1611
    assert by_src["hk_daily"]["expectedCoverage"] == 2000
    assert len(block["warnings"]) == 2
    md = "\n".join(agent_brief._render_freshness({"freshness": block}))
    assert "partial" in md
    assert "1611/2000" in md
    assert "覆盖不足" in md
