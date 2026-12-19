"""Regression guard for the single-owner frozen S-3 configuration."""

from __future__ import annotations

import json
from pathlib import Path

from data_sync_service.scheduler import rolling_oos_job
from data_sync_service.service import factor_live, paper_s3, reconciliation
from data_sync_service.service.strategy_config import (
    HK_S3_CONFIG,
    S3_CONFIG,
    WINDOWS,
)

REPORTS = Path(__file__).resolve().parents[1] / "data" / "backtest_reports"


def _report(name: str) -> dict:
    return json.loads((REPORTS / name).read_text())


def test_cn_config_matches_frozen_baseline() -> None:
    assert _report("walk_forward_baseline.json")["config"] == S3_CONFIG


def test_hk_config_matches_frozen_baseline() -> None:
    assert _report("walk_forward_hk_baseline.json")["config"] == HK_S3_CONFIG


def test_all_consumers_share_the_same_config_objects() -> None:
    assert reconciliation.S3_CONFIG is S3_CONFIG
    assert reconciliation.HK_S3_CONFIG is HK_S3_CONFIG
    assert reconciliation.WINDOWS is WINDOWS
    assert rolling_oos_job.S3_CONFIG is S3_CONFIG
    assert rolling_oos_job.HK_S3_CONFIG is HK_S3_CONFIG
    assert factor_live.frozen_s3_config() == S3_CONFIG


def test_paper_s3_effective_constants_match_canonical_config() -> None:
    assert paper_s3.S3_SCORE_THRESHOLD == S3_CONFIG["score_threshold"]
    assert paper_s3.S3_RS_MIN == S3_CONFIG["rs_rank_min"]
    assert paper_s3.S3_RS_MIN_HK == HK_S3_CONFIG["rs_rank_min"]
    assert paper_s3.S3_MAX_POSITIONS == S3_CONFIG["max_positions"]
    assert paper_s3.S3_POSITION_PCT == S3_CONFIG["position_pct"]
    assert paper_s3.S3_EXCLUDE_BOARDS == ("300",)
    assert paper_s3.PYRAMID_TRIGGER_PCT == S3_CONFIG["pyramid_trigger_pct"]
    assert paper_s3.PYRAMID_ADD_SCALE == S3_CONFIG["pyramid_add_scale"]
    assert paper_s3.PYRAMID_MAX_ADDS == S3_CONFIG["pyramid_max_adds"]
    assert paper_s3.PANIC_COOLDOWN_DAYS == S3_CONFIG["panic_cooldown_days"]
    assert paper_s3.ENTRY_STYLE_RS_MIN == S3_CONFIG["entry_style_rs_min"]
    assert paper_s3.ENTRY_STYLE_DIP_MIN == S3_CONFIG["entry_style_dip_min"]
    assert paper_s3.ENV_POSITION_SCALE == {"uptrend": 1.25, "fan": 0.75}
    # OPT-094 red-light defense is part of the frozen CN baseline (2026-12-19
    # refreeze): live derives from S3_CONFIG so there is no live-only overlay.
    assert S3_CONFIG["light_red_block"] is True
    assert paper_s3.S3_LIGHT_RED_BLOCK is True
    assert paper_s3.S3_LIGHT_RED_BLOCK is S3_CONFIG["light_red_block"]
    assert "light_red_block" not in HK_S3_CONFIG


def test_env_position_scale_parser_rejects_empty_labels() -> None:
    assert paper_s3._parse_env_position_scale("uptrend:1.25, :0.5,fan:0.75") == {
        "uptrend": 1.25,
        "fan": 0.75,
    }
