"""Single source of truth for the frozen S-3 strategy configurations.

This module is pure data: importing it must not touch the database, env, or
network.  The walk-forward tool, rolling OOS monitor, weekly reconciliation,
factor live overlay, timeline and live paper intake all import these dicts so
the validated configuration cannot silently drift between copies.

Truth table for individual fields: ``docs/modules/strategy-params.md`` §1.
Any live-only overlay is a deliberate exception and must not be hidden here:
the canonical dicts are what ``walk_forward_baseline*.json`` was frozen with.
"""

from __future__ import annotations

# S-3 定案（docs/modules/strategy-params.md §1 真值表 · 2026-08-09 双窗验证）
S3_CONFIG: dict[str, float | int | str] = {
    "score_threshold": 65.0,
    "max_hold_days": 60,
    "stop_loss_pct": -5.0,
    "target_pnl_pct": 100.0,
    "score_floor": 0.0,
    "market": "CN",
    "gates": "full",
    "entry_mode": "next_open",
    "trailing_stop_pct": -8.0,
    "position_pct": 0.10,
    "max_positions": 10,
    "rs_rank_min": 0.5,
    "diverging_scale": 1.0,
    "drawdown_circuit_pct": -25.0,
    # E5 (2026-08-22 audit, fixed 2026-09-10): the paper_cost_model already
    # includes 10bps/side slippage in the 30bps CN round-trip (and 15bps/side
    # for HK's 90bps). The engine's slippage_pct added ANOTHER 5bps/side →
    # ~40bps RT vs live's 30bps (double-count, backtest mis-aligned with the
    # live book). Set 0 so the cost model is the single source of truth.
    "slippage_pct": 0.0,
    "pyramid_trigger_pct": 2.5,
    "pyramid_add_scale": 0.5,
    "pyramid_max_adds": 1,
    "exclude_boards": "300",
    # OPT-105 (2026-08-13 固化): regime-adaptive stops — Strong sessions use
    # the entry-locked ATR% x 2.0 line (let winners run); Diverging/Weak fall
    # back to the fixed -5/-8. Three-window verified.
    "atr_stop_mult": 2.0,
    "atr_stop_strong_only": True,
    # TIP-014 (2026-08-14 固化): block new entries on TRUE neutral days and
    # implicit-weak days.
    "neutral_block": True,
    # TIP-014 (2026-08-14 固化): environment-aware entry style — uptrend days
    # buy momentum (RS>=0.7), fan days buy pullbacks (5d ret <= -3%).
    "entry_style": "auto",
    "entry_style_rs_min": 0.7,
    "entry_style_dip_min": 3.0,
    # D2 (2026-08-14 固化): positions entered on an UPTREND day force-close
    # after 45 days.
    "max_hold_env_shorten": 45,
    # D3 (2026-08-15 固化): new entries are scaled by their entry-day env
    # label — uptrend 1.25x / fan 0.75x.
    "env_position_scale": "uptrend:1.25,fan:0.75",
    # E2 流动性 2026-08-22: min_avg_amount 0→0.7亿 (60日均额，P17)。
    "min_avg_amount": 0.7,
    # E2 (2026-08-14 数据回填后修正): panic_cooldown 3 → 2.
    "panic_cooldown_days": 2,
    # TIP-017 B (2026-09-10 固化): national-team gate — CN only.
    "national_team_gate": True,
    # OPT-094 (2026-08) verified; formal baseline refreeze 2026-12-19:
    # red-light days block new CN entries. Three windows identical (+0.0pt);
    # long +15.5pt / MDD −2.7pt; holdout aligns with live/paper (0 entries).
    "light_red_block": True,
}

WINDOWS: dict[str, tuple[str, str]] = {
    "OOS2": ("2024-08-01", "2025-08-01"),
    "train": ("2025-08-01", "2026-02-01"),
    "valid": ("2026-03-01", "2026-08-07"),
    # 2026-08-12: full-cycle window (2021 top → 2022 bear → 2023 weak →
    # 2024-25 structural bull) — cross-cycle robustness check, NOT part of
    # the fixed three-window audit. Baseline file has no "long" entry.
    "long": ("2021-08-01", "2026-08-07"),
    # 2026-08-22 V1: hold-out 2026-08-08+ 只读不调参, n≥100 前不改参.
    "holdout": ("2026-08-08", "2027-02-08"),
}

# HK parallel line (2026-08-10 定案 · strategy-params.md §HK) — gates=regime
# (no sector fund-flow for HK), wider trailing (-12) for HK volatility,
# stricter RS (top 40%), no exclude_boards (HK has no 创业板 equivalent).
HK_S3_CONFIG: dict[str, float | int | str] = {
    "score_threshold": 65.0,
    "max_hold_days": 60,
    "stop_loss_pct": -5.0,
    "target_pnl_pct": 100.0,
    "score_floor": 0.0,
    "market": "HK",
    "gates": "regime",
    "entry_mode": "next_open",
    "trailing_stop_pct": -12.0,
    "position_pct": 0.10,
    # 2026-08-29: align with cash≤1.0 + paper S3_MAX_POSITIONS=10 (was 20).
    "max_positions": 10,
    # 2026-09-09 (TIP-016 B, walk-forward PASS): HK drawdown circuit breaker.
    "drawdown_circuit_pct": -25.0,
    "rs_rank_min": 0.6,
    "diverging_scale": 1.0,
    # E5 (2026-09-10): cost model already holds HK 15bps/side slippage.
    "slippage_pct": 0.0,
    "pyramid_trigger_pct": 2.5,
    "pyramid_add_scale": 0.5,
    "pyramid_max_adds": 1,
    "exclude_boards": "",
    # HK amount coverage uneven — leave liquidity gate off (CN uses 0.7).
    "min_avg_amount": 0.0,
    "panic_cooldown_days": 2,
    # 2026-09-09: HK T+2 settlement realism — proceeds usable ON T+2.
    "settle_lock_sessions": 2,
}
