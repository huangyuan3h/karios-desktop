"""Cross-layer settings API (OPT-223, 2026-09-17).

``app_settings.strategy_mode`` is the stored research/display selection.
Order copy does **not** read it (OPT-246): the watchlist card, Bark and the
in-app notification feed use ``order_book_mode()``, which is fixed to 母港
M30. A regime target must not PUT this setting. State-changing PUTs are
covered by ``LocalOriginGuardMiddleware`` like every other local endpoint.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from data_sync_service.db import app_settings

router = APIRouter(prefix="/settings", tags=["settings"])

STRATEGY_MODE_KEY = "strategy_mode"
STRATEGY_MODES = (
    "harbor",
    "homeport",
    "starport",
    "starship",
    "starship_robust",
    "starship_b",
    "twin_star",
)
# User decision 2026-10-04 (unify): 母港 M30 (homeport) is the baseline and
# default everywhere. 星舰 B stays selectable as observation.
DEFAULT_STRATEGY_MODE = "homeport"
# OPT-246: the book that produces orders. Independent of the stored mode and
# of the month-end regime target (that target is a scoreboard only).
ORDER_BOOK_MODE = "homeport"
ORDER_TIMELINE = "homeport_m30"


class StrategyModeBody(BaseModel):
    mode: str


@router.get("/strategy-mode")
def get_strategy_mode() -> dict[str, Any]:
    return {"ok": True, "mode": app_settings.get_setting(STRATEGY_MODE_KEY, DEFAULT_STRATEGY_MODE)}


@router.put("/strategy-mode")
def put_strategy_mode(body: StrategyModeBody) -> dict[str, Any]:
    if body.mode not in STRATEGY_MODES:
        raise HTTPException(status_code=422, detail=f"mode must be one of {list(STRATEGY_MODES)}")
    app_settings.set_setting(STRATEGY_MODE_KEY, body.mode)
    return {"ok": True, "mode": body.mode}


def selected_strategy_mode() -> str:
    """Stored research/display mode. Not the order book (see ``order_book_mode``)."""
    mode = app_settings.get_setting(STRATEGY_MODE_KEY, DEFAULT_STRATEGY_MODE)
    return str(mode) if mode in STRATEGY_MODES else DEFAULT_STRATEGY_MODE


def order_book_mode() -> str:
    """Strategy whose instructions may be executed. Always 母港 M30."""
    return ORDER_BOOK_MODE
