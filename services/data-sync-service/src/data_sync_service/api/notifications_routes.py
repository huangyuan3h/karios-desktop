"""Notification API (2026-08-12).

GET /api/notifications — aggregated actionable alerts for the UI hub
(stop/trail near-line + EXIT + cron failures + recon missing + rolling OOS
warning). Pure aggregation of existing products; see service/notifications.py.
"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Query

from data_sync_service.api.settings_routes import order_book_mode
from data_sync_service.service.notifications import build_notifications

router = APIRouter(prefix="/api/notifications", tags=["notifications"])


@router.get("")
def notifications_list(mode: str = Query("single_track")) -> dict[str, Any]:
    """Actionable notifications (high first).

    The ``mode`` query is ignored for order copy (OPT-246). Trade items follow
    ``order_book_mode()`` (母港 M30), not the stored strategy and not the
    regime scoreboard. Each item: id/type/severity/title/detail/anchor/lane/book/createdAt.
    """
    del mode  # accepted so old clients keep working; it must not select a book
    return {"ok": True, "items": build_notifications(order_book_mode())}
