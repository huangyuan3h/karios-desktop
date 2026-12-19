"""Paper entry fill = backtest ``entry_mode=next_open`` (audit P1b / 2026-08-29).

Signal is decided on day D (EOD intake). Fill price is the **next session open**.
When that bar is not in ``daily`` yet (same-evening intake), we still open the
paper row on the next calendar session date using day-D close as a placeholder
and set ``signal_snapshot.pendingOpenFill=true`` so ``run_update`` can patch
the real open once it lands.
"""

from __future__ import annotations

import logging
from datetime import date, timedelta
from typing import Any

from data_sync_service.db.daily import fetch_last_ohlcv_batch, fetch_ohlcv_batch_between
from data_sync_service.service.trade_calendar_utils import open_sessions_between

logger = logging.getLogger(__name__)


def _f(v: Any) -> float | None:
    try:
        x = float(v)
    except (TypeError, ValueError):
        return None
    return x if x > 0 else None


def board_limit_pct(ts_code: str, *, is_st: bool = False) -> float | None:
    """A-share daily price limit for ``ts_code``; ``None`` for HK/no limit.

    Mirrors the frozen backtest engine's board rule: 20% for ChiNext/STAR
    (300/301/688), 5% for ST names, 10% otherwise. HK has no daily limit.
    """
    ts = str(ts_code or "").strip().upper()
    if not ts:
        return None
    if ts.endswith(".HK") or ts.startswith("HK:"):
        return None
    if is_st:
        return 0.05
    code = ts.split(".", 1)[0]
    if code.startswith(("300", "301", "688")):
        return 0.20
    return 0.10


def st_ts_codes(ts_codes: list[str]) -> set[str]:
    """Best-effort ST/*ST ts_code set from ``stock_basic.name`` (fail-open)."""
    cls = [str(c).strip().upper() for c in ts_codes if c and board_limit_pct(str(c)) is not None]
    if not cls:
        return set()
    try:
        from data_sync_service.db.stock_basic import fetch_names

        names = fetch_names(cls)
    except Exception as exc:  # noqa: BLE001 — missing table/DB must not gate exits
        logger.debug("paper_entry_fill ST lookup failed: %s", exc)
        return set()
    return {
        str(ts).strip().upper() for ts, name in names.items() if "ST" in str(name or "").upper()
    }


def _is_limit_up_open(ts_code: str, signal_close: float, open_px: float, *, is_st: bool) -> bool:
    pct = board_limit_pct(ts_code, is_st=is_st)
    if pct is None or signal_close <= 0 or open_px <= 0:
        return False
    level = signal_close * (1.0 + pct)
    limit_px = round(level, 2)
    # Engine uses a 0.01 yuan rounding tolerance; also accept 0.998x level
    # for adjusted (qfq) price series where cents do not round cleanly.
    return open_px >= limit_px - 0.01 or open_px >= level * 0.998


def _is_limit_down_close(ts_code: str, prev_close: float, close_px: float, *, is_st: bool) -> bool:
    pct = board_limit_pct(ts_code, is_st=is_st)
    if pct is None or prev_close <= 0 or close_px <= 0:
        return False
    limit_px = round(prev_close * (1.0 - pct), 2)
    return close_px <= limit_px + 0.01


def is_limit_up_open(
    ts_code: str,
    signal_close: float | None,
    open_px: float | None,
    *,
    st_codes: set[str] | None = None,
) -> bool:
    """True when a CN next-session open is pinned at limit-up (unfillable)."""
    if signal_close is None or open_px is None:
        return False
    sig = float(signal_close)
    opn = float(open_px)
    if board_limit_pct(ts_code) is None or sig <= 0 or opn <= 0:
        return False
    if _is_limit_up_open(ts_code, sig, opn, is_st=False):
        return True
    gain = opn / sig - 1.0
    if gain < 0.04:
        return False
    if st_codes is None:
        st_codes = st_ts_codes([ts_code])
    is_st = str(ts_code).strip().upper() in st_codes
    return is_st and _is_limit_up_open(ts_code, sig, opn, is_st=True)


def is_limit_down_close(
    ts_code: str,
    prev_close: float | None,
    close_px: float | None,
    *,
    st_codes: set[str] | None = None,
) -> bool:
    """True when a CN close is pinned at limit-down (exit cannot execute)."""
    if prev_close is None or close_px is None:
        return False
    prev = float(prev_close)
    close = float(close_px)
    if board_limit_pct(ts_code) is None or prev <= 0 or close <= 0:
        return False
    if _is_limit_down_close(ts_code, prev, close, is_st=False):
        return True
    drop = 1.0 - close / prev
    if drop < 0.04:
        return False
    if st_codes is None:
        st_codes = st_ts_codes([ts_code])
    is_st = str(ts_code).strip().upper() in st_codes
    return is_st and _is_limit_down_close(ts_code, prev, close, is_st=True)


def _resolve_signal_close(ts: str, day: str, signal_close: float | None) -> float | None:
    close_px = _f(signal_close)
    if close_px is not None:
        return close_px
    sig_bars = fetch_ohlcv_batch_between([ts], day, day).get(ts) or []
    if sig_bars:
        close_px = _f(sig_bars[-1][4])
        if close_px is not None:
            return close_px
    recent = fetch_last_ohlcv_batch([ts], days=5).get(ts) or []
    for b in reversed(recent):
        if str(b[0])[:10] <= day:
            close_px = _f(b[4])
            if close_px is not None:
                return close_px
    return None


def _next_session_after(signal_day: str, *, calendar_ts: str = "") -> str | None:
    """Return the next trading date strictly after ``signal_day``.

    Uses the real trading calendar (``trade_calendar_utils``, Mon–Fri
    fallback when unseeded). Previously this proxied ``000001.SH`` bars in
    ``daily`` — but index bars live in ``index_daily``, so the proxy was
    empty and CN intake silently opened nothing (OPT-138).
    ``calendar_ts`` is kept as an ignored kwarg for backward compatibility.
    """
    try:
        start = date.fromisoformat(signal_day[:10])
    except ValueError:
        return None
    end = (start + timedelta(days=20)).isoformat()
    sessions = open_sessions_between((start + timedelta(days=1)).isoformat(), end)
    return sessions[0] if sessions else None


def resolve_next_open_fill(
    ts_code: str,
    signal_day: str,
    *,
    signal_close: float | None = None,
) -> dict[str, Any] | None:
    """Resolve paper fill for a signal decided on ``signal_day``.

    Returns ``None`` when neither next open nor a usable placeholder exists.
    """
    ts = str(ts_code or "").strip().upper()
    day = str(signal_day or "")[:10]
    if not ts or not day:
        return None

    entry_date = _next_session_after(day)
    if not entry_date:
        return None

    # Prefer real next-session open when the bar already exists.
    bars = fetch_ohlcv_batch_between([ts], day, entry_date).get(ts) or []
    open_px: float | None = None
    for b in bars:
        if str(b[0])[:10] == entry_date:
            open_px = _f(b[1])
            break

    snap_base = {
        "entryMode": "next_open",
        "signalDate": day,
    }

    if open_px is not None:
        sig_close = _resolve_signal_close(ts, day, signal_close)
        if is_limit_up_open(ts, sig_close, open_px):
            # Pinned at limit-up on the fill session: cannot buy in → skip the
            # entry cleanly (same as the backtest engine's limit_up gate).
            return None
        return {
            "entry_date": entry_date,
            "entry_price": open_px,
            "pending_open_fill": False,
            "signal_snapshot": {**snap_base, "pendingOpenFill": False},
        }

    # Same-evening / pre-open: placeholder = signal close (or caller-supplied).
    close_px = _resolve_signal_close(ts, day, signal_close)
    if close_px is None or close_px <= 0:
        return None

    return {
        "entry_date": entry_date,
        "entry_price": float(close_px),
        "pending_open_fill": True,
        "signal_snapshot": {
            **snap_base,
            "pendingOpenFill": True,
            "placeholderClose": float(close_px),
        },
    }


def merge_entry_snapshot(
    existing: dict[str, Any] | None,
    fill: dict[str, Any],
) -> dict[str, Any]:
    out = dict(existing or {})
    out.update(fill.get("signal_snapshot") or {})
    return out


def try_resolve_pending_open(
    *,
    ts_code: str,
    entry_date: str,
    signal_snapshot: dict[str, Any] | None,
) -> float | None:
    """If snapshot is pending next_open fill and open is available, return it."""
    snap = signal_snapshot or {}
    if not snap.get("pendingOpenFill"):
        return None
    if str(snap.get("entryMode") or "") != "next_open":
        return None
    got = _pending_open_bar(ts_code, entry_date, snap)
    if got is None:
        return None
    ts, open_px, sig_close = got
    if is_limit_up_open(ts, sig_close, open_px):
        return None
    return open_px


def _pending_open_bar(
    ts_code: str,
    entry_date: str,
    snap: dict[str, Any],
) -> tuple[str, float, float | None] | None:
    """Return (ts, fill-session open, signal close) once the fill bar exists."""
    ts = str(ts_code).strip().upper()
    day = str(entry_date or "")[:10]
    if not ts or not day:
        return None
    bars = fetch_ohlcv_batch_between([ts_code], day, day).get(ts) or []
    if not bars:
        # last-N may include entry_date once close_sync wrote the bar
        recent = fetch_last_ohlcv_batch([ts_code], days=5).get(ts) or []
        bars = [b for b in recent if str(b[0])[:10] == day]
    if not bars:
        return None
    open_px = _f(bars[0][1])
    if open_px is None:
        return None
    sig_close = _f(snap.get("placeholderClose"))
    if sig_close is None:
        sig_day = str(snap.get("signalDate") or "")[:10]
        if sig_day:
            sig_bars = fetch_ohlcv_batch_between([ts_code], sig_day, sig_day).get(ts) or []
            if sig_bars:
                sig_close = _f(sig_bars[-1][4])
    return ts, open_px, sig_close


def pending_open_unfillable_limit_up(
    *,
    ts_code: str,
    entry_date: str,
    signal_snapshot: dict[str, Any] | None,
) -> bool:
    """True when a pending next_open ENTRY opened pinned at limit-up.

    The engine skips such buys, so the placeholder paper row must be voided
    instead of staying open forever at the signal-close placeholder.
    """
    snap = signal_snapshot or {}
    if not snap.get("pendingOpenFill"):
        return False
    if str(snap.get("entryMode") or "") != "next_open":
        return False
    got = _pending_open_bar(ts_code, entry_date, snap)
    if got is None:
        return False
    ts, open_px, sig_close = got
    return is_limit_up_open(ts, sig_close, open_px)
