"""Choice-paper log for the operator-book confirmation (OPT-248).

One row per date. A second confirmation of the same day replaces that row.
``two_state`` / ``h2a25`` are copied from the supplied ``paper_log`` row.
``harbor`` is copied only when that row carries it; otherwise the return is 0
and the note says so. Live and follow returns are never invented: a missing
rate, a missing return, or an unclosed session is stored as 0.
"""

from __future__ import annotations

import csv
from pathlib import Path
from typing import Any

COLUMNS = (
    "date",
    "live_ret",
    "live_nav",
    "m30_follow_ret",
    "m30_follow_nav",
    "two_state_ret",
    "two_state_nav",
    "harbor_ret",
    "harbor_nav",
    "h2a25_ret",
    "h2a25_nav",
    "note",
)


def read_choice_log(path: Path | str) -> list[dict[str, str]]:
    file = Path(path)
    if not file.exists():
        return []
    with file.open(encoding="utf-8", newline="") as handle:
        return [dict(row) for row in csv.DictReader(handle)]


def write_choice_log(path: Path | str, rows: list[dict[str, Any]]) -> None:
    file = Path(path)
    file.parent.mkdir(parents=True, exist_ok=True)
    with file.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=COLUMNS, extrasaction="ignore")
        writer.writeheader()
        for row in rows:
            writer.writerow({key: row.get(key, "") for key in COLUMNS})


def apply_choice_day(
    rows: list[dict[str, Any]],
    *,
    day: str,
    paper: dict[str, Any] | None,
    live_ret: float | None,
    follow_ret: float | None,
    harbor_ret: float | None = None,
    session_closed: bool = True,
    rate_known: bool = True,
    followed: bool = False,
    note: str = "",
) -> list[dict[str, Any]]:
    """Return rows with ``day`` inserted or replaced. Earlier NAVs stay put."""
    day = day[:10]
    prior = [row for row in rows if str(row.get("date") or "")[:10] < day]
    later = [row for row in rows if str(row.get("date") or "")[:10] > day]
    base = prior[-1] if prior else None
    new = _build_row(
        base,
        day=day,
        paper=paper if paper and str(paper.get("date") or "")[:10] == day else None,
        live_ret=live_ret,
        follow_ret=follow_ret,
        harbor_ret=harbor_ret,
        session_closed=session_closed,
        rate_known=rate_known,
        followed=followed,
        note=note,
    )
    return [*prior, new, *later]


def _build_row(
    base: dict[str, Any] | None,
    *,
    day: str,
    paper: dict[str, Any] | None,
    live_ret: float | None,
    follow_ret: float | None,
    harbor_ret: float | None,
    session_closed: bool,
    rate_known: bool,
    followed: bool,
    note: str,
) -> dict[str, Any]:
    notes: list[str] = []
    if note.strip():
        notes.append(note.strip())
    live, follow = live_ret, follow_ret
    if not session_closed:
        live, follow = 0.0, 0.0
        notes.append("未收盘，live 与跟母港记 0")
    elif not rate_known:
        live, follow = 0.0, 0.0
        notes.append("缺利率，live 与跟母港记 0")
    else:
        if followed and live is None and follow is not None:
            live = follow
        if live is None:
            live = 0.0
            notes.append("缺实盘收益，live 记 0")
        if follow is None:
            follow = 0.0
            notes.append("缺母港跟随收益，m30_follow 记 0")

    two_ret, two_nav, h2_ret, h2_nav = _paper_legs(base, paper, notes)
    harbor_value, harbor_nav = _harbor(base, paper, harbor_ret, notes)
    return {
        "date": day,
        "live_ret": live,
        "live_nav": _compound(_nav(base, "live_nav"), live),
        "m30_follow_ret": follow,
        "m30_follow_nav": _compound(_nav(base, "m30_follow_nav"), follow),
        "two_state_ret": two_ret,
        "two_state_nav": two_nav,
        "harbor_ret": harbor_value,
        "harbor_nav": harbor_nav,
        "h2a25_ret": h2_ret,
        "h2a25_nav": h2_nav,
        "note": "；".join(notes),
    }


def _paper_legs(
    base: dict[str, Any] | None,
    paper: dict[str, Any] | None,
    notes: list[str],
) -> tuple[float, float, float, float]:
    if paper is None:
        notes.append("缺当日 paper_log，2 状态与 H2-a25 记 0")
        return (
            0.0,
            _nav(base, "two_state_nav"),
            0.0,
            _nav(base, "h2a25_nav"),
        )
    two_nav = _num(paper.get("nav"))
    h2_nav = _num(paper.get("h2a25_nav"))
    if two_nav is None or h2_nav is None:
        notes.append("paper_log 缺净值，对应列记 0")
    return (
        _num(paper.get("ret")) or 0.0,
        two_nav if two_nav is not None else _nav(base, "two_state_nav"),
        _num(paper.get("h2a25_ret")) or 0.0,
        h2_nav if h2_nav is not None else _nav(base, "h2a25_nav"),
    )


def _harbor(
    base: dict[str, Any] | None,
    paper: dict[str, Any] | None,
    harbor_ret: float | None,
    notes: list[str],
) -> tuple[float, float]:
    if paper is not None and _num(paper.get("harbor_nav")) is not None:
        return _num(paper.get("harbor_ret")) or 0.0, float(paper["harbor_nav"])
    if harbor_ret is None:
        notes.append("缺港湾收益，harbor 记 0")
        return 0.0, _nav(base, "harbor_nav")
    return harbor_ret, _compound(_nav(base, "harbor_nav"), harbor_ret)


def _nav(row: dict[str, Any] | None, key: str) -> float:
    if row is None:
        return 1.0
    value = _num(row.get(key))
    return 1.0 if value is None else value


def _compound(nav: float, ret: float) -> float:
    return nav * (1.0 + ret)


def _num(value: Any) -> float | None:
    if value is None or value == "":
        return None
    try:
        return float(value)
    except (TypeError, ValueError):
        return None
