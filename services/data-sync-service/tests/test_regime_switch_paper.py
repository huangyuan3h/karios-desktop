"""Regression tests for the 2-state regime paper log (causal target + cost)."""

from __future__ import annotations

from pathlib import Path

import pandas as pd
import pytest

from scripts.regime_switch_paper import COST, append_paper_log

_HEADER = "date,state,target,ret,nav,m30_ret,m30_nav,h2a25_ret,h2a25_nav,switch,note\n"
_DATES = pd.bdate_range("2025-02-03", "2026-02-06")


def _closes() -> pd.Series:
    close = pd.Series(3900.0, index=_DATES)
    close.loc[close.index >= pd.Timestamp("2026-01-02")] = 4500.0
    return close


def _nav(rate: float) -> pd.Series:
    values: list[float] = []
    nav = 1.0
    for _ in _DATES:
        values.append(nav)
        nav *= 1.0 + rate
    return pd.Series(values, index=_DATES)


_NAVS = {
    "starport": _nav(0.01),
    "starship_robust": _nav(0.02),
    "homeport_m30": _nav(0.005),
}


def _loaders():
    close = _closes()

    def load_index(start: str, end: str) -> pd.Series:
        s, e = pd.Timestamp(start), pd.Timestamp(end)
        return close.loc[(close.index >= s) & (close.index <= e)]

    def load_timeline(start: str, end: str, strategy: str) -> pd.DataFrame:
        s, e = pd.Timestamp(start), pd.Timestamp(end)
        cut = _NAVS[strategy].loc[(_NAVS[strategy].index >= s) & (_NAVS[strategy].index <= e)]
        return pd.DataFrame({"nav": cut})

    return load_index, load_timeline


def test_mid_month_switch_lags_signal_and_deducts_cost(tmp_path: Path) -> None:
    path = tmp_path / "paper_log.csv"
    path.write_text(
        _HEADER + "2026-01-15,bear,starport,0,1.0,0,1.0,0,1.0,0,seed\n",
        encoding="utf-8",
    )
    load_index, load_timeline = _loaders()

    summary = append_paper_log(
        path,
        asof=pd.Timestamp("2026-02-04"),
        load_index=load_index,
        load_timeline=load_timeline,
    )
    assert summary["target"] == "starship_robust"

    filled = pd.read_csv(path, parse_dates=["date"])
    by_day = filled.assign(day=filled["date"].dt.strftime("%Y-%m-%d")).set_index("day")

    # 2026-01-30 is the month-end close with a bull signal, but it must not
    # retroactively drive that same day's return.
    jan30 = by_day.loc["2026-01-30"]
    assert jan30["state"] == "bear"
    assert jan30["target"] == "starport"
    assert jan30["switch"] == 0
    assert jan30["ret"] == pytest.approx(0.01)

    # The switch executes on 2026-02-02 (next session) and pays 10bp.
    feb2 = by_day.loc["2026-02-02"]
    assert feb2["state"] == "bull"
    assert feb2["target"] == "starship_robust"
    assert feb2["switch"] == 1
    assert feb2["ret"] == pytest.approx(0.02 - COST)
    assert feb2["nav"] == pytest.approx(float(jan30["nav"]) * (1.0 + 0.02 - COST))

    # Before the switch session, every appended row stays on the old sleeve.
    before = filled[filled["date"] < pd.Timestamp("2026-02-02")]
    assert set(before["target"]) == {"starport"}
    assert int(before["switch"].sum()) == 0
    assert int(filled["switch"].sum()) == 1

    # After the switch, the new sleeve keeps compounding without extra cost.
    feb3 = by_day.loc["2026-02-03"]
    assert feb3["target"] == "starship_robust"
    assert feb3["switch"] == 0
    assert feb3["ret"] == pytest.approx(0.02)
