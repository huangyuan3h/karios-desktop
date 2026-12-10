"""OPT-247: paper-log fill is idempotent and the job does not write settings."""

from __future__ import annotations

from pathlib import Path

import pandas as pd

from data_sync_service.db.system_events import HIGH_JOB_TYPES
from data_sync_service.scheduler import regime_paper_job
from scripts.regime_switch_paper import append_paper_log

_HEADER = "date,state,target,ret,nav,m30_ret,m30_nav,h2a25_ret,h2a25_nav,switch,note\n"
_DATES = pd.to_datetime(["2026-12-08", "2026-12-09", "2026-12-10"])


def _seed(path: Path) -> None:
    path.write_text(
        _HEADER + "2026-12-08,bear,starport,0,1.0,0,1.0,0,1.0,0,seed\n",
        encoding="utf-8",
    )


def _loaders():
    closes = pd.Series([4000.0, 4010.0, 4020.0], index=_DATES)
    nav = pd.Series([1.0, 1.01, 1.02], index=_DATES)

    def load_index(start: str, end: str) -> pd.Series:
        s, e = pd.Timestamp(start), pd.Timestamp(end)
        return closes.loc[(closes.index >= s) & (closes.index <= e)]

    def load_timeline(start: str, end: str, strategy: str) -> pd.DataFrame:
        del strategy
        s, e = pd.Timestamp(start), pd.Timestamp(end)
        cut = nav.loc[(nav.index >= s) & (nav.index <= e)]
        return pd.DataFrame({"nav": cut})

    return load_index, load_timeline


def test_append_fills_gap_then_second_run_is_a_no_op(tmp_path: Path) -> None:
    path = tmp_path / "paper_log.csv"
    _seed(path)
    load_index, load_timeline = _loaders()
    first = append_paper_log(
        path,
        asof=pd.Timestamp("2026-12-10"),
        load_index=load_index,
        load_timeline=load_timeline,
    )
    assert first["appended"] == 2
    filled = pd.read_csv(path, parse_dates=["date"])
    assert list(filled["date"].dt.strftime("%Y-%m-%d")) == [
        "2026-12-08",
        "2026-12-09",
        "2026-12-10",
    ]
    snapshot = path.read_text(encoding="utf-8")

    second = append_paper_log(
        path,
        asof=pd.Timestamp("2026-12-10"),
        load_index=load_index,
        load_timeline=load_timeline,
    )
    assert second["appended"] == 0
    assert path.read_text(encoding="utf-8") == snapshot


def test_job_does_not_write_settings(monkeypatch, tmp_path: Path) -> None:
    writes: list[object] = []
    monkeypatch.setattr(
        "data_sync_service.db.app_settings.set_setting",
        lambda *args, **kwargs: writes.append((args, kwargs)),
    )
    recorded: list[str] = []
    monkeypatch.setattr(
        "data_sync_service.scheduler._job_guard.record_success",
        lambda job_id, **kwargs: recorded.append(job_id),
    )
    path = tmp_path / "paper_log.csv"
    _seed(path)
    load_index, load_timeline = _loaders()

    def _append(log_path, **kwargs):
        del kwargs
        return append_paper_log(
            log_path,
            asof=pd.Timestamp("2026-12-10"),
            load_index=load_index,
            load_timeline=load_timeline,
        )

    regime_paper_job.run(log_path=path, append=_append)
    assert writes == []
    assert recorded == ["regime_paper_append"]
    filled = pd.read_csv(path, parse_dates=["date"])
    assert filled["date"].iloc[-1].strftime("%Y-%m-%d") == "2026-12-10"


def test_failure_is_a_record_and_does_not_page(monkeypatch, tmp_path: Path) -> None:
    calls: list[tuple] = []

    def _insert(*args, **kwargs):
        calls.append((args, kwargs))

    monkeypatch.setattr("data_sync_service.scheduler._job_guard.insert_record", _insert)

    def boom(log_path, **kwargs):
        del log_path, kwargs
        raise RuntimeError("timeline missing")

    regime_paper_job.run(log_path=tmp_path / "paper_log.csv", append=boom)
    assert calls
    _args, kwargs = calls[0]
    assert kwargs["notify"] is False
    assert kwargs["success"] is False


def test_job_is_not_a_phone_page() -> None:
    assert regime_paper_job.JOB_ID not in HIGH_JOB_TYPES


def test_default_run_loads_the_script_appender(monkeypatch, tmp_path: Path) -> None:
    append_fn, default_path = regime_paper_job._load_appender()
    assert append_fn.__name__ == "append_paper_log"
    assert default_path.name == "paper_log.csv"

    seen: dict[str, object] = {}

    def fake_load():
        def append(path):
            seen["path"] = path
            return {"appended": 0}

        return append, tmp_path / "paper_log.csv"

    monkeypatch.setattr(regime_paper_job, "_load_appender", fake_load)
    monkeypatch.setattr(
        "data_sync_service.scheduler._job_guard.record_success",
        lambda job_id, **kwargs: seen.setdefault("job", job_id),
    )
    regime_paper_job.run()
    assert seen["path"] == tmp_path / "paper_log.csv"
    assert seen["job"] == "regime_paper_append"


def test_scheduler_registers_regime_paper_after_close() -> None:
    from data_sync_service.api.sync_routes import SYNC_JOB_TYPES
    from data_sync_service.scheduler import create_scheduler

    assert "regime_paper_append" in SYNC_JOB_TYPES
    sched = create_scheduler()
    job = next(j for j in sched.get_jobs() if j.id == "regime_paper_append")
    assert "19" in str(job.trigger)
    assert "25" in str(job.trigger)
