"""Audit #3 option A: HK keeps its independent live paper ledger.

The scheduled paper_backtest_mirror job must not spawn the destructive mirror
script, and the script must refuse to delete/rewrite paper_trades unless the
operator explicitly opts in (with an extra override for S3HK).
"""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path

import pytest

from data_sync_service.scheduler import paper_backtest_mirror_job as job

SERVICE_ROOT = Path(__file__).resolve().parents[1]
SCRIPTS_DIR = SERVICE_ROOT / "scripts"

if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))

import mirror_backtest_to_paper as mirror  # noqa: E402


def test_scheduler_job_is_noop_and_records_disabled_status(monkeypatch) -> None:
    def fail(*args, **kwargs):
        raise AssertionError("disabled mirror job must not spawn a subprocess")

    monkeypatch.setattr(subprocess, "run", fail)
    monkeypatch.setattr(subprocess, "Popen", fail)
    records: list[tuple[tuple, dict]] = []
    monkeypatch.setattr(
        job,
        "insert_record",
        lambda *args, **kwargs: records.append((args, kwargs)),
    )

    job.run()

    assert len(records) == 1
    args, kwargs = records[0]
    assert args[0] == "paper_backtest_mirror"
    assert kwargs["success"] is True  # no failure paging
    assert "disabled" in kwargs["error_message"]
    assert "audit #3 option A" in kwargs["error_message"]


@pytest.mark.parametrize("market", ["HK", "CN"])
def test_script_refuses_destructive_rebuild_by_default(monkeypatch, capsys, market) -> None:
    def fail(*args, **kwargs):
        raise AssertionError("refused rebuild must not simulate or touch paper_trades")

    monkeypatch.setattr(sys, "argv", ["mirror_backtest_to_paper.py", "--market", market])
    monkeypatch.setattr(mirror, "simulate", fail)
    monkeypatch.setattr(mirror, "_delete_source_rows", fail)

    rc = mirror.main()

    assert rc == 1
    out = capsys.readouterr().out
    assert "refusing" in out
    assert "--force-rebuild" in out


def test_script_refuses_hk_without_extra_override(monkeypatch, capsys) -> None:
    def fail(*args, **kwargs):
        raise AssertionError("HK rebuild without override must not simulate or delete")

    monkeypatch.setattr(
        sys,
        "argv",
        ["mirror_backtest_to_paper.py", "--market", "HK", "--force-rebuild"],
    )
    monkeypatch.setattr(mirror, "simulate", fail)
    monkeypatch.setattr(mirror, "_delete_source_rows", fail)

    rc = mirror.main()

    assert rc == 1
    out = capsys.readouterr().out
    assert "refusing" in out
    assert "--allow-hk-overwrite" in out


def test_delete_source_rows_guards_direct_callers(monkeypatch) -> None:
    def fail(*args, **kwargs):
        raise AssertionError("guard must reject before opening a DB connection")

    monkeypatch.setattr("data_sync_service.db.get_connection", fail)

    with pytest.raises(RuntimeError, match="refusing"):
        mirror._delete_source_rows(mirror.SOURCE_S3_HK)
    with pytest.raises(RuntimeError, match="refusing"):
        mirror._delete_source_rows(mirror.SOURCE_S3_HK, force_rebuild=True)
    with pytest.raises(RuntimeError, match="refusing"):
        mirror._delete_source_rows(mirror.SOURCE_S3)


def test_refusal_reason_allows_explicit_opt_ins() -> None:
    assert (
        mirror._refusal_reason(mirror.SOURCE_S3, force_rebuild=True, allow_hk_overwrite=False)
        is None
    )
    assert (
        mirror._refusal_reason(mirror.SOURCE_S3_HK, force_rebuild=True, allow_hk_overwrite=True)
        is None
    )
    assert (
        mirror._refusal_reason(mirror.SOURCE_S3_HK, force_rebuild=True, allow_hk_overwrite=False)
        is not None
    )
