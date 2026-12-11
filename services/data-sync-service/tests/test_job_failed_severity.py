"""Bark gating for job failures: only high-severity jobs page the phone.

High-severity jobs (``HIGH_JOB_TYPES``: close_sync, satellite_live_panel,
factor_vault_refresh, ...) emit ``job_failed`` immediately. Low-severity /
peripheral jobs (option_iv_daily, alpha_radar_pipeline, news_fetch, ...) still
record to sync_job_record + system_events (hub digest) but never emit — no
failure streak pages Bark any more (2026-11-26). Requires Postgres (verifies
the real DB writes + real emit gating).
"""

from __future__ import annotations

import uuid

import pytest

from data_sync_service.db import get_connection
from data_sync_service.db import sync_job_record as rec

pytestmark = pytest.mark.requires_postgres

_CREATED: set[str] = set()

# Real peripheral job types that paged Bark on a 3-streak before 2026-11-26.
_NOISY_JOBS = ("option_iv_daily", "alpha_radar_pipeline", "alpha_radar_pipeline_job")
_NOISY_MARK = "test_periph_noisy"


def _job() -> str:
    jt = f"test_periph_{uuid.uuid4().hex[:8]}"
    _CREATED.add(jt)
    return jt


def _delete_marked() -> None:
    """Delete only rows this test file wrote for REAL job types."""
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM sync_job_record WHERE error_message = %s",
                (_NOISY_MARK,),
            )
            cur.execute(
                "DELETE FROM system_events WHERE detail = %s",
                (_NOISY_MARK,),
            )
        conn.commit()


@pytest.fixture(autouse=True)
def _cleanup():
    yield
    if _CREATED:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM sync_job_record WHERE job_type = ANY(%s)",
                    (sorted(_CREATED),),
                )
                cur.execute(
                    "DELETE FROM system_events WHERE dedupe_key LIKE 'job_failed:test_periph_%'",
                )
            conn.commit()
        _CREATED.clear()
    _delete_marked()


def _emitted(monkeypatch) -> list:
    out: list = []

    def fake_emit(event_type, payload, dedupe_key=None, **kw):
        out.append({"type": event_type, "payload": payload, "key": dedupe_key})
        return True

    monkeypatch.setattr("data_sync_service.db.webhook.emit_event", fake_emit)
    return out


def test_high_severity_emits_immediately(monkeypatch) -> None:
    emitted = _emitted(monkeypatch)
    rec.insert_record("close_sync", success=False, error_message="boom")
    assert len(emitted) == 1
    assert emitted[0]["type"] == "job_failed"
    # cleanup the real close_sync row this test just wrote
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "DELETE FROM sync_job_record WHERE job_type='close_sync' AND error_message='boom'"
            )
            cur.execute(
                "DELETE FROM system_events WHERE dedupe_key LIKE 'job_failed:close_sync:%'"
                # NOTE (2026-09-08): title never contains 'boom' (detail does),
                # so the old `title LIKE '%boom%'` predicate matched zero rows
                # and every suite run left a HIGH close_sync row paging Bark.
                " AND detail = 'boom'"
            )
        conn.commit()


def test_low_severity_single_failure_silent(monkeypatch) -> None:
    emitted = _emitted(monkeypatch)
    jt = _job()
    rec.insert_record(jt, success=False, error_message="e1")
    assert emitted == []
    assert rec.consec_failures(jt) == 1


def test_low_severity_never_emits_on_streak(monkeypatch) -> None:
    """Peripheral failures never page, no matter how long the streak is."""
    emitted = _emitted(monkeypatch)
    jt = _job()
    for i in range(3):
        rec.insert_record(jt, success=False, error_message=f"e{i}")
        assert emitted == []
    assert rec.consec_failures(jt) == 3
    # longer streak (the alpha_radar / option_iv case: 9-10 consecutive)
    for i in range(3, 10):
        rec.insert_record(jt, success=False, error_message=f"e{i}")
    assert emitted == []
    assert rec.consec_failures(jt) == 10
    # still recorded for the hub digest
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM system_events WHERE dedupe_key = %s",
                (f"job_failed:{jt}:{rec._utc_today().isoformat()}",),
            )
            assert cur.fetchone()[0] == 1


def test_known_noisy_jobs_never_emit(monkeypatch) -> None:
    """option_iv / alpha_radar are not HIGH_JOB_TYPES — they must stay quiet."""
    emitted = _emitted(monkeypatch)
    for jt in _NOISY_JOBS:
        for _ in range(3):
            rec.insert_record(jt, success=False, error_message=_NOISY_MARK)
    assert emitted == []


def test_notify_false_records_the_row_and_never_pages(monkeypatch) -> None:
    emitted = _emitted(monkeypatch)
    jt = _job()
    for i in range(3):
        rec.insert_record(jt, success=False, error_message=f"e{i}", notify=False)
    assert emitted == []
    assert rec.consec_failures(jt) == 3
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT count(*) FROM system_events WHERE dedupe_key LIKE %s",
                (f"job_failed:{jt}%",),
            )
            n = cur.fetchone()[0]
    assert n == 0


def test_success_resets_streak(monkeypatch) -> None:
    emitted = _emitted(monkeypatch)
    jt = _job()
    rec.insert_record(jt, success=False, error_message="e1")
    rec.insert_record(jt, success=False, error_message="e2")
    rec.insert_record(jt, success=True)
    assert rec.consec_failures(jt) == 0
    rec.insert_record(jt, success=False, error_message="e3")
    assert emitted == []
    assert rec.consec_failures(jt) == 1
