"""2-state paper log append (scoreboard only, no orders).

Weekdays 19:25 Asia/Shanghai, after factor_live_append (19:00) so the frozen
timelines can see the session that just closed. Fills paper_log.csv from the
last row through the last date present in the index. Idempotent.

Failure writes a sync_job_record row and does not phone, change settings, or
place orders.
"""

from __future__ import annotations

import logging
from pathlib import Path

from apscheduler.triggers.cron import CronTrigger

logger = logging.getLogger(__name__)

JOB_ID = "regime_paper_append"
CRON_EXPRESSION = "25 19 * * mon-fri"
TIMEZONE = "Asia/Shanghai"


def build_trigger() -> CronTrigger:
    return CronTrigger.from_crontab(CRON_EXPRESSION, timezone=TIMEZONE)


def _load_appender():
    """Load the paper script by path so the job does not depend on cwd."""
    import importlib.util

    script = Path(__file__).resolve().parents[3] / "scripts" / "regime_switch_paper.py"
    spec = importlib.util.spec_from_file_location("regime_switch_paper_sched", script)
    if spec is None or spec.loader is None:
        raise ImportError(f"cannot load {script}")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod.append_paper_log, mod.LOG_DEFAULT


def run(log_path: Path | None = None, *, append=None) -> None:
    from data_sync_service.scheduler._job_guard import record_failure, record_success

    if append is None:
        append, default_path = _load_appender()
        path = log_path if log_path is not None else default_path
    else:
        path = log_path
    try:
        append(path)
    except Exception as exc:  # noqa: BLE001 - scoreboard fill must not page or raise
        record_failure(JOB_ID, exc, notify=False)
        logger.warning("regime_paper_append error: %s", exc)
        return
    record_success(JOB_ID)
