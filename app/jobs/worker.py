"""app/jobs/worker.py

process_next_job: synchronous, picks the oldest/highest-priority queued job
and calls process_evacuation on it.

run_worker: async loop that calls process_next_job, sleeping 0.2 s only when
the queue is empty. Concurrency = 1.
"""
from __future__ import annotations

import asyncio
import logging
import sqlite3
from typing import Any, Dict, Optional

from app.config import AppConfig
from app.jobs.evacuation import process_evacuation
from app.memory_manager import memory_manager
from app.services.scenario_clock import ScenarioClock
from app.storage.adapter import StorageAdapter

log = logging.getLogger(__name__)


def _pick_next_job(
    db: sqlite3.Connection,
    mode: Optional[str] = None,
) -> Optional[Dict[str, Any]]:
    """Select the next queued job deterministically.

    In fifo mode: ordered by created order (rowid ASC).
    In priority mode (or default): ordered by priority_score DESC, then rowid ASC.
    """
    if mode == "fifo":
        cursor = db.execute(
            """
            SELECT * FROM migration_jobs
            WHERE status = 'queued'
            ORDER BY rowid ASC
            LIMIT 1
            """
        )
    else:
        cursor = db.execute(
            """
            SELECT * FROM migration_jobs
            WHERE status = 'queued'
            ORDER BY priority_score DESC, rowid ASC
            LIMIT 1
            """
        )
    row = cursor.fetchone()
    return dict(row) if row else None


def process_next_job(
    db: sqlite3.Connection,
    adapter: StorageAdapter,
    clock: ScenarioClock,
    config: AppConfig,
    mode: Optional[str] = None,
) -> Optional[str]:
    """Pick and process the next queued evacuation or re-replication job.

    Returns the job_id that was processed, or None if the queue was empty.
    """
    job = _pick_next_job(db, mode=mode)
    if job is None:
        return None
    job_id: str = job["job_id"]
    job_type: str = job.get("job_type", "evacuate")
    log.info("Worker: processing %s job %s (object=%s)", job_type, job_id, job["object_id"])
    try:
        if job_type == "repair":
            from app.services.remediation import process_repair
            process_repair(job_id, db, adapter, clock, config)
        elif job_type == "re_replicate":
            from app.jobs.rereplication import process_rereplication
            process_rereplication(job_id, db, adapter, clock, config)
        else:
            from app.jobs.rereplication import is_node_hard_failed, process_rereplication
            source_node_id = job.get("source_node_id", "")
            if is_node_hard_failed(adapter, source_node_id, db):
                log.warning("Worker: source %s hard-failed for job %s; falling back to re-replication",
                            source_node_id, job_id)
                from app.db.jobs_repo import update_job
                update_job(db, job_id, job_type="re_replicate")
                process_rereplication(job_id, db, adapter, clock, config)
            else:
                process_evacuation(job_id, db, adapter, clock, config)
    except Exception as exc:
        log.exception("Worker: unhandled error in job %s: %s", job_id, exc)
        # Never leave a crashed job "running": it would block rejoin and hide the failure
        from app.db.jobs_repo import get_job, update_job
        if (get_job(db, job_id) or {}).get("status") in ("queued", "running", "verifying"):
            update_job(db, job_id, status="failed", error_message=f"unhandled error: {exc}"[:500],
                       finished_at=clock.now_iso())
    return job_id


async def run_worker(
    app_state: Any,
    adapter: Optional[StorageAdapter] = None,
    clock: Optional[ScenarioClock] = None,
    config: Optional[AppConfig] = None,
) -> None:
    """Async worker loop. Concurrency = 1.

    Repeatedly calls process_next_job and yields with asyncio.sleep(0.2)
    only when the queue is empty.
    """
    if adapter is not None:
        db = app_state
    else:
        db = getattr(app_state, "db", None) or (app_state.get("db") if isinstance(app_state, dict) else None)
        adapter = getattr(app_state, "adapter", None) or (app_state.get("adapter") if isinstance(app_state, dict) else None)
        clock = getattr(app_state, "clock", None) or (app_state.get("clock") if isinstance(app_state, dict) else None)
        config = getattr(app_state, "config", None) or (app_state.get("config") if isinstance(app_state, dict) else None)

    log.info("Evacuation worker started")
    # Transfers sleep to the link speed, so jobs run in a thread with their own SQLite
    # connection (WAL allows it) and the API keeps answering while data moves.
    wdb = own_connection(db)
    while True:
        try:
            # L2 backpressure: wait (without blocking the event loop) until the
            # migration buffer pool has a free slot before dispatching.
            await memory_manager.buffer_pool.wait_for_capacity()
            job_id = await asyncio.to_thread(process_next_job, wdb, adapter, clock, config)
            if job_id is None:
                await asyncio.sleep(0.2)
        except asyncio.CancelledError:
            log.info("Evacuation worker stopped")
            return
        except Exception as exc:
            log.exception("Worker loop error: %s", exc)
            await asyncio.sleep(0.2)


def own_connection(db: sqlite3.Connection) -> sqlite3.Connection:
    """A second connection to the same database file (the shared one for :memory:)."""
    from app.db.connection import create_connection

    row = db.execute("PRAGMA database_list").fetchone()
    path = row[2] if row else ""
    return create_connection(path) if path else db


async def run_monitor(app_state: Any) -> None:
    """Health monitor loop: telemetry, background scrub, optional auto-heal."""
    from app.services.remediation import monitor_tick

    mdb = own_connection(app_state.db)
    cfg = app_state.config
    log.info("Health monitor started (every %.1fs)", cfg.app.monitor_interval_s)
    while True:
        try:
            await asyncio.to_thread(monitor_tick, mdb, app_state.adapter, cfg, app_state.clock)
        except asyncio.CancelledError:
            return
        except Exception as exc:
            log.exception("Monitor tick error: %s", exc)
        try:
            await asyncio.sleep(cfg.app.monitor_interval_s)
        except asyncio.CancelledError:
            return

