"""app/jobs/evacuation.py

Synchronous, single-job evacuation processor (Phase 6a step 4).

process_evacuation(job_id, db, adapter, clock, config) runs ONE queued
evacuate job to completion and returns a status string.  It is a plain
function with no asyncio dependencies so tests can call it directly.
"""
from __future__ import annotations

import hashlib
import json
import logging
import sqlite3
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from app.config import AppConfig
from app.db.jobs_repo import (
    acquire_lease,
    get_job,
    release_lease,
    update_job,
)
from app.db.repository import (
    get_nodes_with_capacity,
    get_object,
)
from app.memory_manager import memory_manager
from app.services.placement import select_destinations
from app.services.priority import count_healthy_verified_replicas
from app.services.scenario_clock import ScenarioClock
from app.services.transfer import ChecksumMismatch, TransferStats, link_between, transfer_object
from app.storage.adapter import StorageAdapter

log = logging.getLogger(__name__)

MAX_RETRIES = 3


def _now_iso(clock: ScenarioClock) -> str:
    return clock.now_iso()


def _insert_replica(
    conn: sqlite3.Connection,
    *,
    object_id: str,
    node_id: str,
    checksum_sha256: str,
    now: str,
) -> None:
    """Register a new verified valid non-authoritative replica."""
    # A fresh good copy supersedes any corrupt/stale record of the same object on that node.
    conn.execute(
        "DELETE FROM replicas WHERE object_id = ? AND node_id = ? AND status != 'valid'",
        (object_id, node_id),
    )
    replica_id = str(uuid.uuid4())
    conn.execute(
        """
        INSERT INTO replicas (
            replica_id, object_id, node_id, checksum_sha256,
            verified, is_authoritative, status, created_at, verified_at
        ) VALUES (?, ?, ?, ?, 1, 0, 'valid', ?, ?)
        """,
        (replica_id, object_id, node_id, checksum_sha256, now, now),
    )
    conn.commit()


def _transfer(
    db: sqlite3.Connection,
    adapter: StorageAdapter,
    config: AppConfig,
    job: Dict[str, Any],
    obj: Dict[str, Any],
    source: str,
    target: str,
) -> TransferStats:
    """Moves one object through the framed transfer engine over the modeled rack link."""
    nodes = get_nodes_with_capacity(db)
    link = link_between(
        config.transfer, config.policy.bandwidth_bytes_per_s,
        nodes.get(source, {}).get("rack"), nodes.get(target, {}).get("rack"),
    )
    return transfer_object(
        adapter, source, target, obj["object_id"],
        expected_sha256=obj["checksum_sha256"], size_hint=int(obj["size_bytes"]),
        link=link, tcfg=config.transfer, buffer_pool=memory_manager.buffer_pool,
        label={"job_id": job["job_id"], "job_type": job.get("job_type"),
               "object_id": obj["object_id"], "object_name": obj.get("object_name")},
    )


def _record_transfer(db: sqlite3.Connection, job_id: str, stats: TransferStats, clock: ScenarioClock) -> None:
    clock.advance(stats.modeled_duration_s)  # simulated time moves by the link-model duration
    update_job(
        db, job_id,
        target_node_id=stats.target,
        bytes_transferred=stats.bytes_raw,
        chunks_total=stats.chunks,
        wire_bytes=stats.wire_bytes,
        duration_ms=round(stats.duration_s * 1000, 2),
        ttfb_ms=round(stats.ttfb_ms, 2),
        throughput_bps=round(stats.throughput_bps, 1),
        compression_ratio=stats.compression_ratio,
        peak_buffer_bytes=stats.peak_buffer_bytes,
        retransmits=stats.retransmits,
        link_type=stats.link_kind,
    )


def _mark_replica_corrupt(conn: sqlite3.Connection, object_id: str, node_id: str) -> None:
    conn.execute(
        "UPDATE replicas SET status = 'corrupt', verified = 0 WHERE object_id = ? AND node_id = ?",
        (object_id, node_id),
    )
    conn.commit()


def _set_object_status(conn: sqlite3.Connection, object_id: str, status: str) -> None:
    now = datetime.now(timezone.utc).isoformat()
    conn.execute(
        "UPDATE objects SET status = ?, updated_at = ? WHERE object_id = ?",
        (status, now, object_id),
    )
    conn.commit()


# ---------------------------------------------------------------------------
# Public helper: redundancy_status
# ---------------------------------------------------------------------------

def redundancy_status(object_id: str, db: sqlite3.Connection) -> str:
    """Classify current redundancy for object_id.

    Returns one of:
      "redundancy_restored"   — healthy verified replicas >= required_replica_count
      "evacuation_complete"   — at least one healthy verified replica off the source
      "lost"                  — zero verified replicas on any reachable node
    """
    obj = get_object(db, object_id)
    if obj is None or obj.get("status") == "lost":
        return "lost"

    nodes = get_nodes_with_capacity(db)
    healthy_node_ids = [
        nid for nid, n in nodes.items() if n["status"] == "healthy"
    ]

    replicas: List[Dict[str, Any]] = obj.get("replicas", [])
    h = count_healthy_verified_replicas(replicas, healthy_node_ids)

    if h == 0:
        return "lost"
    required = int(obj.get("required_replica_count", 1))
    if h >= required:
        return "redundancy_restored"
    return "evacuation_complete"


# ---------------------------------------------------------------------------
# Main processor
# ---------------------------------------------------------------------------

def process_evacuation(
    job_id: str,
    db: sqlite3.Connection,
    adapter: StorageAdapter,
    clock: ScenarioClock,
    config: AppConfig,
) -> str:
    """Run one queued evacuate job to completion.

    Returns one of: "success", "lease_busy", "blocked", "failed", "idempotent_skip".
    Never deletes or modifies the source object or its replica.
    """
    policy = config.policy
    job = get_job(db, job_id)
    if job is None:
        raise ValueError(f"Job {job_id} not found")

    object_id: str = job["object_id"]
    source_node_id: str = job["source_node_id"]

    # ------------------------------------------------------------------ 1. Lease
    now = _now_iso(clock)
    # L1 fast-path mutual exclusion; SQLite lease below remains authoritative
    if not memory_manager.state_cache.acquire_lease(object_id, job_id, owner="evacuation-worker"):
        log.info("Job %s: L1 lease busy for object %s", job_id, object_id)
        return "lease_busy"
    acquired = acquire_lease(
        db,
        object_id=object_id,
        job_id=job_id,
        owner="evacuation-worker",
        now=now,
        ttl_s=policy.lease_ttl_s,
    )
    if not acquired:
        memory_manager.state_cache.release_lease(object_id, job_id)
        log.info("Job %s: lease busy for object %s", job_id, object_id)
        return "lease_busy"

    try:
        return _run_job(job, db, adapter, clock, config, source_node_id, object_id)
    finally:
        release_lease(db, object_id, job_id)
        memory_manager.state_cache.release_lease(object_id, job_id)


def _run_job(
    job: Dict[str, Any],
    db: sqlite3.Connection,
    adapter: StorageAdapter,
    clock: ScenarioClock,
    config: AppConfig,
    source_node_id: str,
    object_id: str,
) -> str:
    from app.jobs.rereplication import _run_rereplication, is_node_hard_failed

    policy = config.policy
    job_id: str = job["job_id"]

    # Mark running
    update_job(db, job_id, status="running", started_at=_now_iso(clock))

    obj = get_object(db, object_id)
    if obj is None:
        update_job(db, job_id, status="failed", error_message="Object not found",
                   finished_at=_now_iso(clock))
        return "failed"

    # Check if source node hard-failed before starting copy
    if is_node_hard_failed(adapter, source_node_id, db):
        log.warning("Job %s: source %s hard-failed before copy; falling back to re-replication", job_id, source_node_id)
        update_job(db, job_id, job_type="re_replicate")
        return _run_rereplication(job, db, adapter, clock, config, source_node_id, object_id)

    stored_checksum: str = obj["checksum_sha256"]
    size_bytes: int = int(obj["size_bytes"])
    replicas: List[Dict[str, Any]] = obj.get("replicas", [])
    key: str = object_id  # object key == object_id by convention

    # ------------------------------------------------------------------ 2. Destination
    nodes_map = get_nodes_with_capacity(db)
    # A crashed node may still say "healthy" in the DB until the monitor notices: probe it.
    candidate_nodes = [n for n in nodes_map.values() if not is_node_hard_failed(adapter, n["node_id"], db)]

    destinations = select_destinations(
        source_node_id=source_node_id,
        object_size_bytes=size_bytes,
        existing_replicas=replicas,
        candidate_nodes=candidate_nodes,
        max_destination_risk=policy.max_destination_risk,
        max_destination_load=policy.max_destination_load,
        reserve_margin_bytes=policy.reserve_margin_bytes,
        needed=1,
    )

    if not destinations:
        msg = (
            f"No feasible destination for object {object_id} from {source_node_id}. "
            f"Checked {len(candidate_nodes)} nodes."
        )
        log.warning("Job %s: %s", job_id, msg)
        update_job(db, job_id, status="blocked", error_message=msg,
                   finished_at=_now_iso(clock))
        _set_object_status(db, object_id, "at_risk")
        return "blocked"

    target_node_id: str = destinations[0]["node_id"]
    update_job(db, job_id, target_node_id=target_node_id)

    # ------------------------------------------------------------------ 3. Idempotency check
    try:
        existing_hash = adapter.stream_sha256(target_node_id, key)
        if existing_hash == stored_checksum:
            log.info("Job %s: idempotent skip – target already holds correct data", job_id)
            _register_success(db, job_id, object_id, target_node_id, stored_checksum,
                               stored_checksum, 0, clock)
            return "idempotent_skip"
    except (KeyError, ConnectionError):
        pass  # object not on target yet — proceed normally

    # ------------------------------------------------------------------ 4. Copy with retries
    bytes_copied = 0
    backoff_log: List[float] = []
    retries = 0
    copy_error: Optional[Exception] = None

    for attempt in range(MAX_RETRIES + 1):
        try:
            stats = _transfer(db, adapter, config, job, obj, source_node_id, target_node_id)
            bytes_copied = stats.bytes_raw
            _record_transfer(db, job_id, stats, clock)
            copy_error = None
            break
        except ChecksumMismatch as exc:
            # The source copy itself is damaged: never propagate it. Rebuild from a good peer.
            from app.jobs.rereplication import find_surviving_replicas
            _mark_replica_corrupt(db, object_id, source_node_id)
            update_job(db, job_id, verification_result="mismatch", error_message=str(exc))
            if find_surviving_replicas(db, adapter, object_id, exclude_node_ids={source_node_id}):
                log.warning("Job %s: source copy corrupt; re-replicating from a healthy peer", job_id)
                update_job(db, job_id, job_type="re_replicate")
                return _run_rereplication(job, db, adapter, clock, config, source_node_id, object_id)
            _set_object_status(db, object_id, "lost")
            update_job(db, job_id, status="failed", finished_at=_now_iso(clock))
            return "failed"
        except (ConnectionError, Exception) as exc:
            copy_error = exc
            if is_node_hard_failed(adapter, source_node_id, db):
                log.warning("Job %s: source %s hard-failed during copy; falling back to re-replication", job_id, source_node_id)
                update_job(db, job_id, job_type="re_replicate")
                return _run_rereplication(job, db, adapter, clock, config, source_node_id, object_id)
            if attempt < MAX_RETRIES:
                backoff_s = policy.evacuation_backoff_base_s * (2 ** attempt)
                backoff_log.append(backoff_s)
                retries += 1
                clock.advance(backoff_s)
                update_job(db, job_id, retries=retries,
                           backoff_log_json=json.dumps(backoff_log))
                log.warning("Job %s attempt %d failed: %s – retrying in %.1fs",
                            job_id, attempt + 1, exc, backoff_s)
            else:
                break

    if copy_error is not None:
        if is_node_hard_failed(adapter, source_node_id, db):
            log.warning("Job %s: source %s hard-failed during copy; falling back to re-replication", job_id, source_node_id)
            update_job(db, job_id, job_type="re_replicate")
            return _run_rereplication(job, db, adapter, clock, config, source_node_id, object_id)
        msg = f"Copy failed after {retries} retries: {copy_error}"
        log.error("Job %s: %s", job_id, msg)
        update_job(db, job_id, status="failed", error_message=msg,
                   finished_at=_now_iso(clock), retries=retries,
                   backoff_log_json=json.dumps(backoff_log))
        return "failed"

    # ------------------------------------------------------------------ 5. Verify
    update_job(db, job_id, status="verifying")
    try:
        src_checksum = adapter.stream_sha256(source_node_id, key)
        tgt_checksum = adapter.stream_sha256(target_node_id, key)
    except Exception as exc:
        update_job(db, job_id, status="failed",
                   error_message=f"Checksum read error: {exc}",
                   finished_at=_now_iso(clock))
        return "failed"

    if src_checksum == stored_checksum and tgt_checksum == stored_checksum:
        _register_success(db, job_id, object_id, target_node_id,
                          src_checksum, tgt_checksum, bytes_copied, clock)
        return "success"

    # ------------------------------------------------------------------ 6. Mismatch
    log.error(
        "Job %s: CHECKSUM MISMATCH object=%s src=%s tgt=%s stored=%s",
        job_id, object_id, src_checksum, tgt_checksum, stored_checksum,
    )
    update_job(
        db, job_id,
        status="failed",
        source_checksum=src_checksum,
        target_checksum=tgt_checksum,
        verification_result="mismatch",
        error_message="Checksum mismatch after copy",
        finished_at=_now_iso(clock),
    )
    return "failed"


def _register_success(
    db: sqlite3.Connection,
    job_id: str,
    object_id: str,
    target_node_id: str,
    src_checksum: str,
    tgt_checksum: str,
    bytes_copied: int,
    clock: ScenarioClock,
) -> None:
    now = _now_iso(clock)
    _insert_replica(
        db,
        object_id=object_id,
        node_id=target_node_id,
        checksum_sha256=tgt_checksum,
        now=now,
    )
    update_job(
        db, job_id,
        status="succeeded",
        source_checksum=src_checksum,
        target_checksum=tgt_checksum,
        verification_result="match",
        bytes_transferred=bytes_copied,
        finished_at=now,
    )
