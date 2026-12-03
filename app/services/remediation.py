"""Node damage, detection, remediation and re-admission.

Three ways to deal with a damaged ("infected") node, and how each one comes back:

ISOLATE (quarantine)  - node keeps running but is taken out of service: no new
    placements, no client reads. The controller still *reads* it to evacuate every
    object to healthy nodes (each copy verified against the metadata SHA-256, so a
    corrupt copy is never spread; it is rebuilt from a healthy peer instead).
    Retrieval: operator fixes the node -> rejoin = full scrub, delete corrupt copies,
    trim copies that are now surplus (object already has enough healthy replicas),
    status back to healthy.

CUT OFF (fence)  - node is untrusted (compromised, crashed, flapping): fenced at the
    adapter, no reads or writes at all. Its replicas are marked stale and every
    object is re-replicated from surviving copies on other nodes.
    Retrieval: rejoin = re-image. Copies that are the *last* copy of a lost object are
    salvaged only if their SHA-256 still matches the metadata; everything else is
    deleted; the node comes back empty and new writes fill it (most free space wins).

REPAIR (in place)  - node is basically sound but some objects are damaged. Faults
    are cleared (disk/process fixed), the node is scrubbed, and only the damaged
    objects are re-fetched *into the same node* from healthy peers.
    Retrieval: automatic - when the last repair job verifies, the node is healthy.
"""
from __future__ import annotations

import logging
import random
import sqlite3
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional
import uuid

from app.config import AppConfig
from app.db.jobs_repo import acquire_lease, create_job, get_job, release_lease, update_job
from app.db.repository import (
    get_nodes_with_capacity,
    get_object,
    record_event,
    record_prediction,
    record_telemetry,
    update_node_status,
)
from app.jobs.evacuation import (
    _mark_replica_corrupt,
    _record_transfer,
    _register_success,
    _set_object_status,
    _transfer,
)
from app.jobs.rereplication import fallback_evacuation_jobs, find_surviving_replicas, is_node_hard_failed
from app.services.planner import predict_recovery
from app.services.priority import count_healthy_verified_replicas
from app.services.scenario_clock import ScenarioClock
from app.services.telemetry import compute_node_status, evaluate_baseline_risk
from app.services.transfer import ChecksumMismatch

log = logging.getLogger(__name__)

ADMIN_STATES = ("quarantined", "cut_off", "repairing")
DAMAGE_KINDS = ("degrade", "corrupt", "crash")


class RemediationError(Exception):
    """Action not allowed in the node's current state (maps to HTTP 409)."""


# ---------------------------------------------------------------------------
# Damage injection (development only - guarded at the API)
# ---------------------------------------------------------------------------

def inject_damage(db: sqlite3.Connection, adapter: Any, node_id: str, kind: str, count: int = 3) -> Dict[str, Any]:
    if kind not in DAMAGE_KINDS:
        raise ValueError(f"kind must be one of {DAMAGE_KINDS}")
    detail: Dict[str, Any] = {"node_id": node_id, "kind": kind}
    if kind == "degrade":
        # Failing disk: slow I/O and rising error rate, above the 50 ms / 5% thresholds.
        adapter.faults[node_id] = {"latency_ms": 180.0, "error_rate": 0.12}
        detail.update(adapter.faults[node_id])
        msg = "DAMAGE: disk degrading (latency 180 ms, 12% I/O errors)"
    elif kind == "corrupt":
        rows = db.execute(
            "SELECT object_id FROM replicas WHERE node_id = ? AND status = 'valid' ORDER BY object_id",
            (node_id,),
        ).fetchall()
        victims = random.Random(node_id).sample([r[0] for r in rows], min(count, len(rows)))
        for oid in victims:
            adapter.corrupt_object(node_id, oid)  # metadata is NOT told: the scrubber must find it
        detail["corrupted_objects"] = victims
        msg = f"DAMAGE: silent corruption of {len(victims)} stored objects (bytes flipped on disk)"
    else:
        adapter.set_node_reachability(node_id, False, "Connection refused (node crashed)")
        msg = "DAMAGE: node crashed (unreachable)"
    record_event(db, node_id, "damage", msg)
    return detail


# ---------------------------------------------------------------------------
# Detection: scrub + health monitor
# ---------------------------------------------------------------------------

def scrub_node(db: sqlite3.Connection, adapter: Any, node_id: str) -> Dict[str, Any]:
    """Re-hashes every valid replica on the node; marks mismatching/missing ones corrupt."""
    rows = db.execute(
        """SELECT r.object_id, o.checksum_sha256 FROM replicas r JOIN objects o ON o.object_id = r.object_id
           WHERE r.node_id = ? AND r.status = 'valid'""",
        (node_id,),
    ).fetchall()
    corrupt = [oid for oid, sha in rows if not _replica_ok(adapter, node_id, oid, sha)]
    for oid in corrupt:
        _mark_replica_corrupt(db, oid, node_id)
    if corrupt:
        record_event(db, node_id, "scrub", f"Scrub: {len(corrupt)} of {len(rows)} copies fail SHA-256 -> marked corrupt")
    return {"node_id": node_id, "checked": len(rows), "corrupt": corrupt}


def _replica_ok(adapter: Any, node_id: str, object_id: str, sha: str) -> bool:
    try:
        return adapter.stream_sha256(node_id, object_id) == sha
    except KeyError:
        return False  # file missing


_scrub_cursor = [0]


def background_scrub(db: sqlite3.Connection, adapter: Any, batch: int) -> List[Dict[str, str]]:
    """Checks the next `batch` replicas round-robin (like Ceph deep-scrub / ZFS scrub)."""
    rows = db.execute(
        """SELECT r.object_id, r.node_id, o.checksum_sha256 FROM replicas r
           JOIN objects o ON o.object_id = r.object_id JOIN nodes n ON n.node_id = r.node_id
           WHERE r.status = 'valid' AND n.status NOT IN ('cut_off', 'failed', 'fenced')
           ORDER BY r.replica_id"""
    ).fetchall()
    if not rows:
        return []
    found = []
    start = _scrub_cursor[0] % len(rows)
    for oid, nid, sha in (rows[start:] + rows[:start])[:batch]:
        if adapter.is_fenced(nid) or not adapter.check_node_connectivity(nid).reachable:
            continue
        if not _replica_ok(adapter, nid, oid, sha):
            _mark_replica_corrupt(db, oid, nid)
            found.append({"object_id": oid, "node_id": nid})
    _scrub_cursor[0] = start + batch
    for f in found:
        record_event(db, f["node_id"], "scrub", f"Background scrub: copy of {f['object_id'][:8]} fails SHA-256 -> marked corrupt")
    return found


def corrupt_counts(db: sqlite3.Connection) -> Dict[str, int]:
    rows = db.execute("SELECT node_id, COUNT(*) FROM replicas WHERE status = 'corrupt' GROUP BY node_id").fetchall()
    return {r[0]: r[1] for r in rows}


def recommend_action(status: str, reachable: bool, faults: Dict[str, float], corrupt: int, stored: int) -> Dict[str, str]:
    """Maps what the monitor sees to one of the three remediation actions."""
    if status in ADMIN_STATES:
        return {"action": "rejoin" if status != "repairing" else "wait", "why": f"node is {status}"}
    if not reachable or status in ("failed", "fenced"):
        return {"action": "cutoff", "why": "unreachable: fence it so it cannot serve stale data if it flaps back, rebuild from replicas"}
    if corrupt and stored and corrupt / stored >= 0.5:
        return {"action": "cutoff", "why": f"{corrupt}/{stored} copies corrupt: node untrusted (infected), rebuild elsewhere and re-image"}
    if corrupt:
        return {"action": "repair", "why": f"{corrupt} corrupt copies but node is responsive: re-fetch only those in place"}
    if status == "degraded" or faults:
        return {"action": "isolate", "why": "health predicts failure: quarantine and evacuate while it is still readable"}
    return {"action": "none", "why": "healthy"}


def monitor_tick(db: sqlite3.Connection, adapter: Any, cfg: AppConfig, clock: ScenarioClock) -> Dict[str, Any]:
    """One health-monitor pass: telemetry -> risk -> status, background scrub, optional auto-heal."""
    found = background_scrub(db, adapter, cfg.app.scrub_batch) if cfg.app.scrub_batch else []
    corrupt = corrupt_counts(db)
    nodes = get_nodes_with_capacity(db)
    now = datetime.now(timezone.utc).isoformat()
    actions = []
    for nid in adapter.node_ids:
        if nid not in nodes:
            continue
        r = adapter.check_node_connectivity(nid)
        fault = adapter.faults.get(nid, {})
        telem = {
            "telemetry_id": str(uuid.uuid4()), "node_id": nid, "timestamp_utc": now,
            "latency_ms": fault.get("latency_ms", r.latency_ms) if r.reachable else None,
            "error_rate": fault.get("error_rate", 0.0) if r.reachable else 1.0,
            "capacity_free_bytes": nodes[nid]["free_bytes"], "load_metric": 0.0,
            "reachable": r.reachable, "source_type": "observed",
        }
        record_telemetry(db, telem)
        risk, anomaly, why = evaluate_baseline_risk(telem, cfg.thresholds)
        if corrupt.get(nid) and r.reachable:
            note = f"scrub found {corrupt[nid]} corrupt copies"
            why = f"{why}; {note}" if anomaly else note
            risk, anomaly = max(risk, 0.75), True
        status = compute_node_status(r.reachable, r.fenced, anomaly, risk, cfg.thresholds.risk_threshold)
        current = nodes[nid]["status"]
        keep = current in ADMIN_STATES  # an operator decision outranks telemetry
        record_prediction(db, {
            "prediction_id": str(uuid.uuid4()), "node_id": nid, "timestamp_utc": now,
            "risk_score": risk, "model_name": "baseline_threshold", "model_version": "1.0.0",
            "target_horizon": "10s", "anomaly_flag": anomaly, "explanation": why,
        }, node_status=None if keep else status)
        if not keep and status != current:
            record_event(db, nid, "detect", f"Monitor: {current} -> {status} (risk {risk:.2f}; {why})")
            if cfg.app.auto_heal:
                rec = recommend_action(status, r.reachable, fault, corrupt.get(nid, 0), nodes[nid]["replica_count"])
                if rec["action"] in ("isolate", "cutoff", "repair"):
                    record_event(db, nid, "auto", f"Auto-heal: {rec['action'].upper()} ({rec['why']})")
                    try:
                        actions.append(apply_action(db, adapter, cfg, clock, nid, rec["action"]))
                    except RemediationError as exc:
                        log.warning("auto-heal %s on %s refused: %s", rec["action"], nid, exc)
    return {"scrub_found": found, "actions": actions}


# ---------------------------------------------------------------------------
# Actions
# ---------------------------------------------------------------------------

def enqueue_recovery(
    db: sqlite3.Connection, adapter: Any, cfg: AppConfig, clock: ScenarioClock, node_id: str, mode: str = "priority",
) -> Dict[str, Any]:
    """Plans (predicts) and enqueues the jobs that drain `node_id`. Each job stores its prediction."""
    failed = is_node_hard_failed(adapter, node_id, db)
    if failed:
        fallback_evacuation_jobs(db, adapter, node_id, clock, cfg)
    plan = predict_recovery(db, adapter, cfg, node_id, mode=mode, skip_active=True)
    now = clock.now_iso()
    jobs = []
    for item in plan["items"]:
        oid = item["object_id"]
        if item["outcome"] == "lost":
            _set_object_status(db, oid, "lost")
            log.error("ALERT: Object %s is lost: node %s down with zero surviving replicas", oid, node_id)
            record_event(db, node_id, "lost", f"Object {item['object_name']} LOST: no surviving verified replica")
            continue
        if item["outcome"] in ("already_queued", "no_move_needed"):
            continue
        jid = create_job(
            db,
            job_type="re_replicate" if failed else "evacuate",
            object_id=oid,
            source_node_id=item["source_node_id"] if failed else node_id,
            target_node_id=item["predicted_target_node_id"] or "",
            priority_score=item["priority"],
            now=now,
        )
        update_job(db, jid, predicted_target_node_id=item["predicted_target_node_id"])
        jobs.append({"job_id": jid, "object_id": oid, "priority_score": item["priority"], "status": "queued",
                     "predicted_target_node_id": item["predicted_target_node_id"]})
    if jobs:
        t = plan["totals"]
        record_event(db, node_id, "plan",
                     f"Planned {len(jobs)} {'re-replications' if failed else 'evacuations'} "
                     f"({t['bytes_to_move'] / 1048576:.1f} MiB to {t['destinations_used']} nodes, est. {t['est_sequential_s']:.0f}s)")
    return {"node_id": node_id, "mode": mode, "jobs": jobs, "plan": plan["totals"]}


def apply_action(db: sqlite3.Connection, adapter: Any, cfg: AppConfig, clock: ScenarioClock, node_id: str, action: str) -> Dict[str, Any]:
    fn = {"isolate": isolate_node, "cutoff": cut_off_node, "repair": repair_node, "rejoin": rejoin_node}.get(action)
    if fn is None:
        raise ValueError(f"unknown action {action}")
    return fn(db, adapter, cfg, clock, node_id)


def _status(db: sqlite3.Connection, node_id: str) -> str:
    row = db.execute("SELECT status FROM nodes WHERE node_id = ?", (node_id,)).fetchone()
    if row is None:
        raise KeyError(node_id)
    return row[0]


def isolate_node(db, adapter, cfg, clock, node_id: str) -> Dict[str, Any]:
    current = _status(db, node_id)
    if current in ("cut_off",):
        raise RemediationError("node is already cut off")
    update_node_status(db, node_id, "quarantined", risk_score=1.0)
    record_event(db, node_id, "isolate", "ISOLATED: no new data, no client reads; evacuating its objects (verified copies)")
    result = enqueue_recovery(db, adapter, cfg, clock, node_id)
    return {"action": "isolate", **result}


def cut_off_node(db, adapter, cfg, clock, node_id: str) -> Dict[str, Any]:
    adapter.fence_node(node_id)
    update_node_status(db, node_id, "cut_off", risk_score=1.0)
    db.execute("UPDATE replicas SET status = 'stale', verified = 0 WHERE node_id = ? AND status = 'valid'", (node_id,))
    db.commit()
    record_event(db, node_id, "cutoff", "CUT OFF: fenced (no reads/writes); its copies are stale; rebuilding from surviving replicas")
    result = enqueue_recovery(db, adapter, cfg, clock, node_id)
    return {"action": "cutoff", **result}


def repair_node(db, adapter, cfg, clock, node_id: str) -> Dict[str, Any]:
    if _status(db, node_id) == "cut_off":
        raise RemediationError("node is cut off: rejoin (re-image) it instead of repairing in place")
    # Repair = fix the node itself: reboot if crashed, clear the disk/network fault.
    adapter.set_node_reachability(node_id, True)
    adapter.faults.pop(node_id, None)
    update_node_status(db, node_id, "repairing")
    scrub = scrub_node(db, adapter, node_id)
    damaged = [r[0] for r in db.execute(
        "SELECT object_id FROM replicas WHERE node_id = ? AND status IN ('corrupt', 'stale')", (node_id,),
    ).fetchall()]
    now = clock.now_iso()
    jobs = []
    for oid in damaged:
        src = find_surviving_replicas(db, adapter, oid, exclude_node_ids={node_id})
        if not src:
            _set_object_status(db, oid, "lost")
            record_event(db, node_id, "lost", f"Object {oid[:8]} cannot be repaired: no healthy copy anywhere")
            continue
        jid = create_job(db, job_type="repair", object_id=oid, source_node_id=src[0]["node_id"],
                         target_node_id=node_id, priority_score=1.0, now=now)
        update_job(db, jid, predicted_target_node_id=node_id)
        jobs.append({"job_id": jid, "object_id": oid, "source_node_id": src[0]["node_id"]})
    record_event(db, node_id, "repair",
                 f"REPAIR: fault cleared, scrubbed {scrub['checked']} copies, re-fetching {len(jobs)} damaged objects in place")
    finished = maybe_finish_repair(db, node_id)
    return {"action": "repair", "node_id": node_id, "scrub": scrub, "jobs": jobs, "finished": finished}


def maybe_finish_repair(db: sqlite3.Connection, node_id: str) -> bool:
    """Repair's retrieval step: once no repair job is pending and no damaged copy remains, re-admit."""
    if _status(db, node_id) != "repairing":
        return False
    pending = db.execute(
        "SELECT COUNT(*) FROM migration_jobs WHERE job_type = 'repair' AND target_node_id = ? AND status IN ('queued','running','verifying')",
        (node_id,),
    ).fetchone()[0]
    if pending:
        return False
    # Copies of lost objects cannot be fixed; drop their records so the node is clean.
    db.execute(
        """DELETE FROM replicas WHERE node_id = ? AND status IN ('corrupt','stale')
           AND object_id IN (SELECT object_id FROM objects WHERE status = 'lost')""",
        (node_id,),
    )
    db.commit()
    left = db.execute(
        "SELECT COUNT(*) FROM replicas WHERE node_id = ? AND status IN ('corrupt','stale')", (node_id,)
    ).fetchone()[0]
    if left:
        return False
    update_node_status(db, node_id, "healthy", risk_score=0.0)
    record_event(db, node_id, "rejoin", "REPAIRED: every copy verified, node back in service (same data, nothing moved off it)")
    return True


def process_repair(job_id: str, db: sqlite3.Connection, adapter: Any, clock: ScenarioClock, cfg: AppConfig) -> str:
    """Re-fetches one damaged object from a healthy peer into the repairing node."""
    job = get_job(db, job_id)
    if job is None:
        raise ValueError(f"Job {job_id} not found")
    oid, target = job["object_id"], job["target_node_id"]
    if not acquire_lease(db, object_id=oid, job_id=job_id, owner="repair-worker", now=clock.now_iso(), ttl_s=cfg.policy.lease_ttl_s):
        return "lease_busy"
    try:
        update_job(db, job_id, status="running", started_at=clock.now_iso())
        obj = get_object(db, oid)
        while True:
            sources = find_surviving_replicas(db, adapter, oid, exclude_node_ids={target})
            if obj is None or not sources:
                _set_object_status(db, oid, "lost")
                update_job(db, job_id, status="failed", error_message="no healthy source copy", finished_at=clock.now_iso())
                return "lost"
            src = sources[0]["node_id"]
            update_job(db, job_id, source_node_id=src)
            try:
                stats = _transfer(db, adapter, cfg, job, obj, src, target)
                break
            except ChecksumMismatch:
                _mark_replica_corrupt(db, oid, src)  # that peer is damaged too; try the next
            except Exception as exc:
                update_job(db, job_id, status="failed", error_message=f"repair copy failed: {exc}", finished_at=clock.now_iso())
                return "failed"
        _record_transfer(db, job_id, stats, clock)
        update_job(db, job_id, status="verifying")
        tgt_sha = adapter.stream_sha256(target, oid)
        if tgt_sha != obj["checksum_sha256"]:
            update_job(db, job_id, status="failed", verification_result="mismatch", finished_at=clock.now_iso())
            return "failed"
        _register_success(db, job_id, oid, target, stats.sha256, tgt_sha, stats.bytes_raw, clock)
        _refresh_object_status(db, oid)
        return "success"
    finally:
        release_lease(db, oid, job_id)
        maybe_finish_repair(db, target)


def _refresh_object_status(db: sqlite3.Connection, object_id: str) -> None:
    obj = get_object(db, object_id)
    if not obj:
        return
    healthy = [nid for nid, n in get_nodes_with_capacity(db).items() if n["status"] in ("healthy", "repairing")]
    h = count_healthy_verified_replicas(obj["replicas"], healthy)
    _set_object_status(db, object_id, "ok" if h >= int(obj["required_replica_count"]) else "at_risk")


def _active_jobs_for(db: sqlite3.Connection, node_id: str) -> int:
    return db.execute(
        """SELECT COUNT(*) FROM migration_jobs WHERE status IN ('queued','running','verifying')
           AND (source_node_id = ? OR target_node_id = ? OR object_id IN
                (SELECT object_id FROM replicas WHERE node_id = ?))""",
        (node_id, node_id, node_id),
    ).fetchone()[0]


def rejoin_node(db, adapter, cfg, clock, node_id: str) -> Dict[str, Any]:
    """Retrieval: bring a node back into service. What happens depends on how it left."""
    current = _status(db, node_id)
    if current == "repairing":
        if not maybe_finish_repair(db, node_id):
            raise RemediationError("repair still in progress")
        return {"action": "rejoin", "node_id": node_id, "from": "repairing", "result": "healthy"}
    if current in ("quarantined", "cut_off") and _active_jobs_for(db, node_id):
        raise RemediationError("recovery jobs for this node are still running; rejoin after they finish")

    # The operator has fixed the hardware: power back on, unfence, faults gone.
    adapter.unfence_node(node_id)
    adapter.set_node_reachability(node_id, True)
    adapter.faults.pop(node_id, None)
    report: Dict[str, Any] = {"action": "rejoin", "node_id": node_id, "from": current}

    if current == "cut_off":
        # Re-image. Salvage only copies that are the last copy of a lost object and still verify.
        salvaged, wiped = [], 0
        rows = db.execute(
            """SELECT r.object_id, o.checksum_sha256, o.status FROM replicas r JOIN objects o ON o.object_id = r.object_id
               WHERE r.node_id = ?""", (node_id,),
        ).fetchall()
        for oid, sha, ostatus in rows:
            if ostatus == "lost" and _replica_ok(adapter, node_id, oid, sha):
                db.execute("UPDATE replicas SET status = 'valid', verified = 1 WHERE object_id = ? AND node_id = ?", (oid, node_id))
                _set_object_status(db, oid, "at_risk")
                salvaged.append(oid)
                continue
            try:
                adapter.delete_object(node_id, oid)
            except Exception:
                pass
            db.execute("DELETE FROM replicas WHERE object_id = ? AND node_id = ?", (oid, node_id))
            wiped += 1
        db.commit()
        update_node_status(db, node_id, "healthy", risk_score=0.0)
        record_event(db, node_id, "rejoin",
                     f"REJOINED after re-image: wiped {wiped} copies, salvaged {len(salvaged)} verified last-copies; node is empty and accepts new data")
        report.update(wiped=wiped, salvaged=salvaged)
        for oid in salvaged:  # restore redundancy for what was rescued
            create_job(db, job_type="re_replicate", object_id=oid, source_node_id=node_id, target_node_id="",
                       priority_score=1.0, now=clock.now_iso())
        return report

    # quarantined / failed / degraded / healthy: verify what is there, keep what is good.
    update_node_status(db, node_id, "healthy", risk_score=0.0)
    scrub = scrub_node(db, adapter, node_id)
    removed_corrupt = 0
    for oid in scrub["corrupt"]:
        try:
            adapter.delete_object(node_id, oid)
        except Exception:
            pass
        db.execute("DELETE FROM replicas WHERE object_id = ? AND node_id = ?", (oid, node_id))
        removed_corrupt += 1
    trimmed = 0
    if current == "quarantined":
        # Evacuation already made new copies elsewhere: the node's copies are now surplus.
        healthy = [nid for nid, n in get_nodes_with_capacity(db).items() if n["status"] == "healthy" and nid != node_id]
        for (oid,) in db.execute("SELECT object_id FROM replicas WHERE node_id = ? AND status = 'valid'", (node_id,)).fetchall():
            obj = get_object(db, oid)
            others = [r for r in obj["replicas"] if r["node_id"] != node_id]
            if count_healthy_verified_replicas(others, healthy) >= int(obj["required_replica_count"]):
                adapter.delete_object(node_id, oid)
                db.execute("DELETE FROM replicas WHERE object_id = ? AND node_id = ?", (oid, node_id))
                trimmed += 1
    db.commit()
    record_event(db, node_id, "rejoin",
                 f"REJOINED: scrubbed {scrub['checked']} copies, removed {removed_corrupt} corrupt, trimmed {trimmed} surplus; back in service")
    report.update(scrub=scrub, removed_corrupt=removed_corrupt, trimmed_surplus=trimmed)
    return report
