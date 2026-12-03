from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timezone
import email
from email.policy import default as default_email_policy
import hashlib
import json
import logging
import os
from pathlib import Path

# Ensure local MinIO S3 endpoints bypass any system/campus HTTP proxy
_no_proxy = os.environ.get("NO_PROXY", "")
for _host in ("127.0.0.1", "localhost"):
    if _host not in _no_proxy:
        _no_proxy = f"{_no_proxy},{_host}" if _no_proxy else _host
os.environ["NO_PROXY"] = _no_proxy
os.environ["no_proxy"] = _no_proxy
import sqlite3
from typing import Any, Dict, Generator, List, Optional, Tuple
import uuid

log = logging.getLogger(__name__)

from fastapi import Depends, FastAPI, HTTPException, Query, Request, Response
from fastapi.responses import JSONResponse

from app.config import AppConfig, load_config
from app.db.connection import get_default_db_path
from app.db.repository import choose_placement_nodes, list_events, record_event
from app.db import (
    choose_initial_placement,
    create_connection,
    create_object_and_replica,
    get_latest_predictions,
    get_node,
    get_nodes_with_capacity,
    get_object,
    list_objects,
    record_download_access,
    run_migrations,
    sync_nodes,
    create_job,
    get_job,
    list_recent_jobs,
)
from app.jobs.evacuation import redundancy_status
from app.jobs.worker import process_next_job, run_monitor, run_worker
from app.memory_manager import memory_manager
from app.schemas.objects import ObjectListResponse, UploadResponse
from app.schemas.telemetry import (
    PredictionResponse,
    SimulateFailureRequest,
    SimulateFailureResponse,
    TelemetryIngestRequest,
    TelemetryIngestResponse,
)
from app.services.failure_injection import execute_scenario, load_scenario
from app.services.placement import select_destinations
from app.services.priority import count_healthy_verified_replicas, rank_objects
from app.services.planner import predict_recovery, what_if_matrix, _num
from app.services.remediation import (
    ADMIN_STATES,
    DAMAGE_KINDS,
    RemediationError,
    apply_action,
    corrupt_counts,
    enqueue_recovery,
    inject_damage,
    recommend_action,
    scrub_node,
)
from app.services.scenario_clock import ScenarioClock
from app.services import transfer as transfer_engine
from app.services.telemetry import emit_replayed_telemetry
from app.storage.adapter import NodeReachability, StorageAdapter, make_storage_adapter

app_config: AppConfig = load_config()
storage_adapter: StorageAdapter = make_storage_adapter(app_config)
_db_connection: Optional[sqlite3.Connection] = None


def get_db_session() -> Generator[sqlite3.Connection, None, None]:
    """Dependency provider for the SQLite metadata connection with WAL mode."""
    global _db_connection
    if _db_connection is None:
        _db_connection = create_connection()
        run_migrations(_db_connection)
        sync_nodes(_db_connection, app_config.nodes)
    # Requests run in parallel threads, and one sqlite3 connection must not be used by two at once,
    # so each request opens its own. An in-memory database only exists on the shared handle.
    path = get_default_db_path()
    if path == ":memory:":
        yield _db_connection
        return
    conn = create_connection(path, new_store=False)
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()  # discards anything uncommitted if the request failed


def get_adapter() -> StorageAdapter:
    """Dependency provider for StorageAdapter to allow easy test mocking."""
    return storage_adapter


import urllib.parse


def validate_filename(filename: Optional[str]) -> str:
    """Validates filename per PRD Section 14 security rules.

    Ensures no path traversal, control characters, empty names, or filesystem abuse.
    """
    if not filename or not filename.strip():
        raise HTTPException(status_code=400, detail="Filename cannot be empty")
    cleaned = filename.strip()
    if len(cleaned) > 255:
        raise HTTPException(status_code=400, detail="Filename exceeds maximum length of 255 characters")

    # Check both raw and URL-decoded forms to prevent encoded bypasses like %00 or %2e%2e
    unquoted = urllib.parse.unquote(cleaned)
    for target in (cleaned, unquoted):
        if "\0" in target or "\r" in target or "\n" in target:
            raise HTTPException(status_code=400, detail="Filename contains illegal control characters")
        if "/" in target or "\\" in target:
            raise HTTPException(status_code=400, detail="Filename must not contain path separators ('/' or '\\')")
        if ".." in target:
            raise HTTPException(status_code=400, detail="Filename must not contain path traversal ('..')")
        if target in {".", ".."}:
            raise HTTPException(status_code=400, detail="Filename cannot be '.' or '..'")

    return cleaned


async def parse_multipart_upload(request: Request) -> Tuple[str, bytes, int, int]:
    """Parses multipart/form-data upload using standard library email parser."""
    content_type = request.headers.get("content-type", "")
    if "multipart/form-data" not in content_type:
        raise HTTPException(status_code=400, detail="Content-Type must be multipart/form-data")

    body = await request.body()
    msg = email.message_from_bytes(
        b"Content-Type: " + content_type.encode() + b"\r\n\r\n" + body,
        policy=default_email_policy,
    )

    if not msg.is_multipart():
        raise HTTPException(status_code=400, detail="Invalid multipart payload")

    filename = None
    file_bytes = None
    form_data = {}

    for part in msg.iter_parts():
        name = part.get_param("name", header="content-disposition")
        fname = part.get_filename()

        if fname or name == "file":
            filename = fname
            file_bytes = part.get_payload(decode=True)
        elif name:
            val = part.get_payload(decode=True)
            if val is not None:
                form_data[name] = val.decode("utf-8", errors="replace").strip()

    if file_bytes is None:
        raise HTTPException(status_code=400, detail="Missing required 'file' part in multipart upload")

    valid_filename = validate_filename(filename)

    # Criticality 1-5
    crit_raw = form_data.get("criticality") or request.query_params.get("criticality")
    if crit_raw is None:
        criticality = 1
    else:
        try:
            criticality = int(crit_raw)
        except ValueError:
            raise HTTPException(status_code=400, detail="Criticality must be an integer between 1 and 5")

    if not (1 <= criticality <= 5):
        raise HTTPException(status_code=400, detail="Criticality must be between 1 and 5")

    # Required replica count 1-3
    rep_raw = form_data.get("required_replica_count") or request.query_params.get("required_replica_count")
    if rep_raw is None:
        required_replica_count = 2
    else:
        try:
            required_replica_count = int(rep_raw)
        except ValueError:
            raise HTTPException(status_code=400, detail="Required replica count must be an integer between 1 and 3")

    if not (1 <= required_replica_count <= 3):
        raise HTTPException(status_code=400, detail="Required replica count must be between 1 and 3")

    return valid_filename, file_bytes, criticality, required_replica_count


def store_new_object(
    db: sqlite3.Connection,
    adp: StorageAdapter,
    filename: str,
    file_bytes: bytes,
    criticality: int,
    required_replica_count: int,
    first_node_id: Optional[str] = None,
) -> Dict[str, Any]:
    """Writes a new object to `required_replica_count` nodes on distinct racks.

    `first_node_id` (the ?target_node_id= upload param) pins the authoritative copy.

    The first copy is authoritative. If fewer nodes can take it than required, the
    write still succeeds (data is safe on >= 1 node) but the object is 'at_risk'
    until recovery adds the missing copies.
    """
    hasher = hashlib.sha256()
    for offset in range(0, len(file_bytes), 65536):
        hasher.update(file_bytes[offset:offset + 65536])
    checksum = hasher.hexdigest()
    size_bytes = len(file_bytes)

    reachable_node_ids = [n.node_id for n in adp.check_all_nodes(cached=True) if n.reachable and not n.fenced]
    if not reachable_node_ids:
        raise HTTPException(status_code=503, detail="No reachable storage nodes available")

    if first_node_id and first_node_id not in reachable_node_ids:
        raise HTTPException(status_code=503, detail=f"Requested target node '{first_node_id}' is not reachable")
    chosen = choose_placement_nodes(db, reachable_node_ids, size_bytes, required_replica_count, pinned=first_node_id)
    if not chosen:
        raise HTTPException(
            status_code=507,
            detail=f"Virtual capacity quota exceeded: insufficient space for {size_bytes} bytes on reachable nodes",
        )

    object_id = str(uuid.uuid4())
    written: List[str] = []
    for node in chosen:
        # Key is the object_id, never the untrusted filename.
        try:
            adp.put_object(node["node_id"], object_id, file_bytes)
            written.append(node["node_id"])
        except Exception as exc:
            log.warning("Replica write to %s failed: %s", node["node_id"], exc)
    if not written:
        raise HTTPException(status_code=500, detail=f"Failed to store object on any of {[n['node_id'] for n in chosen]}")

    # Metadata only after the storage writes succeeded.
    now_iso = datetime.now(timezone.utc).isoformat()
    status = "ok" if len(written) >= required_replica_count else "at_risk"
    create_object_and_replica(db, {
        "object_id": object_id, "object_name": filename, "size_bytes": size_bytes,
        "criticality": criticality, "access_count": 0, "access_frequency_normalized": 0.0,
        "origin_node_id": written[0], "checksum_sha256": checksum,
        "required_replica_count": required_replica_count, "status": status,
        "created_at": now_iso, "updated_at": now_iso, "last_access_at": None,
    }, {
        "replica_id": str(uuid.uuid4()), "object_id": object_id, "node_id": written[0],
        "checksum_sha256": checksum, "verified": 1, "is_authoritative": 1, "status": "valid",
        "created_at": now_iso, "verified_at": now_iso,
    })
    for nid in written[1:]:
        db.execute(
            """INSERT INTO replicas (replica_id, object_id, node_id, checksum_sha256, verified,
               is_authoritative, status, created_at, verified_at) VALUES (?, ?, ?, ?, 1, 0, 'valid', ?, ?)""",
            (str(uuid.uuid4()), object_id, nid, checksum, now_iso, now_iso),
        )
    db.commit()
    return {
        "object_id": object_id, "checksum": checksum, "checksum_sha256": checksum,
        "object_name": filename, "size_bytes": size_bytes, "criticality": criticality,
        "required_replica_count": required_replica_count, "origin_node_id": written[0],
        "status": status, "replica_node_ids": written,
    }


def create_app(
    cfg: AppConfig | None = None,
    adapter: StorageAdapter | None = None,
    db_conn: sqlite3.Connection | None = None,
) -> FastAPI:
    current_cfg = cfg or app_config
    _clock = ScenarioClock()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        conn = db_conn or create_connection()
        run_migrations(conn)
        sync_nodes(conn, current_cfg.nodes)
        _adp = adapter or storage_adapter

        # Phase 6b: Restart Reconciliation
        from app.jobs.reconciliation import reconcile_on_startup
        reconcile_on_startup(conn, _adp, _clock, current_cfg)

        app.state.db = conn
        app.state.adapter = _adp
        app.state.clock = _clock
        app.state.config = current_cfg
        tasks = []
        if current_cfg.app.worker_enabled:
            tasks.append(asyncio.create_task(run_worker(app.state)))
            if current_cfg.app.monitor_interval_s > 0:
                tasks.append(asyncio.create_task(run_monitor(app.state)))
        yield
        for task in tasks:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    application = FastAPI(
        title="Self-Healing Storage Controller",
        version="0.5.0",
        description="Phase 5 — Priority Engine, Placement Feasibility, and Recovery Plan endpoint",
        lifespan=lifespan,
    )

    @application.get("/health")
    def health_check():
        return {
            "status": "ok",
            "app": current_cfg.app.name,
            "version": current_cfg.app.version,
            "env": current_cfg.app.env,
        }

    @application.get("/nodes", response_model=List[NodeReachability])
    def get_nodes(
        adp: StorageAdapter = Depends(get_adapter),
        db: sqlite3.Connection = Depends(get_db_session),
    ):
        current_adp = adapter or adp
        reachabilities = current_adp.check_all_nodes(cached=True)
        capacities = get_nodes_with_capacity(db)

        results = []
        for r in reachabilities:
            cap_info = capacities.get(r.node_id)
            if cap_info:
                v_cap = cap_info["virtual_capacity_bytes"]
                f_bytes = cap_info["free_bytes"]
                db_status = cap_info.get("status", "healthy")
                db_risk = float(cap_info.get("risk_score", 0.0))
            else:
                v_cap = r.virtual_capacity_bytes
                f_bytes = r.free_bytes
                db_status = "healthy"
                db_risk = 0.0

            if db_status in ADMIN_STATES:
                eff_status = db_status  # operator decision (isolate / cut off / repair) wins
                eff_risk = db_risk
            elif r.fenced:
                eff_status = "fenced"
                eff_risk = 1.0
            elif not r.reachable:
                eff_status = "failed"
                eff_risk = 1.0
            else:
                eff_status = db_status
                eff_risk = db_risk

            sample = db.execute(
                "SELECT error_rate FROM telemetry WHERE node_id = ? ORDER BY timestamp_utc DESC LIMIT 1",
                (r.node_id,),
            ).fetchone()

            results.append(
                NodeReachability(
                    node_id=r.node_id,
                    endpoint_url=r.endpoint_url,
                    reachable=r.reachable,
                    fenced=r.fenced,
                    latency_ms=r.latency_ms,
                    error=r.error,
                    virtual_capacity_bytes=v_cap,
                    free_bytes=f_bytes,
                    status=eff_status,
                    risk_score=eff_risk,
                    error_rate=sample[0] if sample else None,
                )
            )
        return results

    @application.post("/objects", response_model=UploadResponse)
    async def upload_object(
        request: Request,
        adp: StorageAdapter = Depends(get_adapter),
        db: sqlite3.Connection = Depends(get_db_session),
    ):
        current_adp = adapter or adp
        filename, file_bytes, criticality, required_replica_count = await parse_multipart_upload(request)
        return UploadResponse(**store_new_object(
            db, current_adp, filename, file_bytes, criticality, required_replica_count,
            first_node_id=request.query_params.get("target_node_id"),
        ))

    @application.get("/objects/{object_id}/download")
    def download_object(
        object_id: str,
        adp: StorageAdapter = Depends(get_adapter),
        db: sqlite3.Connection = Depends(get_db_session),
    ):
        current_adp = adapter or adp
        obj = get_object(db, object_id)
        if not obj:
            raise HTTPException(status_code=404, detail=f"Object '{object_id}' not found")

        # Serve from a valid replica on a reachable node that is in service, healthy nodes
        # first. Every read is verified: a copy that fails SHA-256 is marked corrupt and
        # the next copy is tried, so a damaged node never hands bad bytes to a client.
        node_status_map = {nid: n["status"] for nid, n in get_nodes_with_capacity(db).items()}
        candidates = [
            r for r in obj.get("replicas", [])
            if r["verified"] and r["status"] == "valid" and node_status_map.get(r["node_id"], "healthy") not in ADMIN_STATES
        ]
        candidates.sort(key=lambda r: node_status_map.get(r["node_id"], "healthy") != "healthy")
        data = None
        last_error: Optional[Exception] = None
        for replica in candidates:
            reach = current_adp.check_node_connectivity(replica["node_id"])
            if not reach.reachable or reach.fenced:
                continue
            try:
                blob = current_adp.get_object(replica["node_id"], object_id)
            except Exception as exc:
                last_error = exc
                continue
            if hashlib.sha256(blob).hexdigest() == obj["checksum_sha256"]:
                data = blob
                break
            from app.jobs.evacuation import _mark_replica_corrupt
            _mark_replica_corrupt(db, object_id, replica["node_id"])
            record_event(db, replica["node_id"], "read", f"Read of {obj['object_name']} failed SHA-256: copy marked corrupt, served from another replica")

        if data is None:
            if last_error is not None:
                raise HTTPException(status_code=500, detail=f"Failed to retrieve object from storage: {last_error}")
            raise HTTPException(
                status_code=503,
                detail="No healthy verified replica is available on any reachable storage node",
            )

        # Increment access count and normalize access frequency
        record_download_access(db, object_id)

        return Response(
            content=data,
            media_type="application/octet-stream",
            headers={"Content-Disposition": f'attachment; filename="{obj["object_name"]}"'},
        )

    @application.get("/objects", response_model=ObjectListResponse)
    def get_objects(
        limit: int = Query(default=50, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
        db: sqlite3.Connection = Depends(get_db_session),
    ):
        items, total = list_objects(db, limit=limit, offset=offset)
        return ObjectListResponse(items=items, total=total, limit=limit, offset=offset)

    @application.get("/predictions", response_model=List[PredictionResponse])
    def get_predictions(
        limit: int = Query(default=50, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
        node_id: Optional[str] = Query(default=None),
        db: sqlite3.Connection = Depends(get_db_session),
    ):
        return get_latest_predictions(db, limit=limit, offset=offset, node_id=node_id)

    @application.post("/simulate-failure", response_model=SimulateFailureResponse)
    def simulate_failure(
        payload: SimulateFailureRequest,
        adp: StorageAdapter = Depends(get_adapter),
        db: sqlite3.Connection = Depends(get_db_session),
    ):
        import os

        current_adp = adapter or adp
        env = os.getenv("ENV") or current_cfg.app.env
        if env != "development":
            raise HTTPException(
                status_code=403,
                detail="Failure injection is only permitted in development mode (ENV=development)",
            )

        try:
            scenario_data = load_scenario(payload.scenario_name)
        except FileNotFoundError as exc:
            raise HTTPException(status_code=404, detail=str(exc))
        except Exception as exc:
            raise HTTPException(status_code=400, detail=f"Failed to load scenario: {exc}")

        result = execute_scenario(
            scenario_data=scenario_data,
            adapter=current_adp,
            db_conn=db,
            config=current_cfg,
            max_ticks=payload.advance_ticks,
            override_seed=payload.seed,
        )
        return SimulateFailureResponse(**result)

    # ------------------------------------------------------------------
    # POST /recovery/{node_id}  (Phase 6a)
    # ------------------------------------------------------------------
    @application.post("/recovery/{node_id}", status_code=202)
    def trigger_recovery(
        node_id: str,
        mode: str = Query(default="priority", description="priority or fifo"),
        adp: StorageAdapter = Depends(get_adapter),
        db: sqlite3.Connection = Depends(get_db_session),
    ) -> Dict[str, Any]:
        if mode not in ("priority", "fifo"):
            raise HTTPException(status_code=400, detail=f"Invalid mode '{mode}'. Use 'priority' or 'fifo'.")
        if node_id not in get_nodes_with_capacity(db):
            raise HTTPException(status_code=404, detail=f"Node '{node_id}' not found")
        # Plan first (predicted destination per object), then enqueue in execution order.
        return enqueue_recovery(db, adapter or adp, current_cfg, _clock, node_id, mode)

    # ------------------------------------------------------------------
    # GET /recovery/status  (Phase 6a)
    # ------------------------------------------------------------------
    @application.get("/recovery/status")
    def recovery_status(
        limit: int = Query(default=50, ge=1, le=200),
        db: sqlite3.Connection = Depends(get_db_session),
    ) -> Dict[str, Any]:
        jobs = list_recent_jobs(db, limit=limit)
        names = dict(db.execute("SELECT object_id, object_name FROM objects").fetchall())
        summary: Dict[str, int] = {}
        enriched = []
        for j in jobs:
            status = j["status"]
            summary[status] = summary.get(status, 0) + 1
            r_status = redundancy_status(j["object_id"], db)
            enriched.append({
                "job_id": j["job_id"],
                "object_id": j["object_id"],
                "object_name": names.get(j["object_id"]),
                "status": status,
                "source_node_id": j["source_node_id"],
                "target_node_id": j["target_node_id"],
                "priority_score": j["priority_score"],
                "bytes_transferred": j["bytes_transferred"],
                "retries": j["retries"],
                "verification_result": j["verification_result"],
                "error_message": j["error_message"],
                "redundancy_status": r_status,
                # Scale-out additions: what the planner predicted and what the engine measured.
                "job_type": j.get("job_type"),
                "predicted_target_node_id": j.get("predicted_target_node_id"),
                "prediction_match": (
                    j.get("target_node_id") == j.get("predicted_target_node_id")
                    if status == "succeeded" and j.get("predicted_target_node_id") else None
                ),
                **{k: j.get(k) for k in (
                    "chunks_total", "wire_bytes", "duration_ms", "ttfb_ms", "throughput_bps",
                    "compression_ratio", "peak_buffer_bytes", "retransmits", "link_type",
                    "started_at", "finished_at",
                )},
            })
        cursor = db.execute("SELECT object_id FROM objects WHERE status = 'lost'")
        lost_objects = [row[0] for row in cursor.fetchall()]
        return {"jobs": enriched, "summary": summary, "lost_objects": lost_objects}

    # ------------------------------------------------------------------
    # GET /priority  (Phase 5 — read-only)
    # ------------------------------------------------------------------
    @application.get("/priority")
    def get_priority(
        node_id: Optional[str] = Query(default=None),
        gamma: float = Query(default=current_cfg.policy.gamma, ge=0.0, le=1.0),
        use_rate: bool = Query(default=False),
        limit: int = Query(default=50, ge=1, le=100),
        offset: int = Query(default=0, ge=0),
        adp: StorageAdapter = Depends(get_adapter),
        db: sqlite3.Connection = Depends(get_db_session),
    ) -> Dict[str, Any]:
        current_adp = adapter or adp
        capacities = get_nodes_with_capacity(db)
        reachabilities = current_adp.check_all_nodes()
        reachable_map = {r.node_id: r for r in reachabilities}
        healthy_node_ids = [
            nid for nid, cap in capacities.items()
            if reachable_map.get(nid) and reachable_map[nid].reachable
            and not reachable_map[nid].fenced
            and cap.get("status") == "healthy"
        ]
        all_items, total = list_objects(db, limit=10000, offset=0)
        if node_id:
            if node_id not in capacities:
                raise HTTPException(status_code=404, detail=f"Node '{node_id}' not found")
            all_items = [
                o for o in all_items
                if any(r.get("is_authoritative") and r["node_id"] == node_id
                       for r in o.get("replicas", []))
            ]
        for obj in all_items:
            node_risk = 0.0
            for rep in obj.get("replicas", []):
                if rep.get("is_authoritative"):
                    cap = capacities.get(rep["node_id"], {})
                    node_risk = float(cap.get("risk_score", 0.0))
                    break
            obj["_node_risk_score"] = node_risk
        w = current_cfg.weights
        ranked = rank_objects(
            all_items,
            healthy_node_ids=healthy_node_ids,
            w1=w.w1_criticality,
            w2=w.w2_access_frequency,
            w3=w.w3_node_risk,
            w4=w.w4_redundancy,
            gamma=gamma,
            use_rate=use_rate,
        )
        grand_total = len(ranked)
        page = ranked[offset: offset + limit]
        for obj in page:
            obj.pop("_node_risk_score", None)
        return {
            "total": grand_total, "limit": limit, "offset": offset,
            "gamma": gamma, "use_rate": use_rate,
            "weights": {
                "w1_criticality": w.w1_criticality,
                "w2_access_frequency": w.w2_access_frequency,
                "w3_node_risk": w.w3_node_risk,
                "w4_redundancy": w.w4_redundancy,
            },
            "items": page,
        }

    # ------------------------------------------------------------------
    # POST /telemetry/ingest  (Real-time Backblaze / SMART telemetry stream)
    # ------------------------------------------------------------------
    @application.post("/telemetry/ingest", response_model=TelemetryIngestResponse)
    def ingest_realtime_telemetry(
        payload: TelemetryIngestRequest,
        adp: StorageAdapter = Depends(get_adapter),
        db: sqlite3.Connection = Depends(get_db_session),
    ) -> TelemetryIngestResponse:
        current_adp = adapter or adp
        capacities = get_nodes_with_capacity(db)
        if payload.node_id not in capacities:
            raise HTTPException(status_code=404, detail=f"Node '{payload.node_id}' not found")

        is_fenced = current_adp.is_fenced(payload.node_id)
        if payload.failure == 1 and payload.auto_fence_on_failure and not is_fenced:
            current_adp.fence_node(payload.node_id)
            is_fenced = True

        node_cap = capacities[payload.node_id]
        drive_record = {
            "serial_number": payload.serial_number or f"DRIVE_{payload.node_id}",
            "date": payload.date or datetime.now(timezone.utc).strftime("%Y-%m-%d"),
            "smart_5_raw": payload.smart_5_raw,
            "smart_9_raw": payload.smart_9_raw,
            "smart_187_raw": payload.smart_187_raw,
            "smart_194_raw": payload.smart_194_raw,
            "smart_197_raw": payload.smart_197_raw,
            "smart_198_raw": payload.smart_198_raw,
        }
        simulated_metrics = {
            "latency_ms": payload.latency_ms,
            "error_rate": payload.error_rate,
            "load_metric": payload.load_metric,
            "reachable": False if is_fenced else payload.reachable,
            "capacity_free_bytes": int(node_cap.get("free_bytes", 0)),
        }

        result = emit_replayed_telemetry(
            conn=db,
            node_id=payload.node_id,
            drive_record=drive_record,
            config=current_cfg,
            timestamp_utc=payload.timestamp_utc,
            simulated_metrics=simulated_metrics,
            is_fenced=is_fenced,
        )
        return TelemetryIngestResponse(
            node_id=payload.node_id,
            node_status=result["node_status"],
            prediction=PredictionResponse(**result["prediction"]),
            ring_buffer=memory_manager.ring_buffer.snapshot(payload.node_id),
        )

    # ------------------------------------------------------------------
    # GET /metrics/memory  (L1/L2 memory architecture telemetry)
    # ------------------------------------------------------------------
    @application.get("/metrics/memory")
    def get_memory_metrics() -> Dict[str, Any]:
        return memory_manager.telemetry_summary()

    # ------------------------------------------------------------------
    # GET /experiments  (Phase 8)
    # ------------------------------------------------------------------
    @application.get("/experiments")
    def get_experiments(
        recovery_mode: Optional[str] = Query(default=None, description="Filter by recovery mode"),
        outcome: Optional[str] = Query(default=None, description="Filter by prediction outcome"),
    ) -> Dict[str, Any]:
        summary_path = Path("data/experiments_summary.json")
        if not summary_path.is_file():
            summary_path = Path(__file__).resolve().parent.parent / "data" / "experiments_summary.json"

        if not summary_path.is_file():
            return {
                "total": 0,
                "runs": [],
                "summary": {},
                "status": "no_experiments_recorded",
            }

        try:
            with open(summary_path, "r", encoding="utf-8") as f:
                data = json.load(f)
        except Exception as exc:
            log.warning("Failed to read %s: %s", summary_path, exc)
            return {"total": 0, "runs": [], "summary": {}, "error": str(exc)}

        runs = data.get("runs", []) if isinstance(data, dict) else (data if isinstance(data, list) else [])
        if recovery_mode:
            runs = [r for r in runs if r.get("recovery_mode") == recovery_mode]
        if outcome:
            runs = [r for r in runs if r.get("outcome") == outcome or r.get("prediction_outcome") == outcome]

        return {
            "total": len(runs),
            "runs": runs,
            "summary": data.get("summary", {}) if isinstance(data, dict) else {},
        }

    # ==================================================================
    # Scale-out: cluster view, failure prediction, damage & remediation
    # ==================================================================
    def _require_dev() -> None:
        import os
        if (os.getenv("ENV") or current_cfg.app.env) != "development":
            raise HTTPException(status_code=403, detail="Only permitted in development mode (ENV=development)")

    def _known_node(db: sqlite3.Connection, node_id: str) -> None:
        if node_id not in get_nodes_with_capacity(db):
            raise HTTPException(status_code=404, detail=f"Node '{node_id}' not found")

    @application.get("/cluster")
    def cluster_view(
        adp: StorageAdapter = Depends(get_adapter),
        db: sqlite3.Connection = Depends(get_db_session),
    ) -> Dict[str, Any]:
        """Everything the live map needs in one call."""
        current_adp = adapter or adp
        caps = get_nodes_with_capacity(db)
        reach = {r.node_id: r for r in current_adp.check_all_nodes(cached=True)}
        corrupt = corrupt_counts(db)
        active = {}
        open_jobs = db.execute(
            "SELECT source_node_id, target_node_id FROM migration_jobs WHERE status IN ('queued','running','verifying')"
        ).fetchall()
        for src, tgt in open_jobs:
            for nid in (src, tgt):
                if nid:
                    active[nid] = active.get(nid, 0) + 1
        nodes = []
        for nid in sorted(reach, key=_num):
            if nid not in caps:
                continue
            n, r = caps[nid], reach[nid]
            if n["status"] in ADMIN_STATES:
                status = n["status"]
            elif r.fenced:
                status = "fenced"
            elif not r.reachable:
                status = "failed"
            else:
                status = n["status"]
            faults = getattr(current_adp, "faults", {}).get(nid, {})
            nodes.append({
                **{k: n[k] for k in ("node_id", "rack", "virtual_capacity_bytes", "used_bytes", "free_bytes", "risk_score", "replica_count")},
                "status": status,
                "reachable": r.reachable,
                "fenced": r.fenced,
                "latency_ms": faults.get("latency_ms", r.latency_ms) if r.reachable else None,
                "faults": faults,
                "corrupt_replicas": corrupt.get(nid, 0),
                "active_jobs": active.get(nid, 0),
                "recommendation": recommend_action(status, r.reachable, faults, corrupt.get(nid, 0), n["replica_count"]),
            })
        obj_rows = db.execute("SELECT status, COUNT(*), COALESCE(SUM(size_bytes), 0) FROM objects GROUP BY status").fetchall()
        return {
            "backend": current_cfg.storage.backend,
            "auto_heal": current_cfg.app.auto_heal,
            "racks": sorted({n["rack"] for n in nodes if n["rack"]}),
            "nodes": nodes,
            "jobs_active": len(open_jobs),
            "objects": {row[0]: {"count": row[1], "bytes": row[2]} for row in obj_rows},
            "transfer_config": current_cfg.transfer.model_dump(),
            "reserve_margin_bytes": current_cfg.policy.reserve_margin_bytes,
        }

    @application.get("/plan/{node_id}")
    def plan_node(
        node_id: str,
        mode: str = Query(default="priority"),
        assume_failed: Optional[bool] = Query(default=None, description="true = what if it died right now"),
        adp: StorageAdapter = Depends(get_adapter),
        db: sqlite3.Connection = Depends(get_db_session),
    ) -> Dict[str, Any]:
        """Predicts where every object on the node would go. Read-only."""
        if mode not in ("priority", "fifo"):
            raise HTTPException(status_code=400, detail="mode must be priority or fifo")
        _known_node(db, node_id)
        return predict_recovery(db, adapter or adp, current_cfg, node_id, mode=mode, assume_failed=assume_failed)

    @application.get("/what-if")
    def what_if(
        adp: StorageAdapter = Depends(get_adapter),
        db: sqlite3.Connection = Depends(get_db_session),
    ) -> List[Dict[str, Any]]:
        """Blast radius of losing each node right now."""
        return what_if_matrix(db, adapter or adp, current_cfg)

    @application.post("/nodes/{node_id}/damage")
    def damage_node(
        node_id: str,
        kind: str = Query(..., description="degrade | corrupt | crash"),
        count: int = Query(default=3, ge=1, le=100, description="objects to corrupt (kind=corrupt)"),
        adp: StorageAdapter = Depends(get_adapter),
        db: sqlite3.Connection = Depends(get_db_session),
    ) -> Dict[str, Any]:
        _require_dev()
        _known_node(db, node_id)
        if kind not in DAMAGE_KINDS:
            raise HTTPException(status_code=400, detail=f"kind must be one of {list(DAMAGE_KINDS)}")
        try:
            return inject_damage(db, adapter or adp, node_id, kind, count)
        except (ConnectionError, KeyError) as exc:
            raise HTTPException(status_code=409, detail=f"Cannot damage {node_id}: {exc}")

    @application.post("/nodes/{node_id}/scrub")
    def scrub(
        node_id: str,
        adp: StorageAdapter = Depends(get_adapter),
        db: sqlite3.Connection = Depends(get_db_session),
    ) -> Dict[str, Any]:
        _known_node(db, node_id)
        try:
            return scrub_node(db, adapter or adp, node_id)
        except ConnectionError as exc:
            raise HTTPException(status_code=409, detail=str(exc))

    @application.post("/nodes/{node_id}/{action}")
    def node_action(
        node_id: str,
        action: str,
        adp: StorageAdapter = Depends(get_adapter),
        db: sqlite3.Connection = Depends(get_db_session),
    ) -> Dict[str, Any]:
        """isolate | cutoff | repair | rejoin."""
        if action not in ("isolate", "cutoff", "repair", "rejoin"):
            raise HTTPException(status_code=404, detail=f"Unknown action '{action}'")
        _known_node(db, node_id)
        try:
            return apply_action(db, adapter or adp, current_cfg, _clock, node_id, action)
        except RemediationError as exc:
            raise HTTPException(status_code=409, detail=str(exc))

    @application.post("/autoheal")
    def set_autoheal(enabled: bool = Query(...)) -> Dict[str, Any]:
        current_cfg.app.auto_heal = enabled
        return {"auto_heal": enabled}

    @application.get("/events")
    def events(
        limit: int = Query(default=50, ge=1, le=500),
        db: sqlite3.Connection = Depends(get_db_session),
    ) -> List[Dict[str, Any]]:
        return list_events(db, limit=limit)

    @application.get("/transfers/live")
    def transfers_live() -> Dict[str, Any]:
        """In-flight transfers (progress, rate, buffer) and recently finished ones."""
        snap = transfer_engine.live_snapshot()
        done = [t for t in snap["recent"] if t.get("status") == "succeeded" and t.get("bytes_raw")]
        ttfb = sorted(t["ttfb_ms"] for t in done)
        snap["aggregate"] = {
            "completed": len(done),
            "failed": sum(1 for t in snap["recent"] if t.get("status") == "failed"),
            "bytes_moved": sum(t["bytes_raw"] for t in done),
            "wire_bytes": sum(t["wire_bytes"] for t in done),
            "mean_throughput_bps": sum(t["throughput_bps"] for t in done) / len(done) if done else 0.0,
            "mean_ttfb_ms": sum(ttfb) / len(ttfb) if ttfb else 0.0,
            "p95_ttfb_ms": ttfb[min(len(ttfb) - 1, int(0.95 * len(ttfb)))] if ttfb else 0.0,
            "max_peak_buffer_bytes": max((t["peak_buffer_bytes"] for t in done), default=0),
            "retransmits": sum(t["retransmits"] for t in done),
        }
        return snap

    @application.get("/transfers/frame/{object_id}")
    def frame_inspector(
        object_id: str,
        adp: StorageAdapter = Depends(get_adapter),
        db: sqlite3.Connection = Depends(get_db_session),
    ) -> Dict[str, Any]:
        """Shows the intermediate form: the first frame this object would travel as."""
        current_adp = adapter or adp
        obj = get_object(db, object_id)
        if not obj:
            raise HTTPException(status_code=404, detail=f"Object '{object_id}' not found")
        tcfg = current_cfg.transfer
        for rep in obj["replicas"]:
            if rep["status"] != "valid":
                continue
            try:
                first = next(iter(current_adp.iter_chunks(rep["node_id"], object_id, tcfg.chunk_size_bytes)), b"")
            except Exception:
                continue
            chunks = max(1, -(-int(obj["size_bytes"]) // tcfg.chunk_size_bytes))
            frame = transfer_engine.encode_frame(0, chunks, first, tcfg.compression)
            return {
                "object_id": object_id,
                "object_name": obj["object_name"],
                "read_from": rep["node_id"],
                "size_bytes": obj["size_bytes"],
                "chunk_size": tcfg.chunk_size_bytes,
                "total_chunks": chunks,
                "header_bytes_total": chunks * transfer_engine.HEADER_SIZE,
                "header_overhead_pct": round(100 * chunks * transfer_engine.HEADER_SIZE / max(1, obj["size_bytes"]), 4),
                "object_sha256": obj["checksum_sha256"],
                "frame": transfer_engine.describe_frame(frame),
            }
        raise HTTPException(status_code=503, detail="No readable replica")

    @application.post("/demo/seed")
    def demo_seed(
        count: int = Query(default=48, ge=1, le=300),
        adp: StorageAdapter = Depends(get_adapter),
        db: sqlite3.Connection = Depends(get_db_session),
    ) -> Dict[str, Any]:
        """Uploads a mixed demo dataset (compressible text + incompressible binary)."""
        _require_dev()
        from app.services.demo_data import demo_files

        stored = [store_new_object(db, adapter or adp, name, data, crit, reps) for name, data, crit, reps in demo_files(count)]
        record_event(db, None, "seed", f"Seeded {len(stored)} demo objects ({sum(s['size_bytes'] for s in stored) / 1048576:.0f} MiB before replication)")
        return {"stored": len(stored), "bytes": sum(s["size_bytes"] for s in stored)}

    @application.post("/demo/reset")
    def demo_reset(
        adp: StorageAdapter = Depends(get_adapter),
        db: sqlite3.Connection = Depends(get_db_session),
    ) -> Dict[str, Any]:
        """Empties metadata and every node, heals all damage. Refused while data is moving."""
        _require_dev()
        current_adp = adapter or adp
        if transfer_engine.live_snapshot()["active"]:
            raise HTTPException(status_code=409, detail="Transfers in progress; reset when they finish")
        for table in ("object_leases", "migration_jobs", "replicas", "objects", "telemetry", "predictions", "cluster_events"):
            db.execute(f"DELETE FROM {table}")
        db.execute("UPDATE nodes SET status = 'healthy', risk_score = 0.0")
        db.commit()
        memory_manager.state_cache.clear_node_states()  # L1 must not serve pre-reset node status
        for nid in current_adp.node_ids:
            current_adp.unfence_node(nid)
            current_adp.set_node_reachability(nid, True)
            current_adp.faults.pop(nid, None)
            current_adp.wipe_node(nid)
        transfer_engine.clear_registry()
        record_event(db, None, "reset", "Cluster reset: all nodes healthy and empty")
        return {"reset": True}

    return application


app = create_app()
