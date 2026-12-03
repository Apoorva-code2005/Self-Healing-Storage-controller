"""Failure-impact planner: predicts where a node's data goes *before* it moves.

The prediction is not a heuristic guess - it replays the exact decision procedure
the recovery worker will run:

  1. order the node's objects the way jobs will be executed (priority rank or FIFO),
  2. for each object pick the read source the worker will use (the node itself if it
     is still readable -> evacuation; otherwise the first surviving healthy replica
     -> re-replication; none -> the object is predicted LOST),
  3. call the same `select_destinations` (healthy, risk/load bounds, capacity minus
     reserve margin, rack spread, most free space),
  4. deduct the object's size from the chosen node's free space, so the next object
     sees the cluster as it will be at that moment.

Because the worker runs jobs one at a time in that same order, the predicted target
matches the actual target unless something else changes the cluster in between
(another failure, new uploads). Each job stores its prediction so the dashboard can
show predicted-vs-actual.
"""
from __future__ import annotations

import copy
import sqlite3
from typing import Any, Dict, List, Optional

from app.config import AppConfig
from app.db.repository import get_nodes_with_capacity, list_objects
from app.services.placement import select_destinations
from app.services.priority import count_healthy_verified_replicas, rank_objects
from app.services.transfer import estimate_seconds, link_between

READABLE_STATES = ("healthy", "degraded", "quarantined", "repairing")


def _node_down(adapter: Any, node_id: str, status: str) -> bool:
    if status in ("failed", "fenced", "cut_off"):
        return True
    if adapter.is_fenced(node_id):
        return True
    return not adapter.cached_reachability(node_id).reachable


def _active_job_objects(db: sqlite3.Connection) -> set:
    cur = db.execute("SELECT DISTINCT object_id FROM migration_jobs WHERE status IN ('queued','running','verifying')")
    return {r[0] for r in cur.fetchall()}


def predict_recovery(
    db: sqlite3.Connection,
    adapter: Any,
    cfg: AppConfig,
    node_id: str,
    mode: str = "priority",
    assume_failed: Optional[bool] = None,
    skip_active: bool = False,
    down: Optional[set] = None,
) -> Dict[str, Any]:
    """Predicts the recovery of `node_id`. Pure read: never changes the database or storage.

    assume_failed=True asks "what if this node died right now?" for a healthy node.
    `down` lets callers that plan many nodes reuse one reachability probe.
    """
    nodes = get_nodes_with_capacity(db)
    if node_id not in nodes:
        raise KeyError(node_id)
    if down is None:
        down = {nid for nid, n in nodes.items() if _node_down(adapter, nid, n["status"])}
    failed = (node_id in down) if assume_failed is None else assume_failed

    # The cluster as the worker will see it: the drained node is not a destination,
    # and a dead node's copies do not count as surviving.
    sim = copy.deepcopy(nodes)
    sim[node_id]["status"] = "failed" if failed else (
        nodes[node_id]["status"] if nodes[node_id]["status"] != "healthy" else "quarantined"
    )
    dead = set(down) | ({node_id} if failed else set())
    candidates = [n for nid, n in sim.items() if nid not in dead]
    healthy_ids = [nid for nid, n in sim.items() if n["status"] == "healthy" and nid not in dead]

    # Same base order as the recovery trigger: oldest first, insertion order on ties.
    order = [r[0] for r in db.execute(
        """
        SELECT o.object_id FROM objects o JOIN replicas r ON r.object_id = o.object_id
        WHERE r.node_id = ? GROUP BY o.object_id ORDER BY MIN(o.created_at) ASC, MIN(o.rowid) ASC
        """,
        (node_id,),
    ).fetchall()]
    all_items, _ = list_objects(db, limit=100000, offset=0)
    by_id = {o["object_id"]: o for o in all_items}
    on_node = [by_id[oid] for oid in order if oid in by_id]
    active = _active_job_objects(db) if skip_active else set()

    def surviving(obj: Dict[str, Any]) -> List[Dict[str, Any]]:
        reps = [
            r for r in obj["replicas"]
            if r["verified"] and r["status"] == "valid" and r["node_id"] != node_id and r["node_id"] not in dead
        ]
        reps.sort(key=lambda r: sim[r["node_id"]]["status"] != "healthy")
        return reps

    for obj in on_node:
        if failed:
            src = surviving(obj)
            obj["_source"] = src[0]["node_id"] if src else None
        else:
            obj["_source"] = node_id
        if failed:
            risk_node = obj["_source"]
        else:
            risk_node = next((r["node_id"] for r in obj["replicas"] if r.get("is_authoritative")), node_id)
        obj["_node_risk_score"] = float(nodes.get(risk_node, {}).get("risk_score", 0.0)) if risk_node else 0.0

    if mode == "priority":
        w = cfg.weights
        ordered = rank_objects(
            on_node, healthy_node_ids=healthy_ids,
            w1=w.w1_criticality, w2=w.w2_access_frequency, w3=w.w3_node_risk, w4=w.w4_redundancy,
            gamma=cfg.policy.gamma, use_rate=False,
        )
    else:
        ordered = list(on_node)

    tcfg, policy = cfg.transfer, cfg.policy
    items: List[Dict[str, Any]] = []
    incoming: Dict[str, Dict[str, Any]] = {}
    for obj in ordered:
        oid = obj["object_id"]
        size = int(obj["size_bytes"])
        item = {
            "object_id": oid,
            "object_name": obj["object_name"],
            "size_bytes": size,
            "criticality": obj["criticality"],
            "priority": round(float(obj.get("priority", 0.0)), 4) if mode == "priority" else 0.0,
            "source_node_id": obj["_source"],
            "predicted_target_node_id": None,
            "target_rack": None,
            "link_kind": None,
            "est_seconds": 0.0,
            "outcome": "move",
            "reason": "",
        }
        items.append(item)
        if oid in active:
            item.update(outcome="already_queued", reason="an active job already covers this object")
            continue
        if obj["_source"] is None:
            item.update(outcome="lost", reason="no surviving verified replica on any reachable node")
            continue
        others_ok = count_healthy_verified_replicas(
            [r for r in obj["replicas"] if r["node_id"] != node_id], healthy_ids,
        )
        if others_ok >= int(obj["required_replica_count"]):
            item.update(outcome="no_move_needed",
                        reason=f"already {others_ok} healthy replicas elsewhere (needs {obj['required_replica_count']})")
            continue
        dest = select_destinations(
            source_node_id=obj["_source"],
            object_size_bytes=size,
            existing_replicas=obj["replicas"],
            candidate_nodes=candidates,
            max_destination_risk=policy.max_destination_risk,
            max_destination_load=policy.max_destination_load,
            reserve_margin_bytes=policy.reserve_margin_bytes,
            needed=1,
        )
        if not dest:
            item.update(outcome="blocked", reason="no healthy node has room after the reserve margin")
            continue
        target = dest[0]["node_id"]
        sim[target]["free_bytes"] -= size  # the next object sees this placement
        sim[target]["used_bytes"] += size
        link = link_between(tcfg, policy.bandwidth_bytes_per_s, sim[obj["_source"]]["rack"], sim[target]["rack"])
        src_fault = float(getattr(adapter, "faults", {}).get(obj["_source"], {}).get("latency_ms", 0.0))
        est = estimate_seconds(size, link, tcfg.chunk_size_bytes, src_fault)
        held = {r["node_id"] for r in obj["replicas"] if r["status"] == "valid" and r["node_id"] != node_id}
        rack_note = "new rack" if sim[target]["rack"] not in {sim[h]["rack"] for h in held if h in sim} else "same rack as a copy (no other rack had room)"
        item.update(
            predicted_target_node_id=target, target_rack=sim[target]["rack"], link_kind=link.kind,
            est_seconds=round(est, 3),
            reason=f"most free space among healthy nodes, {rack_note}",
        )
        agg = incoming.setdefault(target, {"node_id": target, "rack": sim[target]["rack"], "objects": 0, "bytes": 0, "est_seconds": 0.0})
        agg["objects"] += 1
        agg["bytes"] += size
        agg["est_seconds"] += est

    destinations = []
    for nid, n in sorted(sim.items(), key=lambda kv: _num(kv[0])):
        cap = max(1, n["virtual_capacity_bytes"])
        before = nodes[nid]["used_bytes"]
        destinations.append({
            "node_id": nid,
            "rack": n["rack"],
            "status": n["status"] if nid not in dead else "failed",
            "incoming_objects": incoming.get(nid, {}).get("objects", 0),
            "incoming_bytes": incoming.get(nid, {}).get("bytes", 0),
            "used_before": before,
            "used_after": n["used_bytes"],
            "capacity": cap,
            "util_before": round(before / cap, 4),
            "util_after": round(n["used_bytes"] / cap, 4),
        })

    moving = [i for i in items if i["outcome"] == "move"]
    return {
        "node_id": node_id,
        "mode": mode,
        "scenario": "re_replicate" if failed else "evacuate",
        "assumed_failed": bool(failed),
        "items": items,
        "destinations": destinations,
        "totals": {
            "objects_on_node": len(items),
            "objects_to_move": len(moving),
            "bytes_to_move": sum(i["size_bytes"] for i in moving),
            "lost": sum(1 for i in items if i["outcome"] == "lost"),
            "blocked": sum(1 for i in items if i["outcome"] == "blocked"),
            "no_move_needed": sum(1 for i in items if i["outcome"] == "no_move_needed"),
            "est_sequential_s": round(sum(i["est_seconds"] for i in moving), 2),
            # One stream per destination: the busiest destination bounds the finish time.
            "est_parallel_s": round(max((a["est_seconds"] for a in incoming.values()), default=0.0), 2),
            "destinations_used": len(incoming),
        },
    }


def what_if_matrix(db: sqlite3.Connection, adapter: Any, cfg: AppConfig) -> List[Dict[str, Any]]:
    """For every node: what happens if it fails right now (blast radius)."""
    nodes = get_nodes_with_capacity(db)
    down = {nid for nid, n in nodes.items() if _node_down(adapter, nid, n["status"])}
    rows = []
    for nid in sorted(nodes, key=_num):
        plan = predict_recovery(db, adapter, cfg, nid, assume_failed=True, down=down)
        rows.append({"node_id": nid, "rack": nodes[nid]["rack"], "status": nodes[nid]["status"], **plan["totals"]})
    return rows


def _num(node_id: str) -> tuple:
    head, _, tail = node_id.rpartition("-")
    return (head, int(tail)) if tail.isdigit() else (node_id, 0)
