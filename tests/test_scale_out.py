"""Scale-out tests: 15 nodes / 3 racks, transfer engine, planner, remediation."""
from __future__ import annotations

import hashlib
import io
import random

import pytest

from app.config import AppConfig, AppInfo, NodeConfig, PolicyConfig, TransferConfig
from app.db.connection import create_connection
from app.db.repository import get_nodes_with_capacity, get_object, sync_nodes
from app.db.schema import run_migrations
from app.jobs.worker import process_next_job
from app.main import store_new_object
from app.services import transfer as T
from app.services.placement import select_destinations
from app.services.planner import predict_recovery, what_if_matrix
from app.services.remediation import (
    apply_action,
    inject_damage,
    monitor_tick,
    scrub_node,
)
from app.services.scenario_clock import ScenarioClock
from app.storage.adapter import InMemoryStorageAdapter, LocalDiskStorageAdapter

MiB = 1024 * 1024
RACK = {i: "rack-" + "ABC"[(i - 1) // 5] for i in range(1, 16)}


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

def make_cluster(n_objects: int = 30, seed: int = 1):
    nodes = [NodeConfig(id=f"node-{i}", name=f"Node {i}", endpoint_url=f"http://x:{9000 + i}",
                        rack=RACK[i], virtual_capacity_bytes=64 * MiB) for i in range(1, 16)]
    cfg = AppConfig(
        app=AppInfo(worker_enabled=False, scrub_batch=0),
        nodes=nodes,
        policy=PolicyConfig(reserve_margin_bytes=0, max_destination_risk=1.0, max_destination_load=1.0),
        transfer=TransferConfig(chunk_size_bytes=64 * 1024, intra_rack_bandwidth_bps=8 * MiB,
                                inter_rack_bandwidth_bps=4 * MiB, intra_rack_latency_ms=1, inter_rack_latency_ms=5),
    )
    db = create_connection(":memory:")
    run_migrations(db)
    sync_nodes(db, nodes)
    adapter = InMemoryStorageAdapter(nodes)
    rng = random.Random(seed)
    for i in range(n_objects):
        data = rng.randbytes(rng.randint(10_000, 400_000))
        crit = rng.randint(1, 5)
        store_new_object(db, adapter, f"f{i}.bin", data, crit, 3 if crit == 5 else 2)
    return db, adapter, cfg, ScenarioClock()


def drain(db, adapter, cfg, clock, limit: int = 1000) -> None:
    for _ in range(limit):
        if process_next_job(db, adapter, clock, cfg) is None:
            return
    raise AssertionError("job queue did not drain")


def healthy_copies(db, object_id: str) -> int:
    healthy = {nid for nid, n in get_nodes_with_capacity(db).items() if n["status"] == "healthy"}
    return sum(1 for r in get_object(db, object_id)["replicas"]
               if r["status"] == "valid" and r["verified"] and r["node_id"] in healthy)


def all_objects(db):
    return [r[0] for r in db.execute("SELECT object_id FROM objects").fetchall()]


# ---------------------------------------------------------------------------
# Frame codec (intermediate form)
# ---------------------------------------------------------------------------

def test_frame_roundtrip_compresses_text_not_random():
    text = b"node,rack,replica,checksum\n" * 2000
    noise = random.Random(3).randbytes(50_000)
    ft, fn = T.encode_frame(0, 2, text), T.encode_frame(1, 2, noise)
    assert T.decode_frame(ft) == (0, 2, text)
    assert T.decode_frame(fn) == (1, 2, noise)
    assert T.describe_frame(ft)["compressed"] and len(ft) < len(text) / 5
    assert not T.describe_frame(fn)["compressed"] and len(fn) == len(noise) + T.HEADER_SIZE


def test_frame_tampering_is_detected():
    frame = bytearray(T.encode_frame(0, 1, random.Random(1).randbytes(1000)))
    frame[-1] ^= 0x01
    with pytest.raises(T.FrameError):
        T.decode_frame(bytes(frame))
    with pytest.raises(T.FrameError):
        T.decode_frame(b"XXXX" + bytes(frame[4:]))


# ---------------------------------------------------------------------------
# Transfer engine
# ---------------------------------------------------------------------------

def _two_nodes():
    nodes = [NodeConfig(id=n, name=n, endpoint_url="http://x") for n in ("a", "b")]
    return InMemoryStorageAdapter(nodes)


def test_transfer_bounded_memory_and_spill():
    adp = _two_nodes()
    data = random.Random(5).randbytes(3 * MiB)
    adp.put_object("a", "k", data)
    tcfg = TransferConfig(chunk_size_bytes=64 * 1024, window_chunks=4, spool_max_bytes=256 * 1024)
    stats = T.transfer_object(adp, "a", "b", "k", expected_sha256=hashlib.sha256(data).hexdigest(),
                              size_hint=len(data), tcfg=tcfg)
    assert adp.get_object("b", "k") == data
    assert stats.chunks == 48 and stats.bytes_raw == len(data)
    # In-flight RAM never exceeds window + one frame + the in-RAM spool limit, however big the file.
    frame = 64 * 1024 + T.HEADER_SIZE
    assert stats.peak_buffer_bytes <= (tcfg.window_chunks + 1) * frame + tcfg.spool_max_bytes
    assert stats.spilled_to_disk


def test_transfer_checksum_mismatch_commits_nothing():
    adp = _two_nodes()
    adp.put_object("a", "k", b"tampered bytes")
    with pytest.raises(T.ChecksumMismatch):
        T.transfer_object(adp, "a", "b", "k", expected_sha256=hashlib.sha256(b"original").hexdigest())
    with pytest.raises(KeyError):
        adp.get_object("b", "k")


def test_realtime_transfer_paces_to_link_and_measures_latency():
    adp = _two_nodes()
    data = random.Random(9).randbytes(512 * 1024)
    adp.put_object("a", "k", data)
    link = T.Link(bandwidth_bps=4 * MiB, latency_ms=20, kind="inter-rack")
    stats = T.transfer_object(adp, "a", "b", "k", link=link, size_hint=len(data),
                              tcfg=TransferConfig(chunk_size_bytes=64 * 1024, realtime=True))
    expected = T.estimate_seconds(len(data), link, 64 * 1024)  # ~0.145 s
    assert stats.duration_s >= expected * 0.95
    assert stats.ttfb_ms >= 20  # cannot beat the link latency
    assert 0.5 * 4 * MiB < stats.throughput_bps <= 4 * MiB * 1.05


def test_degraded_source_slows_transfer_and_retransmits():
    adp = _two_nodes()
    data = random.Random(2).randbytes(MiB)
    adp.put_object("a", "k", data)
    link = T.Link(bandwidth_bps=4 * MiB, latency_ms=0, kind="flat")
    clean = T.transfer_object(adp, "a", "b", "k", link=link)
    adp.faults["a"] = {"latency_ms": 50.0, "error_rate": 0.3}
    sick = T.transfer_object(adp, "a", "b", "k", link=link)
    assert sick.modeled_duration_s >= clean.modeled_duration_s + 4 * 0.05  # 4 x 256 KiB chunks, +50 ms each
    assert sick.retransmits > 0 and sick.wire_bytes > clean.wire_bytes


# ---------------------------------------------------------------------------
# Local disk backend
# ---------------------------------------------------------------------------

def test_local_disk_adapter(tmp_path):
    nodes = [NodeConfig(id=n, name=n, endpoint_url="http://x") for n in ("n1", "n2")]
    adp = LocalDiskStorageAdapter(nodes, tmp_path)
    data = random.Random(4).randbytes(700_000)
    adp.put_object("n1", "obj", data)
    assert (tmp_path / "n1" / "obj").read_bytes() == data
    assert adp.copy_object("n1", "n2", "obj") == len(data)
    assert adp.stream_sha256("n2", "obj") == hashlib.sha256(data).hexdigest()
    adp.corrupt_object("n2", "obj")
    assert adp.stream_sha256("n2", "obj") != hashlib.sha256(data).hexdigest()
    assert not list((tmp_path / "n2").glob("*.part"))
    adp.set_node_reachability("n1", False)
    with pytest.raises(ConnectionError):
        adp.get_object("n1", "obj")
    adp.set_node_reachability("n1", True)
    assert adp.wipe_node("n1") == 1 and not any((tmp_path / "n1").iterdir())
    with pytest.raises(ValueError):
        adp.put_object("n1", "../escape", b"x")


# ---------------------------------------------------------------------------
# Placement across racks
# ---------------------------------------------------------------------------

def test_new_copy_avoids_rack_of_surviving_copy():
    cands = [{"node_id": f"n{i}", "rack": "A" if i < 3 else "B", "status": "healthy",
              "risk_score": 0, "load_metric": 0, "free_bytes": 1000 - i} for i in range(5)]
    # n0 (rack A, most free) holds the surviving copy; n1 (rack A) is next-most-free but same rack.
    existing = [{"node_id": "n0", "verified": True, "status": "valid"}]
    pick = select_destinations(source_node_id="n0", object_size_bytes=10, existing_replicas=existing,
                               candidate_nodes=cands, max_destination_risk=1, max_destination_load=1,
                               reserve_margin_bytes=0)
    assert pick[0]["node_id"] == "n3"  # rack B, despite n1/n2 having more free space


def test_upload_spreads_replicas_across_racks():
    db, adapter, cfg, _ = make_cluster(n_objects=40)
    racks = {f"node-{i}": RACK[i] for i in range(1, 16)}
    for oid in all_objects(db):
        reps = get_object(db, oid)["replicas"]
        assert len({racks[r["node_id"]] for r in reps}) == len(reps)  # one copy per rack
    used = [n["used_bytes"] for n in get_nodes_with_capacity(db).values()]
    assert min(used) > 0  # all 15 nodes take data


# ---------------------------------------------------------------------------
# Planner: prediction == what the worker actually does
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("action", ["cutoff", "isolate"])
def test_predicted_destinations_match_actual(action):
    db, adapter, cfg, clock = make_cluster(n_objects=60)
    victim = "node-7"
    if action == "cutoff":
        adapter.set_node_reachability(victim, False)  # crash, then fence
    plan = apply_action(db, adapter, cfg, clock, victim, action)
    assert plan["jobs"], "node held data, so jobs must exist"
    drain(db, adapter, cfg, clock)
    rows = db.execute("SELECT status, target_node_id, predicted_target_node_id FROM migration_jobs").fetchall()
    assert all(r[0] == "succeeded" for r in rows)
    assert all(r[1] == r[2] for r in rows), "every object landed where the planner said"
    for oid in all_objects(db):
        assert healthy_copies(db, oid) >= get_object(db, oid)["required_replica_count"]


def test_what_if_matrix_and_hypothetical_plan_are_read_only():
    db, adapter, cfg, _ = make_cluster(n_objects=30)
    before = db.execute("SELECT COUNT(*) FROM migration_jobs").fetchone()[0]
    matrix = what_if_matrix(db, adapter, cfg)
    assert len(matrix) == 15 and all(r["lost"] == 0 for r in matrix)  # 2+ copies on 2+ racks
    plan = predict_recovery(db, adapter, cfg, "node-3", assume_failed=True)
    assert plan["scenario"] == "re_replicate"
    assert all(i["predicted_target_node_id"] != "node-3" for i in plan["items"])
    assert db.execute("SELECT COUNT(*) FROM migration_jobs").fetchone()[0] == before


# ---------------------------------------------------------------------------
# Remediation: isolate / cut off / repair and their retrieval
# ---------------------------------------------------------------------------

def test_isolate_evacuate_then_rejoin_trims_surplus():
    db, adapter, cfg, clock = make_cluster()
    inject_damage(db, adapter, "node-4", "degrade")
    monitor_tick(db, adapter, cfg, clock)
    assert get_nodes_with_capacity(db)["node-4"]["status"] == "degraded"
    apply_action(db, adapter, cfg, clock, "node-4", "isolate")
    drain(db, adapter, cfg, clock)
    held = db.execute("SELECT COUNT(*) FROM replicas WHERE node_id='node-4'").fetchone()[0]
    report = apply_action(db, adapter, cfg, clock, "node-4", "rejoin")
    assert report["trimmed_surplus"] == held  # every copy already re-made elsewhere
    assert get_nodes_with_capacity(db)["node-4"]["status"] == "healthy"
    assert "node-4" not in adapter.faults
    for oid in all_objects(db):
        assert healthy_copies(db, oid) >= get_object(db, oid)["required_replica_count"]


def test_isolate_with_corrupt_copy_rebuilds_from_peer():
    db, adapter, cfg, clock = make_cluster()
    oid = db.execute("SELECT object_id FROM replicas WHERE node_id='node-9' LIMIT 1").fetchone()[0]
    adapter.corrupt_object("node-9", oid)
    apply_action(db, adapter, cfg, clock, "node-9", "isolate")
    drain(db, adapter, cfg, clock)
    obj = get_object(db, oid)
    assert healthy_copies(db, oid) >= obj["required_replica_count"]
    good = hashlib.sha256(adapter.get_object(next(r["node_id"] for r in obj["replicas"]
                          if r["status"] == "valid" and r["node_id"] != "node-9"), oid)).hexdigest()
    assert good == obj["checksum_sha256"]  # the corrupt bytes were never propagated


def test_cutoff_rebuild_then_rejoin_reimages():
    db, adapter, cfg, clock = make_cluster()
    inject_damage(db, adapter, "node-12", "crash")
    monitor_tick(db, adapter, cfg, clock)
    apply_action(db, adapter, cfg, clock, "node-12", "cutoff")
    assert adapter.is_fenced("node-12")
    drain(db, adapter, cfg, clock)
    report = apply_action(db, adapter, cfg, clock, "node-12", "rejoin")
    assert report["wiped"] > 0 and report["salvaged"] == []
    assert adapter._storage["node-12"] == {}  # re-imaged: empty
    assert get_nodes_with_capacity(db)["node-12"]["used_bytes"] == 0
    for oid in all_objects(db):
        assert healthy_copies(db, oid) >= get_object(db, oid)["required_replica_count"]


def test_repair_in_place_refetches_only_damaged_objects():
    db, adapter, cfg, clock = make_cluster()
    damage = inject_damage(db, adapter, "node-2", "corrupt", count=3)
    before = db.execute("SELECT COUNT(*) FROM replicas WHERE node_id='node-2'").fetchone()[0]
    result = apply_action(db, adapter, cfg, clock, "node-2", "repair")
    assert sorted(result["scrub"]["corrupt"]) == sorted(damage["corrupted_objects"])
    assert len(result["jobs"]) == 3
    drain(db, adapter, cfg, clock)
    assert get_nodes_with_capacity(db)["node-2"]["status"] == "healthy"  # auto re-admitted
    assert scrub_node(db, adapter, "node-2")["corrupt"] == []
    assert db.execute("SELECT COUNT(*) FROM replicas WHERE node_id='node-2'").fetchone()[0] == before
    moved = [tuple(r) for r in db.execute("SELECT DISTINCT target_node_id FROM migration_jobs").fetchall()]
    assert moved == [("node-2",)]  # nothing left the node


def test_auto_heal_maps_each_damage_to_its_action():
    db, adapter, cfg, clock = make_cluster()
    cfg.app.auto_heal = True
    cfg.app.scrub_batch = 1000
    inject_damage(db, adapter, "node-1", "degrade")
    inject_damage(db, adapter, "node-6", "crash")
    inject_damage(db, adapter, "node-11", "corrupt", count=2)
    monitor_tick(db, adapter, cfg, clock)
    status = {nid: n["status"] for nid, n in get_nodes_with_capacity(db).items()}
    assert status["node-1"] == "quarantined"
    assert status["node-6"] == "cut_off"
    assert status["node-11"] == "repairing"
    drain(db, adapter, cfg, clock)
    assert get_nodes_with_capacity(db)["node-11"]["status"] == "healthy"


def test_download_never_serves_corrupt_bytes(tmp_path):
    from fastapi.testclient import TestClient
    from app.main import create_app, get_adapter, get_db_session

    nodes = [NodeConfig(id=f"node-{i}", name=f"n{i}", endpoint_url="http://x", rack=RACK[i * 5]) for i in (1, 2, 3)]
    cfg = AppConfig(app=AppInfo(worker_enabled=False), nodes=nodes)
    db = create_connection(tmp_path / "m.db")
    run_migrations(db)
    sync_nodes(db, nodes)
    adapter = InMemoryStorageAdapter(nodes)
    app = create_app(cfg=cfg, adapter=adapter, db_conn=db)
    app.dependency_overrides[get_db_session] = lambda: db
    app.dependency_overrides[get_adapter] = lambda: adapter
    client = TestClient(app)
    body = random.Random(8).randbytes(5000)
    up = client.post("/objects", files={"file": ("x.bin", io.BytesIO(body))}, data={"required_replica_count": "2"}).json()
    adapter.corrupt_object(up["origin_node_id"], up["object_id"])
    resp = client.get(f"/objects/{up['object_id']}/download")
    assert resp.status_code == 200 and resp.content == body
    reps = {r["node_id"]: r["status"] for r in get_object(db, up["object_id"])["replicas"]}
    assert reps[up["origin_node_id"]] == "corrupt"


def test_cached_reachability_reuses_monitor_probe_but_honours_fences():
    from app.storage.adapter import NodeReachability, StorageAdapter
    adp = StorageAdapter([NodeConfig(id="n1", name="n1", endpoint_url="http://fake-n1:9000")])
    calls, real_probe = [], adp._probe_node

    def probe(nid):  # network part faked; the real fence check is kept
        if adp.is_fenced(nid):
            return real_probe(nid)
        calls.append(nid)
        return NodeReachability(node_id=nid, endpoint_url="x", reachable=False, error="dns timeout")

    adp._probe_node = probe
    assert not adp.check_node_connectivity("n1").reachable      # the monitor's live probe
    assert not adp.cached_reachability("n1").reachable          # request path reuses it...
    assert len(calls) == 1                                      # ...without touching the network
    adp.fence_node("n1")
    assert adp.cached_reachability("n1").fenced                 # a software fence wins immediately
    adp.unfence_node("n1")
    assert not adp.cached_reachability("n1").fenced             # and is not remembered afterwards


def test_s3_missing_object_raises_keyerror_like_other_backends():
    # The re-replication idempotency check catches KeyError; S3's NoSuchKey used to escape it and wedge the job
    from botocore.exceptions import ClientError
    from app.storage.adapter import StorageAdapter

    class Missing:
        def get_object(self, **kw):
            raise ClientError({"Error": {"Code": "NoSuchKey", "Message": "gone"}}, "GetObject")

    adp = StorageAdapter([NodeConfig(id="n1", name="n1", endpoint_url="http://fake-n1:9000")])
    adp._clients["n1"] = Missing()
    for read in (lambda: adp.stream_sha256("n1", "k"), lambda: adp.get_object("n1", "k"),
                 lambda: next(adp.iter_chunks("n1", "k"))):
        with pytest.raises(KeyError):
            read()


def test_worker_marks_crashed_job_failed_instead_of_leaving_it_running(monkeypatch):
    from app.db.jobs_repo import create_job, get_job
    import app.jobs.rereplication as rr
    db, adapter, cfg, clock = make_cluster(n_objects=1)
    oid = all_objects(db)[0]
    job_id = create_job(db, job_type="re_replicate", object_id=oid, source_node_id="", target_node_id="",
                        priority_score=0.5, now=clock.now_iso())

    def boom(*a, **k):
        raise RuntimeError("boom")

    monkeypatch.setattr(rr, "process_rereplication", boom)
    process_next_job(db, adapter, clock, cfg)
    job = get_job(db, job_id)
    assert job["status"] == "failed" and "boom" in job["error_message"]


def test_transfer_holds_l2_buffer_slots_and_returns_them_on_success_and_failure():
    from app.memory_manager import MigrationBufferPool

    pool = MigrationBufferPool(max_slots=2, chunk_size_bytes=1024)  # 2 slots < 6 chunks -> sender must wait
    adp = InMemoryStorageAdapter([NodeConfig(id=n, name=n, endpoint_url="mem://") for n in ("a", "b")])
    data = random.Random(7).randbytes(6 * 1024)
    adp.put_object("a", "k", data)
    tcfg = TransferConfig(chunk_size_bytes=1024, window_chunks=4)

    stats = T.transfer_object(adp, "a", "b", "k", expected_sha256=hashlib.sha256(data).hexdigest(),
                              tcfg=tcfg, buffer_pool=pool)
    assert stats.chunks == 6 and adp.get_object("b", "k") == data
    assert pool.in_use == 0

    with pytest.raises(T.ChecksumMismatch):
        T.transfer_object(adp, "a", "b", "k", expected_sha256="0" * 64, tcfg=tcfg, buffer_pool=pool)
    assert pool.in_use == 0
