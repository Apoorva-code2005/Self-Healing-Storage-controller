"""tests/test_realtime_stream.py

Tests for the Real-Time Dataset & Live Telemetry Streaming pipeline:
- Backblaze sample CSV parsing (30 rows, progressive degradation)
- External Backblaze CSV compatibility (missing node_id / latency_ms / error_rate)
- Step A: Real object workload upload onto node-2 + SHA-256 verification
- Step B: Real-time telemetry ingestion via POST /telemetry/ingest updating
  the L1 Ring Buffer, Random Forest risk score, and triggering recovery
- Live host metrics sampler fallback safety
"""
from __future__ import annotations

import hashlib
from pathlib import Path

from fastapi.testclient import TestClient
import pytest

from app.config import AppConfig, AppInfo, NodeConfig
from app.db.connection import create_connection
from app.db.schema import run_migrations
from app.main import create_app, get_db_session
from app.memory_manager import memory_manager
from app.storage.adapter import InMemoryStorageAdapter
from scripts.stream_realtime_dataset import (
    DEFAULT_CSV_PATH,
    load_backblaze_csv,
    sample_live_host_metrics,
    seed_real_workload,
    stream_telemetry_rows,
)


def _make_test_app():
    nodes = [
        NodeConfig(id="node-1", name="Node 1", endpoint_url="http://n1", virtual_capacity_bytes=10**9),
        NodeConfig(id="node-2", name="Node 2", endpoint_url="http://n2", virtual_capacity_bytes=10**9),
        NodeConfig(id="node-3", name="Node 3", endpoint_url="http://n3", virtual_capacity_bytes=10**9),
    ]
    cfg = AppConfig(app=AppInfo(env="development", worker_enabled=False), nodes=nodes)
    adapter = InMemoryStorageAdapter(nodes)
    db = create_connection(":memory:")
    run_migrations(db)
    memory_manager.ring_buffer.clear()
    memory_manager.state_cache.reset_counters()
    app = create_app(cfg=cfg, adapter=adapter, db_conn=db)
    app.dependency_overrides[get_db_session] = lambda: db
    return app, adapter


# ---------------------------------------------------------------------------
# 1. CSV parsing tests
# ---------------------------------------------------------------------------

def test_load_default_backblaze_realtime_sample_csv():
    rows = load_backblaze_csv(DEFAULT_CSV_PATH)
    assert len(rows) == 30

    node2_rows = [r for r in rows if r["node_id"] == "node-2"]
    assert len(node2_rows) == 10
    # Verify chronological progressive degradation on node-2
    assert node2_rows[0]["smart_5_raw"] == 0.0
    assert node2_rows[0]["smart_197_raw"] == 0.0
    assert node2_rows[-1]["smart_5_raw"] > node2_rows[0]["smart_5_raw"]
    assert node2_rows[-1]["smart_197_raw"] > node2_rows[0]["smart_197_raw"]
    assert node2_rows[-1]["latency_ms"] > node2_rows[0]["latency_ms"]
    assert node2_rows[-1]["error_rate"] > node2_rows[0]["error_rate"]
    assert node2_rows[-1]["failure"] == 1


def test_load_external_backblaze_csv_without_optional_columns(tmp_path: Path):
    ext_csv = tmp_path / "external_backblaze.csv"
    ext_csv.write_text(
        "date,serial_number,model,capacity_bytes,failure,"
        "smart_5_raw,smart_9_raw,smart_187_raw,smart_194_raw,smart_197_raw,smart_198_raw\n"
        "2026-10-01,WD-WMC4N01,WDC WD40EFRX,4000787030016,0,0,12000,0,30,,0\n"
        "2026-10-02,WD-WMC4N01,WDC WD40EFRX,4000787030016,1,64,12024,14,48,12,8\n"
        "2026-10-02,ST-HEALTHY,ST4000DM000,4000787030016,0,0,8000,0,26,0,0\n",
        encoding="utf-8",
    )

    rows = load_backblaze_csv(ext_csv, default_node_id="node-2")
    assert len(rows) == 3
    # First unique serial maps to default_node_id ('node-2'), second maps to 'node-1'
    assert rows[0]["node_id"] == "node-2"
    assert rows[1]["node_id"] == "node-2"
    assert rows[2]["node_id"] == "node-1"
    # Blank SMART_197 defaults to 0.0 and derived latency/error_rate increase on degraded row
    assert rows[0]["smart_197_raw"] == 0.0
    assert rows[1]["latency_ms"] > rows[0]["latency_ms"]
    assert rows[1]["error_rate"] > rows[0]["error_rate"]


# ---------------------------------------------------------------------------
# 2. Step A: Real object upload + SHA-256 verification
# ---------------------------------------------------------------------------

def test_seed_real_workload_uploads_to_node2_with_verified_sha256():
    app, adapter = _make_test_app()
    with TestClient(app) as client:
        # Use 2 MiB for fast unit test while still exercising multi-chunk L2 transfers
        uploaded = seed_real_workload(
            base_url="http://testserver",
            target_node_id="node-2",
            large_file_mib=2,
            http_client=client,
        )
        assert len(uploaded) == 4
        large_item = next(u for u in uploaded if u["object_name"] == "telemetry_archive_2mb.bin")
        assert large_item["size_bytes"] == 2 * 1024 * 1024
        for item in uploaded:
            assert item["origin_node_id"] == "node-2"
            assert item["checksum_sha256"] == item["local_sha256"]
            # Confirm bytes stored in adapter match the exact SHA-256
            stored_bytes = adapter.get_object("node-2", item["object_id"])
            assert hashlib.sha256(stored_bytes).hexdigest() == item["checksum_sha256"]

        # Confirm objects are visible via GET /objects
        listed = client.get("/objects").json()
        assert listed["total"] == 4


# ---------------------------------------------------------------------------
# 3. Step B: Real-time telemetry ingestion & L1 Ring Buffer updates
# ---------------------------------------------------------------------------

def test_realtime_telemetry_stream_updates_l1_ring_buffer_and_triggers_recovery():
    app, _ = _make_test_app()
    rows = load_backblaze_csv(DEFAULT_CSV_PATH)

    with TestClient(app) as client:
        seed_real_workload(
            base_url="http://testserver",
            target_node_id="node-2",
            large_file_mib=1,
            http_client=client,
        )

        # Stream the full 30-row Backblaze trace with interval=0 for fast deterministic test
        results = stream_telemetry_rows(
            base_url="http://testserver",
            rows=rows,
            interval_s=0.0,
            live_host=True,
            auto_trigger_recovery=True,
            http_client=client,
        )
        assert len(results) == 30

        # node-2 should start healthy and degrade as SMART errors climb
        node2_results = [r for r in results if r["node_id"] == "node-2"]
        assert node2_results[0]["node_status"] == "healthy"
        assert node2_results[0]["risk_score"] < 0.7
        assert any(r["node_status"] == "degraded" and r["risk_score"] >= 0.7 for r in node2_results)

        # Verify L1 Ring Buffer captured all 10 samples per node and positive risk_delta on node-2
        mem = client.get("/metrics/memory").json()
        ring = mem["l1_ring_buffers"]
        assert ring["node-1"]["sample_count"] == 10
        assert ring["node-2"]["sample_count"] == 10
        assert ring["node-3"]["sample_count"] == 10
        assert ring["node-2"]["avg_latency_ms"] > ring["node-1"]["avg_latency_ms"]
        assert ring["node-2"]["risk_delta"] > 0.0

        # Auto-recovery should have queued priority evacuation jobs for node-2's 4 seeded objects
        rec = client.get("/recovery/status").json()
        assert len(rec["jobs"]) == 4


def test_sample_live_host_metrics_returns_valid_bounds():
    m = sample_live_host_metrics()
    assert 0.0 <= m["load_metric"] <= 1.0
    assert m["latency_jitter_ms"] >= 0.0
    assert 0.0 <= m["disk_percent"] <= 100.0
