"""tests/test_memory_architecture.py

Unit and integration tests for the 4-tier Memory Architecture:
- L1a: NodeTelemetryRingBuffer (circular eviction, moving averages, risk_delta)
- L1b: ControllerStateCache (hit/miss tracking, TTL expiry, mutual-exclusion leases)
- L2:  MigrationBufferPool (semaphore backpressure, slot release on completion/error)
- API: GET /metrics/memory via FastAPI TestClient & telemetry/simulation integration
- Dashboard: ControllerClient.get_memory_metrics() success and safe fallback
"""
from __future__ import annotations

import asyncio
import unittest.mock as mock

from fastapi.testclient import TestClient
import pytest

from app.config import AppConfig, AppInfo, NodeConfig
from app.db.connection import create_connection
from app.db.schema import run_migrations
from app.main import create_app
from app.memory_manager import (
    BufferPoolExhausted,
    ControllerStateCache,
    MemoryArchitectureManager,
    MigrationBufferPool,
    NodeTelemetryRingBuffer,
    memory_manager,
)
from app.storage.adapter import InMemoryStorageAdapter
from dashboard.api_client import ControllerClient


# ---------------------------------------------------------------------------
# 1. NodeTelemetryRingBuffer tests
# ---------------------------------------------------------------------------

def test_ring_buffer_circular_eviction_and_moving_stats():
    buf = NodeTelemetryRingBuffer(node_ids=("node-1",), maxlen=3)

    # Push 5 samples; only the last 3 should remain
    for i in range(5):
        buf.push(
            "node-1",
            timestamp=f"2026-12-02T00:00:0{i}Z",
            latency_ms=10.0 * (i + 1),  # 10, 20, 30, 40, 50 -> last 3: 30, 40, 50
            error_rate=0.01 * i,        # 0.00, 0.01, 0.02, 0.03, 0.04 -> last 3: 0.02, 0.03, 0.04
            risk_score=0.1 * (i + 1),   # 0.1, 0.2, 0.3, 0.4, 0.5 -> last 3: 0.3, 0.4, 0.5
        )

    samples = buf.samples("node-1")
    assert len(samples) == 3
    assert [s["latency_ms"] for s in samples] == [30.0, 40.0, 50.0]

    assert buf.moving_avg_latency("node-1") == pytest.approx(40.0)
    assert buf.moving_avg_error_rate("node-1") == pytest.approx(0.03)
    # risk_delta = newest (0.5) - oldest in window (0.3) = 0.2
    assert buf.risk_delta("node-1") == pytest.approx(0.2)

    snap = buf.snapshot("node-1")
    assert snap["sample_count"] == 3
    assert snap["capacity"] == 3
    assert snap["avg_latency_ms"] == pytest.approx(40.0)
    assert snap["risk_delta"] == pytest.approx(0.2)
    assert snap["latest_risk_score"] == pytest.approx(0.5)


def test_ring_buffer_risk_delta_edge_cases_and_none_latency():
    buf = NodeTelemetryRingBuffer(node_ids=("node-1",), maxlen=5)
    assert buf.risk_delta("node-1") == 0.0
    assert buf.moving_avg_latency("node-1") is None

    # Single sample -> risk_delta is 0.0
    buf.push("node-1", "t0", latency_ms=None, error_rate=1.0, risk_score=0.9)
    assert buf.risk_delta("node-1") == 0.0
    assert buf.moving_avg_latency("node-1") is None

    # Second sample with lower risk -> negative risk_delta
    buf.push("node-1", "t1", latency_ms=15.0, error_rate=0.0, risk_score=0.2)
    assert buf.risk_delta("node-1") == pytest.approx(-0.7)
    assert buf.moving_avg_latency("node-1") == pytest.approx(15.0)


# ---------------------------------------------------------------------------
# 2. ControllerStateCache tests
# ---------------------------------------------------------------------------

def test_state_cache_hit_miss_and_ttl_expiry():
    now = [100.0]
    cache = ControllerStateCache(ttl_seconds=30.0, time_fn=lambda: now[0])

    # Cold miss
    assert cache.get_node_state("node-1") is None
    assert cache.hits == 0
    assert cache.misses == 1
    assert cache.hit_rate == 0.0

    # Write-through + hit
    cache.set_node_state("node-1", "healthy", 0.05)
    state = cache.get_node_state("node-1")
    assert state == {"status": "healthy", "risk_score": 0.05}
    assert cache.hits == 1
    assert cache.misses == 1
    assert cache.hit_rate == pytest.approx(0.5)

    # Still valid right at TTL boundary
    now[0] = 130.0
    assert cache.get_node_state("node-1") is not None
    assert cache.hits == 2

    # Expired past TTL -> miss and eviction
    now[0] = 130.1
    assert cache.get_node_state("node-1") is None
    assert cache.misses == 2
    assert cache.stats()["cached_nodes"] == 0


def test_state_cache_invalidation_and_mutual_exclusion_leases():
    now = [50.0]
    cache = ControllerStateCache(ttl_seconds=10.0, time_fn=lambda: now[0])

    cache.set_node_state("node-2", "degraded", 0.85)
    cache.invalidate_node("node-2")
    assert cache.get_node_state("node-2") is None

    # Job 1 acquires lease on obj-1
    assert cache.acquire_lease("obj-1", "job-1", owner="worker") is True
    assert cache.active_leases() == 1
    assert cache.lease_holder("obj-1") == "job-1"

    # Re-entrant acquire by same job succeeds
    assert cache.acquire_lease("obj-1", "job-1", owner="worker") is True

    # Competing job is blocked (mutual exclusion)
    assert cache.acquire_lease("obj-1", "job-2", owner="worker") is False

    # Wrong job cannot release job-1's lease
    assert cache.release_lease("obj-1", "job-2") is False
    assert cache.lease_holder("obj-1") == "job-1"

    # Correct job releases lease -> job-2 can now acquire
    assert cache.release_lease("obj-1", "job-1") is True
    assert cache.active_leases() == 0
    assert cache.acquire_lease("obj-1", "job-2", owner="worker") is True

    # Lease expires after TTL -> job-3 can take over
    now[0] = 61.0
    assert cache.active_leases() == 0
    assert cache.acquire_lease("obj-1", "job-3", owner="worker") is True
    assert cache.lease_holder("obj-1") == "job-3"


# ---------------------------------------------------------------------------
# 3. MigrationBufferPool tests
# ---------------------------------------------------------------------------

def test_buffer_pool_semaphore_backpressure_and_release():
    async def _run():
        pool = MigrationBufferPool(max_slots=2, chunk_size_bytes=1024 * 1024)

        # Acquire both slots -> pool is full (2 MiB / 2 MiB)
        await pool.acquire()
        await pool.acquire()
        st = pool.stats()
        assert st["slots_in_use"] == 2
        assert st["slots_free"] == 0
        assert st["allocated_mib"] == pytest.approx(2.0)
        assert st["ceiling_mib"] == pytest.approx(2.0)
        assert st["utilization"] == pytest.approx(1.0)

        # Third waiter must block under backpressure until a slot is released
        acquired_third = asyncio.Event()

        async def _third_worker():
            await pool.acquire()
            try:
                acquired_third.set()
                await asyncio.sleep(0)
            finally:
                pool.release()

        task = asyncio.create_task(_third_worker())
        await asyncio.sleep(0.02)
        assert not acquired_third.is_set()
        assert pool.backpressure_events >= 1

        # Release one slot -> third worker immediately unblocks and releases on exit
        pool.release()
        await asyncio.wait_for(task, timeout=1.0)
        assert acquired_third.is_set()

        # Release remaining slot -> 0 in use
        pool.release()
        assert pool.in_use == 0
        assert pool.peak_in_use == 2
        assert pool.total_acquired == 3

    asyncio.run(_run())


def test_buffer_pool_releases_slot_on_error_and_nowait_exhaustion():
    pool = MigrationBufferPool(max_slots=1, chunk_size_bytes=1024 * 1024)
    pool.acquire_nowait()
    assert pool.in_use == 1

    # Exhausted pool raises BufferPoolExhausted on acquire_nowait
    with pytest.raises(BufferPoolExhausted):
        pool.acquire_nowait()
    assert pool.backpressure_events == 1

    pool.release()
    assert pool.in_use == 0

    # Verify try...finally releases even when an exception occurs mid-transfer
    try:
        pool.acquire_nowait()
        raise RuntimeError("simulated chunk write failure")
    except RuntimeError:
        pass
    finally:
        pool.release()

    assert pool.in_use == 0
    assert pool.try_acquire() is True
    pool.release()


# ---------------------------------------------------------------------------
# 4. Integration tests: GET /metrics/memory & simulation write-through
# ---------------------------------------------------------------------------

def test_metrics_memory_endpoint_and_simulation_integration():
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
    with TestClient(app) as client:
        # Initial /metrics/memory payload shape
        resp = client.get("/metrics/memory")
        assert resp.status_code == 200
        body = resp.json()
        assert set(body.keys()) >= {"tiers", "l1_cache", "l1_ring_buffers", "l2_buffer_pool"}
        assert body["l2_buffer_pool"]["max_slots"] == 16
        assert body["l2_buffer_pool"]["ceiling_mib"] == pytest.approx(16.0)
        assert body["l2_buffer_pool"]["slots_in_use"] == 0

        # Run a failure simulation to populate L1 ring buffer & L1 state cache
        sim = client.post(
            "/simulate-failure",
            json={"scenario_name": "true_alarm", "advance_ticks": 5, "seed": 42},
        )
        assert sim.status_code == 200

        after = client.get("/metrics/memory").json()
        node2_ring = after["l1_ring_buffers"]["node-2"]
        assert node2_ring["sample_count"] == 5
        assert node2_ring["avg_latency_ms"] is not None
        assert node2_ring["risk_delta"] > 0.0
        assert after["l1_cache"]["cached_nodes"] >= 3


# ---------------------------------------------------------------------------
# 5. Dashboard client get_memory_metrics() tests
# ---------------------------------------------------------------------------

def test_dashboard_client_get_memory_metrics_and_fallback():
    client = ControllerClient(base_url="http://test-server")

    # Success path
    sample_summary = MemoryArchitectureManager().telemetry_summary()
    mock_resp = mock.MagicMock()
    mock_resp.json.return_value = sample_summary
    with mock.patch("requests.get", return_value=mock_resp) as mock_get:
        res = client.get_memory_metrics()
        mock_get.assert_called_once_with("http://test-server/metrics/memory", timeout=5.0)
        assert res["available"] is True
        assert res["l2_buffer_pool"]["ceiling_mib"] == pytest.approx(16.0)

    # Safe fallback when endpoint is unavailable
    with mock.patch("requests.get", side_effect=ConnectionError("refused")):
        res = client.get_memory_metrics()
        assert res["available"] is False
        assert "refused" in res["error"]

