"""app/memory_manager.py

4-tier memory architecture for the Self-Healing Storage Controller.

    L1  Hot runtime memory (this module)
        - NodeTelemetryRingBuffer: last N telemetry samples per node in RAM
        - ControllerStateCache:    TTL-aware write-through cache of node health
                                   states and in-process object migration leases
    L2  Bounded transfer pool (this module)
        - MigrationBufferPool:     asyncio.Semaphore-backed pool of 1 MiB chunk
                                   slots (16 slots = 16 MiB ceiling)
    L3  SQLite durable store (app/db/*) -- the source of truth. Every L1 write
        is a write-through alongside an SQLite write, so startup reconciliation
        (app/jobs/reconciliation.py) never depends on volatile memory.
    L4  MinIO object storage (app/storage/adapter.py) -- object bytes.

This module deliberately imports only the standard library so that it can be
used from the DB layer, services, and jobs without circular imports.
"""
from __future__ import annotations

import asyncio
from collections import deque
import threading
import time
from typing import Any, Callable, Deque, Dict, Iterable, List, Optional

DEFAULT_NODE_IDS = tuple(f"node-{i}" for i in range(1, 16))  # matches config/default.yaml
MIB = 1024 * 1024


# ---------------------------------------------------------------------------
# L1a: per-node telemetry ring buffer
# ---------------------------------------------------------------------------

class NodeTelemetryRingBuffer:
    """Keeps the most recent `maxlen` telemetry samples per node in RAM.

    Old samples are evicted automatically by `collections.deque(maxlen=...)`.
    Moving statistics are computed over the samples currently in the window.

    risk_delta = newest risk_score - oldest risk_score in the window
    (positive = risk is trending up across the window; 0.0 with < 2 samples).
    """

    def __init__(self, node_ids: Iterable[str] = DEFAULT_NODE_IDS, maxlen: int = 10) -> None:
        if maxlen < 1:
            raise ValueError("maxlen must be >= 1")
        self.maxlen = maxlen
        self._lock = threading.RLock()
        self._buffers: Dict[str, Deque[Dict[str, Any]]] = {
            nid: deque(maxlen=maxlen) for nid in node_ids
        }

    def _buffer(self, node_id: str) -> Deque[Dict[str, Any]]:
        buf = self._buffers.get(node_id)
        if buf is None:
            buf = deque(maxlen=self.maxlen)
            self._buffers[node_id] = buf
        return buf

    def push(
        self,
        node_id: str,
        timestamp: str,
        latency_ms: Optional[float],
        error_rate: Optional[float],
        risk_score: Optional[float],
    ) -> None:
        sample = {
            "timestamp": timestamp,
            "latency_ms": None if latency_ms is None else float(latency_ms),
            "error_rate": None if error_rate is None else float(error_rate),
            "risk_score": None if risk_score is None else float(risk_score),
        }
        with self._lock:
            self._buffer(node_id).append(sample)

    def samples(self, node_id: str) -> List[Dict[str, Any]]:
        with self._lock:
            return [dict(s) for s in self._buffers.get(node_id, ())]

    @staticmethod
    def _mean(values: List[float]) -> Optional[float]:
        return round(sum(values) / len(values), 4) if values else None

    def moving_avg_latency(self, node_id: str) -> Optional[float]:
        # Fenced/unreachable samples carry latency None and are skipped.
        vals = [s["latency_ms"] for s in self.samples(node_id) if s["latency_ms"] is not None]
        return self._mean(vals)

    def moving_avg_error_rate(self, node_id: str) -> Optional[float]:
        vals = [s["error_rate"] for s in self.samples(node_id) if s["error_rate"] is not None]
        return self._mean(vals)

    def risk_delta(self, node_id: str) -> float:
        risks = [s["risk_score"] for s in self.samples(node_id) if s["risk_score"] is not None]
        if len(risks) < 2:
            return 0.0
        return round(risks[-1] - risks[0], 4)

    def snapshot(self, node_id: str) -> Dict[str, Any]:
        samples = self.samples(node_id)
        latest = samples[-1] if samples else None
        return {
            "node_id": node_id,
            "sample_count": len(samples),
            "capacity": self.maxlen,
            "avg_latency_ms": self.moving_avg_latency(node_id),
            "avg_error_rate": self.moving_avg_error_rate(node_id),
            "latest_risk_score": latest["risk_score"] if latest else None,
            "risk_delta": self.risk_delta(node_id),
            "latest_timestamp": latest["timestamp"] if latest else None,
        }

    def snapshot_all(self) -> Dict[str, Dict[str, Any]]:
        with self._lock:
            node_ids = sorted(self._buffers, key=lambda n: (len(n), n))  # node-2 before node-10
        return {nid: self.snapshot(nid) for nid in node_ids}

    def clear(self) -> None:
        with self._lock:
            for buf in self._buffers.values():
                buf.clear()


# ---------------------------------------------------------------------------
# L1b: TTL-aware write-through state cache + in-process leases
# ---------------------------------------------------------------------------

class ControllerStateCache:
    """TTL-aware write-through cache for node health states and object leases.

    Node states: callers write to SQLite *and* call `set_node_state` (write-through).
    Reads use `get_node_state`; an expired or missing entry is a miss and the
    caller falls back to SQLite (cache-aside refill).

    Leases: an in-process mutual-exclusion fast path in front of the durable
    SQLite `object_leases` table. SQLite stays authoritative across restarts.
    """

    def __init__(
        self,
        ttl_seconds: float = 30.0,
        time_fn: Callable[[], float] = time.monotonic,
    ) -> None:
        self.ttl_seconds = float(ttl_seconds)
        self._time = time_fn
        self._lock = threading.RLock()
        self._node_states: Dict[str, Dict[str, Any]] = {}
        self._leases: Dict[str, Dict[str, Any]] = {}
        self.hits = 0
        self.misses = 0

    # -- node states ---------------------------------------------------------
    def set_node_state(self, node_id: str, status: str, risk_score: Optional[float] = None) -> None:
        with self._lock:
            self._node_states[node_id] = {
                "status": status,
                "risk_score": None if risk_score is None else float(risk_score),
                "cached_at": self._time(),
            }

    def get_node_state(self, node_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            entry = self._node_states.get(node_id)
            if entry is None:
                self.misses += 1
                return None
            if self._time() - entry["cached_at"] > self.ttl_seconds:
                del self._node_states[node_id]
                self.misses += 1
                return None
            self.hits += 1
            return {"status": entry["status"], "risk_score": entry["risk_score"]}

    def invalidate_node(self, node_id: str) -> None:
        with self._lock:
            self._node_states.pop(node_id, None)

    def clear_node_states(self) -> None:
        with self._lock:
            self._node_states.clear()

    @property
    def hit_rate(self) -> float:
        total = self.hits + self.misses
        return round(self.hits / total, 4) if total else 0.0

    # -- leases --------------------------------------------------------------
    def _purge_expired_leases(self) -> None:
        now = self._time()
        expired = [oid for oid, l in self._leases.items() if l["expires_at"] <= now]
        for oid in expired:
            del self._leases[oid]

    def acquire_lease(self, object_id: str, job_id: str, owner: str = "worker") -> bool:
        """Grants the lease unless another job holds an unexpired one (re-entrant per job)."""
        with self._lock:
            self._purge_expired_leases()
            current = self._leases.get(object_id)
            if current is not None and current["job_id"] != job_id:
                return False
            self._leases[object_id] = {
                "job_id": job_id,
                "owner": owner,
                "expires_at": self._time() + self.ttl_seconds,
            }
            return True

    def release_lease(self, object_id: str, job_id: str) -> bool:
        with self._lock:
            current = self._leases.get(object_id)
            if current is None or current["job_id"] != job_id:
                return False
            del self._leases[object_id]
            return True

    def lease_holder(self, object_id: str) -> Optional[str]:
        with self._lock:
            self._purge_expired_leases()
            current = self._leases.get(object_id)
            return current["job_id"] if current else None

    def active_leases(self) -> int:
        with self._lock:
            self._purge_expired_leases()
            return len(self._leases)

    def clear_leases(self) -> None:
        with self._lock:
            self._leases.clear()

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            return {
                "ttl_seconds": self.ttl_seconds,
                "hits": self.hits,
                "misses": self.misses,
                "hit_rate": self.hit_rate,
                "cached_nodes": len(self._node_states),
                "active_leases": self.active_leases(),
            }

    def reset_counters(self) -> None:
        with self._lock:
            self.hits = 0
            self.misses = 0


# ---------------------------------------------------------------------------
# L2: bounded migration buffer pool
# ---------------------------------------------------------------------------

class BufferPoolExhausted(RuntimeError):
    """Raised by the non-blocking path when every chunk slot is in use."""


class MigrationBufferPool:
    """asyncio.Semaphore-backed pool of fixed-size chunk slots.

    max_slots * chunk_size_bytes is the RAM ceiling for in-flight migration
    chunks (default 16 x 1 MiB = 16 MiB).

    - `await acquire()` blocks (backpressure) until a slot is free.
    - `try_acquire()` / `acquire_nowait()` are non-blocking variants for the
      synchronous job code that runs on the worker's event-loop thread.
    - `release()` must be called exactly once per successful acquire
      (use try/finally).
    """

    def __init__(self, max_slots: int = 16, chunk_size_bytes: int = MIB) -> None:
        if max_slots < 1:
            raise ValueError("max_slots must be >= 1")
        self.max_slots = max_slots
        self.chunk_size_bytes = chunk_size_bytes
        self._sem = asyncio.Semaphore(max_slots)
        self._lock = threading.Lock()
        self._in_use = 0
        self.peak_in_use = 0
        self.total_acquired = 0
        self.backpressure_events = 0

    def _on_acquired(self) -> None:
        with self._lock:
            self._in_use += 1
            self.total_acquired += 1
            self.peak_in_use = max(self.peak_in_use, self._in_use)

    async def acquire(self) -> None:
        if self._sem.locked():
            with self._lock:
                self.backpressure_events += 1
        await self._sem.acquire()
        self._on_acquired()

    def try_acquire(self) -> bool:
        """Non-blocking acquire. Returns False (and counts backpressure) if full."""
        if self._sem.locked():
            with self._lock:
                self.backpressure_events += 1
            return False
        # When the semaphore is not locked, Semaphore.acquire() completes
        # without suspending, so it can be driven synchronously.
        coro = self._sem.acquire()
        try:
            coro.send(None)
        except StopIteration:
            self._on_acquired()
            return True
        coro.close()  # pragma: no cover - defensive; unreachable when not locked
        return False

    def acquire_nowait(self) -> None:
        if not self.try_acquire():
            raise BufferPoolExhausted(
                f"Migration buffer pool exhausted ({self.max_slots} x "
                f"{self.chunk_size_bytes} B slots in use)"
            )

    async def wait_for_capacity(self) -> None:
        """Awaits until at least one slot is free, then returns it immediately."""
        await self.acquire()
        self.release()

    def release(self) -> None:
        with self._lock:
            if self._in_use <= 0:
                raise ValueError("release() called more times than acquire()")
            self._in_use -= 1
        self._sem.release()

    @property
    def in_use(self) -> int:
        return self._in_use

    def stats(self) -> Dict[str, Any]:
        with self._lock:
            in_use = self._in_use
            ceiling = self.max_slots * self.chunk_size_bytes
            allocated = in_use * self.chunk_size_bytes
            return {
                "max_slots": self.max_slots,
                "chunk_size_bytes": self.chunk_size_bytes,
                "slots_in_use": in_use,
                "slots_free": self.max_slots - in_use,
                "allocated_bytes": allocated,
                "ceiling_bytes": ceiling,
                "allocated_mib": round(allocated / MIB, 3),
                "ceiling_mib": round(ceiling / MIB, 3),
                "utilization": round(in_use / self.max_slots, 4),
                "peak_slots_in_use": self.peak_in_use,
                "total_acquired": self.total_acquired,
                "backpressure_events": self.backpressure_events,
            }


# ---------------------------------------------------------------------------
# Facade
# ---------------------------------------------------------------------------

class MemoryArchitectureManager:
    """Groups the L1/L2 tiers and reports their telemetry."""

    def __init__(
        self,
        node_ids: Iterable[str] = DEFAULT_NODE_IDS,
        ring_maxlen: int = 10,
        ttl_seconds: float = 30.0,
        max_slots: int = 16,
        chunk_size_bytes: int = MIB,
    ) -> None:
        self.ring_buffer = NodeTelemetryRingBuffer(node_ids=node_ids, maxlen=ring_maxlen)
        self.state_cache = ControllerStateCache(ttl_seconds=ttl_seconds)
        self.buffer_pool = MigrationBufferPool(max_slots=max_slots, chunk_size_bytes=chunk_size_bytes)

    def record_telemetry(
        self,
        node_id: str,
        timestamp: str,
        latency_ms: Optional[float],
        error_rate: Optional[float],
        risk_score: Optional[float],
        status: Optional[str] = None,
    ) -> None:
        """Pushes a sample into the L1 ring buffer and (optionally) the L1 state cache."""
        self.ring_buffer.push(node_id, timestamp, latency_ms, error_rate, risk_score)
        if status is not None:
            self.state_cache.set_node_state(node_id, status, risk_score)

    def on_new_durable_store(self) -> None:
        """A new L3 handle was opened: L1 node states/leases must start cold."""
        self.state_cache.clear_node_states()
        self.state_cache.clear_leases()

    def telemetry_summary(self) -> Dict[str, Any]:
        return {
            "tiers": {
                "L1": "Hot runtime cache (node state TTL cache, leases, telemetry ring buffers)",
                "L2": "Bounded migration transfer buffer pool",
                "L3": "SQLite durable metadata store (WAL)",
                "L4": "MinIO S3 object storage",
            },
            "l1_cache": self.state_cache.stats(),
            "l1_ring_buffers": self.ring_buffer.snapshot_all(),
            "l2_buffer_pool": self.buffer_pool.stats(),
        }


memory_manager = MemoryArchitectureManager()

