from __future__ import annotations

import hashlib
import io
import os
from pathlib import Path
import shutil
import time
from typing import TYPE_CHECKING, BinaryIO, Dict, Iterator, List, Optional, Set
import boto3
from botocore.config import Config
from botocore.exceptions import ClientError
from pydantic import BaseModel, Field

from app.config import NodeConfig

if TYPE_CHECKING:  # pragma: no cover
    from app.memory_manager import MigrationBufferPool

CHUNK_SIZE = 1024 * 1024  # 1 MiB
HOST_DISK_RESERVE_BYTES = 128 * 1024 * 1024  # local backend leaves this much of the real disk free


class NodeReachability(BaseModel):
    node_id: str
    endpoint_url: str
    reachable: bool
    fenced: bool = False
    latency_ms: Optional[float] = None
    error: Optional[str] = None
    virtual_capacity_bytes: int = 0
    free_bytes: int = 0
    status: str = "healthy"
    risk_score: float = 0.0
    error_rate: Optional[float] = None  # latest telemetry sample


class StorageAdapter:
    """S3 storage adapter wrapping boto3 clients for multi-node storage.

    Provides per-node connectivity checks, bucket management, object storage,
    and a software fencing switch required for fault injection experiments per PRD Section 7.1.
    """

    def __init__(self, node_configs: List[NodeConfig], connect_timeout: float = 2.0):
        self._configs: Dict[str, NodeConfig] = {n.id: n for n in node_configs}
        self._clients: Dict[str, any] = {}
        self._fenced_nodes: Set[str] = set()
        self._unreachable_nodes: Set[str] = set()
        self._errors: Dict[str, str] = {}
        self._connect_timeout = connect_timeout
        # Injected damage per node: {"latency_ms": float, "error_rate": float}. Read by the
        # health monitor (telemetry) and the transfer engine (slow / lossy reads).
        self.faults: Dict[str, Dict[str, float]] = {}
        # Last network probe per node (written by check_node_connectivity, i.e. the health monitor)
        self._last_probe: Dict[str, NodeReachability] = {}

        for node in node_configs:
            self._init_client(node)

    @property
    def node_ids(self) -> List[str]:
        return list(self._configs)

    def set_node_reachability(self, node_id: str, reachable: bool, error: Optional[str] = None) -> None:
        """Simulates a crash (reachable=False) or a reboot (reachable=True) of a node."""
        if reachable:
            self._unreachable_nodes.discard(node_id)
            self._errors.pop(node_id, None)
        else:
            self._unreachable_nodes.add(node_id)
            if error:
                self._errors[node_id] = error

    def _init_client(self, node: NodeConfig) -> None:
        client_config = Config(
            connect_timeout=self._connect_timeout,
            read_timeout=self._connect_timeout,
            retries={"max_attempts": 1},
        )
        self._clients[node.id] = boto3.client(
            "s3",
            endpoint_url=node.endpoint_url,
            aws_access_key_id=node.access_key,
            aws_secret_access_key=node.secret_key,
            region_name=node.region,
            config=client_config,
        )

    def fence_node(self, node_id: str) -> None:
        """Fences a node to simulate hard failure or network isolation."""
        if node_id not in self._configs:
            raise KeyError(f"Unknown node ID: {node_id}")
        self._fenced_nodes.add(node_id)

    def unfence_node(self, node_id: str) -> None:
        """Removes fencing from a node."""
        self._fenced_nodes.discard(node_id)

    def is_fenced(self, node_id: str) -> bool:
        return node_id in self._fenced_nodes

    def get_client(self, node_id: str) -> any:
        """Returns the boto3 client for a node if not fenced."""
        if node_id not in self._configs:
            raise KeyError(f"Unknown node ID: {node_id}")
        if self.is_fenced(node_id):
            raise ConnectionError(f"Node '{node_id}' is fenced (simulated failure).")
        if node_id in self._unreachable_nodes:
            raise ConnectionError(f"Node '{node_id}' is unreachable (simulated crash).")
        return self._clients[node_id]

    def check_node_connectivity(self, node_id: str) -> NodeReachability:
        """Live per-node probe; remembers network results for cached_reachability."""
        result = self._probe_node(node_id)
        if not self.is_fenced(node_id) and node_id not in self._unreachable_nodes:
            self._last_probe[node_id] = result
        return result

    def cached_reachability(self, node_id: str) -> NodeReachability:
        """The monitor's last probe, so request handlers never wait on a dead node (a stopped
        container takes seconds to fail DNS). Software fence / crash flags still apply instantly."""
        hit = getattr(self, "_last_probe", {}).get(node_id)
        if hit is None or self.is_fenced(node_id) or node_id in self._unreachable_nodes:
            return self.check_node_connectivity(node_id)
        return hit

    def _probe_node(self, node_id: str) -> NodeReachability:
        """Performs a per-node reachability check using S3 list_buckets."""
        if node_id not in self._configs:
            return NodeReachability(
                node_id=node_id,
                endpoint_url="unknown",
                reachable=False,
                error=f"Unknown node ID: {node_id}",
            )

        node = self._configs[node_id]
        if self.is_fenced(node_id):
            return NodeReachability(
                node_id=node.id,
                endpoint_url=node.endpoint_url,
                reachable=False,
                fenced=True,
                error="Node is fenced (simulated failure)",
                virtual_capacity_bytes=node.virtual_capacity_bytes,
                free_bytes=node.virtual_capacity_bytes,
                status="fenced",
                risk_score=1.0,
            )

        if node_id in self._unreachable_nodes:
            return NodeReachability(
                node_id=node.id,
                endpoint_url=node.endpoint_url,
                reachable=False,
                error=self._errors.get(node_id, "Connection refused (simulated crash)"),
                virtual_capacity_bytes=node.virtual_capacity_bytes,
                free_bytes=node.virtual_capacity_bytes,
                status="failed",
                risk_score=1.0,
            )

        client = self._clients[node.id]
        t0 = time.perf_counter()
        try:
            client.list_buckets()
            elapsed_ms = (time.perf_counter() - t0) * 1000.0
            return NodeReachability(
                node_id=node.id,
                endpoint_url=node.endpoint_url,
                reachable=True,
                fenced=False,
                latency_ms=round(elapsed_ms, 2),
                error=None,
                virtual_capacity_bytes=node.virtual_capacity_bytes,
                free_bytes=node.virtual_capacity_bytes,
                status="healthy",
                risk_score=0.0,
            )
        except Exception as exc:
            return NodeReachability(
                node_id=node.id,
                endpoint_url=node.endpoint_url,
                reachable=False,
                fenced=False,
                latency_ms=None,
                error=str(exc),
                virtual_capacity_bytes=node.virtual_capacity_bytes,
                free_bytes=node.virtual_capacity_bytes,
                status="failed",
                risk_score=1.0,
            )

    def check_all_nodes(self, cached: bool = False) -> List[NodeReachability]:
        """Checks reachability for all registered storage nodes (cached=True: monitor's last probe)."""
        probe = self.cached_reachability if cached else self.check_node_connectivity
        return [probe(node_id) for node_id in self._configs]

    def ensure_bucket(self, node_id: str, bucket: str = "objects") -> None:
        """Ensures the destination S3 bucket exists on the node."""
        client = self.get_client(node_id)
        try:
            client.head_bucket(Bucket=bucket)
        except Exception:
            try:
                client.create_bucket(Bucket=bucket)
            except Exception:
                pass

    def put_object(self, node_id: str, key: str, data: bytes, bucket: str = "objects") -> None:
        """Stores object bytes under key on the specified node."""
        self.ensure_bucket(node_id, bucket=bucket)
        client = self.get_client(node_id)
        client.put_object(Bucket=bucket, Key=key, Body=data)

    def _open(self, node_id: str, key: str, bucket: str) -> Dict:
        """GetObject, raising KeyError for a missing object like the other backends do."""
        try:
            return self.get_client(node_id).get_object(Bucket=bucket, Key=key)
        except ClientError as exc:
            if exc.response.get("Error", {}).get("Code") in ("NoSuchKey", "NoSuchBucket", "404"):
                raise KeyError(key) from exc
            raise

    def get_object(self, node_id: str, key: str, bucket: str = "objects") -> bytes:
        """Fetches object bytes under key from the specified node."""
        return self._open(node_id, key, bucket)["Body"].read()

    def delete_object(self, node_id: str, key: str, bucket: str = "objects") -> None:
        """Deletes an object under key from the specified node."""
        client = self.get_client(node_id)
        client.delete_object(Bucket=bucket, Key=key)

    def stream_sha256(self, node_id: str, key: str, bucket: str = "objects") -> str:
        """Returns the SHA-256 hex digest of an object by streaming in 1 MiB chunks.

        Never loads the whole object into memory. Raises if the node is unavailable.
        """
        body = self._open(node_id, key, bucket)["Body"]
        h = hashlib.sha256()
        while True:
            chunk = body.read(CHUNK_SIZE)
            if not chunk:
                break
            h.update(chunk)
        return h.hexdigest()

    def copy_object(
        self,
        source_node_id: str,
        target_node_id: str,
        key: str,
        bucket: str = "objects",
        buffer_pool: Optional["MigrationBufferPool"] = None,
    ) -> int:
        """Copies key from source_node to target_node through the framed transfer engine.

        Returns bytes_copied. Respects fencing on both nodes.
        The source is never modified or deleted.
        If the target already holds the key it is overwritten.
        Memory stays bounded (window x chunk) instead of buffering the whole object.
        If buffer_pool is given, every chunk in flight holds one L2 slot
        (BufferPoolExhausted when none is free).
        """
        from app.services.transfer import transfer_object  # local import: transfer is adapter-agnostic

        self.get_client(source_node_id)  # raises if fenced/unknown
        self.get_client(target_node_id)
        return transfer_object(self, source_node_id, target_node_id, key, buffer_pool=buffer_pool).bytes_raw

    # ------------------------------------------------------------------
    # Streaming primitives used by the transfer engine
    # ------------------------------------------------------------------
    def iter_chunks(self, node_id: str, key: str, chunk_size: int = CHUNK_SIZE, bucket: str = "objects") -> Iterator[bytes]:
        """Yields the object in chunk_size pieces without loading it whole."""
        body = self._open(node_id, key, bucket)["Body"]
        while True:
            chunk = body.read(chunk_size)
            if not chunk:
                return
            yield chunk

    def put_stream(self, node_id: str, key: str, fileobj: BinaryIO, bucket: str = "objects") -> None:
        """Commits a fully received, verified object in one step (S3 PUT is atomic per key)."""
        self.ensure_bucket(node_id, bucket=bucket)
        self.get_client(node_id).put_object(Bucket=bucket, Key=key, Body=fileobj)

    def corrupt_object(self, node_id: str, key: str, bucket: str = "objects") -> None:
        """Damage injection: flips bytes in the middle of the stored object (silent bit rot)."""
        data = bytearray(self.get_object(node_id, key, bucket=bucket))
        if not data:
            return
        mid = len(data) // 2
        for i in range(mid, min(mid + 64, len(data))):
            data[i] ^= 0xFF
        self.put_object(node_id, key, bytes(data), bucket=bucket)

    def wipe_node(self, node_id: str, bucket: str = "objects") -> int:
        """Re-image: deletes every object on the node. Returns the number deleted."""
        self.ensure_bucket(node_id, bucket=bucket)
        client = self.get_client(node_id)
        deleted = 0
        for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket):
            for item in page.get("Contents", []):
                client.delete_object(Bucket=bucket, Key=item["Key"])
                deleted += 1
        return deleted


class InMemoryStorageAdapter(StorageAdapter):
    """In-memory storage adapter for unit testing without Docker or external S3 services."""

    def __init__(self, node_configs: List[NodeConfig]):
        self._configs: Dict[str, NodeConfig] = {n.id: n for n in node_configs}
        self._clients: Dict[str, any] = {}
        self._fenced_nodes: Set[str] = set()
        self._unreachable_nodes: Set[str] = set()
        self._storage: Dict[str, Dict[str, bytes]] = {n.id: {} for n in node_configs}
        self._latencies: Dict[str, float] = {n.id: 1.0 for n in node_configs}
        self._errors: Dict[str, str] = {}
        self._connect_timeout = 2.0
        self.faults: Dict[str, Dict[str, float]] = {}
        # Test hook: fail after this many bytes when writing to the keyed node
        self._fail_after_bytes: Dict[str, int] = {}

    def set_fail_after_bytes(self, node_id: str, after_bytes: int) -> None:
        """Test hook: cause writes to node_id to fail after after_bytes bytes copied."""
        self._fail_after_bytes[node_id] = after_bytes

    def clear_fail_after_bytes(self, node_id: str) -> None:
        self._fail_after_bytes.pop(node_id, None)

    def _check_available(self, node_id: str) -> None:
        """Raises ConnectionError if node is fenced or unreachable."""
        if node_id not in self._configs:
            raise KeyError(f"Unknown node ID: {node_id}")
        if self.is_fenced(node_id):
            raise ConnectionError(f"Node '{node_id}' is fenced (simulated failure)")
        if node_id in self._unreachable_nodes:
            raise ConnectionError(
                f"Node '{node_id}' is unreachable: {self._errors.get(node_id, 'Connection refused')}"
            )

    def check_node_connectivity(self, node_id: str) -> NodeReachability:
        if node_id not in self._configs:
            return NodeReachability(
                node_id=node_id,
                endpoint_url="unknown",
                reachable=False,
                error=f"Unknown node ID: {node_id}",
            )
        node = self._configs[node_id]
        if self.is_fenced(node_id):
            return NodeReachability(
                node_id=node.id,
                endpoint_url=node.endpoint_url,
                reachable=False,
                fenced=True,
                error="Node is fenced (simulated failure)",
                virtual_capacity_bytes=node.virtual_capacity_bytes,
                free_bytes=node.virtual_capacity_bytes,
                status="fenced",
                risk_score=1.0,
            )
        if node_id in self._unreachable_nodes:
            return NodeReachability(
                node_id=node.id,
                endpoint_url=node.endpoint_url,
                reachable=False,
                fenced=False,
                error=self._errors.get(node_id, "Connection refused"),
                virtual_capacity_bytes=node.virtual_capacity_bytes,
                free_bytes=node.virtual_capacity_bytes,
                status="failed",
                risk_score=1.0,
            )
        return NodeReachability(
            node_id=node.id,
            endpoint_url=node.endpoint_url,
            reachable=True,
            fenced=False,
            latency_ms=self._latencies.get(node_id, 1.0),
            error=None,
            virtual_capacity_bytes=node.virtual_capacity_bytes,
            free_bytes=node.virtual_capacity_bytes,
            status="healthy",
            risk_score=0.0,
        )

    def put_object(self, node_id: str, key: str, data: bytes, bucket: str = "objects") -> None:
        self._check_available(node_id)
        if node_id not in self._storage:
            self._storage[node_id] = {}
        self._storage[node_id][key] = data

    def get_object(self, node_id: str, key: str, bucket: str = "objects") -> bytes:
        self._check_available(node_id)
        if node_id not in self._storage or key not in self._storage[node_id]:
            raise KeyError(f"Object '{key}' not found on node '{node_id}'")
        return self._storage[node_id][key]

    def delete_object(self, node_id: str, key: str, bucket: str = "objects") -> None:
        self._check_available(node_id)
        if node_id in self._storage:
            self._storage[node_id].pop(key, None)

    def stream_sha256(self, node_id: str, key: str, bucket: str = "objects") -> str:
        """Streams the object in 1 MiB chunks and returns its SHA-256 hex digest."""
        self._check_available(node_id)
        data = self.get_object(node_id, key, bucket=bucket)
        h = hashlib.sha256()
        stream = io.BytesIO(data)
        while True:
            chunk = stream.read(CHUNK_SIZE)
            if not chunk:
                break
            h.update(chunk)
        return h.hexdigest()

    def copy_object(
        self,
        source_node_id: str,
        target_node_id: str,
        key: str,
        bucket: str = "objects",
        buffer_pool: Optional["MigrationBufferPool"] = None,
    ) -> int:
        """Copies key from source to target in 1 MiB chunks. Returns bytes_copied.

        Raises if either node is fenced or unreachable. Source is never modified.
        If fail_after_bytes is set on the target, raises mid-copy without committing.
        If buffer_pool is given, each chunk holds one L2 slot while in flight.
        """
        self._check_available(source_node_id)
        self._check_available(target_node_id)

        source_data = self.get_object(source_node_id, key, bucket=bucket)

        fail_at = self._fail_after_bytes.get(target_node_id)
        stream = io.BytesIO(source_data)
        chunks = []
        bytes_copied = 0

        while True:
            if buffer_pool is not None:
                buffer_pool.acquire_nowait()
            try:
                chunk = stream.read(CHUNK_SIZE)
                if not chunk:
                    break
                if fail_at is not None and bytes_copied + len(chunk) > fail_at:
                    # Simulate mid-copy failure — do NOT commit anything to target
                    raise ConnectionError(
                        f"Node '{target_node_id}' failed after {fail_at} bytes (test hook)"
                    )
                chunks.append(chunk)
                bytes_copied += len(chunk)
            finally:
                if buffer_pool is not None:
                    buffer_pool.release()

        # Only commit once all chunks are collected successfully
        if target_node_id not in self._storage:
            self._storage[target_node_id] = {}
        self._storage[target_node_id][key] = b"".join(chunks)
        return bytes_copied

    def iter_chunks(self, node_id: str, key: str, chunk_size: int = CHUNK_SIZE, bucket: str = "objects") -> Iterator[bytes]:
        data = self.get_object(node_id, key, bucket=bucket)
        for i in range(0, len(data), chunk_size):
            yield data[i:i + chunk_size]

    def put_stream(self, node_id: str, key: str, fileobj: BinaryIO, bucket: str = "objects") -> None:
        """Reads the spooled object and commits it; honours the fail-after-bytes test hook."""
        self._check_available(node_id)
        fail_at = self._fail_after_bytes.get(node_id)
        parts, total = [], 0
        while True:
            chunk = fileobj.read(CHUNK_SIZE)
            if not chunk:
                break
            if fail_at is not None and total + len(chunk) > fail_at:
                raise ConnectionError(f"Node '{node_id}' failed after {fail_at} bytes (test hook)")
            parts.append(chunk)
            total += len(chunk)
        self.put_object(node_id, key, b"".join(parts), bucket=bucket)

    def wipe_node(self, node_id: str, bucket: str = "objects") -> int:
        self._check_available(node_id)
        deleted = len(self._storage.get(node_id, {}))
        self._storage[node_id] = {}
        return deleted


class LocalDiskStorageAdapter(InMemoryStorageAdapter):
    """Each node is a real folder: <root>/<node_id>/<key>.

    Gives a 15-node cluster on one laptop without 15 containers. Bytes really move
    between folders, corruption really flips bytes on disk, and writes are atomic
    (temp file + fsync + rename) so a crash mid-copy never leaves a half object.
    Crash / fence / fault state lives in memory (inherited) and resets on restart.
    """

    def __init__(self, node_configs: List[NodeConfig], root: str | Path):
        super().__init__(node_configs)
        self._root = Path(root)
        self._storage = {}  # unused: bytes live on disk
        for n in node_configs:
            (self._root / n.id).mkdir(parents=True, exist_ok=True)

    def _path(self, node_id: str, key: str) -> Path:
        if "/" in key or "\\" in key or ".." in key:
            raise ValueError(f"Illegal object key: {key!r}")
        return self._root / node_id / key

    def node_path(self, node_id: str) -> Path:
        return self._root / node_id

    def put_object(self, node_id: str, key: str, data: bytes, bucket: str = "objects") -> None:
        self.put_stream(node_id, key, io.BytesIO(data), bucket=bucket)

    def get_object(self, node_id: str, key: str, bucket: str = "objects") -> bytes:
        self._check_available(node_id)
        try:
            return self._path(node_id, key).read_bytes()
        except FileNotFoundError:
            raise KeyError(f"Object '{key}' not found on node '{node_id}'")

    def delete_object(self, node_id: str, key: str, bucket: str = "objects") -> None:
        self._check_available(node_id)
        self._path(node_id, key).unlink(missing_ok=True)

    def iter_chunks(self, node_id: str, key: str, chunk_size: int = CHUNK_SIZE, bucket: str = "objects") -> Iterator[bytes]:
        self._check_available(node_id)
        try:
            f = open(self._path(node_id, key), "rb")
        except FileNotFoundError:
            raise KeyError(f"Object '{key}' not found on node '{node_id}'")
        with f:
            while chunk := f.read(chunk_size):
                yield chunk

    def stream_sha256(self, node_id: str, key: str, bucket: str = "objects") -> str:
        h = hashlib.sha256()
        for chunk in self.iter_chunks(node_id, key, CHUNK_SIZE):
            h.update(chunk)
        return h.hexdigest()

    def put_stream(self, node_id: str, key: str, fileobj: BinaryIO, bucket: str = "objects") -> None:
        self._check_available(node_id)
        size = fileobj.seek(0, os.SEEK_END)
        fileobj.seek(0)
        # Virtual quotas are a simulation; the host disk is real. Never fill it.
        if shutil.disk_usage(self._root).free - size < HOST_DISK_RESERVE_BYTES:
            raise OSError(28, f"host disk nearly full: refusing write to keep {HOST_DISK_RESERVE_BYTES >> 20} MiB free")
        fail_at = self._fail_after_bytes.get(node_id)
        final = self._path(node_id, key)
        final.parent.mkdir(parents=True, exist_ok=True)
        tmp = final.with_name(final.name + ".part")
        total = 0
        try:
            with open(tmp, "wb") as out:
                while chunk := fileobj.read(CHUNK_SIZE):
                    if fail_at is not None and total + len(chunk) > fail_at:
                        raise ConnectionError(f"Node '{node_id}' failed after {fail_at} bytes (test hook)")
                    out.write(chunk)
                    total += len(chunk)
                out.flush()
                os.fsync(out.fileno())
            os.replace(tmp, final)  # atomic commit: readers see old or new, never partial
        finally:
            tmp.unlink(missing_ok=True)

    def copy_object(self, source_node_id: str, target_node_id: str, key: str, bucket: str = "objects",
                    buffer_pool: Optional["MigrationBufferPool"] = None) -> int:
        from app.services.transfer import transfer_object

        self._check_available(source_node_id)
        self._check_available(target_node_id)
        return transfer_object(self, source_node_id, target_node_id, key, buffer_pool=buffer_pool).bytes_raw

    def corrupt_object(self, node_id: str, key: str, bucket: str = "objects") -> None:
        """Flips bytes in place on disk, bypassing the atomic write path - like real bit rot."""
        self._check_available(node_id)
        path = self._path(node_id, key)
        size = path.stat().st_size
        if size == 0:
            return
        with open(path, "r+b") as f:
            f.seek(size // 2)
            block = f.read(64)
            f.seek(size // 2)
            f.write(bytes(b ^ 0xFF for b in block))

    def wipe_node(self, node_id: str, bucket: str = "objects") -> int:
        self._check_available(node_id)
        folder = self.node_path(node_id)
        deleted = sum(1 for p in folder.iterdir() if p.is_file()) if folder.exists() else 0
        shutil.rmtree(folder, ignore_errors=True)
        folder.mkdir(parents=True, exist_ok=True)
        return deleted

    def stored_bytes(self, node_id: str) -> int:
        folder = self.node_path(node_id)
        return sum(p.stat().st_size for p in folder.iterdir() if p.is_file()) if folder.exists() else 0


def make_storage_adapter(cfg) -> StorageAdapter:
    """Builds the adapter selected by cfg.storage.backend."""
    backend = cfg.storage.backend
    if backend == "local":
        return LocalDiskStorageAdapter(cfg.nodes, cfg.storage.local_root)
    if backend == "memory":
        return InMemoryStorageAdapter(cfg.nodes)
    if backend == "s3":
        return StorageAdapter(cfg.nodes)
    raise ValueError(f"Unknown storage backend '{backend}' (use local, s3 or memory)")
