"""Inter-node transfer engine.

Answers four design questions in code:

1. Intermediate form - an object never travels as one blob. It is cut into
   fixed-size chunks and every chunk becomes a self-describing *frame*:

       +-------+-----+-------+-----+-------+---------+-------------+------------------+---------+
       | magic | ver | flags | seq | total | raw_len | payload_len | sha256(raw) 32 B | payload |
       | SHSF  | 1 B | 1 B   | 4 B | 4 B   | 4 B     | 4 B         |                  |  ...    |
       +-------+-----+-------+-----+-------+---------+-------------+------------------+---------+
       54-byte big-endian header. flags bit0 = payload is zlib-compressed (only set
       when compression actually shrinks the chunk; random/media data is sent raw).

   The receiver checks magic, version, lengths, sequence order and the per-chunk
   SHA-256, decompresses, appends to a spool, and only after the whole-object
   SHA-256 matches the metadata does it commit the object to the target node.

2. Memory management - a sender thread reads + encodes, a receiver thread
   decodes + writes, joined by a bounded queue of `window_chunks` frames. When the
   receiver (network) is slower, the queue fills and the sender blocks: classic
   backpressure, so RAM in flight is <= window x (chunk + header) no matter how big
   the file is. The receiver writes into a SpooledTemporaryFile that stays in RAM up
   to `spool_max_bytes` and spills to disk beyond that.

3. Transfer rate - each pair of nodes is joined by a modeled link (intra-rack or
   inter-rack bandwidth). In realtime mode the receiver paces itself against the
   wall clock to that bandwidth, so the measured rate is real elapsed time.
   A damaged source node adds per-chunk read latency and loses frames at its error
   rate; a lost frame is retransmitted (counted and paid for in wire time).

4. Transfer latency - TTFB = time until the first verified chunk is at the
   receiver (link latency + first chunk's wire time); total duration = TTFB + the
   remaining chunks' wire time.
"""
from __future__ import annotations

from collections import deque
from dataclasses import asdict, dataclass, field
import hashlib
import math
import queue
import random
import struct
import tempfile
import threading
import time
from typing import Any, Deque, Dict, List, Optional
import uuid
import zlib

from app.config import TransferConfig

MAGIC = b"SHSF"  # Self-Healing Storage Frame
VERSION = 1
FLAG_ZLIB = 0x01
HEADER = struct.Struct(">4sBBIIII32s")
HEADER_SIZE = HEADER.size  # 54


class FrameError(Exception):
    """A frame failed structural or per-chunk integrity checks."""


class ChecksumMismatch(Exception):
    """The reassembled object does not match the SHA-256 recorded in metadata."""


# ---------------------------------------------------------------------------
# Frame codec
# ---------------------------------------------------------------------------

def encode_frame(seq: int, total: int, raw: bytes, compress: bool = True) -> bytes:
    payload, flags = raw, 0
    if compress and raw:
        packed = zlib.compress(raw, 1)  # level 1: fast; storage links are the bottleneck, not CPU
        if len(packed) < len(raw):
            payload, flags = packed, FLAG_ZLIB
    header = HEADER.pack(MAGIC, VERSION, flags, seq, total, len(raw), len(payload), hashlib.sha256(raw).digest())
    return header + payload


def decode_frame(frame: bytes) -> tuple[int, int, bytes]:
    """Returns (seq, total, raw). Raises FrameError on any inconsistency."""
    if len(frame) < HEADER_SIZE:
        raise FrameError("frame shorter than header")
    magic, version, flags, seq, total, raw_len, payload_len, digest = HEADER.unpack_from(frame)
    if magic != MAGIC or version != VERSION:
        raise FrameError(f"bad magic/version {magic!r}/{version}")
    payload = frame[HEADER_SIZE:]
    if len(payload) != payload_len:
        raise FrameError(f"payload length {len(payload)} != header {payload_len}")
    try:
        raw = zlib.decompress(payload) if flags & FLAG_ZLIB else payload
    except zlib.error as exc:
        raise FrameError(f"chunk {seq}: decompression failed: {exc}")
    if len(raw) != raw_len or hashlib.sha256(raw).digest() != digest:
        raise FrameError(f"chunk {seq}: per-chunk checksum mismatch")
    return seq, total, raw


def describe_frame(frame: bytes) -> Dict[str, Any]:
    """Human-readable view of one frame (dashboard 'frame inspector')."""
    magic, version, flags, seq, total, raw_len, payload_len, digest = HEADER.unpack_from(frame)
    return {
        "magic": magic.decode("ascii", "replace"),
        "version": version,
        "flags": flags,
        "compressed": bool(flags & FLAG_ZLIB),
        "seq": seq,
        "total_chunks": total,
        "raw_len": raw_len,
        "payload_len": payload_len,
        "frame_len": len(frame),
        "chunk_sha256": digest.hex(),
        "header_hex": frame[:HEADER_SIZE].hex(" "),
        "payload_preview_hex": frame[HEADER_SIZE:HEADER_SIZE + 48].hex(" "),
        "compression_ratio": round(raw_len / payload_len, 3) if payload_len else None,
    }


# ---------------------------------------------------------------------------
# Link model
# ---------------------------------------------------------------------------

@dataclass
class Link:
    bandwidth_bps: float
    latency_ms: float
    kind: str  # "intra-rack" | "inter-rack" | "flat"


def link_between(tcfg: TransferConfig, fallback_bps: float, src_rack: Optional[str], dst_rack: Optional[str]) -> Link:
    if tcfg.intra_rack_bandwidth_bps is None or tcfg.inter_rack_bandwidth_bps is None:
        return Link(float(fallback_bps), 0.0, "flat")
    if src_rack is not None and src_rack == dst_rack:
        return Link(float(tcfg.intra_rack_bandwidth_bps), tcfg.intra_rack_latency_ms, "intra-rack")
    return Link(float(tcfg.inter_rack_bandwidth_bps), tcfg.inter_rack_latency_ms, "inter-rack")


def estimate_seconds(size_bytes: int, link: Link, chunk_size: int, src_fault_latency_ms: float = 0.0) -> float:
    """Planner estimate: latency + (payload + headers) / bandwidth + per-chunk read delay.

    Assumes no compression (worst case), so real transfers of text-like data are faster.
    """
    chunks = max(1, math.ceil(size_bytes / chunk_size))
    wire = size_bytes + chunks * HEADER_SIZE
    return link.latency_ms / 1000 + wire / link.bandwidth_bps + chunks * src_fault_latency_ms / 1000


# ---------------------------------------------------------------------------
# Live registry (read by GET /transfers/live)
# ---------------------------------------------------------------------------

_lock = threading.Lock()
LIVE: Dict[str, Dict[str, Any]] = {}
RECENT: Deque[Dict[str, Any]] = deque(maxlen=200)


def live_snapshot() -> Dict[str, List[Dict[str, Any]]]:
    with _lock:
        return {"active": [dict(v) for v in LIVE.values()], "recent": list(RECENT)[::-1]}


def clear_registry() -> None:
    with _lock:
        LIVE.clear()
        RECENT.clear()


@dataclass
class TransferStats:
    transfer_id: str
    key: str
    source: str
    target: str
    link_kind: str
    link_bandwidth_bps: float
    link_latency_ms: float
    bytes_raw: int = 0
    wire_bytes: int = 0
    chunks: int = 0
    retransmits: int = 0
    ttfb_ms: float = 0.0
    duration_s: float = 0.0          # wall clock
    modeled_duration_s: float = 0.0  # link model (== wall clock in realtime mode, +- scheduling)
    throughput_bps: float = 0.0
    compression_ratio: float = 1.0
    peak_buffer_bytes: int = 0
    spilled_to_disk: bool = False
    sha256: str = ""
    extra: Dict[str, Any] = field(default_factory=dict)


# ---------------------------------------------------------------------------
# Engine
# ---------------------------------------------------------------------------

_END = object()


def transfer_object(
    adapter: Any,
    source: str,
    target: str,
    key: str,
    *,
    expected_sha256: Optional[str] = None,
    size_hint: Optional[int] = None,
    link: Optional[Link] = None,
    tcfg: Optional[TransferConfig] = None,
    label: Optional[Dict[str, Any]] = None,
    buffer_pool: Any = None,
) -> TransferStats:
    """Streams `key` from source to target node as verified frames; commits atomically.

    With `buffer_pool` (the L2 MigrationBufferPool) every chunk in flight holds one
    slot from read until it is spooled, so all migrations together stay under its RAM cap.

    Raises ChecksumMismatch / FrameError / adapter errors. Nothing is committed on the
    target unless every frame and the whole-object SHA-256 verify.
    """
    tcfg = tcfg or TransferConfig()
    link = link or Link(float("inf"), 0.0, "flat")
    chunk_size = tcfg.chunk_size_bytes
    total = math.ceil(size_hint / chunk_size) if size_hint else 0
    fault = getattr(adapter, "faults", {}).get(source, {})
    read_delay_s = float(fault.get("latency_ms", 0.0)) / 1000
    loss_rate = min(0.9, float(fault.get("error_rate", 0.0)))
    rng = random.Random(f"{key}:{source}:{target}")  # deterministic loss pattern per transfer

    stats = TransferStats(
        transfer_id=str(uuid.uuid4()), key=key, source=source, target=target,
        link_kind=link.kind, link_bandwidth_bps=link.bandwidth_bps, link_latency_ms=link.latency_ms,
    )
    live = {
        **asdict(stats), **(label or {}), "phase": "starting", "total_chunks": total,
        "size_bytes": size_hint or 0, "started_at": time.time(), "queue_bytes": 0,
    }
    live.pop("extra", None)
    with _lock:
        LIVE[stats.transfer_id] = live

    q: "queue.Queue[Any]" = queue.Queue(maxsize=max(1, tcfg.window_chunks))
    stop = threading.Event()
    queued = [0]  # bytes currently sitting in the queue (shared counter)
    held = [0]    # L2 pool slots held by chunks in flight

    def take_slot() -> bool:
        # Under _lock so the stop check and the acquire can't straddle the cleanup in `finally`.
        while True:
            with _lock:
                if stop.is_set():
                    return False
                if buffer_pool.try_acquire():
                    held[0] += 1
                    return True
            time.sleep(0.01)  # pool full: the sender waits = backpressure

    def give_slot() -> None:
        with _lock:
            if held[0]:
                held[0] -= 1
                buffer_pool.release()

    def put(item: Any) -> bool:
        while not stop.is_set():
            try:
                q.put(item, timeout=0.1)  # blocks while the window is full = backpressure
                return True
            except queue.Full:
                continue
        return False

    def sender() -> None:
        try:
            for seq, raw in enumerate(adapter.iter_chunks(source, key, chunk_size)):
                if buffer_pool is not None and not take_slot():
                    return
                frame = encode_frame(seq, total, raw, tcfg.compression)
                with _lock:
                    queued[0] += len(frame)
                if not put(frame):
                    return
            put(_END)
        except BaseException as exc:  # surfaced to the receiver
            put(exc)

    t0 = time.perf_counter()
    modeled = link.latency_ms / 1000  # first byte cannot arrive before one link latency
    spool = tempfile.SpooledTemporaryFile(max_size=tcfg.spool_max_bytes)
    hasher = hashlib.sha256()
    thread = threading.Thread(target=sender, name=f"xfer-send-{key[:8]}", daemon=True)
    thread.start()
    try:
        expected_seq = 0
        while True:
            item = q.get()
            if item is _END:
                break
            if isinstance(item, BaseException):
                raise item
            frame: bytes = item
            with _lock:
                in_queue = queued[0]
                queued[0] -= len(frame)
            wire_time = len(frame) / link.bandwidth_bps + read_delay_s
            if loss_rate and rng.random() < loss_rate:
                wire_time += len(frame) / link.bandwidth_bps  # frame lost, sent again
                stats.retransmits += 1
                stats.wire_bytes += len(frame)
            modeled += wire_time
            if tcfg.realtime:
                lag = t0 + modeled - time.perf_counter()
                if lag > 0:
                    time.sleep(lag)  # pace to the link: elapsed time is the real transfer time

            seq, _, raw = decode_frame(frame)
            if seq != expected_seq:
                raise FrameError(f"out-of-order frame {seq}, expected {expected_seq}")
            expected_seq += 1
            spool.write(raw)
            hasher.update(raw)
            if buffer_pool is not None:
                give_slot()
            stats.chunks += 1
            stats.bytes_raw += len(raw)
            stats.wire_bytes += len(frame)
            if stats.chunks == 1:
                stats.ttfb_ms = ((time.perf_counter() - t0) if tcfg.realtime else modeled) * 1000
            spool_ram = stats.bytes_raw if stats.bytes_raw <= tcfg.spool_max_bytes else 0
            stats.spilled_to_disk = stats.bytes_raw > tcfg.spool_max_bytes
            stats.peak_buffer_bytes = max(stats.peak_buffer_bytes, in_queue + spool_ram)
            elapsed = (time.perf_counter() - t0) if tcfg.realtime else modeled
            with _lock:
                live.update(
                    phase="transferring", chunks=stats.chunks, bytes_raw=stats.bytes_raw,
                    wire_bytes=stats.wire_bytes, retransmits=stats.retransmits,
                    ttfb_ms=stats.ttfb_ms, queue_bytes=max(0, queued[0]),
                    peak_buffer_bytes=stats.peak_buffer_bytes, spilled_to_disk=stats.spilled_to_disk,
                    throughput_bps=stats.bytes_raw / elapsed if elapsed > 0 else 0.0,
                )

        with _lock:
            live["phase"] = "verifying"
        stats.sha256 = hasher.hexdigest()
        if expected_sha256 is not None and stats.sha256 != expected_sha256:
            raise ChecksumMismatch(
                f"reassembled sha256 {stats.sha256[:12]}.. != metadata {expected_sha256[:12]}.. "
                f"(source copy on {source} is corrupt)"
            )
        with _lock:
            live["phase"] = "committing"
        spool.seek(0)
        adapter.put_stream(target, key, spool)

        stats.duration_s = time.perf_counter() - t0
        stats.modeled_duration_s = modeled
        effective = stats.duration_s if tcfg.realtime else modeled
        stats.throughput_bps = stats.bytes_raw / effective if effective > 0 else 0.0
        payload = stats.wire_bytes - stats.chunks * HEADER_SIZE
        stats.compression_ratio = round(stats.bytes_raw / payload, 3) if payload > 0 else 1.0
        _finish(stats.transfer_id, live, {**asdict(stats), "status": "succeeded"})
        return stats
    except BaseException as exc:
        stop.set()
        _finish(stats.transfer_id, live, {**asdict(stats), "status": "failed", "error": str(exc)})
        raise
    finally:
        stop.set()
        with _lock:  # frames still queued when the transfer failed give their slots back
            while buffer_pool is not None and held[0]:
                held[0] -= 1
                buffer_pool.release()
        spool.close()
        thread.join(timeout=2)


def _finish(transfer_id: str, live: Dict[str, Any], final: Dict[str, Any]) -> None:
    final.pop("extra", None)
    with _lock:
        LIVE.pop(transfer_id, None)
        RECENT.append({**live, **final, "phase": final["status"], "finished_at": time.time()})
