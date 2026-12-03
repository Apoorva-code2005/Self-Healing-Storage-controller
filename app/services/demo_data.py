"""Deterministic demo dataset: a mix of compressible text and incompressible binary.

Text-like files (CSV, logs, JSON) shrink ~3-5x on the wire; media/archives do not,
so the transfer view shows why compression is applied per chunk only when it helps.
Criticality-5 files ask for 3 replicas (one per rack), the rest for 2.
"""
from __future__ import annotations

import random
from typing import Iterator, Tuple

# (name, extension, criticality, kind)
KINDS = [
    ("patient-records", ".csv", 5, "text"),
    ("camera-footage", ".mp4", 2, "binary"),
    ("invoice-ledger", ".csv", 4, "text"),
    ("backup-archive", ".tar.gz", 3, "binary"),
    ("app-server", ".log", 1, "text"),
    ("ml-model-weights", ".bin", 4, "binary"),
    ("config-snapshot", ".json", 5, "text"),
    ("product-photo", ".jpg", 2, "binary"),
]

WORDS = ["alpha", "bravo", "node", "rack", "replica", "sensor", "invoice", "patient", "order", "event",
         "latency", "checksum", "region", "batch", "user", "session", "update", "commit", "error", "ok"]


def _text(rng: random.Random, size: int) -> bytes:
    lines = []
    for i in range(4096):
        lines.append(f"{i},{rng.choice(WORDS)}-{rng.randint(1000, 9999)},{rng.choice(WORDS)},"
                     f"{rng.random():.5f},{rng.choice(WORDS)} {rng.choice(WORDS)} {rng.randint(0, 10**6)}\n")
    block = "".join(lines).encode()
    out = bytearray()
    while len(out) < size:
        out += block
    return bytes(out[:size])


def demo_files(count: int, seed: int = 7) -> Iterator[Tuple[str, bytes, int, int]]:
    """Yields (filename, data, criticality, required_replicas)."""
    rng = random.Random(seed)
    for i in range(count):
        name, ext, crit, kind = KINDS[i % len(KINDS)]
        size = rng.randint(64 * 1024, 1536 * 1024)  # ~38 MiB for 48 files: fits a small laptop disk
        data = _text(rng, size) if kind == "text" else rng.randbytes(size)
        yield f"{name}-{i + 1:02d}{ext}", data, crit, 3 if crit == 5 else 2
