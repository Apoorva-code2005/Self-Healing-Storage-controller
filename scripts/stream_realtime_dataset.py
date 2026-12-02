"""scripts/stream_realtime_dataset.py

Real-Time Dataset & Live Telemetry Streaming pipeline for the
Self-Healing Cloud Storage Controller.

Step A (Real Workload Seeding):
    Uploads realistic files of varied sizes and criticality levels (critical JSON,
    billing CSV, a 6 MiB dataset file that exercises multiple 1 MiB L2 buffer
    chunks, and low-priority logs) onto `node-2` via `POST /objects`, printing
    verified SHA-256 digests.

Step B (Real-Time Telemetry Stream):
    Reads rows sequentially from `data/backblaze_realtime_sample.csv` (or any
    external Backblaze Hard Drive Stats CSV via `--csv`), optionally blends live
    local machine/Docker stats when `--live-host` is set, and streams them to
    `POST /telemetry/ingest` at `--interval` seconds per tick. Prints a live
    terminal table with Tick #, Drive Serial, SMART_197, Risk Score (Pf),
    L1 Cache Hit Rate, and L2 Buffer Pool RAM usage.
"""
from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import time
from typing import Any, Dict, List, Optional, Tuple
import requests

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

# Ensure localhost controller traffic bypasses any system/campus HTTP proxy
_no_proxy = os.environ.get("NO_PROXY", "")
for _host in ("127.0.0.1", "localhost"):
    if _host not in _no_proxy:
        _no_proxy = f"{_no_proxy},{_host}" if _no_proxy else _host
os.environ["NO_PROXY"] = _no_proxy
os.environ["no_proxy"] = _no_proxy

DEFAULT_CSV_PATH = PROJECT_ROOT / "data" / "backblaze_realtime_sample.csv"
DEFAULT_NODE_RING = ("node-2", "node-1", "node-3")


def _safe_float(val: Any, default: float = 0.0) -> float:
    if val is None or str(val).strip() == "":
        return default
    try:
        return float(val)
    except (TypeError, ValueError):
        return default


def _safe_int(val: Any, default: int = 0) -> int:
    return int(_safe_float(val, float(default)))


def load_backblaze_csv(
    csv_path: str | Path = DEFAULT_CSV_PATH,
    default_node_id: str = "node-2",
) -> List[Dict[str, Any]]:
    """Parses our sample CSV or any standard external Backblaze Drive Stats CSV.

    Handles missing optional columns (`node_id`, `latency_ms`, `error_rate`)
    gracefully so external Backblaze daily/quarterly CSV files work out of the box.
    """
    path = Path(csv_path)
    if not path.is_file():
        raise FileNotFoundError(f"Backblaze CSV file not found: {path}")

    node_order = [default_node_id] + [n for n in DEFAULT_NODE_RING if n != default_node_id]
    serial_to_node: Dict[str, str] = {}
    rows: List[Dict[str, Any]] = []

    with open(path, "r", encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        for idx, raw in enumerate(reader):
            serial = (raw.get("serial_number") or f"DRIVE_{idx:04d}").strip()
            node_id = (raw.get("node_id") or "").strip()
            if not node_id:
                if serial not in serial_to_node:
                    serial_to_node[serial] = node_order[len(serial_to_node) % len(node_order)]
                node_id = serial_to_node[serial]

            s5 = _safe_float(raw.get("smart_5_raw"), 0.0)
            s9 = _safe_float(raw.get("smart_9_raw"), 15000.0)
            s187 = _safe_float(raw.get("smart_187_raw"), 0.0)
            s194 = _safe_float(raw.get("smart_194_raw"), 28.0)
            s197 = _safe_float(raw.get("smart_197_raw"), 0.0)
            s198 = _safe_float(raw.get("smart_198_raw"), 0.0)
            failure = 1 if _safe_int(raw.get("failure"), 0) != 0 else 0

            # Derive realistic latency/error_rate if external Backblaze CSV omits them
            if raw.get("latency_ms") not in (None, ""):
                latency_ms = _safe_float(raw.get("latency_ms"), 5.0)
            else:
                latency_ms = round(4.5 + s5 * 1.4 + s197 * 3.0 + (80.0 if failure else 0.0), 2)

            if raw.get("error_rate") not in (None, ""):
                error_rate = min(1.0, max(0.0, _safe_float(raw.get("error_rate"), 0.0)))
            else:
                error_rate = round(min(1.0, (s187 * 0.01 + s197 * 0.005 + (0.2 if failure else 0.0))), 4)

            rows.append({
                "date": (raw.get("date") or "2026-11-01").strip(),
                "serial_number": serial,
                "model": (raw.get("model") or "ST4000DM000").strip(),
                "node_id": node_id,
                "failure": failure,
                "smart_5_raw": s5,
                "smart_9_raw": s9,
                "smart_187_raw": s187,
                "smart_194_raw": s194,
                "smart_197_raw": s197,
                "smart_198_raw": s198,
                "latency_ms": latency_ms,
                "error_rate": error_rate,
            })

    return rows


def sample_live_host_metrics() -> Dict[str, float]:
    """Samples live local host CPU/memory/disk load via psutil (or stdlib fallback)."""
    try:
        import psutil  # type: ignore

        cpu_pct = float(psutil.cpu_percent(interval=0.05))
        mem_pct = float(psutil.virtual_memory().percent)
        disk_pct = float(psutil.disk_usage("/").percent)
        load_metric = round(min(1.0, (cpu_pct + mem_pct) / 200.0), 4)
        latency_jitter_ms = round(cpu_pct * 0.15, 2)
        return {
            "cpu_percent": cpu_pct,
            "mem_percent": mem_pct,
            "disk_percent": disk_pct,
            "load_metric": load_metric,
            "latency_jitter_ms": latency_jitter_ms,
        }
    except Exception:
        try:
            load1 = os.getloadavg()[0]
            cpu_count = os.cpu_count() or 1
            load_metric = round(min(1.0, load1 / max(cpu_count, 1)), 4)
        except Exception:
            load_metric = 0.15
        usage = shutil.disk_usage("/")
        disk_pct = round((usage.used / max(usage.total, 1)) * 100.0, 2)
        return {
            "cpu_percent": round(load_metric * 100.0, 2),
            "mem_percent": 0.0,
            "disk_percent": disk_pct,
            "load_metric": load_metric,
            "latency_jitter_ms": round(load_metric * 12.0, 2),
        }


def build_real_workload_files(large_file_mib: int = 6) -> List[Dict[str, Any]]:
    """Constructs realistic workload payloads with varied sizes & criticalities."""
    critical_json = json.dumps(
        {
            "dataset": "clinical_telemetry_alerts",
            "schema_version": "2.1",
            "records": [
                {"patient_id": f"PT-{i:04d}", "heart_rate": 72 + (i % 15), "spo2": 98 - (i % 3)}
                for i in range(60)
            ],
        },
        indent=2,
    ).encode("utf-8")

    billing_csv_lines = ["tx_id,account,amount_usd,currency,status"]
    for i in range(400):
        billing_csv_lines.append(f"TX-{10000 + i},ACC-{i % 50:03d},{(i * 17.35) % 950:.2f},USD,settled")
    billing_csv = "\n".join(billing_csv_lines).encode("utf-8")

    # Multi-MiB dataset payload (exact 1 MiB blocks) to exercise multiple L2 buffer pool chunks
    pattern = b"BACKBLAZE_REALTIME_DATASET_BLOCK_0123456789ABCDEF\n"
    repeats = (1024 * 1024) // len(pattern) + 1
    chunk_unit = (pattern * repeats)[: 1024 * 1024]
    large_dataset = chunk_unit * max(1, large_file_mib)

    log_lines = [
        f"2026-11-01T00:{i // 60:02d}:{i % 60:02d}Z INFO storage.gateway GET /health 200 1.2ms"
        for i in range(600)
    ]
    low_prio_logs = "\n".join(log_lines).encode("utf-8")

    return [
        {
            "filename": "clinical_alerts_critical.json",
            "data": critical_json,
            "criticality": 5,
            "required_replica_count": 1,
        },
        {
            "filename": "billing_ledger_2026.csv",
            "data": billing_csv,
            "criticality": 4,
            "required_replica_count": 2,
        },
        {
            "filename": f"telemetry_archive_{large_file_mib}mb.bin",
            "data": large_dataset,
            "criticality": 4,
            "required_replica_count": 2,
        },
        {
            "filename": "gateway_access_logs.log",
            "data": low_prio_logs,
            "criticality": 1,
            "required_replica_count": 2,
        },
    ]


def seed_real_workload(
    base_url: str,
    target_node_id: str = "node-2",
    large_file_mib: int = 6,
    http_client: Any = None,
) -> List[Dict[str, Any]]:
    """Step A: Uploads real workload files onto target_node_id via POST /objects."""
    client = http_client or requests
    base = base_url.rstrip("/")
    workloads = build_real_workload_files(large_file_mib=large_file_mib)
    uploaded: List[Dict[str, Any]] = []

    print(f"\n=== Step A: Seeding Real Workload onto {target_node_id} ===")
    print(f"{'Filename':<34} {'Size':>10} {'Crit':>4} {'Rep':>3} {'Node':<8} {'SHA-256 (first 16)'}")
    print("-" * 86)

    for item in workloads:
        local_sha256 = hashlib.sha256(item["data"]).hexdigest()
        resp = client.post(
            f"{base}/objects",
            params={"target_node_id": target_node_id},
            files={"file": (item["filename"], item["data"], "application/octet-stream")},
            data={
                "criticality": str(item["criticality"]),
                "required_replica_count": str(item["required_replica_count"]),
            },
            timeout=30.0,
        )
        resp.raise_for_status()
        body = resp.json()
        remote_sha = body.get("checksum_sha256") or body.get("checksum")
        assert remote_sha == local_sha256, (
            f"SHA-256 mismatch for {item['filename']}: local={local_sha256} remote={remote_sha}"
        )
        size_kb = len(item["data"]) / 1024.0
        size_str = f"{size_kb / 1024.0:.2f} MiB" if size_kb >= 1024 else f"{size_kb:.1f} KiB"
        print(
            f"{item['filename']:<34} {size_str:>10} {item['criticality']:>4} "
            f"{item['required_replica_count']:>3} {body.get('origin_node_id', target_node_id):<8} "
            f"{remote_sha[:16]}..."
        )
        uploaded.append({
            **body,
            "local_sha256": local_sha256,
        })

    return uploaded


def ingest_single_row(
    base_url: str,
    row: Dict[str, Any],
    live_host: bool = False,
    http_client: Any = None,
) -> Tuple[Dict[str, Any], Dict[str, Any]]:
    """Streams one Backblaze CSV row to POST /telemetry/ingest and fetches /metrics/memory."""
    client = http_client or requests
    base = base_url.rstrip("/")

    payload = {
        "node_id": row["node_id"],
        "serial_number": row["serial_number"],
        "date": row["date"],
        "source_type": "replayed",
        "latency_ms": float(row["latency_ms"]),
        "error_rate": float(row["error_rate"]),
        "load_metric": 0.15,
        "reachable": True,
        "failure": int(row.get("failure", 0)),
        "smart_5_raw": float(row["smart_5_raw"]),
        "smart_9_raw": float(row["smart_9_raw"]),
        "smart_187_raw": float(row["smart_187_raw"]),
        "smart_194_raw": float(row["smart_194_raw"]),
        "smart_197_raw": float(row["smart_197_raw"]),
        "smart_198_raw": float(row["smart_198_raw"]),
    }

    if live_host:
        host = sample_live_host_metrics()
        payload["latency_ms"] = round(payload["latency_ms"] + host["latency_jitter_ms"], 2)
        payload["load_metric"] = host["load_metric"]

    ingest_resp = client.post(f"{base}/telemetry/ingest", json=payload, timeout=10.0)
    ingest_resp.raise_for_status()
    ingest_body = ingest_resp.json()

    mem_resp = client.get(f"{base}/metrics/memory", timeout=5.0)
    mem_body = mem_resp.json() if mem_resp.status_code == 200 else {}
    return ingest_body, mem_body


def stream_telemetry_rows(
    base_url: str,
    rows: List[Dict[str, Any]],
    interval_s: float = 1.0,
    live_host: bool = False,
    auto_trigger_recovery: bool = True,
    http_client: Any = None,
) -> List[Dict[str, Any]]:
    """Step B: Streams Backblaze rows at interval_s and prints a live telemetry table."""
    client = http_client or requests
    base = base_url.rstrip("/")
    recovered_nodes: set[str] = set()
    results: List[Dict[str, Any]] = []

    print(f"\n=== Step B: Real-Time Backblaze Telemetry Stream ({len(rows)} ticks, interval={interval_s}s) ===")
    header = (
        f"{'Tick':>4} | {'Node':<6} | {'Drive Serial':<12} | {'SMART_197':>9} | "
        f"{'Risk(Pf)':>8} | {'Status':<8} | {'L1 Hit%':>7} | {'L2 RAM (MiB)':>14}"
    )
    print(header)
    print("-" * len(header))

    for tick_idx, row in enumerate(rows, start=1):
        ingest_body, mem_body = ingest_single_row(
            base_url=base,
            row=row,
            live_host=live_host,
            http_client=client,
        )
        pred = ingest_body.get("prediction", {})
        risk = float(pred.get("risk_score", 0.0))
        status = ingest_body.get("node_status", "healthy")

        l1_cache = mem_body.get("l1_cache", {})
        l2_pool = mem_body.get("l2_buffer_pool", {})
        hit_pct = float(l1_cache.get("hit_rate", 0.0)) * 100.0
        alloc_mib = float(l2_pool.get("allocated_mib", 0.0))
        ceil_mib = float(l2_pool.get("ceiling_mib", 16.0))

        print(
            f"{tick_idx:>4} | {row['node_id']:<6} | {row['serial_number']:<12} | "
            f"{int(row['smart_197_raw']):>9} | {risk:>8.3f} | {status:<8} | "
            f"{hit_pct:>6.1f}% | {alloc_mib:>5.1f} / {ceil_mib:<5.1f}"
        )

        # Trigger proactive priority-driven evacuation on first degraded crossing
        if auto_trigger_recovery and status == "degraded" and row["node_id"] not in recovered_nodes:
            recovered_nodes.add(row["node_id"])
            try:
                rec_resp = client.post(
                    f"{base}/recovery/{row['node_id']}",
                    params={"mode": "priority"},
                    timeout=10.0,
                )
                if rec_resp.status_code in (200, 202):
                    jobs = rec_resp.json().get("jobs", [])
                    print(
                        f"  >>> [SELF-HEAL] Risk threshold crossed on {row['node_id']} "
                        f"(Pf={risk:.2f}) -> queued {len(jobs)} priority evacuation job(s)"
                    )
            except Exception as exc:
                print(f"  >>> [WARN] Auto-recovery trigger failed for {row['node_id']}: {exc}")

        results.append({
            "tick": tick_idx,
            "node_id": row["node_id"],
            "serial_number": row["serial_number"],
            "smart_197_raw": row["smart_197_raw"],
            "risk_score": risk,
            "node_status": status,
            "l1_hit_rate": float(l1_cache.get("hit_rate", 0.0)),
            "l2_allocated_mib": alloc_mib,
        })

        if interval_s > 0 and tick_idx < len(rows):
            time.sleep(interval_s)

    return results


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Seed real workload files and stream real-time Backblaze SMART telemetry."
    )
    parser.add_argument("--url", default="http://127.0.0.1:8000", help="Controller API base URL")
    parser.add_argument("--csv", default=str(DEFAULT_CSV_PATH), help="Path to Backblaze SMART CSV file")
    parser.add_argument("--interval", type=float, default=1.0, help="Seconds between telemetry ticks")
    parser.add_argument("--node", default="node-2", help="Target node ID for workload seeding")
    parser.add_argument("--large-mib", type=int, default=6, help="Size in MiB for the large dataset object")
    parser.add_argument("--max-ticks", type=int, default=None, help="Optional cap on CSV rows to stream")
    parser.add_argument("--live-host", action="store_true", help="Blend live host CPU/disk stats via psutil")
    parser.add_argument("--skip-seed", action="store_true", help="Skip Step A workload seeding")
    parser.add_argument(
        "--no-auto-recovery",
        action="store_true",
        help="Do not automatically trigger POST /recovery/{node_id} when a node degrades",
    )
    return parser.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> None:
    args = parse_args(argv)
    if not args.skip_seed:
        seed_real_workload(
            base_url=args.url,
            target_node_id=args.node,
            large_file_mib=args.large_mib,
        )

    rows = load_backblaze_csv(args.csv, default_node_id=args.node)
    if args.max_ticks is not None:
        rows = rows[: args.max_ticks]

    stream_telemetry_rows(
        base_url=args.url,
        rows=rows,
        interval_s=args.interval,
        live_host=args.live_host,
        auto_trigger_recovery=not args.no_auto_recovery,
    )


if __name__ == "__main__":
    main()
