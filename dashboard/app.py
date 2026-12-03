"""dashboard/app.py

Self-Healing Storage Controller - Streamlit Dashboard (Phase 7).
Observability, Monitoring, and Failure Injection Control UI.
"""
from __future__ import annotations

import hmac
import os
from pathlib import Path
import sys
import time
from typing import Any, Dict, List
import pandas as pd
import streamlit as st

# Ensure local controller traffic bypasses any system/campus HTTP proxy
_no_proxy = os.environ.get("NO_PROXY", "")
for _host in ("127.0.0.1", "localhost"):
    if _host not in _no_proxy:
        _no_proxy = f"{_no_proxy},{_host}" if _no_proxy else _host
os.environ["NO_PROXY"] = _no_proxy
os.environ["no_proxy"] = _no_proxy

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

try:
    from dashboard.api_client import ControllerClient, format_bytes, format_risk_level
    from dashboard import scale_views
except ModuleNotFoundError:
    from api_client import ControllerClient, format_bytes, format_risk_level
    import scale_views

from scripts.stream_realtime_dataset import (
    DEFAULT_CSV_PATH,
    build_real_workload_files,
    load_backblaze_csv,
    sample_live_host_metrics,
)

st.set_page_config(
    page_title="Self-healing storage · 15 nodes",
    page_icon=":material/hub:",
    layout="wide",
    initial_sidebar_state="collapsed",
)


def require_password() -> None:
    """Shared demo password, only when DASHBOARD_PASSWORD is set (do set it once the page is public)."""
    expected = os.getenv("DASHBOARD_PASSWORD")
    if not expected or st.session_state.get("authed"):
        return
    st.markdown("### This demo is password protected")
    pw = st.text_input("Password", type="password")
    if pw and hmac.compare_digest(pw.encode(), expected.encode()):
        st.session_state["authed"] = True
        st.rerun()
    elif pw:
        st.error("Wrong password")
    st.stop()


def render_sidebar() -> tuple[ControllerClient, bool, int]:
    st.sidebar.title("Settings")
    # A fixed address (Docker / server) is not editable, so visitors cannot aim the dashboard at other hosts
    api_url = os.getenv("CONTROLLER_API_URL") or st.sidebar.text_input("Controller API address", value="http://127.0.0.1:8000")
    client = ControllerClient(base_url=api_url)

    # Health probe
    try:
        health = client.get_health()
        st.sidebar.success(
            f"Connected: {health.get('app', 'controller')} v{health.get('version', '')} ({health.get('env', '')})"
        )
    except Exception as exc:
        st.sidebar.error(f"Cannot reach controller: {exc}")

    st.sidebar.markdown("---")
    st.sidebar.subheader("Auto-refresh (older tabs)")
    auto_refresh = st.sidebar.toggle("Enable Auto-Refresh", value=False)
    interval_s = st.sidebar.slider("Refresh Interval (seconds)", min_value=1, max_value=30, value=3)

    return client, auto_refresh, interval_s


def render_node_overview(client: ControllerClient) -> None:
    st.header("Node health and capacity")
    try:
        nodes = client.get_nodes()
    except Exception as exc:
        st.error(f"Error fetching nodes: {exc}")
        return

    if not nodes:
        st.info("No nodes reported by controller.")
        return

    # Metrics summary
    total_nodes = len(nodes)
    healthy_cnt = sum(1 for n in nodes if n.get("status") == "healthy")
    degraded_cnt = sum(1 for n in nodes if n.get("status") == "degraded")
    # Everything else (failed, fenced, cut off, isolated, repairing), so the tiles always add up to the total
    out_cnt = total_nodes - healthy_cnt - degraded_cnt
    total_vcap = sum(n.get("virtual_capacity_bytes", 0) for n in nodes)
    total_free = sum(n.get("free_bytes", 0) for n in nodes)

    c1, c2, c3, c4, c5 = st.columns([1, 1, 1, 1, 1.5])  # the capacity figure is the longest
    c1.metric("Total Nodes", total_nodes)
    c2.metric("Healthy", healthy_cnt)
    c3.metric("Degraded", degraded_cnt)
    c4.metric("Out of service", out_cnt, help="Down, fenced, cut off, isolated or being repaired")
    c5.metric("Total Free Capacity", format_bytes(total_free), f"of {format_bytes(total_vcap)}",
              delta_color="off", delta_arrow="off")

    # Detailed table
    rows = []
    for n in nodes:
        status_val = n.get("status", "unknown").upper()
        reachable = "✓ Reachable" if n.get("reachable") else "✕ Unreachable"
        if n.get("fenced"):
            reachable = "✕ Fenced"
        rows.append({
            "Node ID": n.get("node_id"),
            "Status": status_val,
            "Connectivity": reachable,
            "Risk Score": f"{float(n.get('risk_score', 0.0)):.2f} ({format_risk_level(n.get('risk_score'))})",
            "Latency (ms)": f"{float(n['latency_ms']):.1f}" if n.get("latency_ms") is not None else "n/a",
            "Error Rate": f"{n['error_rate']:.3f}" if n.get("error_rate") is not None else "n/a",
            "Free Capacity": format_bytes(n.get("free_bytes")),
            "Virtual Quota": format_bytes(n.get("virtual_capacity_bytes")),
        })
    st.dataframe(pd.DataFrame(rows))


def render_predictions(client: ControllerClient) -> None:
    st.header("Risk predictions, and why")
    try:
        preds = client.get_predictions(limit=25)
    except Exception as exc:
        st.error(f"Error fetching predictions: {exc}")
        return

    col_weights, col_preds = st.columns([1, 3])

    with col_weights:
        st.subheader("Configured Weights")
        try:
            prio_resp = client.get_priority_objects(limit=1)
            weights = prio_resp.get("weights", {})
            st.write(f"- **Criticality (w1)**: `{weights.get('w1_criticality', 0.40)}`")
            st.write(f"- **Access Freq (w2)**: `{weights.get('w2_access_frequency', 0.20)}`")
            st.write(f"- **Node Risk (w3)**: `{weights.get('w3_node_risk', 0.25)}`")
            st.write(f"- **Redundancy Vuln (w4)**: `{weights.get('w4_redundancy', 0.15)}`")
        except Exception:
            st.info("Default formula weights: w1=0.4, w2=0.2, w3=0.25, w4=0.15")

    with col_preds:
        st.subheader("Latest Predictions & Anomaly Flags")
        if not preds:
            st.info("No prediction records found.")
        else:
            p_rows = []
            for p in preds:
                flag = "! ANOMALY" if p.get("anomaly_flag") else "Normal"
                p_rows.append({
                    "Node ID": p.get("node_id"),
                    "Risk Score": f"{float(p.get('risk_score', 0.0)):.2f}",
                    "Status": flag,
                    "Model": f"{p.get('model_name')} v{p.get('model_version')}",
                    "Explanation": p.get("explanation"),
                    "Timestamp": p.get("timestamp_utc"),
                })
            st.dataframe(pd.DataFrame(p_rows))


def render_priority_ranked(client: ControllerClient) -> None:
    st.header("Which files get rescued first")
    col_filters = st.columns(3)
    with col_filters[0]:
        filter_node = st.text_input("Filter by Node ID (optional)", value="")
    with col_filters[1]:
        gamma_val = st.slider("Size Exponent (gamma)", min_value=0.0, max_value=1.0, value=0.0, step=0.1)
    with col_filters[2]:
        use_rate_val = st.checkbox("Use PriorityRate (Size-Aware)", value=False)

    try:
        prio_data = client.get_priority_objects(
            node_id=filter_node.strip() if filter_node.strip() else None,
            gamma=gamma_val,
            use_rate=use_rate_val,
            limit=50,
        )
        items = prio_data.get("items", [])
    except Exception as exc:
        if filter_node.strip() and "404" in str(exc):
            st.info(f"There is no node called '{filter_node.strip()}'. Try node-1 to node-15.")
        else:
            st.error(f"Error fetching priority ranked objects: {exc}")
        return

    st.write(f"Total Ranked Objects: **{prio_data.get('total', len(items))}**")
    if not items:
        st.info("No objects match criteria.")
        return

    obj_rows = []
    for obj in items:
        breakdown = obj.get("priority_breakdown", {})
        obj_rows.append({
            "Object ID": obj.get("object_id"),
            "Name": obj.get("object_name"),
            "Size": format_bytes(obj.get("size_bytes")),
            "Criticality": obj.get("criticality"),
            "Access Norm": f"{float(obj.get('access_frequency_normalized', 0.0)):.3f}",
            "Priority Score": f"{float(obj.get('priority', 0.0)):.3f}",
            "Score Breakdown": f"C:{breakdown.get('criticality', 0):.2f} A:{breakdown.get('access', 0):.2f} N:{breakdown.get('node_risk', 0):.2f} R:{breakdown.get('redundancy', 0):.2f}",
            "Replicas": len(obj.get("replicas", [])),
            "Status": obj.get("status"),
        })
    st.dataframe(pd.DataFrame(obj_rows))


def render_recovery_status(client: ControllerClient) -> None:
    st.header("Recovery jobs")
    try:
        rec_data = client.get_recovery_status(limit=50)
    except Exception as exc:
        st.error(f"Error fetching recovery status: {exc}")
        return

    summary = rec_data.get("summary", {})
    jobs = rec_data.get("jobs", [])
    lost_objects = rec_data.get("lost_objects", [])

    # Lost objects alert
    if lost_objects:
        st.error(
            f"**ALERT: {len(lost_objects)} Lost Objects Detected!** (Zero surviving replicas after hard failure): {', '.join(lost_objects)}"
        )

    # Job counts metrics
    c1, c2, c3, c4, c5, c6 = st.columns(6)
    c1.metric("Queued", summary.get("queued", 0))
    c2.metric("Running", summary.get("running", 0))
    c3.metric("Verifying", summary.get("verifying", 0))
    c4.metric("Succeeded", summary.get("succeeded", 0))
    c5.metric("Blocked", summary.get("blocked", 0))
    c6.metric("Failed", summary.get("failed", 0))

    if not jobs:
        st.info("No recent recovery or evacuation jobs.")
        return

    job_rows = []
    for j in jobs:
        job_rows.append({
            "Job ID": j.get("job_id"),
            "Object ID": j.get("object_id"),
            "Status": j.get("status"),
            "Source Node": j.get("source_node_id"),
            "Target Node": j.get("target_node_id") or "Pending",
            "Priority Score": f"{float(j.get('priority_score') or 0.0):.2f}",
            "Bytes Moved": format_bytes(j.get("bytes_transferred")),
            "Retries": j.get("retries", 0),
            "SHA-256 Checksum": j.get("verification_result") or "N/A",
            "Redundancy Status": j.get("redundancy_status"),
            "Error Message": j.get("error_message") or "",
        })
    st.dataframe(pd.DataFrame(job_rows))


def render_failure_injection_controller(client: ControllerClient) -> None:
    st.header("Scripted failure scenarios")
    col_sim, col_rec = st.columns(2)

    with col_sim:
        st.subheader("Simulate Failure Scenario")
        scenario_name = st.selectbox(
            "Scenario Name",
            options=["true_alarm", "false_alarm", "missed_prediction"],
            index=0,
        )
        advance_ticks = st.number_input("Advance Ticks (Clock Steps)", min_value=1, max_value=100, value=5)
        seed_val = st.number_input("PRNG Seed", min_value=0, max_value=99999, value=42)

        if st.button("Run scenario", icon=":material/play_arrow:", type="primary"):
            try:
                res = client.simulate_failure(
                    scenario_name=scenario_name,
                    advance_ticks=int(advance_ticks),
                    seed=int(seed_val),
                )
                st.success(f"Simulation completed! Ticks advanced: {res.get('ticks_advanced')}")
                st.json(res)
            except Exception as exc:
                st.error(f"Simulation failed: {exc}")

    with col_rec:
        st.subheader("Trigger Recovery / Evacuation")
        target_node = st.text_input("Node ID to Recover", value="node-1")
        rec_mode = st.radio("Recovery Ordering Mode", options=["priority", "fifo"], horizontal=True)

        if st.button("Trigger recovery", icon=":material/healing:", type="primary"):
            try:
                rec_res = client.trigger_recovery(node_id=target_node.strip(), mode=rec_mode)
                jobs = rec_res.get("jobs", [])
                st.success(f"Recovery initiated! Created {len(jobs)} jobs in {rec_mode} mode.")
                st.json(rec_res)
            except Exception as exc:
                st.error(f"Recovery request failed: {exc}")

    st.markdown("---")
    render_realtime_dataset_stream(client)


def _step_realtime_stream(
    client: ControllerClient,
    rows: List[Dict[str, Any]],
    live_host: bool,
    auto_recover: bool,
) -> None:
    """Advances the UI real-time Backblaze CSV stream by one row."""
    cursor = int(st.session_state.get("rt_stream_cursor", 0))
    if cursor >= len(rows):
        st.session_state["rt_stream_active"] = False
        return

    row = rows[cursor]
    payload: Dict[str, Any] = {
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

    ingest_res = client.ingest_telemetry(payload)
    mem_res = client.get_memory_metrics()
    pred = ingest_res.get("prediction", {})
    status = ingest_res.get("node_status", "healthy")

    recovered: set[str] = st.session_state.setdefault("rt_recovered_nodes", set())
    if auto_recover and status == "degraded" and row["node_id"] not in recovered:
        recovered.add(row["node_id"])
        try:
            client.trigger_recovery(node_id=row["node_id"], mode="priority")
        except Exception:
            pass

    history: List[Dict[str, Any]] = st.session_state.setdefault("rt_stream_history", [])
    l1_hit = float(mem_res.get("l1_cache", {}).get("hit_rate", 0.0)) * 100.0 if mem_res.get("available") else 0.0
    l2_mib = float(mem_res.get("l2_buffer_pool", {}).get("allocated_mib", 0.0)) if mem_res.get("available") else 0.0
    history.append({
        "Tick": cursor + 1,
        "Node": row["node_id"],
        "Drive Serial": row["serial_number"],
        "SMART_197": int(row["smart_197_raw"]),
        "Risk (Pf)": f"{float(pred.get('risk_score', 0.0)):.3f}",
        "Status": status.upper(),
        "L1 Hit %": f"{l1_hit:.1f}%",
        "L2 RAM (MiB)": f"{l2_mib:.1f}",
    })
    st.session_state["rt_stream_cursor"] = cursor + 1
    if cursor + 1 >= len(rows):
        st.session_state["rt_stream_active"] = False


def render_realtime_dataset_stream(client: ControllerClient) -> None:
    st.header("Real-time dataset stream")
    st.caption(
        "Seed realistic workload files onto a target node and stream chronological Backblaze S.M.A.R.T. "
        "telemetry ticks into the controller (enable Auto-Refresh in the sidebar for continuous playback)."
    )

    c_cfg1, c_cfg2, c_cfg3 = st.columns([2, 1, 1])
    with c_cfg1:
        csv_path = st.text_input("Backblaze CSV Path", value=str(DEFAULT_CSV_PATH))
    with c_cfg2:
        seed_node = st.selectbox("Workload Target Node", options=[f"node-{i}" for i in range(1, 16)], index=1)
    with c_cfg3:
        live_host = st.checkbox("Blend Live Host Stats", value=False)
        auto_recover = st.checkbox("Auto-Trigger Recovery on Degraded", value=True)

    # Step A: One-click workload seeding
    if st.button("📦 Seed Real Workload Files", key="btn_seed_realtime_workload"):
        try:
            files = build_real_workload_files(large_file_mib=6)
            seeded_rows = []
            for item in files:
                res = client.upload_object(
                    filename=item["filename"],
                    data=item["data"],
                    criticality=item["criticality"],
                    required_replica_count=item["required_replica_count"],
                    target_node_id=seed_node,
                )
                seeded_rows.append({
                    "Filename": item["filename"],
                    "Size": format_bytes(len(item["data"])),
                    "Criticality": item["criticality"],
                    "Replicas": item["required_replica_count"],
                    "Node": res.get("origin_node_id", seed_node),
                    "SHA-256": (res.get("checksum_sha256") or "")[:16] + "...",
                })
            st.success(f"Seeded {len(seeded_rows)} real workload files onto {seed_node}.")
            st.dataframe(pd.DataFrame(seeded_rows), width="stretch")
        except Exception as exc:
            st.error(f"Workload seeding failed: {exc}")

    # Step B: Load CSV & stream controls
    try:
        rows = load_backblaze_csv(csv_path, default_node_id=seed_node)
    except Exception as exc:
        st.error(f"Could not load CSV '{csv_path}': {exc}")
        return

    st.session_state.setdefault("rt_stream_active", False)
    st.session_state.setdefault("rt_stream_cursor", 0)
    st.session_state.setdefault("rt_stream_history", [])

    b1, b2, b3, b4 = st.columns(4)
    if b1.button("▶️ Start / Resume Stream", type="primary"):
        st.session_state["rt_stream_active"] = True
    if b2.button("⏹️ Pause Stream"):
        st.session_state["rt_stream_active"] = False
    if b3.button("⏭️ Step Next Tick"):
        try:
            _step_realtime_stream(client, rows, live_host=live_host, auto_recover=auto_recover)
        except Exception as exc:
            st.error(f"Tick ingestion failed: {exc}")
    if b4.button("🔄 Reset Stream"):
        st.session_state["rt_stream_active"] = False
        st.session_state["rt_stream_cursor"] = 0
        st.session_state["rt_stream_history"] = []
        st.session_state["rt_recovered_nodes"] = set()

    # If streaming is active, advance one tick on each rerun (driven by Auto-Refresh)
    if st.session_state.get("rt_stream_active"):
        try:
            _step_realtime_stream(client, rows, live_host=live_host, auto_recover=auto_recover)
        except Exception as exc:
            st.session_state["rt_stream_active"] = False
            st.error(f"Stream stopped due to error: {exc}")

    cursor = int(st.session_state.get("rt_stream_cursor", 0))
    total = max(len(rows), 1)
    st.progress(
        min(1.0, cursor / total),
        text=f"Real-Time Stream Progress: {cursor} / {len(rows)} ticks "
        f"({'RUNNING' if st.session_state.get('rt_stream_active') else 'PAUSED'})",
    )

    history = st.session_state.get("rt_stream_history", [])
    if history:
        st.dataframe(pd.DataFrame(history), width="stretch")


def render_memory_architecture(client: ControllerClient) -> None:
    st.header("Memory architecture (L1/L2)")
    st.caption(
        "L1 = hot runtime cache + telemetry ring buffers · L2 = bounded migration buffer pool · "
        "L3 = SQLite (durable, source of truth) · L4 = MinIO object storage"
    )
    mem = client.get_memory_metrics()
    if not mem.get("available", True):
        st.warning(f"Memory metrics unavailable: {mem.get('error', 'unknown error')}")
        return

    cache = mem.get("l1_cache", {})
    pool = mem.get("l2_buffer_pool", {})
    rings = mem.get("l1_ring_buffers", {})

    allocated_mib = float(pool.get("allocated_mib", 0.0))
    ceiling_mib = float(pool.get("ceiling_mib", 16.0)) or 16.0

    c1, c2, c3, c4 = st.columns(4)
    c1.metric(
        "L1 Cache Hit Rate",
        f"{float(cache.get('hit_rate', 0.0)) * 100:.1f}%",
        f"{cache.get('hits', 0)} hits / {cache.get('misses', 0)} misses",
        delta_color="off",
    )
    c2.metric("Active Leases (L1)", cache.get("active_leases", 0))
    c3.metric(
        "L2 Allocated RAM",
        f"{allocated_mib:.1f} MiB",
        f"of {ceiling_mib:.1f} MiB ceiling",
        delta_color="off",
    )
    c4.metric(
        "L2 Slots In Use",
        f"{pool.get('slots_in_use', 0)} / {pool.get('max_slots', 16)}",
        f"peak {pool.get('peak_slots_in_use', 0)} · backpressure {pool.get('backpressure_events', 0)}",
        delta_color="off",
    )
    st.progress(
        min(1.0, allocated_mib / ceiling_mib),
        text=f"L2 buffer pool: {allocated_mib:.1f} / {ceiling_mib:.1f} MiB",
    )

    st.subheader("L1 Ring Buffers (per-node moving window)")
    if not rings:
        st.info("No telemetry samples in RAM yet. Trigger a failure simulation to populate.")
        return
    ring_rows = []
    for node_id, snap in rings.items():
        avg_lat = snap.get("avg_latency_ms")
        avg_err = snap.get("avg_error_rate")
        latest_risk = snap.get("latest_risk_score")
        ring_rows.append({
            "Node ID": node_id,
            "Samples": f"{snap.get('sample_count', 0)} / {snap.get('capacity', 10)}",
            "Avg Latency (ms)": f"{avg_lat:.2f}" if avg_lat is not None else "N/A",
            "Avg Error Rate": f"{avg_err:.4f}" if avg_err is not None else "N/A",
            "Latest Risk": f"{latest_risk:.2f}" if latest_risk is not None else "N/A",
            "Risk Δ (window)": f"{float(snap.get('risk_delta', 0.0)):+.3f}",
            "Last Sample": snap.get("latest_timestamp") or "",
        })
    st.dataframe(pd.DataFrame(ring_rows), width="stretch")


def main() -> None:
    scale_views.apply_style()
    require_password()
    client, auto_refresh, interval_s = render_sidebar()
    st.fragment(run_every=3.0)(scale_views.render_hero)(client)

    live, plan, xfer, details, docs = st.tabs([
        ":material/play_circle: Demo",
        ":material/alt_route: Prediction",
        ":material/swap_horiz: Transfers",
        ":material/list_alt: Details",
        ":material/menu_book: How it works",
    ])

    with live:
        scale_views.render_live_demo(client)
    # Read-only views redraw themselves like the header does, so they never show older numbers than it.
    # (Scenarios is left out: a redraw would wipe the results its buttons print.)
    def refreshing(view) -> None:
        st.fragment(run_every=3.0)(view)(client)

    with plan:
        refreshing(scale_views.render_failure_prediction)
    with xfer:
        refreshing(scale_views.render_transfer_memory)
    with docs:
        scale_views.render_how_it_works()
    with details:
        nodes, risk, rescue, jobs, scenarios, mem = st.tabs(
            ["Nodes", "Risk predictions", "Rescue order", "Recovery jobs", "Scenarios", "Memory tiers"]
        )
        with nodes:
            refreshing(render_node_overview)
        with risk:
            refreshing(render_predictions)
        with rescue:
            refreshing(render_priority_ranked)
        with jobs:
            refreshing(render_recovery_status)
        with scenarios:
            render_failure_injection_controller(client)
        with mem:
            refreshing(render_memory_architecture)

    if auto_refresh:
        time.sleep(interval_s)
        st.rerun()


if __name__ == "__main__":
    main()
