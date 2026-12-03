"""dashboard/scale_views.py

Scale-out views for the Streamlit dashboard:
  - Live Demo: 15-node rack map, damage injection, isolate / cut off / repair / rejoin,
    and transfers drawn moving between nodes in real time.
  - Failure Prediction: where a node's data goes before it moves (and the blast radius
    of every node).
  - Transfer & Memory: the intermediate frame format, measured rate / latency, and
    bounded memory per transfer.
  - How it works: the design document.
"""
from __future__ import annotations

from datetime import datetime
import html
import math
from pathlib import Path
from typing import Any, Dict, List, Optional

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

try:
    from dashboard.api_client import ControllerClient, format_bytes
except ModuleNotFoundError:
    from api_client import ControllerClient, format_bytes

INK = "#1b1d36"
# Rack identity colours (violet / magenta / sky): validated as a set, worst colour-blind ΔE 13.3 over all pairs
RACK_COLORS = ("#6a4ce2", "#e24d8b", "#1a9bd7")
# Status palette (reserved for state, always shown with icon + label, never colour alone)
GOOD, WARNING, SERIOUS, CRITICAL = "#0aac23", "#fbb315", "#f18a59", "#dc3c3d"
_TINT = {GOOD: ("#dff5e3", "#0b6b1b"), WARNING: ("#fff1cc", "#7a5200"),
         SERIOUS: ("#fde4d6", "#8a3a12"), CRITICAL: ("#fbdcdc", "#8f1d1e")}
STATUS = {  # status -> (colour, icon, label)
    "healthy": (GOOD, "✓", "Healthy"),
    "degraded": (WARNING, "!", "Degraded"),
    "quarantined": (SERIOUS, "⊘", "Isolated"),
    "repairing": (SERIOUS, "↻", "Repairing"),
    "failed": (CRITICAL, "✕", "Down"),
    "fenced": (CRITICAL, "✕", "Fenced"),
    "cut_off": (CRITICAL, "✄", "Cut off"),
}
# Categorical slots 1-2 (validated pair) for the two link kinds in the charts
LINK_COLOR = {"intra-rack": "#257de0", "inter-rack": "#f47230", "flat": "#257de0"}
SERIES_1, SERIES_2 = "#257de0", "#f47230"
MUTED = "#9c9c9c"
ACTION_LABEL = {"isolate": "Isolate", "cutoff": "Cut off", "repair": "Repair", "rejoin": "Rejoin",
                "wait": "Wait, the repair is still running", "none": "Nothing, it's fine"}
ACTION_ICON = {"isolate": ":material/lock:", "cutoff": ":material/content_cut:",
               "repair": ":material/build:", "rejoin": ":material/login:"}

STYLE = """
<style>
:root{--ink:#1b1d36;--paper:#fbf7f0;--line:#e6dcc9;--muted:#5d5f78;--a:#6a4ce2;--b:#e24d8b;--c:#1a9bd7}
.stApp{background-color:var(--paper);background-image:radial-gradient(#e6ddcb 1px,transparent 1px);background-size:22px 22px}
[data-testid="stHeader"]{background:transparent}
[data-testid="stMainBlockContainer"]{padding-top:1.4rem;max-width:1480px}
h1,h2,h3{letter-spacing:-.02em}
h2{font-weight:800!important}
/* tabs as pills (Streamlit 1.53 renders tabs with react-aria) */
.stTabs [role="tablist"]{gap:.35rem;flex-wrap:wrap;border:none!important;box-shadow:none!important;padding:.1rem 0 .6rem}
.stTabs [data-testid="stTab"]{height:auto;padding:.38rem .8rem;border:1.5px solid var(--line);border-radius:999px;background:#fff;transition:border-color .15s,transform .15s}
.stTabs [data-testid="stTab"]::after,.stTabs [data-testid="stTab"]::before{display:none!important}
.stTabs [data-testid="stTab"]:hover{border-color:var(--ink);transform:translateY(-1px)}
.stTabs [data-testid="stTab"] p{font-weight:600;font-size:.9rem;white-space:nowrap}
.stTabs [data-testid="stTab"][aria-selected="true"]{background:var(--ink);border-color:var(--ink);box-shadow:0 3px 0 #0006}
.stTabs [data-testid="stTab"][aria-selected="true"] *{color:#fff!important}
/* metric tiles, tinted with the rack colours */
[data-testid="stMetric"]{background:#fff;border:1.5px solid var(--line);border-radius:16px;padding:.7rem 1rem .65rem;box-shadow:0 3px 0 var(--line)}
[data-testid="stColumn"]:nth-child(3n+1) [data-testid="stMetric"]{background:#f0ecff}
[data-testid="stColumn"]:nth-child(3n+2) [data-testid="stMetric"]{background:#ffeaf2}
[data-testid="stColumn"]:nth-child(3n+3) [data-testid="stMetric"]{background:#e6f4fc}
[data-testid="stMetricValue"]{font-family:"Bricolage Grotesque",sans-serif;font-weight:800;font-size:2.05rem}
[data-testid="stMetricLabel"] p{font-weight:600;color:var(--muted)}
/* tactile buttons */
.stButton button{border:1.5px solid var(--ink);border-radius:12px;font-weight:600;background:#fff;color:var(--ink);box-shadow:0 3px 0 var(--ink);transition:transform .08s,box-shadow .08s}
.stButton button:hover{transform:translateY(-1px);box-shadow:0 4px 0 var(--ink);border-color:var(--ink);color:var(--ink)}
.stButton button:active{transform:translateY(2px);box-shadow:0 1px 0 var(--ink)}
.stButton button[data-testid="stBaseButton-primary"]{background:var(--ink);color:#fff}
.stButton button[data-testid="stBaseButton-primary"]:hover{color:#fff;background:#2a2c72}
/* hero */
.hero{position:relative;overflow:hidden;border-radius:24px;padding:26px 32px 24px;margin:0 0 1rem;background:var(--ink);color:#f4f1ff;box-shadow:0 8px 0 -3px #d9cfbb}
.hero-copy{position:relative;z-index:1;max-width:46%}
.hero-eyebrow{font:600 .74rem/1 "JetBrains Mono",monospace;letter-spacing:.16em;text-transform:uppercase;color:#a9a6d9}
.hero-title{font-family:"Bricolage Grotesque",sans-serif;font-weight:800;font-size:2.65rem;line-height:1.02;margin:.55rem 0 .65rem;color:#fff}
.hero-title em{font-style:normal;background:linear-gradient(90deg,#b7a8ff,#ff9cc6 55%,#7fd0f5);-webkit-background-clip:text;background-clip:text;color:transparent}
.hero p{color:#d3d0ea;font-size:1rem;margin:0}
.hero-map{position:absolute;right:8px;top:50%;transform:translateY(-50%);width:54%;max-width:780px}
.hero-map text{font:600 11px "JetBrains Mono",monospace;fill:#cfcbe9}
.chips{display:flex;gap:.45rem;flex-wrap:wrap;margin-top:1rem}
.chip{background:#ffffff14;border:1px solid #ffffff2e;border-radius:999px;padding:.22rem .7rem;font-size:.84rem;color:#e9e6fb}
.chip b{color:#fff}
.chip i{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:6px;vertical-align:1px}
@media (max-width:1100px){.hero-copy{max-width:100%}.hero-map{position:static;transform:none;width:100%;margin-top:.8rem}}
/* step headers */
.step{display:flex;align-items:center;gap:10px;font-family:"Bricolage Grotesque",sans-serif;font-weight:800;font-size:1.15rem;margin:0 0 .35rem}
.step span{display:inline-grid;place-items:center;width:30px;height:30px;border-radius:50%;border:4px solid var(--c);background:#fff;color:var(--ink);font-size:.95rem}
.why{color:var(--muted);font-size:.86rem;margin:.1rem 0 .5rem}
/* stations (node cards) */
.rack-head{display:flex;align-items:center;gap:8px;margin:0 0 8px;font-size:.84rem;color:var(--muted)}
.rack-tag{border:2px solid var(--rack);background:color-mix(in srgb,var(--rack) 14%,#fff);color:var(--ink);font:800 .95rem "Bricolage Grotesque",sans-serif;padding:2px 12px;border-radius:999px}
.stn{position:relative;background:#fff;border:1.5px solid var(--line);border-left:7px solid var(--rack);border-radius:14px;padding:9px 11px 8px;margin-bottom:9px;font-size:.84rem;line-height:1.4;box-shadow:0 2px 0 var(--line)}
.stn-top{display:flex;align-items:center;gap:8px;margin-bottom:6px}
.stn-dot{display:inline-grid;place-items:center;width:27px;height:27px;border-radius:50%;border:4px solid var(--rack);background:#fff;font:700 .7rem/1 "JetBrains Mono",monospace;color:var(--ink)}
.stn-name{font:700 1rem "Bricolage Grotesque",sans-serif}
.pill{margin-left:auto;border:1.5px solid;border-radius:999px;padding:1px 9px;font-size:.74rem;font-weight:700;white-space:nowrap}
.stn-bar{height:8px;border-radius:999px;background:#f1ebdf;overflow:hidden;margin:2px 0 6px}
.stn-bar>div{height:100%;border-radius:999px;background:var(--rack)}
.stn-meta{color:var(--muted)}
.stn-meta b{color:var(--ink)}
.stn-busy{animation:stn-pulse 1.4s ease-out infinite}
@keyframes stn-pulse{0%{box-shadow:0 0 0 0 color-mix(in srgb,var(--rack) 60%,transparent)}100%{box-shadow:0 0 0 10px transparent}}
/* event feed */
.feed{display:flex;flex-direction:column;gap:6px;max-height:340px;overflow:auto;padding-right:4px}
.ev{background:#fff;border:1.5px solid var(--line);border-left:5px solid var(--rack,#9c9c9c);border-radius:12px;padding:6px 10px;font-size:.84rem;line-height:1.35}
.ev-top{display:flex;gap:8px;align-items:center;margin-bottom:2px}
.ev time{font:500 .72rem "JetBrains Mono",monospace;color:#7a7c93}
.ev .kind{font:700 .66rem "JetBrains Mono",monospace;text-transform:uppercase;letter-spacing:.06em;padding:1px 7px;border-radius:6px;background:#f1ebdf}
.ev b{font-family:"Bricolage Grotesque",sans-serif}
.empty{color:var(--muted);font-style:italic}
</style>
"""


def apply_style() -> None:
    st.markdown(STYLE, unsafe_allow_html=True)


def _status(status: str) -> tuple:
    color, icon, label = STATUS.get(status, (MUTED, "•", status))
    bg, fg = _TINT.get(color, ("#eeeeee", INK))
    return color, icon, label, bg, fg


def _pill(status: str) -> str:
    color, icon, label, bg, fg = _status(status)
    return f'<span class="pill" style="background:{bg};color:{fg};border-color:{color}">{icon} {html.escape(label)}</span>'


def _rack_color(cluster: Dict[str, Any], rack: Optional[str]) -> str:
    racks = cluster.get("racks") or []
    return RACK_COLORS[racks.index(rack) % len(RACK_COLORS)] if rack in racks else MUTED


def _num(node_id: str) -> int:
    tail = node_id.rsplit("-", 1)[-1]
    return int(tail) if tail.isdigit() else 0


def _mib(b: float) -> str:
    return f"{(b or 0) / 1048576:.1f} MiB"


def _kibps(bps: float) -> str:
    return f"{(bps or 0) / 1024:,.0f} KiB/s"


def _safe(fn, *args, **kwargs):
    try:
        return fn(*args, **kwargs)
    except Exception as exc:  # the API may be restarting; show it, do not crash the page
        st.error(f"Controller request failed: {exc}")
        return None


# ---------------------------------------------------------------------------
# Hero: title + a live metro map of the cluster (controller hub, one line per rack)
# ---------------------------------------------------------------------------

def _hero_map(cluster: Optional[Dict[str, Any]]) -> str:
    racks = (cluster or {}).get("racks") or ["rack-A", "rack-B", "rack-C"]
    nodes = (cluster or {}).get("nodes") or []
    hub_x, hub_y, top, gap = 64, 112, 34, 78
    parts = []
    for r, rack in enumerate(racks):
        y = top + r * gap
        color = RACK_COLORS[r % len(RACK_COLORS)]
        bend = hub_x + abs(y - hub_y)  # 45-degree branch off the hub, like a metro map
        parts.append(f'<path d="M{hub_x} {hub_y} L{bend} {y} H700" stroke="{color}" stroke-width="9" '
                     f'fill="none" stroke-linecap="round" stroke-linejoin="round"/>')
        parts.append(f'<text x="712" y="{y + 4}">{html.escape(rack.split("-")[-1].upper())}</text>')
        members = sorted((n for n in nodes if n["rack"] == rack), key=lambda n: _num(n["node_id"]))
        for k, n in enumerate(members):
            x = 240 + k * 108
            dot, _, label, *_ = _status(n["status"])
            fill = "#ffffff" if n["status"] == "healthy" else dot
            parts.append(f'<circle cx="{x}" cy="{y}" r="11" fill="{fill}" stroke="{color}" stroke-width="5">'
                         f'<title>{html.escape(n["node_id"])}: {html.escape(label)}</title></circle>')
            parts.append(f'<text x="{x}" y="{y - 18}" text-anchor="middle">{_num(n["node_id"])}</text>')
    parts.append(f'<circle cx="{hub_x}" cy="{hub_y}" r="24" fill="#fff" stroke="#f4f1ff" stroke-width="3"/>'
                 f'<text x="{hub_x}" y="{hub_y + 4}" text-anchor="middle" style="fill:{INK};font-size:10px">CTRL</text>')
    return f'<svg class="hero-map" viewBox="0 0 740 224" role="img" aria-label="Cluster map">{"".join(parts)}</svg>'


def render_hero(client: ControllerClient) -> None:
    try:
        cluster = client.get_cluster()
    except Exception:
        cluster = None
    chips = []
    if cluster:
        nodes = cluster["nodes"]
        up = sum(n["status"] == "healthy" for n in nodes)
        objs = cluster["objects"]
        files = sum(v.get("count", 0) for v in objs.values())
        moving = cluster.get("jobs_active", 0)
        sick = [n for n in nodes if n["status"] != "healthy"]
        chips.append(f'<span class="chip"><i style="background:{GOOD if up == len(nodes) else WARNING}"></i>'
                     f'<b>{up} of {len(nodes)}</b> nodes healthy</span>')
        chips.append(f'<span class="chip"><b>{files}</b> files · {objs.get("at_risk", {}).get("count", 0)} at risk · '
                     f'{objs.get("lost", {}).get("count", 0)} lost</span>')
        chips.append(f'<span class="chip"><b>{moving}</b> recovery job(s) running</span>')
        chips += [f'<span class="chip"><i style="background:{_status(n["status"])[0]}"></i>'
                  f'{html.escape(n["node_id"])} · {html.escape(_status(n["status"])[2])}</span>' for n in sick[:3]]
        chips.append('<span class="chip">storage: <b>15 MinIO containers</b></span>' if cluster["backend"] == "s3"
                     else f'<span class="chip">storage: <b>{html.escape(cluster["backend"])}</b> folders</span>')
    else:
        chips.append(f'<span class="chip"><i style="background:{CRITICAL}"></i>controller offline</span>')
    st.markdown(
        '<div class="hero"><div class="hero-copy">'
        '<div class="hero-eyebrow">Cloud Computing EL · self-healing storage</div>'
        '<div class="hero-title">Break a node.<br><em>Watch the cluster heal itself.</em></div>'
        '<p>15 storage nodes on 3 racks keep two or three copies of every file. When one gets sick, the controller '
        'works out where each file should go, ships it across in checksummed chunks, then isolates, cuts off or '
        'repairs the bad node.</p>'
        f'<div class="chips">{"".join(chips)}</div></div>{_hero_map(cluster)}</div>',
        unsafe_allow_html=True,
    )


# ---------------------------------------------------------------------------
# Live demo
# ---------------------------------------------------------------------------

def _node_card(n: Dict[str, Any], rack_color: str) -> str:
    cap = max(1, n["virtual_capacity_bytes"])
    pct = min(100.0, 100.0 * n["used_bytes"] / cap)
    lat = f"{n['latency_ms']:.0f} ms" if n.get("latency_ms") is not None else "no reply"
    extra = []
    if n["corrupt_replicas"]:
        extra.append(f"{n['corrupt_replicas']} corrupt cop{'y' if n['corrupt_replicas'] == 1 else 'ies'}")
    if n["active_jobs"]:
        extra.append(f"{n['active_jobs']} job(s) moving data")
    busy = " stn-busy" if n["active_jobs"] else ""
    return (
        f'<div class="stn{busy}" style="--rack:{rack_color}">'
        f'<div class="stn-top"><span class="stn-dot">{_num(n["node_id"]):02d}</span>'
        f'<span class="stn-name">{html.escape(n["node_id"])}</span>{_pill(n["status"])}</div>'
        f'<div class="stn-bar" title="{pct:.1f}% of its quota used"><div style="width:{pct:.1f}%"></div></div>'
        f'<div class="stn-meta"><b>{_mib(n["used_bytes"])}</b> of {_mib(cap)} · {n["replica_count"]} copies</div>'
        f'<div class="stn-meta">risk {n["risk_score"]:.2f} · {lat}</div>'
        + (f'<div class="stn-meta"><b>{" · ".join(extra)}</b></div>' if extra else "")
        + "</div>"
    )


def _render_rack_map(cluster: Dict[str, Any]) -> None:
    racks = cluster["racks"] or ["(no rack)"]
    cols = st.columns(len(racks))
    for col, rack in zip(cols, racks):
        with col:
            nodes = [n for n in cluster["nodes"] if (n["rack"] or "(no rack)") == rack]
            color = _rack_color(cluster, rack)
            used = sum(n["used_bytes"] for n in nodes)
            st.markdown(f'<div class="rack-head" style="--rack:{color}"><span class="rack-tag">'
                        f'{html.escape(rack.replace("-", " ").title())}</span>{len(nodes)} nodes · {_mib(used)}</div>'
                        + "".join(_node_card(n, color) for n in nodes), unsafe_allow_html=True)


def _positions(cluster: Dict[str, Any]) -> Dict[str, tuple]:
    pos = {}
    racks = cluster["racks"] or [None]
    for x, rack in enumerate(racks):
        members = sorted((n for n in cluster["nodes"] if n["rack"] == rack), key=lambda n: _num(n["node_id"]))
        for y, n in enumerate(members):
            pos[n["node_id"]] = (x * 1.0, -y * 1.0)
    return pos


def _curve(p0: tuple, p1: tuple, bend: float = 0.25, steps: int = 30) -> tuple:
    """Quadratic Bezier between two node positions (bent so same-rack arcs stay visible)."""
    (x0, y0), (x1, y1) = p0, p1
    mx, my = (x0 + x1) / 2, (y0 + y1) / 2
    dx, dy = x1 - x0, y1 - y0
    length = math.hypot(dx, dy) or 1.0
    cx, cy = mx - dy / length * bend * (1 + (x0 == x1)), my + dx / length * bend
    ts = [i / steps for i in range(steps + 1)]
    xs = [(1 - t) ** 2 * x0 + 2 * (1 - t) * t * cx + t ** 2 * x1 for t in ts]
    ys = [(1 - t) ** 2 * y0 + 2 * (1 - t) * t * cy + t ** 2 * y1 for t in ts]
    return xs, ys


def _point_on(xs: List[float], ys: List[float], frac: float) -> tuple:
    i = min(len(xs) - 1, max(0, int(round(frac * (len(xs) - 1)))))
    return xs[i], ys[i]


def _transfer_graph(cluster: Dict[str, Any], live: Dict[str, Any]) -> go.Figure:
    """Metro-map view: each rack is a coloured line, nodes are stations, files travel as dots."""
    pos = _positions(cluster)
    fig = go.Figure()
    for x, rack in enumerate(cluster["racks"]):
        ys = [p[1] for p in pos.values() if p[0] == x]
        if ys:
            fig.add_trace(go.Scatter(x=[x, x], y=[min(ys) - 0.3, max(ys) + 0.3], mode="lines", hoverinfo="skip",
                                     line=dict(color=_rack_color(cluster, rack), width=12), showlegend=False))
        fig.add_annotation(x=x, y=0.78, text=f"<b>{html.escape(rack.replace('-', ' ').title())}</b>", showarrow=False,
                           font=dict(size=14, color=INK))
    shown_legend = False
    for t in live["recent"][:12]:
        if t["source"] in pos and t["target"] in pos and t.get("status") == "succeeded":
            xs, ys = _curve(pos[t["source"]], pos[t["target"]])
            fig.add_trace(go.Scatter(x=xs, y=ys, mode="lines", line=dict(color=MUTED, width=1.5, dash="dot"),
                                     hoverinfo="skip", name="finished transfer", legendgroup="done",
                                     showlegend=not shown_legend))
            shown_legend = True
    for i, t in enumerate(live["active"]):
        if t["source"] not in pos or t["target"] not in pos:
            continue
        xs, ys = _curve(pos[t["source"]], pos[t["target"]])
        size = t.get("size_bytes") or 1
        frac = min(1.0, (t.get("bytes_raw") or 0) / size)
        fig.add_trace(go.Scatter(x=xs, y=ys, mode="lines", line=dict(color=INK, width=4),
                                 name="file moving now", legendgroup="active", hoverinfo="skip", showlegend=i == 0))
        px, py = _point_on(xs, ys, frac)
        fig.add_trace(go.Scatter(
            x=[px], y=[py], mode="markers+text", marker=dict(size=18, color=INK, line=dict(color="#ffffff", width=3)),
            text=[f"<b>{frac:.0%}</b>"], textposition="top center", textfont=dict(color=INK), showlegend=False,
            hovertemplate=(f"<b>{html.escape(str(t.get('object_name') or t['key'][:8]))}</b><br>"
                           f"{t['source']} → {t['target']} ({t.get('link_kind')})<br>"
                           f"{_mib(t.get('bytes_raw', 0))} / {_mib(size)} · {_kibps(t.get('throughput_bps', 0))}<extra></extra>"),
        ))
    xs, ys, rings, labels, hovers = [], [], [], [], []
    for n in cluster["nodes"]:
        if n["node_id"] not in pos:
            continue
        color, icon, label, *_ = _status(n["status"])
        x, y = pos[n["node_id"]]
        xs.append(x); ys.append(y); rings.append(color)
        labels.append(f"{icon} {n['node_id']}")
        hovers.append(f"<b>{n['node_id']}</b> ({n['rack']})<br>{label}<br>{_mib(n['used_bytes'])} used · "
                      f"{n['replica_count']} copies<br>risk {n['risk_score']:.2f}")
    fig.add_trace(go.Scatter(x=xs, y=ys, mode="markers+text", text=labels, textposition="middle right",
                             textfont=dict(color=INK, size=12),
                             marker=dict(size=22, color="#ffffff", line=dict(color=rings, width=5)),
                             hovertext=hovers, hoverinfo="text", showlegend=False))
    fig.update_layout(
        height=440, margin=dict(l=10, r=10, t=10, b=10),
        xaxis=dict(visible=False, range=[-0.35, len(cluster["racks"]) - 0.25]),
        yaxis=dict(visible=False, range=[-4.6, 1.0]),
        legend=dict(orientation="h", y=-0.02), plot_bgcolor="rgba(0,0,0,0)", paper_bgcolor="rgba(0,0,0,0)",
    )
    return fig


EVENT_WORD = {"damage": "damage", "detect": "noticed", "scrub": "scrub", "plan": "plan", "isolate": "isolate",
              "cutoff": "cut off", "repair": "repair", "rejoin": "rejoin", "lost": "lost", "auto": "auto-heal",
              "seed": "seed", "reset": "reset", "read": "read check"}


def _event_feed(cluster: Dict[str, Any], events: List[Dict[str, Any]]) -> str:
    rack_of = {n["node_id"]: n["rack"] for n in cluster["nodes"]}
    items = []
    for e in events:
        ts = datetime.fromisoformat(e["timestamp_utc"]).astimezone().strftime("%H:%M:%S")
        who = e["node_id"] or "cluster"
        color = _rack_color(cluster, rack_of.get(e["node_id"])) if e["node_id"] else INK
        items.append(f'<div class="ev" style="--rack:{color}"><div class="ev-top"><time>{ts}</time>'
                     f'<span class="kind">{html.escape(EVENT_WORD.get(e["kind"], e["kind"]))}</span>'
                     f'<b>{html.escape(who)}</b></div>{html.escape(e["message"])}</div>')
    return f'<div class="feed">{"".join(items) or "<div class=empty>Quiet so far. Break something!</div>"}</div>'


def _render_live_panel(client: ControllerClient) -> None:
    cluster = _safe(client.get_cluster)
    live = _safe(client.get_transfers_live)
    if not cluster or live is None:
        return
    nodes = cluster["nodes"]
    objs = cluster["objects"]
    agg = live["aggregate"]
    k = st.columns(6)
    k[0].metric("Nodes healthy", f"{sum(n['status'] == 'healthy' for n in nodes)} / {len(nodes)}")
    k[1].metric("Files safe", objs.get("ok", {}).get("count", 0))
    k[2].metric("Files at risk", objs.get("at_risk", {}).get("count", 0))
    k[3].metric("Files lost", objs.get("lost", {}).get("count", 0))
    k[4].metric("Moving right now", len(live["active"]))
    k[5].metric("Data moved so far", _mib(agg["bytes_moved"]))

    left, right = st.columns([3, 2])
    with left:
        st.markdown("#### The cluster, rack by rack")
        st.caption("Coloured edge = rack · bar = how full the node is · a pulsing card is sending or receiving data")
        _render_rack_map(cluster)
    with right:
        st.markdown("#### Files on the move")
        st.caption("Each dark dot is a file travelling between nodes; the number is how far it has got")
        st.plotly_chart(_transfer_graph(cluster, live), key="live_graph")

    st.markdown("#### Transfers in flight")
    if not live["active"]:
        st.caption("Nothing moving right now.")
    for t in live["active"]:
        size = t.get("size_bytes") or 1
        frac = min(1.0, (t.get("bytes_raw") or 0) / size)
        st.progress(frac, text=(
            f"**{t.get('object_name') or t['key'][:8]}** · {t['source']} → {t['target']} ({t.get('link_kind')}) · "
            f"{_mib(t.get('bytes_raw', 0))}/{_mib(size)} · {_kibps(t.get('throughput_bps', 0))} · "
            f"chunk {t.get('chunks', 0)}/{t.get('total_chunks', '?')} · first byte after {t.get('ttfb_ms', 0):.0f} ms · "
            f"RAM in use {format_bytes(t.get('queue_bytes', 0))} (peak {format_bytes(t.get('peak_buffer_bytes', 0))})"
            + (f" · {t['retransmits']} resent" if t.get("retransmits") else "")
        ))

    c1, c2 = st.columns([3, 2])
    with c1:
        st.markdown("#### Did the prediction come true?")
        rec = _safe(client.get_recovery_status, limit=25)
        if rec and rec["jobs"]:
            rows = [{
                "File": j.get("object_name") or j["object_id"][:8],
                "Job": j.get("job_type"),
                "Status": j["status"],
                "From": j["source_node_id"],
                "Predicted": j.get("predicted_target_node_id") or "-",
                "Actually went to": j["target_node_id"] or "-",
                "Match": {True: "✓ yes", False: "✕ no", None: "…"}[j.get("prediction_match")],
                "Speed": _kibps(j.get("throughput_bps")) if j.get("throughput_bps") else "",
                "First byte (ms)": round(j["ttfb_ms"], 1) if j.get("ttfb_ms") else None,
            } for j in rec["jobs"]]
            st.dataframe(pd.DataFrame(rows), hide_index=True, height=300)
            done = [j for j in rec["jobs"] if j.get("prediction_match") is not None]
            if done:
                hit = sum(1 for j in done if j["prediction_match"])
                st.caption(f"Predicted correctly: **{hit} of {len(done)}** finished jobs")
        else:
            st.caption("No recovery jobs yet.")
    with c2:
        st.markdown("#### What just happened")
        events = _safe(client.get_events, limit=14) or []
        st.markdown(_event_feed(cluster, events), unsafe_allow_html=True)


def _step(n: int, text: str, color: str) -> None:
    st.markdown(f'<div class="step" style="--c:{color}"><span>{n}</span>{html.escape(text)}</div>', unsafe_allow_html=True)


def render_live_demo(client: ControllerClient) -> None:
    cluster = _safe(client.get_cluster)
    if not cluster:
        return

    top = st.columns([3.2, 1, 1, 1, 1.1])
    tc = cluster["transfer_config"]
    top[0].markdown(
        f"Links are slowed to **{_kibps(tc.get('intra_rack_bandwidth_bps'))}** inside a rack and "
        f"**{_kibps(tc.get('inter_rack_bandwidth_bps'))}** between racks, so you can watch files move."
    )
    if top[1].button("Reset", icon=":material/restart_alt:", help="Empty every node, clear metadata, heal all damage",
                     width="stretch"):
        if _safe(client.demo_reset):
            st.toast("Cluster reset")
    if top[2].button("Seed files", icon=":material/upload_file:", width="stretch",
                     help="Upload 48 mixed files (text + binary), 2-3 copies each, on different racks"):
        with st.spinner("Uploading and replicating…"):
            r = _safe(client.demo_seed)
        if r:
            st.toast(f"Stored {r['stored']} files ({_mib(r['bytes'])} before replication)")
    auto = top[3].toggle("Auto-heal", value=cluster["auto_heal"],
                         help="Let the controller apply the recommended cure by itself")
    if auto != cluster["auto_heal"]:
        _safe(client.set_autoheal, auto)
    live_on = top[4].toggle("Live (1 s)", value=True, help="Refresh the panel below every second")

    node_ids = [n["node_id"] for n in cluster["nodes"]]
    s1, s2, s3 = st.columns([1, 1.45, 2.1])
    with s1.container(border=True):
        _step(1, "Pick a node", RACK_COLORS[0])
        node = st.selectbox("Node", node_ids, index=node_ids.index("node-7") if "node-7" in node_ids else 0,
                            label_visibility="collapsed")
        info = next(n for n in cluster["nodes"] if n["node_id"] == node)
        st.markdown(f'It lives on <b>{html.escape(info["rack"] or "-")}</b> and is {_pill(info["status"])}',
                    unsafe_allow_html=True)
    with s2.container(border=True):
        _step(2, "Hurt it", RACK_COLORS[1])
        d = st.columns(3)
        dmg = None
        if d[0].button("Slow disk", icon=":material/speed:", width="stretch",
                       help="180 ms I/O latency and 12% read errors: the risk predictor flags it"):
            dmg = "degrade"
        if d[1].button("Corrupt", icon=":material/coronavirus:", width="stretch",
                       help="Silently flip bytes in 3 stored files: the scrubber finds them"):
            dmg = "corrupt"
        if d[2].button("Crash", icon=":material/power_off:", width="stretch", help="The node stops answering"):
            dmg = "crash"
        if dmg and _safe(client.damage_node, node, dmg, 3):
            st.toast(f"{node}: {dmg} injected")
        if st.button("Scrub now", icon=":material/fact_check:", help="Re-hash every copy on this node against its SHA-256"):
            r = _safe(client.scrub_node, node)
            if r:
                st.toast(f"Checked {r['checked']} copies, {len(r['corrupt'])} corrupt")
        if cluster["backend"] == "s3":
            st.caption(f"Or crash it for real: `docker stop {node}`, and later `docker start {node}`")
    with s3.container(border=True):
        _step(3, "Choose the cure", RACK_COLORS[2])
        rec = info["recommendation"]
        st.markdown(f"The controller suggests: **{ACTION_LABEL.get(rec['action'], rec['action'])}**")
        st.markdown(f'<div class="why">{html.escape(rec["why"])}</div>', unsafe_allow_html=True)
        a = st.columns(4)
        chosen = None
        for col, act in zip(a, ("isolate", "cutoff", "repair", "rejoin")):
            if col.button(ACTION_LABEL[act], icon=ACTION_ICON[act], key=f"act_{act}", width="stretch",
                          type="primary" if rec["action"] == act else "secondary"):
                chosen = act
        if chosen:
            r = _safe(client.node_action, node, chosen)
            if r:
                n_jobs = len(r.get("jobs", []))
                st.toast(f"{node}: {chosen} → {n_jobs} job(s)" if chosen != "rejoin" else f"{node} rejoined")

    panel = st.fragment(run_every=1.0 if live_on else None)(_render_live_panel)
    panel(client)


# ---------------------------------------------------------------------------
# Failure prediction
# ---------------------------------------------------------------------------

def render_failure_prediction(client: ControllerClient) -> None:
    st.header("If a node dies, where does its data go?")
    st.caption("The planner replays the exact placement rules the recovery worker will use, object by object, "
               "deducting space as it goes. It is read-only: nothing moves until you act.")
    cluster = _safe(client.get_cluster)
    if not cluster:
        return
    node_ids = [n["node_id"] for n in cluster["nodes"]]
    c = st.columns([1, 1, 2])
    busiest = max(cluster["nodes"], key=lambda n: n["replica_count"])["node_id"]
    node = c[0].selectbox("If this node fails…", node_ids, index=node_ids.index(busiest), key="plan_node")
    mode = c[1].radio("Recovery order", ["priority", "fifo"], horizontal=True, key="plan_mode")
    assume = c[2].toggle("Assume it dies right now (re-replicate from survivors)", value=True,
                         help="Off = predict for its current state (evacuate from it if still readable)")
    plan = _safe(client.get_plan, node, mode, True if assume else None)
    if not plan:
        return
    t = plan["totals"]
    m = st.columns(6)
    m[0].metric("Objects on node", t["objects_on_node"])
    m[1].metric("Must move", t["objects_to_move"])
    m[2].metric("Data to move", _mib(t["bytes_to_move"]))
    m[3].metric("Spread over", f"{t['destinations_used']} nodes")
    m[4].metric("Est. time (1 stream)", f"{t['est_sequential_s']:.1f} s")
    m[5].metric("Est. time (1 stream / dest.)", f"{t['est_parallel_s']:.1f} s")
    if t["lost"]:
        st.error(f"{t['lost']} object(s) would be LOST: no surviving copy on another node.")
    if t["blocked"]:
        st.warning(f"{t['blocked']} object(s) blocked: no healthy node has room after the reserve margin.")

    moves = [i for i in plan["items"] if i["outcome"] == "move"]
    left, right = st.columns([3, 2])
    with left:
        st.subheader("Data flow (read from → written to)")
        if moves:
            srcs = sorted({i["source_node_id"] for i in moves}, key=_num)
            dsts = sorted({i["predicted_target_node_id"] for i in moves}, key=_num)
            labels = [f"read {s}" for s in srcs] + [f"write {d}" for d in dsts]
            idx = {lab: k for k, lab in enumerate(labels)}
            flows: Dict[tuple, int] = {}
            for i in moves:
                key = (idx[f"read {i['source_node_id']}"], idx[f"write {i['predicted_target_node_id']}"])
                flows[key] = flows.get(key, 0) + i["size_bytes"]
            fig = go.Figure(go.Sankey(
                node=dict(label=labels, pad=12, thickness=14,
                          color=[SERIES_1] * len(srcs) + [SERIES_2] * len(dsts)),
                link=dict(source=[a for a, _ in flows], target=[b for _, b in flows],
                          value=[v / 1048576 for v in flows.values()], color="rgba(156,156,156,0.35)",
                          hovertemplate="%{source.label} → %{target.label}: %{value:.2f} MiB<extra></extra>"),
                textfont=dict(size=13, color="#1f1f1f", shadow="none"),
            ))
            fig.update_layout(height=380, margin=dict(l=5, r=5, t=5, b=5), paper_bgcolor="rgba(0,0,0,0)")
            st.plotly_chart(fig, key="sankey")
            st.caption("Blue = nodes the copies are read from · orange = nodes that receive the new copies")
        else:
            st.info("Nothing needs to move.")
    with right:
        st.subheader("Capacity before / after")
        dest = [d for d in plan["destinations"] if d["status"] != "failed"]
        fig = go.Figure()
        fig.add_bar(y=[d["node_id"] for d in dest], x=[100 * d["util_before"] for d in dest], orientation="h",
                    name="used now", marker_color=SERIES_1)
        fig.add_bar(y=[d["node_id"] for d in dest], x=[100 * (d["util_after"] - d["util_before"]) for d in dest],
                    orientation="h", name="incoming", marker_color=SERIES_2,
                    customdata=[[d["incoming_objects"], d["incoming_bytes"] / 1048576] for d in dest],
                    hovertemplate="%{y}: +%{customdata[0]} objects, +%{customdata[1]:.2f} MiB<extra></extra>")
        fig.update_layout(barmode="stack", height=380, margin=dict(l=5, r=5, t=5, b=5),
                          xaxis_title="% of virtual quota", yaxis=dict(autorange="reversed"),
                          legend=dict(orientation="h", y=-0.15), paper_bgcolor="rgba(0,0,0,0)",
                          plot_bgcolor="rgba(0,0,0,0)", bargap=0.25)
        st.plotly_chart(fig, key="capacity_after")

    st.subheader("Object-by-object prediction (in execution order)")
    st.dataframe(pd.DataFrame([{
        "Object": i["object_name"], "Size": format_bytes(i["size_bytes"]), "Criticality": i["criticality"],
        "Priority": i["priority"], "Read from": i["source_node_id"] or "-",
        "→ Predicted node": i["predicted_target_node_id"] or "-", "Rack": i["target_rack"] or "-",
        "Link": i["link_kind"] or "-", "Est. s": i["est_seconds"], "Outcome": i["outcome"], "Why": i["reason"],
    } for i in plan["items"]]), hide_index=True)

    st.subheader("Blast radius of every node (what-if matrix)")
    matrix = _safe(client.get_what_if)
    if matrix:
        df = pd.DataFrame(matrix)
        fig = go.Figure(go.Bar(
            x=df["node_id"], y=df["bytes_to_move"] / 1048576, marker_color=[CRITICAL if l else SERIES_1 for l in df["lost"]],
            text=[f"{l} lost" if l else "" for l in df["lost"]], textposition="outside",
            customdata=df[["objects_to_move", "est_parallel_s", "lost"]],
            hovertemplate="%{x}: %{y:.1f} MiB, %{customdata[0]} objects, ~%{customdata[1]:.1f} s, %{customdata[2]} lost<extra></extra>",
        ))
        fig.update_layout(height=280, margin=dict(l=5, r=5, t=5, b=5), yaxis_title="MiB to re-replicate",
                          paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)")
        st.plotly_chart(fig, key="whatif")
        st.dataframe(df.rename(columns={
            "node_id": "Node", "rack": "Rack", "status": "Status", "objects_on_node": "Objects",
            "objects_to_move": "To move", "bytes_to_move": "Bytes", "lost": "Lost", "blocked": "Blocked",
            "no_move_needed": "Already safe", "est_sequential_s": "Est. s (serial)",
            "est_parallel_s": "Est. s (parallel)", "destinations_used": "Destinations",
        }), hide_index=True)


# ---------------------------------------------------------------------------
# Transfer engine & memory
# ---------------------------------------------------------------------------

FRAME_TABLE = """
| Field | Bytes | Meaning |
|---|---|---|
| `magic` | 4 | `SHSF` (Self-Healing Storage Frame) - rejects garbage |
| `version` | 1 | format version (1) |
| `flags` | 1 | bit 0 = payload is zlib-compressed |
| `seq` | 4 | chunk number, must arrive in order |
| `total` | 4 | total chunks in the object |
| `raw_len` | 4 | chunk size before compression |
| `payload_len` | 4 | bytes that follow the header |
| `sha256(raw)` | 32 | per-chunk checksum, verified after decompression |
| **header** | **54** | then `payload_len` bytes of payload |
"""


def render_transfer_memory(client: ControllerClient) -> None:
    st.header("How a file travels between nodes")
    cluster = _safe(client.get_cluster)
    if not cluster:
        return
    tc = cluster["transfer_config"]
    window_ram = tc["window_chunks"] * (tc["chunk_size_bytes"] + 54)
    m = st.columns(5)
    m[0].metric("Chunk size", format_bytes(tc["chunk_size_bytes"]))
    m[1].metric("In-flight window", f"{tc['window_chunks']} frames", f"≤ {format_bytes(window_ram)} RAM", delta_color="off")
    m[2].metric("Receiver spool in RAM", f"≤ {format_bytes(tc['spool_max_bytes'])}", "then spills to disk", delta_color="off")
    m[3].metric("Intra-rack link", _kibps(tc.get("intra_rack_bandwidth_bps")), f"{tc['intra_rack_latency_ms']} ms latency", delta_color="off")
    m[4].metric("Inter-rack link", _kibps(tc.get("inter_rack_bandwidth_bps")), f"{tc['inter_rack_latency_ms']} ms latency", delta_color="off")

    a, b = st.columns([1, 1])
    with a:
        st.subheader("Intermediate form: the frame")
        st.markdown(
            "A file is **never sent as one blob**. The sender cuts it into chunks and wraps each one in a frame; "
            "the receiver checks and unwraps every frame, rebuilds the file in a spool, and **commits it only if the "
            "whole-file SHA-256 matches the metadata** (atomic rename / single PUT). Compression is per chunk and "
            "kept only when it shrinks the chunk."
        )
        st.markdown(FRAME_TABLE)
    with b:
        st.subheader("Frame inspector")
        objs = _safe(client.list_objects, limit=100)
        items = (objs or {}).get("items", [])
        if not items:
            st.info("Seed demo data first.")
        else:
            names = {f"{o['object_name']} ({format_bytes(o['size_bytes'])})": o["object_id"] for o in items}
            pick = st.selectbox("Object", list(names))
            fr = _safe(client.get_frame, names[pick])
            if fr:
                f = fr["frame"]
                st.markdown(
                    f"Read from **{fr['read_from']}** · {fr['total_chunks']} chunks · header overhead "
                    f"**{fr['header_overhead_pct']:.3f}%** · first chunk {'**compressed**' if f['compressed'] else '**sent raw** (incompressible)'} "
                    f"{f['raw_len']:,} → {f['payload_len']:,} bytes"
                )
                st.code(
                    f"magic={f['magic']} version={f['version']} flags={f['flags']:#04x} seq={f['seq']} total={f['total_chunks']}\n"
                    f"raw_len={f['raw_len']} payload_len={f['payload_len']} frame_len={f['frame_len']}\n"
                    f"chunk_sha256={f['chunk_sha256']}\n\nheader (54 B):\n{f['header_hex']}\n\npayload starts:\n{f['payload_preview_hex']} …",
                    language="text",
                )

    st.subheader("Measured transfers")
    rec = _safe(client.get_recovery_status, limit=200)
    jobs = [j for j in (rec or {}).get("jobs", []) if j.get("throughput_bps")]
    if not jobs:
        st.info("No finished transfers yet: run the Live Demo.")
        return
    df = pd.DataFrame([{
        "object": j.get("object_name") or j["object_id"][:8], "link": j.get("link_type") or "flat",
        "size": j["bytes_transferred"], "wire": j["wire_bytes"], "ratio": j.get("compression_ratio"),
        "duration_ms": j.get("duration_ms"), "ttfb_ms": j.get("ttfb_ms"), "rate": j["throughput_bps"],
        "peak_buffer": j.get("peak_buffer_bytes"), "retransmits": j.get("retransmits"),
        "route": f"{j['source_node_id']} → {j['target_node_id']}",
    } for j in jobs])
    ttfb = df["ttfb_ms"].dropna()
    raw, wire = df["size"].sum(), df["wire"].fillna(df["size"]).sum()
    k = st.columns(6)
    k[0].metric("Completed", len(df))
    k[1].metric("Mean effective rate", _kibps(df["rate"].mean()))
    k[2].metric("Mean first byte (latency)", f"{ttfb.mean():.0f} ms" if len(ttfb) else "-")
    k[3].metric("p95 first byte", f"{ttfb.quantile(0.95):.0f} ms" if len(ttfb) else "-")
    k[4].metric("Wire bytes saved", _mib(max(0, raw - wire)), f"{100 * (raw - wire) / raw:.0f}%" if raw else None,
                delta_color="off")
    k[5].metric("Chunks resent", int(df["retransmits"].fillna(0).sum()))
    c1, c2 = st.columns(2)
    with c1:
        fig = go.Figure()
        for kind, color in (("intra-rack", SERIES_1), ("inter-rack", SERIES_2), ("flat", MUTED)):
            sub = df[df["link"] == kind]
            if len(sub):
                fig.add_scatter(x=sub["size"] / 1048576, y=sub["rate"] / 1024, mode="markers", name=kind,
                                marker=dict(size=10, color=color, line=dict(color="#ffffff", width=1)),
                                customdata=sub[["object", "ratio", "route"]],
                                hovertemplate="%{customdata[0]}<br>%{customdata[2]}<br>%{y:.0f} KiB/s · ×%{customdata[1]} compression<extra></extra>")
        for kind, color in (("intra-rack", SERIES_1), ("inter-rack", SERIES_2)):
            bw = tc.get(f"{kind.split('-')[0]}_rack_bandwidth_bps")
            if bw:
                fig.add_hline(y=bw / 1024, line=dict(color=color, dash="dot", width=1),
                              annotation_text=f"{kind} link speed", annotation_position="top left")
        fig.update_layout(height=320, margin=dict(l=5, r=5, t=30, b=5), title="Effective rate vs object size",
                          xaxis_title="object size (MiB)", yaxis_title="KiB/s", legend=dict(orientation="h", y=-0.25),
                          paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)")
        st.plotly_chart(fig, key="rate")
        st.caption("Points above a link line are compressible text: fewer wire bytes, so more file per second.")
    with c2:
        fig = go.Figure()
        fig.add_scatter(x=df["size"] / 1048576, y=df["peak_buffer"] / 1048576, mode="markers", name="peak RAM per transfer",
                        marker=dict(size=10, color=SERIES_1, line=dict(color="#ffffff", width=1)),
                        customdata=df[["object"]], hovertemplate="%{customdata[0]}: %{y:.2f} MiB peak<extra></extra>")
        bound = (window_ram + tc["chunk_size_bytes"] + 54 + tc["spool_max_bytes"]) / 1048576
        fig.add_hline(y=bound, line=dict(color=CRITICAL, dash="dash", width=1.5),
                      annotation_text=f"design bound {bound:.2f} MiB", annotation_position="top left")
        fig.update_layout(height=320, margin=dict(l=5, r=5, t=30, b=5), title="Memory stays bounded as files grow",
                          xaxis_title="object size (MiB)", yaxis_title="peak buffer (MiB)", showlegend=False,
                          paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)")
        st.plotly_chart(fig, key="memory")
        st.caption("Above the spool limit the receiver spills to disk, so RAM stops growing with file size.")
    st.dataframe(df.assign(size=df["size"].map(format_bytes), wire=df["wire"].map(format_bytes),
                           rate=df["rate"].map(_kibps), peak_buffer=df["peak_buffer"].map(format_bytes)),
                 hide_index=True)

    st.subheader("Storage capacity management (virtual quotas)")
    nodes = sorted(cluster["nodes"], key=lambda n: _num(n["node_id"]))
    reserve = cluster["reserve_margin_bytes"]
    fig = go.Figure()
    fig.add_bar(x=[n["node_id"] for n in nodes], y=[n["used_bytes"] / 1048576 for n in nodes], name="used", marker_color=SERIES_1)
    fig.add_bar(x=[n["node_id"] for n in nodes], y=[max(0, n["free_bytes"] - reserve) / 1048576 for n in nodes],
                name="free for placement", marker_color="rgba(37,125,224,0.25)")
    fig.add_bar(x=[n["node_id"] for n in nodes], y=[min(reserve, n["free_bytes"]) / 1048576 for n in nodes],
                name="reserve margin (never filled)", marker_color=MUTED)
    fig.update_layout(barmode="stack", height=300, margin=dict(l=5, r=5, t=5, b=5), yaxis_title="MiB",
                      legend=dict(orientation="h", y=-0.2), paper_bgcolor="rgba(0,0,0,0)", plot_bgcolor="rgba(0,0,0,0)")
    st.plotly_chart(fig, key="capacity")


def render_how_it_works() -> None:
    doc = Path(__file__).resolve().parent.parent / "docs" / "SCALE_OUT_DESIGN.md"
    if doc.is_file():
        st.markdown(doc.read_text(encoding="utf-8"))
    else:
        st.info("docs/SCALE_OUT_DESIGN.md not found.")
