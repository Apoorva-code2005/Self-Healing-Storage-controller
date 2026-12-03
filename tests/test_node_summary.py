"""Details > Nodes: every node is counted, and the table shows real, readable values."""
from __future__ import annotations

from fastapi.testclient import TestClient
from streamlit.testing.v1 import AppTest

from app.config import AppConfig, AppInfo, NodeConfig
from app.db.connection import create_connection
from app.db.repository import sync_nodes
from app.db.schema import run_migrations
from app.main import create_app, get_adapter, get_db_session
from app.services.remediation import inject_damage, monitor_tick
from app.services.scenario_clock import ScenarioClock
from app.storage.adapter import InMemoryStorageAdapter


def _nodes_script():
    from dashboard import app

    class FakeClient:
        def get_nodes(self):
            states = ["healthy", "degraded", "failed", "fenced", "cut_off", "quarantined", "repairing"]
            return [{"node_id": f"node-{i}", "status": s} for i, s in enumerate(states, 1)]

    app.render_node_overview(FakeClient())


def test_every_unhealthy_state_is_counted():
    page = AppTest.from_function(_nodes_script, default_timeout=30).run()

    assert not page.exception
    tiles = {m.label: m.value for m in page.metric}
    assert tiles["Total Nodes"] == "7"
    assert tiles["Healthy"] == "1"
    assert tiles["Degraded"] == "1"
    assert tiles["Out of service"] == "5"


def _table_script():
    from dashboard import app

    class FakeClient:
        def get_nodes(self):
            return [
                {"node_id": "node-1", "status": "degraded", "reachable": True, "error_rate": 0.12},
                {"node_id": "node-2", "status": "cut_off", "reachable": False, "fenced": True, "error_rate": None},
            ]

    app.render_node_overview(FakeClient())


def test_table_shows_error_rate_and_short_connectivity():
    page = AppTest.from_function(_table_script, default_timeout=30).run()

    assert not page.exception
    table = page.dataframe[0].value
    assert list(table["Error Rate"]) == ["0.120", "n/a"]
    assert list(table["Connectivity"]) == ["✓ Reachable", "✕ Fenced"]


def test_nodes_api_reports_latest_error_rate():
    nodes = [NodeConfig(id="node-1", name="n1", endpoint_url="http://x")]
    cfg = AppConfig(app=AppInfo(worker_enabled=False, scrub_batch=0), nodes=nodes)
    db = create_connection(":memory:")
    run_migrations(db)
    sync_nodes(db, nodes)
    adapter = InMemoryStorageAdapter(nodes)
    app = create_app(cfg=cfg, adapter=adapter, db_conn=db)
    app.dependency_overrides[get_db_session] = lambda: db
    app.dependency_overrides[get_adapter] = lambda: adapter
    client = TestClient(app)

    inject_damage(db, adapter, "node-1", "degrade")
    monitor_tick(db, adapter, cfg, ScenarioClock())

    assert client.get("/nodes").json()[0]["error_rate"] == 0.12
