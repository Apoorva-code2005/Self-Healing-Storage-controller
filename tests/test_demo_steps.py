"""The Demo tab's step panels must show a node's state as it is after a click, not before it."""
from __future__ import annotations

import pytest
from streamlit.testing.v1 import AppTest


def _demo_script():
    import streamlit as st

    from dashboard import scale_views

    class FakeClient:
        def get_cluster(self):
            down = st.session_state.get("crashed", False)
            node = {
                "node_id": "node-7", "rack": "rack-B", "status": "failed" if down else "healthy",
                "recommendation": {"action": "cutoff" if down else "none", "why": ""},
                "virtual_capacity_bytes": 100, "used_bytes": 10, "latency_ms": 1.0, "risk_score": 0.0,
                "replica_count": 1, "corrupt_replicas": 0, "active_jobs": 0,
            }
            return {"nodes": [node], "racks": ["rack-B"], "backend": "s3", "auto_heal": False,
                    "transfer_config": {}, "objects": {}}

        def damage_node(self, node_id, kind, count):
            st.session_state["crashed"] = True
            return {"ok": True}

        def get_transfers_live(self):
            return {"active": [], "recent": [], "aggregate": {"bytes_moved": 0}}

        def get_recovery_status(self, limit):
            return {"jobs": []}

        def get_events(self, limit):
            return []

    scale_views.render_live_demo(FakeClient())


@pytest.mark.parametrize("live", [True, False])
def test_step_panels_update_on_the_same_click(live):
    app = AppTest.from_function(_demo_script, default_timeout=30).run()
    next(t for t in app.toggle if t.label == "Live (1 s)").set_value(live).run()
    next(b for b in app.button if b.label == "Crash").click().run()

    assert not app.exception
    text = [m.value for m in app.markdown]
    picked = next(t for t in text if t.startswith("It lives on"))
    assert "Down" in picked
    assert "The controller suggests: **Cut off**" in text
