"""With no files stored, damaging a node moves nothing, so the Demo tab says to seed first."""
from __future__ import annotations

import pytest
from streamlit.testing.v1 import AppTest


def _demo_script(files):
    from dashboard import scale_views

    class FakeClient:
        def get_cluster(self):
            node = {"node_id": "node-7", "rack": "rack-B", "status": "healthy",
                    "recommendation": {"action": "none", "why": ""}}
            objects = {"ok": {"count": files, "bytes": 1}} if files else {}
            return {"nodes": [node], "objects": objects}

    scale_views._render_steps(FakeClient())


@pytest.mark.parametrize("files, warned", [(0, True), (48, False)])
def test_warns_only_when_there_are_no_files(files, warned):
    page = AppTest.from_function(_demo_script, args=(files,), default_timeout=30).run()

    assert not page.exception
    assert any("Seed files" in w.value for w in page.warning) is warned
