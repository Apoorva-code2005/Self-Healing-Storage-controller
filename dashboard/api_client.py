"""dashboard/api_client.py

Client functions and data formatting utilities for the Streamlit dashboard.
Interacts with the FastAPI controller REST endpoints.
"""
from __future__ import annotations

from typing import Any, Dict, List, Optional
import requests


def format_bytes(b: Optional[int | float]) -> str:
    """Formats raw bytes into a human-readable string (KiB, MiB, GiB)."""
    if b is None or b < 0:
        return "0 B"
    val = float(b)
    for unit in ["B", "KiB", "MiB", "GiB", "TiB"]:
        if val < 1024.0 or unit == "TiB":
            return f"{val:.1f} {unit}" if unit != "B" else f"{int(val)} B"
        val /= 1024.0
    return f"{b} B"


def format_risk_level(score: Optional[float]) -> str:
    """Classifies numerical risk into descriptive categories."""
    if score is None:
        return "UNKNOWN"
    if score >= 0.8:
        return "CRITICAL"
    if score >= 0.5:
        return "HIGH"
    if score >= 0.2:
        return "MEDIUM"
    return "LOW"


class ControllerClient:
    """HTTP client for interacting with the Self-Healing Storage Controller."""

    def __init__(self, base_url: str = "http://127.0.0.1:8000", timeout: float = 5.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def get_health(self) -> Dict[str, Any]:
        resp = requests.get(f"{self.base_url}/health", timeout=self.timeout)
        resp.raise_for_status()
        return resp.json()

    def get_nodes(self) -> List[Dict[str, Any]]:
        resp = requests.get(f"{self.base_url}/nodes", timeout=self.timeout)
        resp.raise_for_status()
        return resp.json()

    def get_predictions(
        self, limit: int = 50, node_id: Optional[str] = None
    ) -> List[Dict[str, Any]]:
        params: Dict[str, Any] = {"limit": limit}
        if node_id:
            params["node_id"] = node_id
        resp = requests.get(f"{self.base_url}/predictions", params=params, timeout=self.timeout)
        resp.raise_for_status()
        return resp.json()

    def get_priority_objects(
        self,
        node_id: Optional[str] = None,
        gamma: float = 0.0,
        use_rate: bool = False,
        limit: int = 50,
    ) -> Dict[str, Any]:
        params: Dict[str, Any] = {
            "gamma": gamma,
            "use_rate": use_rate,
            "limit": limit,
        }
        if node_id:
            params["node_id"] = node_id
        resp = requests.get(f"{self.base_url}/priority", params=params, timeout=self.timeout)
        resp.raise_for_status()
        return resp.json()

    def get_recovery_status(self, limit: int = 50) -> Dict[str, Any]:
        resp = requests.get(
            f"{self.base_url}/recovery/status", params={"limit": limit}, timeout=self.timeout
        )
        resp.raise_for_status()
        return resp.json()

    def trigger_recovery(self, node_id: str, mode: str = "priority") -> Dict[str, Any]:
        resp = requests.post(
            f"{self.base_url}/recovery/{node_id}",
            params={"mode": mode},
            timeout=self.timeout,
        )
        resp.raise_for_status()
        return resp.json()

    # ------------------------------------------------------------------
    # Scale-out: cluster, prediction, damage, remediation, transfers
    # ------------------------------------------------------------------
    def _get(self, path: str, **params: Any) -> Any:
        resp = requests.get(f"{self.base_url}{path}", params=params or None, timeout=self.timeout)
        resp.raise_for_status()
        return resp.json()

    def _post(self, path: str, timeout: Optional[float] = None, **params: Any) -> Any:
        resp = requests.post(f"{self.base_url}{path}", params=params or None, timeout=timeout or self.timeout)
        if resp.status_code >= 400:
            try:
                detail = resp.json().get("detail")
            except ValueError:
                detail = resp.text
            raise RuntimeError(f"{resp.status_code}: {detail}")
        return resp.json()

    def get_cluster(self) -> Dict[str, Any]:
        return self._get("/cluster")

    def get_plan(self, node_id: str, mode: str = "priority", assume_failed: Optional[bool] = True) -> Dict[str, Any]:
        params: Dict[str, Any] = {"mode": mode}
        if assume_failed is not None:
            params["assume_failed"] = str(assume_failed).lower()
        return self._get(f"/plan/{node_id}", **params)

    def get_what_if(self) -> List[Dict[str, Any]]:
        return self._get("/what-if")

    def damage_node(self, node_id: str, kind: str, count: int = 3) -> Dict[str, Any]:
        return self._post(f"/nodes/{node_id}/damage", kind=kind, count=count)

    def node_action(self, node_id: str, action: str) -> Dict[str, Any]:
        return self._post(f"/nodes/{node_id}/{action}", timeout=30)

    def scrub_node(self, node_id: str) -> Dict[str, Any]:
        return self._post(f"/nodes/{node_id}/scrub", timeout=30)

    def set_autoheal(self, enabled: bool) -> Dict[str, Any]:
        return self._post("/autoheal", enabled=str(enabled).lower())

    def get_events(self, limit: int = 30) -> List[Dict[str, Any]]:
        return self._get("/events", limit=limit)

    def get_transfers_live(self) -> Dict[str, Any]:
        return self._get("/transfers/live")

    def get_frame(self, object_id: str) -> Dict[str, Any]:
        return self._get(f"/transfers/frame/{object_id}")

    def list_objects(self, limit: int = 100) -> Dict[str, Any]:
        return self._get("/objects", limit=limit)

    def demo_seed(self, count: int = 48) -> Dict[str, Any]:
        return self._post("/demo/seed", timeout=120, count=count)

    def demo_reset(self) -> Dict[str, Any]:
        return self._post("/demo/reset", timeout=60)

    def simulate_failure(
        self, scenario_name: str, advance_ticks: int = 5, seed: int = 42
    ) -> Dict[str, Any]:
        payload = {
            "scenario_name": scenario_name,
            "advance_ticks": advance_ticks,
            "seed": seed,
        }
        resp = requests.post(
            f"{self.base_url}/simulate-failure",
            json=payload,
            timeout=self.timeout,
        )
        resp.raise_for_status()
        return resp.json()

    def get_memory_metrics(self) -> Dict[str, Any]:
        """Fetches L1/L2 memory telemetry from GET /metrics/memory.

        Never raises: if the controller is unreachable or predates the
        endpoint, returns {"available": False, "error": "..."}.
        """
        try:
            resp = requests.get(f"{self.base_url}/metrics/memory", timeout=self.timeout)
            resp.raise_for_status()
            data = resp.json()
        except Exception as exc:  # network error, 404, bad JSON
            return {"available": False, "error": str(exc)}
        if not isinstance(data, dict):
            return {"available": False, "error": "Unexpected response format"}
        data.setdefault("available", True)
        return data

    def upload_object(
        self,
        filename: str,
        data: bytes,
        criticality: int = 4,
        required_replica_count: int = 2,
        target_node_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Uploads a file to POST /objects with optional target_node_id placement."""
        params: Dict[str, Any] = {}
        if target_node_id:
            params["target_node_id"] = target_node_id
        resp = requests.post(
            f"{self.base_url}/objects",
            params=params,
            files={"file": (filename, data, "application/octet-stream")},
            data={
                "criticality": str(criticality),
                "required_replica_count": str(required_replica_count),
            },
            timeout=max(self.timeout, 30.0),
        )
        resp.raise_for_status()
        return resp.json()

    def ingest_telemetry(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        """Posts a single real-time SMART telemetry record to POST /telemetry/ingest."""
        resp = requests.post(
            f"{self.base_url}/telemetry/ingest",
            json=payload,
            timeout=self.timeout,
        )
        resp.raise_for_status()
        return resp.json()
