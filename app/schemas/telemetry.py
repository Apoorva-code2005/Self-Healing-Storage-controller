from __future__ import annotations

from typing import Dict, Optional
from pydantic import BaseModel, Field


class PredictionResponse(BaseModel):
    prediction_id: str
    node_id: str
    timestamp_utc: str
    risk_score: float
    model_name: str
    model_version: str
    target_horizon: Optional[str] = None
    anomaly_flag: bool
    explanation: Optional[str] = None


class SimulateFailureRequest(BaseModel):
    scenario_name: str = Field(..., description="Name or identifier of the scenario in config/scenarios/")
    advance_ticks: Optional[int] = Field(default=None, description="Number of ticks to simulate (defaults to end of faults + 2)")
    seed: Optional[int] = Field(default=None, description="Optional seed override for repeatable telemetry")


class SimulateFailureResponse(BaseModel):
    scenario_id: str
    name: str
    prediction_outcome: str
    seed: int
    ticks_simulated: int
    alarm_tick: Optional[int] = None
    failure_tick: Optional[int] = None
    measured_lead_time_s: Optional[float] = None
    node_statuses: Dict[str, str] = Field(default_factory=dict)


class TelemetryIngestRequest(BaseModel):
    node_id: str = Field(..., description="Target storage node ID (e.g. node-2)")
    serial_number: Optional[str] = Field(default=None, description="Backblaze drive serial number")
    date: Optional[str] = Field(default=None, description="Original Backblaze record date (YYYY-MM-DD)")
    timestamp_utc: Optional[str] = Field(default=None, description="UTC timestamp override")
    source_type: str = Field(default="replayed", description="observed, simulated, or replayed")
    latency_ms: float = Field(default=5.0, ge=0.0)
    error_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    load_metric: float = Field(default=0.1, ge=0.0)
    reachable: bool = Field(default=True)
    failure: int = Field(default=0, ge=0, le=1)
    auto_fence_on_failure: bool = Field(default=False)
    smart_5_raw: float = Field(default=0.0)
    smart_9_raw: float = Field(default=0.0)
    smart_187_raw: float = Field(default=0.0)
    smart_194_raw: float = Field(default=28.0)
    smart_197_raw: float = Field(default=0.0)
    smart_198_raw: float = Field(default=0.0)


class TelemetryIngestResponse(BaseModel):
    node_id: str
    node_status: str
    prediction: PredictionResponse
    ring_buffer: Dict[str, object] = Field(default_factory=dict)
