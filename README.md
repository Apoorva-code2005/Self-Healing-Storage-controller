# Self-Healing Object Storage (Phase 3)

Implementation for the prototype self-healing storage system based on `docs/PRD.md`.

## Scale-out: 15 nodes, 3 racks, live self-healing demo

Full design and measured numbers: [docs/SCALE_OUT_DESIGN.md](docs/SCALE_OUT_DESIGN.md) (also the dashboard's *How it works* tab).

- **15 nodes in 3 racks** (`config/default.yaml`); every upload writes 2 copies (3 for criticality 5) on **different racks**.
- **Failure prediction**: `GET /plan/{node}` replays the worker's own placement rules, so the predicted destination is where the copy actually lands; `GET /what-if` covers every node.
- **Transfer engine** (`app/services/transfer.py`): files move as 64 KiB **SHSF frames** (54-byte header, per-chunk zlib, per-chunk SHA-256), through a 4-frame window, into a spool that moves to disk above 1 MiB. Nothing is committed unless the whole-file SHA-256 matches. Rate, TTFB, retransmits and peak RAM are recorded on every job.
- **Three remediations** (`app/services/remediation.py`), each with its own way back:

| Action | What happens to the node | How it comes back (`POST /nodes/{id}/rejoin`) |
|---|---|---|
| **Isolate** (`/isolate`) | Kept readable; its data is copied out | Scrub, then delete the copies that now exist elsewhere |
| **Cut off** (`/cutoff`) | Fenced; its copies are marked stale; data is rebuilt from the other copies | Wiped, except any last copy that still passes its SHA-256 check |
| **Repair** (`/repair`) | Kept in place; bad copies are fetched again from peers | Comes back automatically once every repair job has been verified |

**Live demo on Docker** (15 real MinIO/Silo storage containers + API + dashboard):
```bash
docker compose up -d --build          # then open http://localhost:8501
docker stop node-7                    # a real crash: the controller notices within ~5 s
docker start node-7                   # bring it back, then press "Rejoin" in the dashboard
docker compose down                   # stop (add -v to delete all stored data)
```
In the dashboard: **Seed files**, pick a node, **Slow disk / Corrupt / Crash** it, then press the highlighted cure
and watch the files move on the rack map. To show it to someone remotely (temporary link from your laptop) or put it
on a cloud VM, see [docs/DEPLOY.md](docs/DEPLOY.md).

Without Docker (one folder per node under `data/nodes/`, `STORAGE_BACKEND=local`):
```bash
uvicorn app.main:app --host 127.0.0.1 --port 8000
streamlit run dashboard/app.py
```

---

## Features Implemented

### Phase 1: Foundation
- **Repo Skeleton**: Structured according to PRD Section 20.
- **Independent Storage Nodes**: Docker Compose configuration running independent MinIO/Silo instances (now 15, used when `STORAGE_BACKEND=s3`) with dedicated volumes.
- **Storage Adapter**: `boto3` client wrapper with per-node connectivity verification and fencing controls (Section 7.1).
- **FastAPI Controller**: `GET /health` and `GET /nodes`.
- **Automated Tests**: Unit and integration tests for configuration and reachability.

### Phase 2: Metadata Store, Virtual Capacity, & Object Lifecycle
- **SQLite Metadata Store**: WAL mode and busy timeout with versioned migrations for `Node`, `Object`, and `Replica` tables (no ORM migration library).
- **Virtual Capacity Accounting**: Controller-enforced per-node virtual quotas (`free_bytes = virtual_capacity_bytes - sum(replica sizes)`). Rejects writes that exceed quota with HTTP 507.
- **Initial Placement**: Automatically selects reachable node with the highest free virtual capacity.
- **Object Upload (`POST /objects`)**: Streams multipart upload, computes SHA-256 hash while streaming, validates filenames (blocks traversal, control chars), uses `object_id` as storage key, and creates authoritative verified replica records.
- **Object Download (`GET /objects/{object_id}/download`)**: Streams content from healthy reachable replica, updates last access time, increments `access_count`, and normalizes access frequency using `log(1 + count) / log(1 + max_count)`.
- **Paginated Objects List (`GET /objects`)**: Returns object metadata and replica states with `limit`, `offset`, and `total`.
- **Node Capacity Reporting (`GET /nodes`)**: Now includes `virtual_capacity_bytes`, `free_bytes`, node `status`, and `risk_score`.

### Phase 3: Telemetry, Baseline Risk Detection, & Failure Simulation
- **Telemetry Ingestion & Storage**: Records observed adapter connectivity/latency and synthetic telemetry (`latency_ms`, `error_rate`, `load_metric`, `reachable`, `source_type`) in SQLite `telemetry` table.
- **Deterministic Scenario Clock**: `app/services/scenario_clock.py` provides fixed 1s tick simulation without real sleeping.
- **Scenario Configurations**: Declarative synthetic scenarios in `config/scenarios/` with deterministic PRNG seeds covering `true_alarm`, `false_alarm`, and `missed` failure predictions.
- **Baseline Risk Detector**: Evaluates latency and error rate against thresholds (from `config/default.yaml`), flags anomalies, computes risk scores in `[0, 1]`, and records explanations in `predictions` table.
- **Failure Injection Engine (`POST /simulate-failure`)**: Executes named scenarios using adapter software fencing for hard failure; protected outside `ENV=development`.
- **Predictions API (`GET /predictions`)**: Lists latest predictions and anomaly flags with trigger explanations.
- **Structured JSON Logging**: Emits clean structured JSON logs for telemetry, anomaly, and failure injection events (no secrets).

---

## Setup & Run Instructions

### 1. Environment Setup
```bash
# Create and activate virtual environment
python3 -m venv .venv
source .venv/bin/activate

# Install dependencies
pip install -r requirements.txt

# Copy environment template
cp .env.example .env
```

### 2. Start Storage Services (MinIO / Silo)
*(Do not run via automated tools per instructions; run in terminal directly)*
```bash
# Only for STORAGE_BACKEND=s3: start 15 independent storage nodes in background
docker compose up -d

# Check status of containers
docker compose ps
```

MinIO S3 API Endpoints:
- Node 1: `http://127.0.0.1:9001` (Console: `http://127.0.0.1:9091`)
- Node 2: `http://127.0.0.1:9002` (Console: `http://127.0.0.1:9092`)
- Node 3: `http://127.0.0.1:9003` (Console: `http://127.0.0.1:9093`)
- ... Node N: `http://127.0.0.1:(9000+N)` (Console: `(9090+N)`), up to Node 15 on `:9015` / `:9105`

Default Dev Credentials: `minioadmin` / `minioadmin`

### 3. Run Tests
```bash
pytest -v
```

### 4. Start the Application Server
```bash
uvicorn app.main:app --host 127.0.0.1 --port 8000 --reload
```

### 5. Verify Endpoints & cURL Examples

#### Health check
```bash
curl http://127.0.0.1:8000/health
```

#### Storage nodes status (with virtual capacity, status & risk score)
```bash
curl http://127.0.0.1:8000/nodes
```

#### Upload an Object (POST /objects)
```bash
curl -X POST http://127.0.0.1:8000/objects \
  -F "file=@example.txt" \
  -F "criticality=4" \
  -F "required_replica_count=2"
```

#### Download an Object (GET /objects/{object_id}/download)
```bash
curl -OJ http://127.0.0.1:8000/objects/<object_id>/download
```

#### Simulate Failure (POST /simulate-failure)
```bash
# Trigger a named scenario (e.g. true_alarm, false_alarm, missed_prediction)
curl -X POST http://127.0.0.1:8000/simulate-failure \
  -H "Content-Type: application/json" \
  -d '{"scenario_name": "true_alarm"}'
```

#### Query Predictions & Anomaly Explanations (GET /predictions)
```bash
curl "http://127.0.0.1:8000/predictions?limit=10"
```

#### Trigger Evacuation / Recovery (POST /recovery/{node_id})
```bash
# Request recovery evacuation for a node in priority or fifo mode (default: priority)
curl -X POST "http://127.0.0.1:8000/recovery/node-1?mode=priority"
```

#### Query Recovery Status (GET /recovery/status)
```bash
# Query recent migration jobs and status counts
curl "http://127.0.0.1:8000/recovery/status?limit=50"
```

### 6. Launch the Observability Dashboard (Streamlit)
```bash
streamlit run dashboard/app.py
```

### 7. Teardown Storage Services
```bash
docker compose down -v
```

