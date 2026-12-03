# Scale-out design: 15 nodes, prediction, transfer, memory, remediation

This document explains how the self-healing storage controller works at 15 nodes. Each section answers one design question and names the code that implements it. Every number below comes from a real run of the live demo; the tests that check each claim are listed at the end.

```
                         +---------------------------------------------+
   client ── upload ───► |  Controller (FastAPI)                       |
                         |   placement · planner · transfer engine     |
   dashboard ◄─ JSON ──  |   health monitor + scrubber · job worker    |
                         |   metadata: SQLite (WAL)                    |
                         +----+-----------------+-----------------+----+
                              |                 |                 |
                 rack-A (5 nodes)   rack-B (5 nodes)   rack-C (5 nodes)
                 node-1 … node-5    node-6 … node-10   node-11 … node-15
                 768 KiB/s, 2 ms inside a rack · 384 KiB/s, 12 ms between racks
```

* **Nodes:** 15 storage nodes in 3 racks (failure domains), each with a 64 MiB virtual quota (small on purpose, so the demo data visibly fills it) (`config/default.yaml`).
* **Backends:** `s3` is what `docker compose up -d --build` runs: 15 separate MinIO/Silo containers (`node-1` … `node-15`), the controller API and the dashboard, 17 containers in all. The API reaches each node by its container name (`NODE_ENDPOINT_TEMPLATE=http://{id}:9000`). `local` (default outside Docker) gives each node its own folder under `data/nodes/<node>/`. `memory` is used by the tests.
* **Real crashes (Docker):** `docker stop node-7` really kills that storage server. The health monitor probes every node every 2 s; the stopped container fails its probe and the node shows as **Down** with **Cut off** recommended within about 5 s (measured). Request handlers read the monitor's last probe instead of probing themselves, so the dashboard stays at ~10 ms per call even while a node's name takes seconds to fail DNS.
* **Replication:** every object is written to 2 nodes on 2 different racks. Criticality-5 objects get 3 copies, one per rack.

---

## 1. If a node fails, where does its data go? (and can we predict it?)

### Placement rules (`app/services/placement.py · select_destinations`)
A node is a valid destination only if all of these hold:
1. It is not the node being drained.
2. Its status is `healthy`. Degraded, isolated, repairing, failed and cut-off nodes are excluded.
3. It does not already hold a good copy of the object (two copies on one node add no redundancy).
4. Its risk score is ≤ 0.5 and its load is ≤ 0.8.
5. Its free space, minus the reserve margin (8 MiB), is at least the object's size.

The valid destinations are then ranked:
1. **A rack that has no good copy yet.** HDFS and Ceph use the same failure-domain rule, so losing a whole rack still leaves a copy.
2. **Most free space.** This balances the load.
3. **node_id.** This makes ties deterministic.

### The prediction (`app/services/planner.py · predict_recovery`)
The planner does not guess. It runs the worker's own decision procedure in advance:

1. List the objects that have a copy on the failing node.
2. Order them the way the jobs will run: priority score (criticality, access frequency, node risk, redundancy) or FIFO.
3. Choose a read source for each object:
   * the node itself, if it is still readable (an **evacuation**), or
   * the first surviving healthy replica (a **re-replication**), or
   * none, in which case the object is predicted **LOST**.
4. Call the same `select_destinations`.
5. **Deduct the object's size from the chosen node's free space.** The next object then sees the cluster as it will be at that moment.

The worker runs jobs one at a time in the same order, so prediction and reality match. Each job stores `predicted_target_node_id` next to the real `target_node_id`, and the dashboard shows whether they matched.

**Measured result:** crashing node-7 and cutting it off produced 7 re-replications, and **7/7 landed on the predicted node**. Isolating node-3 also gave 7/7. The test `test_predicted_destinations_match_actual` repeats this on a 60-object cluster for both cases.

**What-if matrix** (`GET /what-if`, Failure Prediction tab): the planner runs for every node as if it died now. It reports the bytes that would move, the estimated recovery time, and any objects that would be lost. With copies on 2+ racks, no single node failure loses data.

**Recovery-time estimate:** `latency + (size + chunks × 54 B) / link bandwidth + chunks × source read delay`. It assumes no compression (the worst case). For node-7 the estimate was 16.1 s; the actual time was about 11.6 s because text compressed. The planner also reports a parallel estimate (one stream per destination, so the busiest destination sets the finish time): 3.9 s.

---

## 2. How is memory managed?

### a) RAM per transfer is bounded (`app/services/transfer.py`)

* **Two threads.** A sender thread reads and encodes chunks; a receiver thread decodes and writes them.
* **Bounded queue.** The two threads are joined by a queue that holds at most `window_chunks = 4` frames.
* **Backpressure.** When the network is slower than the disk, the queue fills and the sender blocks. This is the same idea as a TCP window.
* **Receiver spool.** The receiver writes into a `SpooledTemporaryFile` that stays in RAM up to 1 MiB, then spills to disk.
* **Bound:** peak RAM ≤ 4 × (64 KiB + 54 B) + one frame + 1 MiB ≈ **1.3 MiB per transfer, whatever the file size.**
* **Measured:** the Transfer & Memory tab plots peak buffer against object size. Peaks flatten at the bound. The test `test_transfer_bounded_memory_and_spill` checks a 3 MiB file through a 256 KiB spool.
* **Bug fixed:** the old S3 `copy_object` read the whole object into one `BytesIO`. It now goes through the same streaming engine.

### b) Storage capacity is accounted (`app/db/repository.py`)

* **Per-node accounting:** each node has a virtual quota, and `used = Σ size of copies on it`, computed in SQL.
* **Writes:** a write needs `free ≥ size`. A recovery placement needs `free − reserve ≥ size`, so recovery can never fill a node completely.
* **Prediction:** the planner shows every node's utilisation before and after a failure, as stacked bars.
* **Host disk guard:** the local backend refuses any write that would leave the real disk with less than 128 MiB free. Virtual quotas are simulated; the laptop's disk is not.

### c) Metadata

* **Storage:** SQLite in WAL mode keeps metadata on disk, not in RAM.
* **Connections:** the job worker and the health monitor each get their own connection, so a long transfer never blocks the API.

---

## 3. What is the transfer rate?

The links are modeled per pair of nodes (`link_between`). In real-time mode the receiver paces itself against the wall clock, so the measured rate is real elapsed time.

| Link | Bandwidth | Latency |
|---|---|---|
| inside a rack (top-of-rack switch) | 768 KiB/s | 2 ms |
| between racks (shared uplink) | 384 KiB/s | 12 ms |

The links are **deliberately slow** so that a recovery takes 10–30 s and can be watched. On real 10 GbE the whole demo dataset would move in under a second. All the values are in `config/default.yaml → transfer:`.

**Measured rates:**
* **Effective rate** (file bytes per second) can exceed the link speed. Text-like files compress about 2.4× per chunk, so an inter-rack transfer of a CSV measured **913 KiB/s on a 384 KiB/s link**. Media and archives do not compress and run at the link speed.
* **Wire bytes** are counted separately. The dashboard shows how much compression saved.

**Damage slows transfers down** (the "infected" node):
* A degraded source adds its I/O latency (180 ms) to every chunk read.
* It also loses frames at its error rate (12%), and each lost frame is retransmitted.
* Measured: evacuating from the degraded node-3 ran at about **163 KiB/s, with retransmits**.

---

## 4. What is the transfer latency?

* **TTFB (time to first byte)** = time until the first *verified* chunk is at the receiver = link latency + the first frame's wire time.
* **Measured on an inter-rack link:**
  * ~**180 ms** for incompressible data: 12 ms + 64 KiB ÷ 384 KiB/s ≈ 179 ms.
  * ~**83 ms** for compressible data, because the first frame shrank to about 26 KiB.
* **Total duration** = TTFB + the remaining frames' wire time.
* **Where to see it:** the dashboard reports mean and p95 TTFB, and per-job TTFB and duration are stored in `migration_jobs`.

---

## 5. Is the file converted to an intermediate form before it is sent?

**Yes.** A file never crosses the network as one blob. It becomes a sequence of **SHSF frames**:

```
+-------+-----+-------+-----+-------+---------+-------------+------------------+---------+
| magic | ver | flags | seq | total | raw_len | payload_len | sha256(raw) 32 B | payload |
| SHSF  | 1 B | 1 B   | 4 B | 4 B   | 4 B     | 4 B         |                  |  ...    |
+-------+-----+-------+-----+-------+---------+-------------+------------------+---------+
                         54-byte header (0.08% overhead at 64 KiB chunks)
```

1. **Chunk:** the file is cut into 64 KiB chunks.
2. **Compress:** each chunk is compressed with zlib level 1, which is fast because the links are the bottleneck, not the CPU. The compressed version is kept **only if it is smaller**; images and archives are sent raw (`flags` bit 0 records which).
3. **Checksum each chunk:** the receiver checks magic, version, lengths, sequence order and each chunk's SHA-256 after decompression. A tampered or truncated frame is rejected (`test_frame_tampering_is_detected`).
4. **Reassemble and verify the whole file:** the receiver rebuilds the file in the spool and compares its **whole-object SHA-256** with the checksum recorded at upload.
5. **Atomic commit:** only then is the file written, either as a temp file + fsync + rename (local) or a single PUT (S3). A crash mid-transfer never leaves half a file.
6. **A corrupt source is never copied.** If the source copy is corrupt, the whole-object check fails, nothing is committed, the copy is marked corrupt, and the object is rebuilt from a healthy peer instead.

To see a real frame, open the **Frame inspector** in the dashboard. It shows the parsed header and a hex dump of the first frame of any stored object.

**Not implemented:** encryption in transit (TLS would wrap these frames) and erasure coding (Reed-Solomon). Erasure coding is the usual alternative to replication: it uses less space, but rebuilds cost more reads.

---

## 6. Is the infected node isolated, cut off or repaired? How does it come back?

### How damage is detected (`app/services/remediation.py · monitor_tick`, every 2 s)
* **Telemetry → risk score → status.** Latency ≥ 50 ms or an error rate ≥ 5% marks a node `degraded`. An unreachable node is `failed`.
* **Background scrub.** 25 copies per tick are re-hashed in round-robin, as Ceph deep-scrub and ZFS scrub do. A copy whose SHA-256 no longer matches is marked `corrupt`.
* **Read verification.** Every client download is hashed. A bad copy is marked corrupt and the file is served from another replica, so **a client never receives damaged bytes** (`test_download_never_serves_corrupt_bytes`).

### The three responses

| | **ISOLATE** (quarantine) | **CUT OFF** (fence) | **REPAIR** (in place) |
|---|---|---|---|
| Use when | the node predicts failure: slow disk, rising errors | the node is crashed, untrusted or "infected" (≥50% of its copies corrupt) | a few copies are damaged but the node is responsive |
| Reads by controller | **yes**, for evacuation only | **no**: fenced, no reads or writes | yes |
| Client reads / new writes | no / no | no / no | no / no |
| Data movement | each copy is **evacuated** off it, verified (a corrupt copy is rebuilt from a peer instead) | each object is **re-replicated** from surviving copies on other nodes | **only the damaged objects** are re-fetched from peers **into the same node** |
| Status | `quarantined` | `cut_off` (its copies become `stale`) | `repairing` |
| Recommended for demo damage | 🐢 Degrade disk | 💥 Crash | 🦠 Infect / corrupt |

### How the node is retrieved (rejoin) in each case

* **After ISOLATE: verify and trim** (`POST /nodes/{id}/rejoin`).
  1. Rejoin is refused (HTTP 409) until every evacuation has finished.
  2. The operator has fixed the hardware, so the fault is cleared and the node is unfenced.
  3. **Full scrub:** corrupt copies are deleted.
  4. **Trim surplus:** the evacuation already made new copies elsewhere, so any of this node's copies that are now extra are deleted to reclaim space.
  5. Status returns to healthy.
  * Measured: node-3 rejoined, scrubbed 7 copies (0 corrupt) and trimmed 7 surplus copies.

* **After CUT OFF: re-image.**
  1. Rejoin is refused until re-replication has finished.
  2. **Salvage first:** if a copy on the node is the *last* copy of an object marked LOST, and its SHA-256 still matches the metadata, it is kept, and a job is queued to copy it again. A matching hash proves the bytes are exactly what the client uploaded, so even an "infected" node cannot pass on altered data.
  3. Everything else on the node is deleted.
  4. The node is unfenced and rejoins **empty**. New writes and recoveries prefer it, since it has the most free space.
  * Measured: node-7 had 7 copies wiped and was the top destination in the next recovery.

* **After REPAIR: automatic.**
  1. The fault is cleared (and the node is rebooted if it had crashed).
  2. The node is scrubbed, and a `repair` job is queued for each damaged copy.
  3. When the last repair job's SHA-256 verifies, `maybe_finish_repair` re-admits the node by itself. No data left the node.
  * Measured: node-11 had 3 corrupted files; the scrub found exactly those 3, they were re-fetched in place, and the node returned to healthy.

### Auto-heal (optional, a toggle on the Live Demo tab)
When auto-heal is on, the monitor applies the recommendation by itself on each status change:
* unreachable → cut off
* corrupt copies → repair (or cut off if ≥50% of copies are corrupt)
* degraded → isolate

`test_auto_heal_maps_each_damage_to_its_action` damages three nodes in three ways at once and checks that each gets the right response.

---

## 7. Live demo script (about 5 minutes)

1. Start everything: `docker compose up -d --build`, then open `http://localhost:8501` (the **Live demo** tab).
   Without Docker: `uvicorn app.main:app --port 8000` and `streamlit run dashboard/app.py`.
2. Click **Reset**, then **Seed files**. 48 files are stored with 2–3 copies each, spread across the racks, about 6 MiB per node.
3. Open **Where data goes**, pick node-7, and show where its data *will* go: the flow diagram, the capacity before/after, and the what-if matrix.
4. Back on **Live demo**, crash node-7 for real in a terminal: `docker stop node-7` (or press **Crash**). Within a few seconds its station turns red in the header map, the card says **Down**, and the suggested cure becomes **Cut off**.
5. Press **Cut off**. Watch the dots travel on the rack map and the progress bars fill. Point out the speed, the time to first byte and the RAM in use, then the *Did the prediction come true?* table filling with ✓.
6. `docker start node-7`, then press **Rejoin**. Node-7 is wiped (re-imaged) and comes back empty.
7. Repeat on node-3 with **Slow disk** → **Isolate**. The transfers are visibly slower and some chunks are resent. When they finish, press **Rejoin**: the node is scrubbed and its surplus copies trimmed.
8. Repeat on node-11 with **Corrupt** → **Scrub now** → **Repair**. Three files are fetched again into the same node, and it turns healthy again by itself.
9. Open **Transfers & memory**: the frame inspector (intermediate form), speed against link speed, and peak RAM against file size (bounded).

---

## 8. New API endpoints

| Method | Path | Purpose |
|---|---|---|
| GET | `/cluster` | all nodes with rack, status, capacity, risk, corrupt count and recommendation |
| GET | `/plan/{node}?mode=&assume_failed=` | predicted destination of every object on the node (read-only) |
| GET | `/what-if` | blast radius of losing each node |
| POST | `/nodes/{node}/damage?kind=degrade\|corrupt\|crash` | inject damage (development only) |
| POST | `/nodes/{node}/isolate` · `/cutoff` · `/repair` · `/rejoin` | the three responses, plus retrieval |
| POST | `/nodes/{node}/scrub` | re-hash every copy on the node |
| POST | `/autoheal?enabled=` | toggle autonomous remediation |
| GET | `/transfers/live` | in-flight transfers (progress, rate, buffer) and aggregates |
| GET | `/transfers/frame/{object}` | the first frame of an object, parsed |
| GET | `/events` | cluster event log |
| POST | `/demo/seed`, `/demo/reset` | demo data (development only) |
| GET | `/recovery/status` | now also returns the predicted target, match, rate, TTFB, compression and peak buffer per job |

## 9. Code map

| File | Responsibility |
|---|---|
| `app/services/transfer.py` | frame codec, link model, bounded pipeline, measurements, live registry |
| `app/services/planner.py` | failure prediction and what-if matrix |
| `app/services/remediation.py` | damage, scrub, monitor, isolate / cut off / repair / rejoin, repair jobs |
| `app/services/placement.py` | destination rules and rack spread |
| `app/db/repository.py` | capacity accounting, rack-aware initial placement, event log |
| `app/jobs/evacuation.py`, `rereplication.py` | jobs that now use the transfer engine, with corrupt-source fallback |
| `app/jobs/worker.py` | job worker and monitor, each in its own thread with its own DB connection |
| `app/storage/adapter.py` | S3, in-memory and **local-disk** backends; streaming read/write; crash and corruption hooks |
| `dashboard/scale_views.py` | Live Demo, Failure Prediction, Transfer & Memory and How-it-works tabs |
| `tests/test_scale_out.py` | 18 tests covering every claim in this document |

## 10. Honest limits

* **Simulated links.** Link speeds are modeled and throttled; they are not measured NIC speeds. The pacing is real, though: elapsed time follows the model.
* **One transfer at a time.** The worker runs one transfer at a time, which keeps predictions exact. The planner's parallel estimate shows what one stream per destination would achieve.
* **Damage state is in memory.** Crashes, fences and injected faults reset when the controller restarts. A real deployment would get this from node agents.
* **One machine.** On Docker the 15 nodes are separate processes with separate volumes, but they share one host disk and network, so a node failure is a process failure, not a disk or network failure. The `local` backend (no Docker) puts all 15 nodes in folders on one disk.
