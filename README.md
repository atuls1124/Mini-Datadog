# Mini-Datadog: High-Throughput Log & Network Anomaly Engine

A lightweight, concurrency-safe telemetry ingestion and anomaly detection engine built from scratch using **Python (`asyncio`)**, **raw TCP/UDP sockets**, a **bounded circular ring buffer**, **60-second sliding-window percentile math**, **SQLite WAL / PostgreSQL time-series storage**, and a **live FastAPI + WebSocket dashboard**.

> **Core Engineering Focus:** Built to demonstrate correctness under failure, low-level TCP stream framing vs. UDP datagrams, explicit backpressure shedding, and batch time-series persistence without relying on external message brokers or monitoring SaaS tools.

## Live Dashboard

![Mini-Datadog Live Dashboard](docs/dashboard.png)

---

## Architecture & Hardest Problems Solved

```text
[Producers / Load Generator]
   ├── TCP :9000 (newline-delimited JSON; reliable byte stream)
   └── UDP :9001 (fire-and-forget datagrams; low overhead)
          │
          ▼
[TCPStreamFramer & UDP Handler]  ──► Handles partial/concatenated TCP reads & max-line DoS guard
          │
          ▼
[BoundedRingBuffer (O(1) array)] ──► Fixed memory cap (10,000); sheds excess under burst load
          │
          ▼
[Async Worker Pool (N=2)]
   ├──► [SlidingWindowDetector]  ──► 60s circular 1s buckets -> p50/p95/p99 + hysteresis alerts
   └──► [Batch Storage Writer]   ──► Single-transaction SQLite WAL / PostgreSQL bulk inserts
          │
          ▼
[FastAPI + WebSocket Dashboard]  ──► Live charts, backpressure meter, incidents, traffic simulator
```

### Technical Trade-Offs & Design Decisions

1. **TCP Stream Framing (`src/framing.py`):**
   - TCP is a byte stream, not message-framed: one `read()` may receive half a JSON line or multiple lines merged together.
   - `TCPStreamFramer` maintains a per-connection `bytearray` buffer, extracts `\n`-delimited frames, and drops lines exceeding `max_line_bytes` (64 KB) to prevent unbounded memory growth from malformed clients.
2. **Explicit Backpressure via `BoundedRingBuffer` (`src/ring_buffer.py`):**
   - An unbounded queue crashes with Out-Of-Memory (OOM) if network ingestion outpaces disk writes.
   - Pre-allocated fixed-capacity circular array with `head`/`tail` pointers (`O(1)` push/pop) supports `drop_oldest` (keep freshest telemetry) or `reject_newest` policies and tracks `total_dropped` + `high_watermark`.
3. **Alert Hysteresis (`src/anomaly.py`):**
   - Single transient latency spikes should not cause alert fatigue.
   - Uses a 60-second circular array of 1-second buckets per service and requires **3 consecutive anomalous evaluations** (`error_rate > 5%` or `p95 > 500ms`) to `OPEN` an incident, and **5 consecutive healthy evaluations** to `RESOLVE` it.
4. **Batch Time-Series Persistence (`src/storage.py`, `sql/postgres_schema.sql`):**
   - Individual SQL `INSERT` statements choke under load. Workers drain up to `500` events or `0.5s` per batch inside a single WAL transaction.
   - Includes a production PostgreSQL schema (`sql/postgres_schema.sql`) using a **BRIN index** on `created_at` + composite **B-Tree** index on `(service_name, created_at DESC)`.

---

## Observed Local Benchmark (`scripts/load_generator.py`)

Tested locally with `6,000` concurrent TCP events (6 connections) + `2,000` unthrottled UDP packets (`8,000` events sent in `0.083s` ≈ `96,933 events/sec`):

| Metric | Observed Result | Engineering Takeaway |
| :--- | :--- | :--- |
| **TCP Received** | `6,000 / 6,000` (100%) | Stream framing handled high-concurrency bursts with 0 parse errors |
| **UDP Received** | `759 / 2,000` (OS buffer drop) | Real-world demonstration of UDP packet loss when saturating OS receive buffers |
| **Ring Buffer Peak** | `4,754 / 10,000` (`0` internal drops) | Absorbed burst cleanly with bounded RAM |
| **DB Persistence** | `6,759` rows in **`18` batches** | Batching reduced 6,759 round-trips to 18 SQLite WAL transactions |

---

## Quick Start (Windows / Linux / macOS)

### 1. Run Locally (Python 3.11+)

```powershell
cd mini-datadog
.\.venv\Scripts\python.exe -m uvicorn src.app:app --host 127.0.0.1 --port 8000
```

Open the live dashboard in your browser:
- **Dashboard UI:** `http://127.0.0.1:8000`
- **API Docs (Swagger):** `http://127.0.0.1:8000/docs`

Click **"Simulate Normal TCP"** or **"Simulate Error Spike"** in the dashboard header to see real-time charts, backpressure metrics, and sustained hysteresis alerts trigger live!

### 2. Run the Concurrent Load Benchmark (in a second terminal)

```powershell
cd mini-datadog
.\.venv\Scripts\python.exe scripts\load_generator.py --tcp-count 6000 --udp-count 2000 --concurrency 6
```

### 3. Run Automated Tests

```powershell
cd mini-datadog
.\.venv\Scripts\python.exe -m pytest -v
```

### 4. Docker + PostgreSQL Deployment

```bash
docker compose up --build
```

---

## Project Structure

```text
mini-datadog/
├── Dockerfile
├── docker-compose.yml          # App + PostgreSQL 16 with time-series BRIN schema
├── pytest.ini
├── requirements.txt
├── sql/
│   └── postgres_schema.sql     # Production PostgreSQL time-series schema
├── src/
│   ├── app.py                  # FastAPI + WebSocket /ws/live + traffic simulator API
│   ├── ingestion.py            # Async TCP (:9000) & UDP (:9001) listeners + worker pool
│   ├── framing.py              # Stateful TCPStreamFramer + JSON log parser
│   ├── ring_buffer.py          # Fixed-capacity circular buffer with backpressure policies
│   ├── anomaly.py              # 60s sliding-window p50/p95/p99 + hysteresis state machine
│   ├── storage.py              # SQLite WAL batch writer & time-series queries
│   ├── models.py               # LogEvent, ServiceSnapshot, IncidentEvent dataclasses
│   ├── config.py               # Environment-driven EngineConfig
│   └── static/index.html       # Real-time monitoring dashboard
├── scripts/
│   └── load_generator.py       # Concurrent TCP/UDP burst simulator
└── tests/
    ├── test_framing.py         # Partial/merged TCP reads & oversized line protection
    ├── test_ring_buffer.py     # Backpressure drop policies & async wakeup
    ├── test_anomaly.py         # Percentile accuracy, window eviction, hysteresis alerts
    └── test_integration.py     # End-to-end TCP/UDP -> RingBuffer -> SQLite -> FastAPI
```
