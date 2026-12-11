# JobLedger: Durable Distributed Job Execution Engine

JobLedger is a resilient, durable distributed job execution platform. It coordinates concurrent worker pools via atomic transactional claiming, lease-based job ownership with heartbeats, exponential backoff with decorrelated full jitter, dead-letter queue routing with manual replay, and DAG (directed acyclic graph) workflow dependency orchestration.

---

## Interactive Execution Visualizer

> GitHub strips `<script>` and `<iframe>` tags from rendered `README.md` files, so an interactive web app cannot execute inline on the `github.com` repository page itself. Instead, you can run the real Python visualizer directly from GitHub or locally with zero external dependencies:

- **1-Click In-Browser on GitHub Pages (Pyodide + SQLite WASM):** [Open Live Visualizer](https://tkdtkdtkdtkd.github.io/jobledger/) *(enable **Settings -> Pages -> Source: GitHub Actions** once on the repository; runs the actual `jobledger/` Python files inside your browser).*
- **1-Click in GitHub Codespaces:** [Open in GitHub Codespaces](https://codespaces.new/tkdtkdtkdtkd/jobledger) *(auto-starts the Python server and opens port `8765` in the Codespaces preview pane).*
- **Local Machine (Python stdlib only, zero `pip install`):**
  ```bash
  python3 -m visualizer
  ```
  Opens `http://127.0.0.1:8765` with the full chronological execution waterfall, step-by-step scrubber, variable type/size inspector, live time-travel SQLite tables (`jobs`, `job_dependencies`, `workers`, `job_events`), DAG topology view, 12 guided edge-case presets, and a custom sandbox.

---

## 1. System Architecture

```
                    +---------------------------+
                    | Client / Submission API   |
                    | (Idempotency Key Dedupe)  |
                    +-------------+-------------+
                                  |
                                  v
+-----------------------------------------------------------------+
|               Durable Job Store (PostgreSQL / SQLite)           |
|                                                                 |
| - jobs: state machine, run_at, lease_owner, lease_token, caps   |
| - job_dependencies: DAG parent -> child topological relations   |
| - workers: heartbeat registration, status, concurrency quotas   |
| - job_events: append-only forensic audit trail                  |
+-----------------------------------------------------------------+
        ^                        ^                         ^
        | (Atomic Claim)         | (Atomic Claim)          | (Periodic Sweep)
        v                        v                         v
+---------------+        +---------------+        +------------------+
|   Worker 1    |        |   Worker 2    |        |   Coordinator    |
| - Heartbeat   |        | - Heartbeat   |        | - Expired Leases |
| - Execution   |        | - Execution   |        | - Retry Waiters  |
| - Fencing Tok |        | - Fencing Tok |        | - Worker Health  |
+---------------+        +---------------+        +------------------+
```

---

## 2. Key Distributed Systems Guarantees & Edge Cases

### A. At-Least-Once Delivery & Idempotency Keys
In distributed environments, network partitions and worker restarts make naive "exactly-once delivery" impossible at the transport level. JobLedger provides:
- **At-least-once execution** with guaranteed durable state transitions.
- **Client Idempotency Keys:** Duplicate submission requests return the identical existing job without re-triggering work.
- **Business-layer deduplication:** Payloads and jobs carry caller-supplied idempotency tokens.

### B. Zombie Workers & Lease Fencing Tokens
**The Failure Mode:** Worker A claims a job with a 15-second lease. Due to a GC pause or network partition, Worker A stops heartbeating. The Coordinator sweeps the lease and Worker B claims the job. Worker A suddenly wakes up and attempts to complete the job.

**The Solution:**
Each job maintains a monotonically incrementing `lease_token`. When Worker B claims the job, `lease_token` increments from `1` to `2`. When stale Worker A attempts:
```sql
UPDATE jobs SET state = 'SUCCEEDED' ... WHERE id = :id AND lease_token = 1;
```
The conditional update affects 0 rows. Worker A's stale write is cleanly rejected without corrupting state.

### C. Atomic Job Claiming Without Lock Contention
Workers query eligible jobs using transactional atomic updates. In PostgreSQL production, this uses:
```sql
SELECT * FROM jobs 
WHERE state = 'QUEUED' AND run_at <= NOW()
ORDER BY priority DESC, run_at ASC
FOR UPDATE SKIP LOCKED 
LIMIT :batch_size;
```
`SKIP LOCKED` prevents lock convoying across dozens of concurrent polling workers.

### D. Multi-Step DAG Workflows
- Accepts workflow task graphs and dependency pairs.
- Validates graph acyclicity up front using **Kahn's topological sort algorithm**, immediately rejecting cycles.
- Root tasks execute concurrently; child tasks unlock automatically as parents succeed.
- If an upstream task enters `DEAD_LETTERED`, downstream dependents are automatically marked `DEAD_LETTERED` via cascade failure.

---

## 3. Quickstart & Testing

### Running Tests
```bash
python3 -m unittest discover -s tests -p "test_*.py" -v
```

### Running Chaos Experiments & Benchmarks
```bash
PYTHONPATH=. python3 benchmarks/benchmark.py
```

### Production Docker Compose
```bash
docker compose up -d
```

---

## 4. Empirical Benchmark & Chaos Measurements

Measured on macOS test runner (300 jobs, 4 concurrent worker processes, thread-safe WAL store):

| Metric | Measured Value |
|---|---|
| **Enqueue Throughput** | ~23,790 jobs/sec |
| **Completion Throughput** | ~840 jobs/sec (across 4 workers) |
| **p50 Scheduling/Completion Latency** | ~131.2 ms |
| **p95 Scheduling/Completion Latency** | ~229.8 ms |
| **p99 Scheduling/Completion Latency** | ~245.6 ms |
| **Lease Crash Recovery Time** | ~1.54 ms (immediate detection upon coordinator sweep) |
