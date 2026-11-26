# Architecture & Design Decisions: JobLedger

## 1. Core Distributed Systems Trade-offs

### At-Least-Once Delivery vs. "Exactly-Once"
Pure "exactly-once delivery" across distributed networks is a physical impossibility under the FLP and Two Generals' problems. If an execution completes but the acknowledgment packet drops across a network partition, the scheduler cannot differentiate between a worker that crashed mid-task and an acknowledgment lost in transit.

**How JobLedger Solves This:**
1. Guarantees **at-least-once delivery** using durable state transitions.
2. Supports **idempotency keys** at both the submission API and task payload level.
3. Uses conditional database fencing updates (`lease_token`) so that duplicate attempts or late workers do not corrupt state.

---

### The Zombie Worker Problem & Fencing Tokens
If Worker A experiences a stop-the-world garbage collection pause, OS thread stall, or temporary network partition:
1. Worker A's lease expires (`lease_expires_at < NOW()`).
2. The Coordinator sweeps the job and unlocks it.
3. Worker B claims the job and increments `lease_token` from `1` to `2`.
4. Worker A unpauses, completely unaware it was decommissioned, and finishes the task.

Without a fencing token, Worker A would submit its result and overwrite Worker B's work. In JobLedger, Worker A's update requires `lease_token = 1`, which now affects 0 rows, completely neutralizing the zombie worker.

---

### Database Polling & Lock Contention
Naive queue designs run `SELECT ... WHERE state = 'QUEUED' FOR UPDATE`, which forces all workers into a lock convoy waiting on row locks.

**Production Solution:**
JobLedger's PostgreSQL schema leverages partial indexes:
```sql
CREATE INDEX idx_jobs_claimable ON jobs (queue, priority DESC, run_at ASC)
WHERE state = 'QUEUED';
```
And workers query with `FOR UPDATE SKIP LOCKED`. PostgreSQL skips rows already locked by other transactions, allowing parallel workers to claim disjoint batches with near-zero lock contention.

---

### Retry Storm Mitigation
When downstream dependencies or payment gateways degrade, blind retries produce catastrophic thundering herds.
JobLedger mitigates this with:
1. **Exponential Backoff with Full Jitter:**
   $$\text{delay} = \text{random}(0.5 \times T, T) \quad \text{where} \quad T = \min(\text{max\_delay}, \text{base\_delay} \times 2^{\text{attempt}-1})$$
2. **Hard Attempt Caps:** Non-retryable exceptions (e.g. `ValueError`, payload schema errors) fail immediately to `DEAD_LETTERED`, while transient exceptions hit `max_attempts` before dead-lettering.
3. **Manual Replay API:** Allows operators to cleanly re-enqueue batches from the DLQ once upstream outages resolve.

---

### DAG Workflow Dependency Resolution
JobLedger accepts workflow task graphs and dependency pairs $(P, C)$:
1. Upfront validation via Kahn's topological sort detects cycles in $O(V + E)$ time, rejecting malformed graphs before persistence.
2. When tasks are claimed, the store enforces that no predecessor is unfinished:
   ```sql
   NOT EXISTS (
       SELECT 1 FROM job_dependencies d
       JOIN jobs p ON d.parent_job_id = p.id
       WHERE d.child_job_id = j.id AND p.state != 'SUCCEEDED'
   )
   ```
3. If an upstream parent task dead-letters or exhausts retries, the engine triggers a topological cascade failure, safely marking all dependent downstream tasks as `DEAD_LETTERED` rather than leaving them orphaned.
