-- JobLedger Schema: Durable Distributed Job Execution Engine
-- Target DBMS: PostgreSQL 14+

CREATE TABLE IF NOT EXISTS jobs (
    id TEXT PRIMARY KEY,
    workflow_id TEXT,
    queue TEXT NOT NULL DEFAULT 'default',
    name TEXT NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    state TEXT NOT NULL CHECK (state IN ('QUEUED', 'RUNNING', 'SUCCEEDED', 'FAILED', 'RETRY_WAIT', 'DEAD_LETTERED', 'CANCELLED')),
    priority INT NOT NULL DEFAULT 0,
    attempts INT NOT NULL DEFAULT 0,
    max_attempts INT NOT NULL DEFAULT 3,
    run_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    lease_owner TEXT,
    lease_expires_at TIMESTAMPTZ,
    lease_token INT NOT NULL DEFAULT 0,
    idempotency_key TEXT UNIQUE,
    required_capabilities TEXT[] DEFAULT '{}',
    timeout_seconds INT NOT NULL DEFAULT 60,
    result JSONB,
    last_error TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ
);

-- Partial index for fast atomic worker claims (SKIP LOCKED)
CREATE INDEX IF NOT EXISTS idx_jobs_claimable 
ON jobs (queue, priority DESC, run_at ASC)
WHERE state = 'QUEUED';

-- Index for lease sweeper / crash recovery
CREATE INDEX IF NOT EXISTS idx_jobs_running_lease 
ON jobs (lease_expires_at) 
WHERE state = 'RUNNING';

-- Index for workflow child lookups
CREATE INDEX IF NOT EXISTS idx_jobs_workflow 
ON jobs (workflow_id) 
WHERE workflow_id IS NOT NULL;

-- Job DAG dependencies: child_job_id cannot run until parent_job_id is SUCCEEDED
CREATE TABLE IF NOT EXISTS job_dependencies (
    workflow_id TEXT NOT NULL,
    parent_job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    child_job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    PRIMARY KEY (parent_job_id, child_job_id)
);

CREATE INDEX IF NOT EXISTS idx_deps_child ON job_dependencies (child_job_id);
CREATE INDEX IF NOT EXISTS idx_deps_parent ON job_dependencies (parent_job_id);

-- Registered workers & heartbeats
CREATE TABLE IF NOT EXISTS workers (
    worker_id TEXT PRIMARY KEY,
    capabilities TEXT[] DEFAULT '{}',
    current_concurrency INT NOT NULL DEFAULT 0,
    max_concurrency INT NOT NULL DEFAULT 4,
    last_heartbeat TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    status TEXT NOT NULL DEFAULT 'ALIVE' CHECK (status IN ('ALIVE', 'DRAINING', 'STOPPED', 'DEAD')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Append-only audit log for forensic inspection and lifecycle debugging
CREATE TABLE IF NOT EXISTS job_events (
    event_id BIGSERIAL PRIMARY KEY,
    job_id TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    event_type TEXT NOT NULL,
    worker_id TEXT,
    details JSONB DEFAULT '{}'::jsonb,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_job_events_job_id ON job_events (job_id, created_at);
