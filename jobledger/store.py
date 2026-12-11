"""
Storage engine interface and SQLite implementation for JobLedger.

Includes transactional locking semantics, atomic claiming, lease fencing,
exponential backoff with decorrelated full jitter, and event logging.
"""

from __future__ import annotations

import json
import random
import sqlite3
import threading
import uuid
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from jobledger.models import Job, JobEvent, JobState, is_valid_transition
from jobledger.tracer import TraceRecorder


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def parse_iso(dt_str: Optional[str]) -> Optional[datetime]:
    if not dt_str:
        return None
    if dt_str.endswith("Z"):
        dt_str = dt_str[:-1] + "+00:00"
    dt = datetime.fromisoformat(dt_str)
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def format_iso(dt: Optional[datetime]) -> Optional[str]:
    if not dt:
        return None
    return dt.astimezone(timezone.utc).isoformat()


def compute_retry_delay(
    attempt: int,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    tracer: Optional[TraceRecorder] = None,
) -> float:
    temp = min(max_delay, base_delay * (2 ** max(0, attempt - 1)))
    delay = random.uniform(0.5 * temp, temp)
    if tracer is not None:
        with tracer.span(
            "call",
            "store",
            "compute_retry_delay",
            f"compute_retry_delay(attempt={attempt}) -> {delay:.3f}s",
            variables={
                "attempt": attempt,
                "base_delay": base_delay,
                "max_delay": max_delay,
                "cap_temp": temp,
                "jittered_delay": delay,
            },
        ) as sp:
            tracer.set_return(sp, delay)
    return delay


class JobStore:
    """
    SQLite-backed store implementing durable jobs, atomic claims,
    lease fencing tokens, and DAG dependencies.
    """

    def __init__(self, db_path: str = ":memory:", tracer: Optional[TraceRecorder] = None):
        self.db_path = db_path
        self.tracer = tracer
        self._local = threading.local()
        self._db_lock = threading.RLock()
        self._conns: List[sqlite3.Connection] = []
        if self.db_path == ":memory:":
            self._mem_uri = f"file:memdb_{uuid.uuid4().hex}?mode=memory&cache=shared"
        else:
            self._mem_uri = None
        init_conn = self._get_conn()
        self._init_db(init_conn)

    def _span(self, kind: str, component: str, label: str, **kwargs: Any):
        if self.tracer is None:
            return nullcontext(None)
        return self.tracer.span(kind, "store", component, label, **kwargs)

    def _branch(
        self,
        component: str,
        label: str,
        condition: str,
        taken: bool,
        variables: Optional[Dict[str, Any]] = None,
    ) -> None:
        if self.tracer is not None:
            self.tracer.record_point(
                "branch",
                "store",
                component,
                label,
                variables=variables,
                branch_info={"condition": condition, "taken": taken},
            )

    def _loop(
        self,
        component: str,
        label: str,
        variables: Optional[Dict[str, Any]] = None,
    ) -> None:
        if self.tracer is not None:
            self.tracer.record_point(
                "loop",
                "store",
                component,
                label,
                variables=variables,
            )

    def _exec(
        self,
        sql: str,
        params: Tuple[Any, ...] = (),
        *,
        op_type: str,
        table: str,
        component: str,
        fetch: Optional[str] = None,
        conn: Optional[sqlite3.Connection] = None,
    ) -> Any:
        target_conn = conn or self.conn
        if self.tracer is None:
            cur = target_conn.execute(sql, params)
            if fetch == "one":
                return cur.fetchone()
            if fetch == "all":
                return cur.fetchall()
            return cur

        start_ns = self.tracer._rel_ns()
        cur = target_conn.execute(sql, params)
        result: Any = cur
        rows_returned: Optional[List[Dict[str, Any]]] = None
        if fetch == "one":
            row = cur.fetchone()
            result = row
            rows_returned = [dict(row)] if row is not None else []
            rowcount = len(rows_returned)
        elif fetch == "all":
            rows = cur.fetchall()
            result = rows
            rows_returned = [dict(r) for r in rows]
            rowcount = len(rows_returned)
        else:
            rowcount = max(cur.rowcount, 0) if op_type != "DDL" else 0
        end_ns = self.tracer._rel_ns()

        mutated = op_type in ("INSERT", "UPDATE", "DELETE") and rowcount > 0
        self.tracer.record_sql(
            module="store",
            component=component,
            op_type=op_type,
            table=table,
            sql=sql,
            params=params,
            start_ns=start_ns,
            end_ns=end_ns,
            rowcount=rowcount,
            rows_returned=rows_returned,
            conn=target_conn if mutated else None,
            mutated=mutated,
        )
        return result

    def _get_conn(self) -> sqlite3.Connection:
        if not hasattr(self._local, "conn") or self._local.conn is None:
            if self._mem_uri:
                conn = sqlite3.connect(self._mem_uri, uri=True, timeout=30.0)
            else:
                conn = sqlite3.connect(self.db_path, timeout=30.0)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            self._local.conn = conn
            with self._db_lock:
                self._conns.append(conn)
        return self._local.conn

    def close(self) -> None:
        with self._db_lock:
            for c in self._conns:
                try:
                    c.close()
                except sqlite3.Error:
                    pass
            self._conns.clear()
            if hasattr(self._local, "conn"):
                self._local.conn = None

    @property
    def conn(self) -> sqlite3.Connection:
        return self._get_conn()

    def _init_db(self, conn: sqlite3.Connection) -> None:
        with conn:
            conn.execute("""
            CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                workflow_id TEXT,
                queue TEXT NOT NULL DEFAULT 'default',
                name TEXT NOT NULL,
                payload TEXT NOT NULL DEFAULT '{}',
                state TEXT NOT NULL,
                priority INT NOT NULL DEFAULT 0,
                attempts INT NOT NULL DEFAULT 0,
                max_attempts INT NOT NULL DEFAULT 3,
                run_at TEXT NOT NULL,
                lease_owner TEXT,
                lease_expires_at TEXT,
                lease_token INT NOT NULL DEFAULT 0,
                idempotency_key TEXT UNIQUE,
                required_capabilities TEXT DEFAULT '[]',
                timeout_seconds INT NOT NULL DEFAULT 60,
                result TEXT,
                last_error TEXT,
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                finished_at TEXT
            );
            """)
            conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_jobs_claimable 
            ON jobs (queue, state, priority, run_at);
            """)
            conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_jobs_running_lease 
            ON jobs (state, lease_expires_at);
            """)
            conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_jobs_workflow 
            ON jobs (workflow_id);
            """)
            conn.execute("""
            CREATE TABLE IF NOT EXISTS job_dependencies (
                workflow_id TEXT NOT NULL,
                parent_job_id TEXT NOT NULL,
                child_job_id TEXT NOT NULL,
                PRIMARY KEY (parent_job_id, child_job_id),
                FOREIGN KEY (parent_job_id) REFERENCES jobs(id) ON DELETE CASCADE,
                FOREIGN KEY (child_job_id) REFERENCES jobs(id) ON DELETE CASCADE
            );
            """)
            conn.execute("""
            CREATE TABLE IF NOT EXISTS workers (
                worker_id TEXT PRIMARY KEY,
                capabilities TEXT DEFAULT '[]',
                current_concurrency INT NOT NULL DEFAULT 0,
                max_concurrency INT NOT NULL DEFAULT 4,
                last_heartbeat TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'ALIVE',
                started_at TEXT NOT NULL
            );
            """)
            conn.execute("""
            CREATE TABLE IF NOT EXISTS job_events (
                event_id INTEGER PRIMARY KEY AUTOINCREMENT,
                job_id TEXT NOT NULL,
                event_type TEXT NOT NULL,
                worker_id TEXT,
                details TEXT DEFAULT '{}',
                created_at TEXT NOT NULL,
                FOREIGN KEY (job_id) REFERENCES jobs(id) ON DELETE CASCADE
            );
            """)

    def _row_to_job(self, row: sqlite3.Row) -> Job:
        return Job(
            id=row["id"],
            workflow_id=row["workflow_id"],
            queue=row["queue"],
            name=row["name"],
            payload=json.loads(row["payload"]),
            state=JobState(row["state"]),
            priority=row["priority"],
            attempts=row["attempts"],
            max_attempts=row["max_attempts"],
            run_at=parse_iso(row["run_at"]),
            lease_owner=row["lease_owner"],
            lease_expires_at=parse_iso(row["lease_expires_at"]),
            lease_token=row["lease_token"],
            idempotency_key=row["idempotency_key"],
            required_capabilities=json.loads(row["required_capabilities"]),
            timeout_seconds=row["timeout_seconds"],
            result=json.loads(row["result"]) if row["result"] else None,
            last_error=row["last_error"],
            created_at=parse_iso(row["created_at"]),
            updated_at=parse_iso(row["updated_at"]),
            finished_at=parse_iso(row["finished_at"]),
        )

    def record_event(
        self,
        job_id: str,
        event_type: str,
        worker_id: Optional[str] = None,
        details: Optional[Dict[str, Any]] = None,
    ) -> None:
        now = format_iso(utc_now())
        with self._span(
            "call",
            "JobStore.record_event",
            f"record_event({job_id}, {event_type})",
            variables={"job_id": job_id, "event_type": event_type, "worker_id": worker_id, "details": details or {}},
        ):
            with self._db_lock, self.conn:
                self._exec(
                    """
                    INSERT INTO job_events (job_id, event_type, worker_id, details, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (job_id, event_type, worker_id, json.dumps(details or {}), now),
                    op_type="INSERT",
                    table="job_events",
                    component="JobStore.record_event",
                )

    def add_dependency(self, workflow_id: str, parent_job_id: str, child_job_id: str) -> None:
        with self._span(
            "call",
            "JobStore.add_dependency",
            f"add_dependency({parent_job_id} -> {child_job_id})",
            variables={"workflow_id": workflow_id, "parent_job_id": parent_job_id, "child_job_id": child_job_id},
        ):
            with self._db_lock, self.conn:
                self._exec(
                    """
                    INSERT INTO job_dependencies (workflow_id, parent_job_id, child_job_id)
                    VALUES (?, ?, ?)
                    """,
                    (workflow_id, parent_job_id, child_job_id),
                    op_type="INSERT",
                    table="job_dependencies",
                    component="JobStore.add_dependency",
                )

    def submit_job(
        self,
        job_id: str,
        name: str,
        payload: Dict[str, Any],
        queue: str = "default",
        priority: int = 0,
        run_at: Optional[datetime] = None,
        max_attempts: int = 3,
        idempotency_key: Optional[str] = None,
        workflow_id: Optional[str] = None,
        required_capabilities: Optional[List[str]] = None,
        timeout_seconds: int = 60,
    ) -> Job:
        now = utc_now()
        run_time = run_at or now

        with self._span(
            "call",
            "JobStore.submit_job",
            f"submit_job({job_id}, name={name})",
            variables={
                "job_id": job_id,
                "name": name,
                "payload": payload,
                "queue": queue,
                "priority": priority,
                "run_at": run_time,
                "max_attempts": max_attempts,
                "idempotency_key": idempotency_key,
                "workflow_id": workflow_id,
                "required_capabilities": required_capabilities or [],
                "timeout_seconds": timeout_seconds,
            },
        ) as sp:
            with self._db_lock, self.conn:
                if idempotency_key:
                    existing = self._exec(
                        "SELECT * FROM jobs WHERE idempotency_key = ?",
                        (idempotency_key,),
                        op_type="SELECT",
                        table="jobs",
                        component="JobStore.submit_job",
                        fetch="one",
                    )
                    hit = existing is not None
                    self._branch(
                        "JobStore.submit_job",
                        f"idempotency_key '{idempotency_key}' hit={hit}",
                        "existing is not None",
                        hit,
                        variables={"idempotency_key": idempotency_key, "existing_job_id": existing["id"] if existing else None},
                    )
                    if existing:
                        job = self._row_to_job(existing)
                        if sp is not None:
                            self.tracer.set_return(sp, job)
                        return job

                self._exec(
                    """
                    INSERT INTO jobs (
                        id, workflow_id, queue, name, payload, state, priority,
                        attempts, max_attempts, run_at, idempotency_key,
                        required_capabilities, timeout_seconds, created_at, updated_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        job_id,
                        workflow_id,
                        queue,
                        name,
                        json.dumps(payload),
                        JobState.QUEUED.value,
                        priority,
                        max_attempts,
                        format_iso(run_time),
                        idempotency_key,
                        json.dumps(required_capabilities or []),
                        timeout_seconds,
                        format_iso(now),
                        format_iso(now),
                    ),
                    op_type="INSERT",
                    table="jobs",
                    component="JobStore.submit_job",
                )
                self._exec(
                    """
                    INSERT INTO job_events (job_id, event_type, worker_id, details, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        job_id,
                        "SUBMITTED",
                        None,
                        json.dumps({
                            "queue": queue,
                            "priority": priority,
                            "idempotency_key": idempotency_key,
                        }),
                        format_iso(now),
                    ),
                    op_type="INSERT",
                    table="job_events",
                    component="JobStore.submit_job",
                )

            job = self.get_job(job_id)
            if sp is not None:
                self.tracer.set_return(sp, job)
            return job

    def get_job(self, job_id: str) -> Optional[Job]:
        with self._db_lock:
            row = self._exec(
                "SELECT * FROM jobs WHERE id = ?",
                (job_id,),
                op_type="SELECT",
                table="jobs",
                component="JobStore.get_job",
                fetch="one",
            )
            return self._row_to_job(row) if row else None

    def list_jobs(
        self,
        queue: Optional[str] = None,
        state: Optional[JobState] = None,
        workflow_id: Optional[str] = None,
        limit: int = 50,
    ) -> List[Job]:
        query = "SELECT * FROM jobs WHERE 1=1"
        params: List[Any] = []
        if queue:
            query += " AND queue = ?"
            params.append(queue)
        if state:
            query += " AND state = ?"
            params.append(state.value)
        if workflow_id:
            query += " AND workflow_id = ?"
            params.append(workflow_id)
        query += " ORDER BY created_at DESC LIMIT ?"
        params.append(limit)

        with self._db_lock:
            rows = self._exec(
                query,
                tuple(params),
                op_type="SELECT",
                table="jobs",
                component="JobStore.list_jobs",
                fetch="all",
            )
            return [self._row_to_job(r) for r in rows]

    def claim_jobs(
        self,
        worker_id: str,
        capabilities: List[str],
        queue: Optional[str] = None,
        batch_size: int = 1,
        lease_duration_seconds: int = 30,
    ) -> List[Job]:
        now = utc_now()
        lease_expiry = now + timedelta(seconds=lease_duration_seconds)
        claimed: List[Job] = []

        with self._span(
            "call",
            "JobStore.claim_jobs",
            f"claim_jobs(worker={worker_id}, batch={batch_size})",
            variables={
                "worker_id": worker_id,
                "capabilities": capabilities,
                "queue": queue,
                "batch_size": batch_size,
                "lease_duration_seconds": lease_duration_seconds,
                "lease_expiry": lease_expiry,
            },
        ) as sp:
            with self._db_lock, self.conn:
                query = """
                SELECT j.* FROM jobs j
                WHERE j.state = 'QUEUED'
                  AND j.run_at <= ?
                  AND NOT EXISTS (
                      SELECT 1 FROM job_dependencies d
                      JOIN jobs p ON d.parent_job_id = p.id
                      WHERE d.child_job_id = j.id
                        AND p.state != 'SUCCEEDED'
                  )
                """
                params: List[Any] = [format_iso(now)]
                if queue:
                    query += " AND j.queue = ?"
                    params.append(queue)

                query += " ORDER BY j.priority DESC, j.run_at ASC LIMIT ?"
                params.append(batch_size * 3)

                candidates = self._exec(
                    query,
                    tuple(params),
                    op_type="SELECT",
                    table="jobs",
                    component="JobStore.claim_jobs",
                    fetch="all",
                )

                worker_caps = set(capabilities)
                for idx, row in enumerate(candidates):
                    if len(claimed) >= batch_size:
                        self._branch(
                            "JobStore.claim_jobs",
                            f"batch_size={batch_size} reached -> stop scan",
                            "len(claimed) >= batch_size",
                            True,
                            variables={"claimed_count": len(claimed), "batch_size": batch_size},
                        )
                        break

                    job_caps = set(json.loads(row["required_capabilities"]))
                    self._loop(
                        "JobStore.claim_jobs",
                        f"candidate #{idx + 1}: {row['id']} (priority={row['priority']})",
                        variables={
                            "idx": idx,
                            "candidate_id": row["id"],
                            "priority": row["priority"],
                            "job_caps": job_caps,
                            "worker_caps": worker_caps,
                        },
                    )
                    caps_ok = job_caps.issubset(worker_caps)
                    self._branch(
                        "JobStore.claim_jobs",
                        f"capabilities match for {row['id']}: {caps_ok}",
                        "job_caps.issubset(worker_caps)",
                        caps_ok,
                        variables={"job_id": row["id"], "job_caps": job_caps, "worker_caps": worker_caps},
                    )
                    if not caps_ok:
                        continue

                    cursor = self._exec(
                        """
                        UPDATE jobs
                        SET state = 'RUNNING',
                            lease_owner = ?,
                            lease_expires_at = ?,
                            lease_token = lease_token + 1,
                            attempts = attempts + 1,
                            updated_at = ?
                        WHERE id = ? AND state = 'QUEUED'
                        """,
                        (
                            worker_id,
                            format_iso(lease_expiry),
                            format_iso(now),
                            row["id"],
                        ),
                        op_type="UPDATE",
                        table="jobs",
                        component="JobStore.claim_jobs",
                    )
                    if cursor.rowcount > 0:
                        self._exec(
                            """
                            INSERT INTO job_events (job_id, event_type, worker_id, details, created_at)
                            VALUES (?, ?, ?, ?, ?)
                            """,
                            (
                                row["id"],
                                "CLAIMED",
                                worker_id,
                                json.dumps({"lease_expires_at": format_iso(lease_expiry)}),
                                format_iso(now),
                            ),
                            op_type="INSERT",
                            table="job_events",
                            component="JobStore.claim_jobs",
                        )
                        job_obj = self.get_job(row["id"])
                        if job_obj:
                            claimed.append(job_obj)

            if sp is not None:
                self.tracer.set_return(sp, [j.id for j in claimed], {"claimed_count": len(claimed)})
            return claimed

    def heartbeat_lease(
        self,
        job_id: str,
        worker_id: str,
        lease_token: int,
        extension_seconds: int = 30,
    ) -> bool:
        now = utc_now()
        new_expiry = now + timedelta(seconds=extension_seconds)

        with self._span(
            "call",
            "JobStore.heartbeat_lease",
            f"heartbeat_lease({job_id}, token={lease_token})",
            variables={
                "job_id": job_id,
                "worker_id": worker_id,
                "lease_token": lease_token,
                "extension_seconds": extension_seconds,
                "new_expiry": new_expiry,
            },
        ) as sp:
            with self._db_lock, self.conn:
                cursor = self._exec(
                    """
                    UPDATE jobs
                    SET lease_expires_at = ?,
                        updated_at = ?
                    WHERE id = ?
                      AND state = 'RUNNING'
                      AND lease_owner = ?
                      AND lease_token = ?
                    """,
                    (
                        format_iso(new_expiry),
                        format_iso(now),
                        job_id,
                        worker_id,
                        lease_token,
                    ),
                    op_type="UPDATE",
                    table="jobs",
                    component="JobStore.heartbeat_lease",
                )
                success = cursor.rowcount > 0
                self._branch(
                    "JobStore.heartbeat_lease",
                    f"fencing lease check -> renewed={success}",
                    "rowcount > 0 (state='RUNNING' and lease_owner and lease_token match)",
                    success,
                    variables={"job_id": job_id, "worker_id": worker_id, "lease_token": lease_token},
                )
                if success:
                    self._exec(
                        """
                        INSERT INTO job_events (job_id, event_type, worker_id, details, created_at)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (
                            job_id,
                            "HEARTBEAT",
                            worker_id,
                            json.dumps({"new_lease_expires_at": format_iso(new_expiry)}),
                            format_iso(now),
                        ),
                        op_type="INSERT",
                        table="job_events",
                        component="JobStore.heartbeat_lease",
                    )
                if sp is not None:
                    self.tracer.set_return(sp, success)
                return success

    def complete_job(
        self,
        job_id: str,
        worker_id: str,
        lease_token: int,
        result: Optional[Dict[str, Any]] = None,
    ) -> bool:
        now = utc_now()
        with self._span(
            "call",
            "JobStore.complete_job",
            f"complete_job({job_id}, worker={worker_id}, token={lease_token})",
            variables={
                "job_id": job_id,
                "worker_id": worker_id,
                "lease_token": lease_token,
                "result": result or {},
            },
        ) as sp:
            with self._db_lock, self.conn:
                cursor = self._exec(
                    """
                    UPDATE jobs
                    SET state = 'SUCCEEDED',
                        result = ?,
                        finished_at = ?,
                        lease_owner = NULL,
                        lease_expires_at = NULL,
                        updated_at = ?
                    WHERE id = ?
                      AND state = 'RUNNING'
                      AND lease_owner = ?
                      AND lease_token = ?
                    """,
                    (
                        json.dumps(result or {}),
                        format_iso(now),
                        format_iso(now),
                        job_id,
                        worker_id,
                        lease_token,
                    ),
                    op_type="UPDATE",
                    table="jobs",
                    component="JobStore.complete_job",
                )
                success = cursor.rowcount > 0
                self._branch(
                    "JobStore.complete_job",
                    f"fencing token guard -> accepted={success}",
                    "rowcount > 0 (lease_owner & lease_token match)",
                    success,
                    variables={"job_id": job_id, "worker_id": worker_id, "lease_token": lease_token},
                )
                if success:
                    self._exec(
                        """
                        INSERT INTO job_events (job_id, event_type, worker_id, details, created_at)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (
                            job_id,
                            "SUCCEEDED",
                            worker_id,
                            json.dumps({"result": result or {}}),
                            format_iso(now),
                        ),
                        op_type="INSERT",
                        table="job_events",
                        component="JobStore.complete_job",
                    )
                if sp is not None:
                    self.tracer.set_return(sp, success)
                return success

    def fail_job(
        self,
        job_id: str,
        worker_id: str,
        lease_token: int,
        error_msg: str,
        permanent: bool = False,
    ) -> bool:
        with self._span(
            "call",
            "JobStore.fail_job",
            f"fail_job({job_id}, permanent={permanent})",
            variables={
                "job_id": job_id,
                "worker_id": worker_id,
                "lease_token": lease_token,
                "error_msg": error_msg,
                "permanent": permanent,
            },
        ) as sp:
            with self._db_lock:
                job = self.get_job(job_id)
                owner_ok = bool(job and job.lease_token == lease_token and job.lease_owner == worker_id)
                self._branch(
                    "JobStore.fail_job",
                    f"lease ownership check -> valid={owner_ok}",
                    "job and job.lease_token == lease_token and job.lease_owner == worker_id",
                    owner_ok,
                    variables={
                        "expected_token": job.lease_token if job else None,
                        "provided_token": lease_token,
                        "expected_owner": job.lease_owner if job else None,
                        "provided_owner": worker_id,
                    },
                )
                if not owner_ok:
                    if sp is not None:
                        self.tracer.set_return(sp, False)
                    return False

                now = utc_now()
                with self.conn:
                    exhausted = permanent or job.attempts >= job.max_attempts
                    self._branch(
                        "JobStore.fail_job",
                        f"route to {'DEAD_LETTERED' if exhausted else 'RETRY_WAIT'}",
                        "permanent or job.attempts >= job.max_attempts",
                        exhausted,
                        variables={
                            "permanent": permanent,
                            "attempts": job.attempts,
                            "max_attempts": job.max_attempts,
                        },
                    )
                    if exhausted:
                        cursor = self._exec(
                            """
                            UPDATE jobs
                            SET state = 'DEAD_LETTERED',
                                last_error = ?,
                                lease_owner = NULL,
                                lease_expires_at = NULL,
                                finished_at = ?,
                                updated_at = ?
                            WHERE id = ? AND state = 'RUNNING' AND lease_token = ?
                            """,
                            (error_msg, format_iso(now), format_iso(now), job_id, lease_token),
                            op_type="UPDATE",
                            table="jobs",
                            component="JobStore.fail_job",
                        )
                        self._exec(
                            """
                            INSERT INTO job_events (job_id, event_type, worker_id, details, created_at)
                            VALUES (?, ?, ?, ?, ?)
                            """,
                            (
                                job_id,
                                "DEAD_LETTERED",
                                worker_id,
                                json.dumps({"error": error_msg, "attempts": job.attempts}),
                                format_iso(now),
                            ),
                            op_type="INSERT",
                            table="job_events",
                            component="JobStore.fail_job",
                        )
                        self._cascade_workflow_failure(job_id, error_msg)
                    else:
                        delay = compute_retry_delay(job.attempts, tracer=self.tracer)
                        retry_run_at = now + timedelta(seconds=delay)
                        cursor = self._exec(
                            """
                            UPDATE jobs
                            SET state = 'RETRY_WAIT',
                                last_error = ?,
                                run_at = ?,
                                lease_owner = NULL,
                                lease_expires_at = NULL,
                                updated_at = ?
                            WHERE id = ? AND state = 'RUNNING' AND lease_token = ?
                            """,
                            (
                                error_msg,
                                format_iso(retry_run_at),
                                format_iso(now),
                                job_id,
                                lease_token,
                            ),
                            op_type="UPDATE",
                            table="jobs",
                            component="JobStore.fail_job",
                        )
                        self._exec(
                            """
                            INSERT INTO job_events (job_id, event_type, worker_id, details, created_at)
                            VALUES (?, ?, ?, ?, ?)
                            """,
                            (
                                job_id,
                                "RETRY_SCHEDULED",
                                worker_id,
                                json.dumps({
                                    "error": error_msg,
                                    "retry_at": format_iso(retry_run_at),
                                    "delay_seconds": delay,
                                    "attempt": job.attempts,
                                }),
                                format_iso(now),
                            ),
                            op_type="INSERT",
                            table="job_events",
                            component="JobStore.fail_job",
                        )

                    ok = cursor.rowcount > 0
                    if sp is not None:
                        self.tracer.set_return(sp, ok)
                    return ok

    def _cascade_workflow_failure(self, failed_job_id: str, reason: str) -> None:
        visited = set()
        queue = [failed_job_id]
        now = utc_now()

        with self._span(
            "call",
            "JobStore._cascade_workflow_failure",
            f"_cascade_workflow_failure({failed_job_id})",
            variables={"failed_job_id": failed_job_id, "reason": reason},
        ) as sp:
            step = 0
            while queue:
                curr = queue.pop(0)
                step += 1
                self._loop(
                    "JobStore._cascade_workflow_failure",
                    f"BFS pop #{step}: {curr}",
                    variables={"curr": curr, "remaining_queue": list(queue), "visited": visited},
                )
                deps = self._exec(
                    "SELECT child_job_id FROM job_dependencies WHERE parent_job_id = ?",
                    (curr,),
                    op_type="SELECT",
                    table="job_dependencies",
                    component="JobStore._cascade_workflow_failure",
                    fetch="all",
                )
                for dep in deps:
                    child_id = dep["child_job_id"]
                    unvisited = child_id not in visited
                    self._branch(
                        "JobStore._cascade_workflow_failure",
                        f"downstream child '{child_id}' unvisited={unvisited}",
                        "child_id not in visited",
                        unvisited,
                        variables={"parent": curr, "child_id": child_id},
                    )
                    if unvisited:
                        visited.add(child_id)
                        queue.append(child_id)
                        self._exec(
                            """
                            UPDATE jobs
                            SET state = 'DEAD_LETTERED',
                                last_error = ?,
                                finished_at = ?,
                                updated_at = ?
                            WHERE id = ? AND state IN ('QUEUED', 'RETRY_WAIT')
                            """,
                            (
                                f"Cascade failure from upstream task {curr}: {reason}",
                                format_iso(now),
                                format_iso(now),
                                child_id,
                            ),
                            op_type="UPDATE",
                            table="jobs",
                            component="JobStore._cascade_workflow_failure",
                        )
                        self._exec(
                            """
                            INSERT INTO job_events (job_id, event_type, worker_id, details, created_at)
                            VALUES (?, ?, ?, ?, ?)
                            """,
                            (
                                child_id,
                                "CASCADE_FAILED",
                                None,
                                json.dumps({"upstream_failed_job": curr, "reason": reason}),
                                format_iso(now),
                            ),
                            op_type="INSERT",
                            table="job_events",
                            component="JobStore._cascade_workflow_failure",
                        )
            if sp is not None:
                self.tracer.set_return(sp, sorted(visited))

    def sweep_expired_leases(self) -> int:
        now = utc_now()
        recovered = 0

        with self._span(
            "call",
            "JobStore.sweep_expired_leases",
            "sweep_expired_leases()",
            variables={"now": now},
        ) as sp:
            with self._db_lock, self.conn:
                expired_rows = self._exec(
                    """
                    SELECT id, attempts, max_attempts, lease_owner, lease_token
                    FROM jobs
                    WHERE state = 'RUNNING' AND lease_expires_at < ?
                    """,
                    (format_iso(now),),
                    op_type="SELECT",
                    table="jobs",
                    component="JobStore.sweep_expired_leases",
                    fetch="all",
                )

                for idx, row in enumerate(expired_rows):
                    job_id = row["id"]
                    attempts = row["attempts"]
                    max_attempts = row["max_attempts"]
                    owner = row["lease_owner"]

                    self._loop(
                        "JobStore.sweep_expired_leases",
                        f"expired job #{idx + 1}: {job_id} (owner={owner})",
                        variables={
                            "job_id": job_id,
                            "attempts": attempts,
                            "max_attempts": max_attempts,
                            "lease_owner": owner,
                            "lease_token": row["lease_token"],
                        },
                    )
                    exhausted = attempts >= max_attempts
                    self._branch(
                        "JobStore.sweep_expired_leases",
                        f"{job_id} attempts ({attempts}/{max_attempts}) -> {'DLQ' if exhausted else 'RETRY_WAIT'}",
                        "attempts >= max_attempts",
                        exhausted,
                        variables={"job_id": job_id, "attempts": attempts, "max_attempts": max_attempts},
                    )
                    if exhausted:
                        self._exec(
                            """
                            UPDATE jobs
                            SET state = 'DEAD_LETTERED',
                                last_error = 'Lease expired and max attempts exhausted',
                                lease_owner = NULL,
                                lease_expires_at = NULL,
                                finished_at = ?,
                                updated_at = ?
                            WHERE id = ? AND state = 'RUNNING'
                            """,
                            (format_iso(now), format_iso(now), job_id),
                            op_type="UPDATE",
                            table="jobs",
                            component="JobStore.sweep_expired_leases",
                        )
                        self._exec(
                            """
                            INSERT INTO job_events (job_id, event_type, worker_id, details, created_at)
                            VALUES (?, ?, ?, ?, ?)
                            """,
                            (
                                job_id,
                                "LEASE_EXPIRED_DLQ",
                                owner,
                                json.dumps({"attempts": attempts}),
                                format_iso(now),
                            ),
                            op_type="INSERT",
                            table="job_events",
                            component="JobStore.sweep_expired_leases",
                        )
                        self._cascade_workflow_failure(
                            job_id, "Lease expired and max attempts exhausted"
                        )
                    else:
                        delay = compute_retry_delay(
                            attempts, base_delay=0.5, max_delay=10.0, tracer=self.tracer
                        )
                        retry_at = now + timedelta(seconds=delay)
                        self._exec(
                            """
                            UPDATE jobs
                            SET state = 'RETRY_WAIT',
                                last_error = 'Lease expired without heartbeat',
                                run_at = ?,
                                lease_owner = NULL,
                                lease_expires_at = NULL,
                                updated_at = ?
                            WHERE id = ? AND state = 'RUNNING'
                            """,
                            (format_iso(retry_at), format_iso(now), job_id),
                            op_type="UPDATE",
                            table="jobs",
                            component="JobStore.sweep_expired_leases",
                        )
                        self._exec(
                            """
                            INSERT INTO job_events (job_id, event_type, worker_id, details, created_at)
                            VALUES (?, ?, ?, ?, ?)
                            """,
                            (
                                job_id,
                                "LEASE_EXPIRED_RETRY",
                                owner,
                                json.dumps({"retry_at": format_iso(retry_at), "delay": delay}),
                                format_iso(now),
                            ),
                            op_type="INSERT",
                            table="job_events",
                            component="JobStore.sweep_expired_leases",
                        )
                    recovered += 1

            if sp is not None:
                self.tracer.set_return(sp, recovered)
            return recovered

    def sweep_retry_wait_jobs(self) -> int:
        now = utc_now()
        with self._span(
            "call",
            "JobStore.sweep_retry_wait_jobs",
            "sweep_retry_wait_jobs()",
            variables={"now": now},
        ) as sp:
            with self._db_lock, self.conn:
                cursor = self._exec(
                    """
                    UPDATE jobs
                    SET state = 'QUEUED',
                        updated_at = ?
                    WHERE state = 'RETRY_WAIT' AND run_at <= ?
                    """,
                    (format_iso(now), format_iso(now)),
                    op_type="UPDATE",
                    table="jobs",
                    component="JobStore.sweep_retry_wait_jobs",
                )
                count = cursor.rowcount
                self._branch(
                    "JobStore.sweep_retry_wait_jobs",
                    f"promoted {count} jobs from RETRY_WAIT to QUEUED",
                    "count > 0",
                    count > 0,
                    variables={"promoted_count": count},
                )
                if count > 0:
                    rows = self._exec(
                        "SELECT id FROM jobs WHERE state = 'QUEUED' AND updated_at = ?",
                        (format_iso(now),),
                        op_type="SELECT",
                        table="jobs",
                        component="JobStore.sweep_retry_wait_jobs",
                        fetch="all",
                    )
                    for r in rows:
                        self._exec(
                            """
                            INSERT INTO job_events (job_id, event_type, worker_id, details, created_at)
                            VALUES (?, ?, ?, ?, ?)
                            """,
                            (r["id"], "REQUEUED_FROM_RETRY", None, "{}", format_iso(now)),
                            op_type="INSERT",
                            table="job_events",
                            component="JobStore.sweep_retry_wait_jobs",
                        )
                if sp is not None:
                    self.tracer.set_return(sp, count)
                return count

    def replay_job(self, job_id: str) -> bool:
        now = utc_now()
        with self._span(
            "call",
            "JobStore.replay_job",
            f"replay_job({job_id})",
            variables={"job_id": job_id},
        ) as sp:
            with self._db_lock, self.conn:
                cursor = self._exec(
                    """
                    UPDATE jobs
                    SET state = 'QUEUED',
                        attempts = 0,
                        run_at = ?,
                        last_error = NULL,
                        finished_at = NULL,
                        updated_at = ?
                    WHERE id = ? AND state = 'DEAD_LETTERED'
                    """,
                    (format_iso(now), format_iso(now), job_id),
                    op_type="UPDATE",
                    table="jobs",
                    component="JobStore.replay_job",
                )
                success = cursor.rowcount > 0
                self._branch(
                    "JobStore.replay_job",
                    f"replay {job_id} -> accepted={success}",
                    "rowcount > 0 (state == 'DEAD_LETTERED')",
                    success,
                    variables={"job_id": job_id},
                )
                if success:
                    self._exec(
                        """
                        INSERT INTO job_events (job_id, event_type, worker_id, details, created_at)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (job_id, "MANUAL_REPLAY", None, "{}", format_iso(now)),
                        op_type="INSERT",
                        table="job_events",
                        component="JobStore.replay_job",
                    )
                if sp is not None:
                    self.tracer.set_return(sp, success)
                return success

    def cancel_job(self, job_id: str) -> bool:
        now = utc_now()
        with self._span(
            "call",
            "JobStore.cancel_job",
            f"cancel_job({job_id})",
            variables={"job_id": job_id},
        ) as sp:
            with self._db_lock, self.conn:
                cursor = self._exec(
                    """
                    UPDATE jobs
                    SET state = 'CANCELLED',
                        finished_at = ?,
                        updated_at = ?
                    WHERE id = ? AND state IN ('QUEUED', 'RETRY_WAIT')
                    """,
                    (format_iso(now), format_iso(now), job_id),
                    op_type="UPDATE",
                    table="jobs",
                    component="JobStore.cancel_job",
                )
                success = cursor.rowcount > 0
                self._branch(
                    "JobStore.cancel_job",
                    f"cancel {job_id} -> accepted={success}",
                    "rowcount > 0 (state in ('QUEUED', 'RETRY_WAIT'))",
                    success,
                    variables={"job_id": job_id},
                )
                if success:
                    self._exec(
                        """
                        INSERT INTO job_events (job_id, event_type, worker_id, details, created_at)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (job_id, "CANCELLED", None, "{}", format_iso(now)),
                        op_type="INSERT",
                        table="job_events",
                        component="JobStore.cancel_job",
                    )
                if sp is not None:
                    self.tracer.set_return(sp, success)
                return success

    def register_worker(
        self,
        worker_id: str,
        capabilities: List[str],
        max_concurrency: int = 4,
    ) -> None:
        now = format_iso(utc_now())
        with self._span(
            "call",
            "JobStore.register_worker",
            f"register_worker({worker_id})",
            variables={"worker_id": worker_id, "capabilities": capabilities, "max_concurrency": max_concurrency},
        ):
            with self._db_lock, self.conn:
                self._exec(
                    """
                    INSERT INTO workers (worker_id, capabilities, max_concurrency, last_heartbeat, status, started_at)
                    VALUES (?, ?, ?, ?, 'ALIVE', ?)
                    ON CONFLICT(worker_id) DO UPDATE SET
                        capabilities = excluded.capabilities,
                        max_concurrency = excluded.max_concurrency,
                        last_heartbeat = excluded.last_heartbeat,
                        status = 'ALIVE'
                    """,
                    (worker_id, json.dumps(capabilities), max_concurrency, now, now),
                    op_type="INSERT",
                    table="workers",
                    component="JobStore.register_worker",
                )

    def worker_heartbeat(self, worker_id: str, current_concurrency: int) -> None:
        now = format_iso(utc_now())
        with self._db_lock, self.conn:
            self._exec(
                """
                UPDATE workers
                SET last_heartbeat = ?,
                    current_concurrency = ?
                WHERE worker_id = ?
                """,
                (now, current_concurrency, worker_id),
                op_type="UPDATE",
                table="workers",
                component="JobStore.worker_heartbeat",
            )

    def deregister_worker(self, worker_id: str) -> None:
        with self._span(
            "call",
            "JobStore.deregister_worker",
            f"deregister_worker({worker_id})",
            variables={"worker_id": worker_id},
        ):
            with self._db_lock, self.conn:
                self._exec(
                    "UPDATE workers SET status = 'STOPPED' WHERE worker_id = ?",
                    (worker_id,),
                    op_type="UPDATE",
                    table="workers",
                    component="JobStore.deregister_worker",
                )
