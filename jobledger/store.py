"""
Storage engine interface and SQLite implementation for JobLedger.

Includes transactional locking semantics, atomic claiming, lease fencing,
exponential backoff with decorrelated full jitter, and event logging.
"""

from __future__ import annotations

import json
import math
import random
import sqlite3
import threading
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Optional, Tuple

from jobledger.models import Job, JobEvent, JobState, is_valid_transition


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


def compute_retry_delay(attempt: int, base_delay: float = 1.0, max_delay: float = 60.0) -> float:
    temp = min(max_delay, base_delay * (2 ** max(0, attempt - 1)))
    return random.uniform(0.5 * temp, temp)


class JobStore:
    """
    SQLite-backed store implementing durable jobs, atomic claims,
    lease fencing tokens, and DAG dependencies.
    """

    def __init__(self, db_path: str = ":memory:"):
        self.db_path = db_path
        self._local = threading.local()
        self._db_lock = threading.RLock()
        if self.db_path == ":memory:":
            self._mem_uri = f"file:memdb_{id(self)}?mode=memory&cache=shared"
        else:
            self._mem_uri = None
        init_conn = self._get_conn()
        self._init_db(init_conn)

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
        return self._local.conn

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
        with self._db_lock, self.conn:
            self.conn.execute(
                """
                INSERT INTO job_events (job_id, event_type, worker_id, details, created_at)
                VALUES (?, ?, ?, ?, ?)
                """,
                (job_id, event_type, worker_id, json.dumps(details or {}), now),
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

        with self._db_lock, self.conn:
            if idempotency_key:
                cursor = self.conn.execute(
                    "SELECT * FROM jobs WHERE idempotency_key = ?",
                    (idempotency_key,),
                )
                existing = cursor.fetchone()
                if existing:
                    return self._row_to_job(existing)

            self.conn.execute(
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
            )
            self.conn.execute(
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
            )

        return self.get_job(job_id)

    def get_job(self, job_id: str) -> Optional[Job]:
        with self._db_lock:
            cursor = self.conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,))
            row = cursor.fetchone()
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
            cursor = self.conn.execute(query, tuple(params))
            return [self._row_to_job(r) for r in cursor.fetchall()]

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

            candidates = self.conn.execute(query, tuple(params)).fetchall()

            worker_caps = set(capabilities)
            for row in candidates:
                if len(claimed) >= batch_size:
                    break

                job_caps = set(json.loads(row["required_capabilities"]))
                if not job_caps.issubset(worker_caps):
                    continue

                cursor = self.conn.execute(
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
                )
                if cursor.rowcount > 0:
                    self.conn.execute(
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
                    )
                    job_obj = self.get_job(row["id"])
                    if job_obj:
                        claimed.append(job_obj)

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

        with self._db_lock, self.conn:
            cursor = self.conn.execute(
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
            )
            success = cursor.rowcount > 0
            if success:
                self.conn.execute(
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
                )
            return success

    def complete_job(
        self,
        job_id: str,
        worker_id: str,
        lease_token: int,
        result: Optional[Dict[str, Any]] = None,
    ) -> bool:
        now = utc_now()
        with self._db_lock, self.conn:
            cursor = self.conn.execute(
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
            )
            success = cursor.rowcount > 0
            if success:
                self.conn.execute(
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
                )
            return success

    def fail_job(
        self,
        job_id: str,
        worker_id: str,
        lease_token: int,
        error_msg: str,
        permanent: bool = False,
    ) -> bool:
        with self._db_lock:
            job = self.get_job(job_id)
            if not job or job.lease_token != lease_token or job.lease_owner != worker_id:
                return False

            now = utc_now()
            with self.conn:
                if permanent or job.attempts >= job.max_attempts:
                    cursor = self.conn.execute(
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
                    )
                    self.conn.execute(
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
                    )
                    self._cascade_workflow_failure(job_id, error_msg)
                else:
                    delay = compute_retry_delay(job.attempts)
                    retry_run_at = now + timedelta(seconds=delay)
                    cursor = self.conn.execute(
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
                    )
                    self.conn.execute(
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
                    )

                return cursor.rowcount > 0

    def _cascade_workflow_failure(self, failed_job_id: str, reason: str) -> None:
        visited = set()
        queue = [failed_job_id]
        now = utc_now()

        while queue:
            curr = queue.pop(0)
            deps = self.conn.execute(
                "SELECT child_job_id FROM job_dependencies WHERE parent_job_id = ?",
                (curr,),
            ).fetchall()
            for dep in deps:
                child_id = dep["child_job_id"]
                if child_id not in visited:
                    visited.add(child_id)
                    queue.append(child_id)
                    self.conn.execute(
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
                    )
                    self.conn.execute(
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
                    )

    def sweep_expired_leases(self) -> int:
        now = utc_now()
        recovered = 0

        with self._db_lock, self.conn:
            expired_rows = self.conn.execute(
                """
                SELECT id, attempts, max_attempts, lease_owner, lease_token
                FROM jobs
                WHERE state = 'RUNNING' AND lease_expires_at < ?
                """,
                (format_iso(now),),
            ).fetchall()

            for row in expired_rows:
                job_id = row["id"]
                attempts = row["attempts"]
                max_attempts = row["max_attempts"]
                owner = row["lease_owner"]

                if attempts >= max_attempts:
                    self.conn.execute(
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
                    )
                    self.conn.execute(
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
                    )
                    self._cascade_workflow_failure(
                        job_id, "Lease expired and max attempts exhausted"
                    )
                else:
                    delay = compute_retry_delay(attempts, base_delay=0.5, max_delay=10.0)
                    retry_at = now + timedelta(seconds=delay)
                    self.conn.execute(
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
                    )
                    self.conn.execute(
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
                    )
                recovered += 1

        return recovered

    def sweep_retry_wait_jobs(self) -> int:
        now = utc_now()
        with self._db_lock, self.conn:
            cursor = self.conn.execute(
                """
                UPDATE jobs
                SET state = 'QUEUED',
                    updated_at = ?
                WHERE state = 'RETRY_WAIT' AND run_at <= ?
                """,
                (format_iso(now), format_iso(now)),
            )
            count = cursor.rowcount
            if count > 0:
                rows = self.conn.execute(
                    "SELECT id FROM jobs WHERE state = 'QUEUED' AND updated_at = ?",
                    (format_iso(now),),
                ).fetchall()
                for r in rows:
                    self.conn.execute(
                        """
                        INSERT INTO job_events (job_id, event_type, worker_id, details, created_at)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        (r["id"], "REQUEUED_FROM_RETRY", None, "{}", format_iso(now)),
                    )
            return count

    def replay_job(self, job_id: str) -> bool:
        now = utc_now()
        with self._db_lock, self.conn:
            cursor = self.conn.execute(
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
            )
            success = cursor.rowcount > 0
            if success:
                self.conn.execute(
                    """
                    INSERT INTO job_events (job_id, event_type, worker_id, details, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (job_id, "MANUAL_REPLAY", None, "{}", format_iso(now)),
                )
            return success

    def cancel_job(self, job_id: str) -> bool:
        now = utc_now()
        with self._db_lock, self.conn:
            cursor = self.conn.execute(
                """
                UPDATE jobs
                SET state = 'CANCELLED',
                    finished_at = ?,
                    updated_at = ?
                WHERE id = ? AND state IN ('QUEUED', 'RETRY_WAIT')
                """,
                (format_iso(now), format_iso(now), job_id),
            )
            success = cursor.rowcount > 0
            if success:
                self.conn.execute(
                    """
                    INSERT INTO job_events (job_id, event_type, worker_id, details, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (job_id, "CANCELLED", None, "{}", format_iso(now)),
                )
            return success

    def register_worker(
        self,
        worker_id: str,
        capabilities: List[str],
        max_concurrency: int = 4,
    ) -> None:
        now = format_iso(utc_now())
        with self._db_lock, self.conn:
            self.conn.execute(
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
            )

    def worker_heartbeat(self, worker_id: str, current_concurrency: int) -> None:
        now = format_iso(utc_now())
        with self._db_lock, self.conn:
            self.conn.execute(
                """
                UPDATE workers
                SET last_heartbeat = ?,
                    current_concurrency = ?
                WHERE worker_id = ?
                """,
                (now, current_concurrency, worker_id),
            )

    def deregister_worker(self, worker_id: str) -> None:
        with self._db_lock, self.conn:
            self.conn.execute(
                "UPDATE workers SET status = 'STOPPED' WHERE worker_id = ?",
                (worker_id,),
            )
