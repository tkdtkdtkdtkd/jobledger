"""
Core domain models and state machine definitions for JobLedger.
"""

from __future__ import annotations

import enum
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set


class JobState(str, enum.Enum):
    QUEUED = "QUEUED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    RETRY_WAIT = "RETRY_WAIT"
    DEAD_LETTERED = "DEAD_LETTERED"
    CANCELLED = "CANCELLED"


# Allowed state transitions: from_state -> set(to_state)
VALID_TRANSITIONS: Dict[JobState, Set[JobState]] = {
    JobState.QUEUED: {JobState.RUNNING, JobState.CANCELLED},
    JobState.RUNNING: {
        JobState.SUCCEEDED,
        JobState.RETRY_WAIT,
        JobState.DEAD_LETTERED,
        JobState.FAILED,
        JobState.CANCELLED,
    },
    JobState.RETRY_WAIT: {JobState.QUEUED, JobState.CANCELLED},
    JobState.DEAD_LETTERED: {JobState.QUEUED},  # Allows manual replay
    JobState.FAILED: set(),
    JobState.SUCCEEDED: set(),
    JobState.CANCELLED: set(),
}


def is_valid_transition(
    current: JobState,
    target: JobState,
    tracer: Optional[Any] = None,
) -> bool:
    allowed = VALID_TRANSITIONS.get(current, set())
    valid = target in allowed
    if tracer is not None:
        with tracer.span(
            "call",
            "models",
            "is_valid_transition",
            f"is_valid_transition({current.value} -> {target.value})",
            variables={"current": current, "target": target, "allowed": allowed},
        ) as sp:
            tracer.record_point(
                "branch",
                "models",
                "is_valid_transition",
                f"target in VALID_TRANSITIONS[{current.value}] -> {valid}",
                branch_info={
                    "condition": f"{target.value!r} in VALID_TRANSITIONS[{current.value!r}]",
                    "taken": valid,
                },
            )
            tracer.set_return(sp, valid)
    return valid


@dataclass
class Job:
    id: str
    name: str
    payload: Dict[str, Any]
    state: JobState = JobState.QUEUED
    queue: str = "default"
    priority: int = 0
    attempts: int = 0
    max_attempts: int = 3
    run_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    lease_owner: Optional[str] = None
    lease_expires_at: Optional[datetime] = None
    lease_token: int = 0
    idempotency_key: Optional[str] = None
    workflow_id: Optional[str] = None
    required_capabilities: List[str] = field(default_factory=list)
    timeout_seconds: int = 60
    result: Optional[Dict[str, Any]] = None
    last_error: Optional[str] = None
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    updated_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    finished_at: Optional[datetime] = None


@dataclass
class WorkerInfo:
    worker_id: str
    capabilities: List[str] = field(default_factory=list)
    current_concurrency: int = 0
    max_concurrency: int = 4
    last_heartbeat: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    status: str = "ALIVE"
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))


@dataclass
class JobEvent:
    event_id: Optional[int]
    job_id: str
    event_type: str
    worker_id: Optional[str]
    details: Dict[str, Any]
    created_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
