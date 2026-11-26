"""
DAG Workflow engine for multi-step jobs.

Responsibilities:
1. Validates that the submitted graph is an acyclic directed graph (DAG).
   Rejects cycles with clear topological cycle reporting.
2. Persists the workflow tasks and edges into JobStore.
3. Schedules root jobs immediately (those with no dependencies).
4. As parents succeed, child jobs naturally unlock in JobStore's claim query.
5. If an upstream job reaches DEAD_LETTERED, cascade failure skips downstream steps.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass
from typing import Any, Dict, List, Set, Tuple

from jobledger.models import Job
from jobledger.store import JobStore


class WorkflowValidationError(Exception):
    pass


@dataclass
class WorkflowTask:
    task_id: str
    name: str
    payload: Dict[str, Any]
    queue: str = "default"
    priority: int = 0
    max_attempts: int = 3
    required_capabilities: List[str] = None


class WorkflowEngine:
    def __init__(self, store: JobStore):
        self.store = store

    def validate_dag(
        self,
        tasks: Dict[str, WorkflowTask],
        dependencies: List[Tuple[str, str]],  # (parent_task_id, child_task_id)
    ) -> List[str]:
        """
        Kahn's algorithm for topological sorting and cycle detection.
        Returns topological ordering if valid; raises WorkflowValidationError if a cycle is detected.
        """
        task_ids = set(tasks.keys())
        in_degree: Dict[str, int] = {t_id: 0 for t_id in task_ids}
        adj: Dict[str, List[str]] = {t_id: [] for t_id in task_ids}

        for parent, child in dependencies:
            if parent not in task_ids:
                raise WorkflowValidationError(f"Dependency parent '{parent}' not defined in tasks")
            if child not in task_ids:
                raise WorkflowValidationError(f"Dependency child '{child}' not defined in tasks")
            adj[parent].append(child)
            in_degree[child] += 1

        queue = [t for t, deg in in_degree.items() if deg == 0]
        topological_order: List[str] = []

        while queue:
            curr = queue.pop(0)
            topological_order.append(curr)
            for neighbor in adj[curr]:
                in_degree[neighbor] -= 1
                if in_degree[neighbor] == 0:
                    queue.append(neighbor)

        if len(topological_order) != len(task_ids):
            # Find remaining nodes with in_degree > 0
            cycle_nodes = [t for t, deg in in_degree.items() if deg > 0]
            raise WorkflowValidationError(
                f"Cyclic dependency detected among workflow tasks: {cycle_nodes}"
            )

        return topological_order

    def submit_workflow(
        self,
        tasks: Dict[str, WorkflowTask],
        dependencies: List[Tuple[str, str]],
        workflow_id: str = None,
    ) -> str:
        """
        Validates DAG and inserts tasks and dependencies into the durable store.
        """
        self.validate_dag(tasks, dependencies)

        wf_id = workflow_id or f"wf_{uuid.uuid4().hex[:12]}"

        # Map client task_ids to unique job ids in the database
        id_map: Dict[str, str] = {
            task_id: f"{wf_id}_{task_id}" for task_id in tasks
        }

        with self.store.conn:
            for task_id, task in tasks.items():
                job_id = id_map[task_id]
                self.store.submit_job(
                    job_id=job_id,
                    name=task.name,
                    payload=task.payload,
                    queue=task.queue,
                    priority=task.priority,
                    max_attempts=task.max_attempts,
                    workflow_id=wf_id,
                    required_capabilities=task.required_capabilities or [],
                )

            # Insert dependency relations
            for parent, child in dependencies:
                parent_job_id = id_map[parent]
                child_job_id = id_map[child]
                self.store.conn.execute(
                    """
                    INSERT INTO job_dependencies (workflow_id, parent_job_id, child_job_id)
                    VALUES (?, ?, ?)
                    """,
                    (wf_id, parent_job_id, child_job_id),
                )

        return wf_id
