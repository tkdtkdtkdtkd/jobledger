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
from contextlib import nullcontext
from dataclasses import dataclass
from typing import Any, Dict, List, Optional, Tuple

from jobledger.store import JobStore
from jobledger.tracer import TraceRecorder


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
    def __init__(self, store: JobStore, tracer: Optional[TraceRecorder] = None):
        self.store = store
        self.tracer = tracer or store.tracer

    def _span(self, kind: str, component: str, label: str, **kwargs: Any):
        if self.tracer is None:
            return nullcontext(None)
        return self.tracer.span(kind, "workflow", component, label, **kwargs)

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
                "workflow",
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
                "workflow",
                component,
                label,
                variables=variables,
            )

    def validate_dag(
        self,
        tasks: Dict[str, WorkflowTask],
        dependencies: List[Tuple[str, str]],  # (parent_task_id, child_task_id)
    ) -> List[str]:
        """
        Kahn's algorithm for topological sorting and cycle detection.
        Returns topological ordering if valid; raises WorkflowValidationError if a cycle is detected.
        """
        with self._span(
            "call",
            "WorkflowEngine.validate_dag",
            f"validate_dag({len(tasks)} tasks, {len(dependencies)} edges)",
            variables={"task_ids": list(tasks.keys()), "dependencies": dependencies},
        ) as sp:
            task_ids = set(tasks.keys())
            in_degree: Dict[str, int] = {t_id: 0 for t_id in task_ids}
            adj: Dict[str, List[str]] = {t_id: [] for t_id in task_ids}

            for parent, child in dependencies:
                if parent not in task_ids:
                    self._branch(
                        "WorkflowEngine.validate_dag",
                        f"undefined parent '{parent}' -> raise WorkflowValidationError",
                        "parent not in task_ids",
                        True,
                        variables={"parent": parent, "task_ids": task_ids},
                    )
                    raise WorkflowValidationError(f"Dependency parent '{parent}' not defined in tasks")
                if child not in task_ids:
                    self._branch(
                        "WorkflowEngine.validate_dag",
                        f"undefined child '{child}' -> raise WorkflowValidationError",
                        "child not in task_ids",
                        True,
                        variables={"child": child, "task_ids": task_ids},
                    )
                    raise WorkflowValidationError(f"Dependency child '{child}' not defined in tasks")
                adj[parent].append(child)
                in_degree[child] += 1

            queue = [t for t, deg in in_degree.items() if deg == 0]
            topological_order: List[str] = []

            step = 0
            while queue:
                curr = queue.pop(0)
                step += 1
                topological_order.append(curr)
                self._loop(
                    "WorkflowEngine.validate_dag",
                    f"Kahn step #{step}: visit '{curr}'",
                    variables={
                        "curr": curr,
                        "neighbors": adj[curr],
                        "in_degree": dict(in_degree),
                        "queue": list(queue),
                        "topological_order": list(topological_order),
                    },
                )
                for neighbor in adj[curr]:
                    in_degree[neighbor] -= 1
                    if in_degree[neighbor] == 0:
                        queue.append(neighbor)

            has_cycle = len(topological_order) != len(task_ids)
            self._branch(
                "WorkflowEngine.validate_dag",
                f"acyclicity check -> {'CYCLE DETECTED' if has_cycle else 'VALID DAG'}",
                "len(topological_order) != len(task_ids)",
                has_cycle,
                variables={
                    "visited_count": len(topological_order),
                    "total_tasks": len(task_ids),
                    "in_degree": dict(in_degree),
                },
            )
            if has_cycle:
                # Find remaining nodes with in_degree > 0
                cycle_nodes = [t for t, deg in in_degree.items() if deg > 0]
                raise WorkflowValidationError(
                    f"Cyclic dependency detected among workflow tasks: {cycle_nodes}"
                )

            if sp is not None:
                self.tracer.set_return(sp, topological_order)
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
        with self._span(
            "call",
            "WorkflowEngine.submit_workflow",
            f"submit_workflow({len(tasks)} tasks, id={workflow_id or 'auto'})",
            variables={"tasks": tasks, "dependencies": dependencies, "workflow_id": workflow_id},
        ) as sp:
            self.validate_dag(tasks, dependencies)

            wf_id = workflow_id or f"wf_{uuid.uuid4().hex[:12]}"

            # Map client task_ids to unique job ids in the database
            id_map: Dict[str, str] = {
                task_id: f"{wf_id}_{task_id}" for task_id in tasks
            }

            with self.store._db_lock, self.store.conn:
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
                    self.store.add_dependency(wf_id, parent_job_id, child_job_id)

            if sp is not None:
                self.tracer.set_return(sp, wf_id)
            return wf_id

