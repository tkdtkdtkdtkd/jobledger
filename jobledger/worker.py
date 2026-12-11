"""
Worker execution process and lease heartbeat management.

Features:
- Capabilities matching and concurrency control
- Background lease heartbeat thread per active job
- Fencing token check on job completion
- Graceful shutdown handling (SIGINT/SIGTERM) without dropping jobs
"""

from __future__ import annotations

import logging
import signal
import threading
import time
from contextlib import nullcontext
from typing import Any, Callable, Dict, Optional

from jobledger.models import Job
from jobledger.store import JobStore
from jobledger.tracer import TraceRecorder

logger = logging.getLogger("jobledger.worker")

# Signature for job handler: fn(job_payload) -> dict result
JobHandler = Callable[[Dict[str, Any]], Dict[str, Any]]


class Worker:
    def __init__(
        self,
        worker_id: str,
        store: JobStore,
        capabilities: Optional[list[str]] = None,
        queue: Optional[str] = None,
        max_concurrency: int = 4,
        lease_duration_seconds: int = 15,
        heartbeat_interval_seconds: float = 4.0,
        poll_interval_seconds: float = 0.5,
        tracer: Optional[TraceRecorder] = None,
    ):
        self.worker_id = worker_id
        self.store = store
        self.capabilities = capabilities or ["default"]
        self.queue = queue
        self.max_concurrency = max_concurrency
        self.lease_duration_seconds = lease_duration_seconds
        self.heartbeat_interval_seconds = heartbeat_interval_seconds
        self.poll_interval_seconds = poll_interval_seconds
        self.tracer = tracer or store.tracer

        self._handlers: Dict[str, JobHandler] = {}
        self._running = False
        self._active_jobs = 0
        self._lock = threading.Lock()
        self._threads: list[threading.Thread] = []

    def _span(self, kind: str, component: str, label: str, **kwargs: Any):
        if self.tracer is None:
            return nullcontext(None)
        return self.tracer.span(kind, "worker", component, label, **kwargs)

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
                "worker",
                component,
                label,
                variables=variables,
                branch_info={"condition": condition, "taken": taken},
            )

    def register_handler(self, job_name: str, handler: JobHandler) -> None:
        self._handlers[job_name] = handler

    def poll_once(self, inline: bool = False) -> int:
        with self._span(
            "loop",
            "Worker.poll_once",
            f"worker '{self.worker_id}' poll tick",
            variables={"worker_id": self.worker_id, "active_jobs": self._active_jobs, "max_concurrency": self.max_concurrency},
        ) as tick_span:
            self.store.worker_heartbeat(self.worker_id, self._active_jobs)
            with self._lock:
                available_slots = self.max_concurrency - self._active_jobs

            has_slots = available_slots > 0
            self._branch(
                "Worker.poll_once",
                f"slots check: available={available_slots} -> {'claim' if has_slots else 'saturated'}",
                "available_slots > 0",
                has_slots,
                variables={"available_slots": available_slots, "active_jobs": self._active_jobs},
            )
            if not has_slots:
                return 0

            jobs = self.store.claim_jobs(
                worker_id=self.worker_id,
                capabilities=self.capabilities,
                queue=self.queue,
                batch_size=available_slots,
                lease_duration_seconds=self.lease_duration_seconds,
            )
            parent_seq = tick_span["seq"] if tick_span is not None else None
            for job in jobs:
                with self._lock:
                    self._active_jobs += 1
                if inline:
                    self._execute_job(job, parent_seq=parent_seq, use_heartbeat_thread=False)
                else:
                    self._threads = [t for t in self._threads if t.is_alive()]
                    t = threading.Thread(
                        target=self._execute_job,
                        args=(job,),
                        kwargs={"parent_seq": parent_seq},
                        name=f"worker-{self.worker_id}-exec-{job.id}",
                        daemon=True,
                    )
                    t.start()
                    self._threads.append(t)
            return len(jobs)

    def start(self) -> None:
        self._running = True
        self.store.register_worker(
            self.worker_id, self.capabilities, self.max_concurrency
        )

        if threading.current_thread() is threading.main_thread():
            def sig_handler(sig, frame):
                logger.info("Received termination signal, draining worker %s...", self.worker_id)
                self.stop()

            try:
                signal.signal(signal.SIGINT, sig_handler)
                signal.signal(signal.SIGTERM, sig_handler)
            except (ValueError, AttributeError):
                pass

        logger.info(
            "Worker %s started (queue=%s, caps=%s, concurrency=%d)",
            self.worker_id,
            self.queue,
            self.capabilities,
            self.max_concurrency,
        )

        while self._running:
            try:
                self.poll_once(inline=False)
                time.sleep(self.poll_interval_seconds)
            except Exception as e:
                logger.error("Error in worker loop: %s", e)
                time.sleep(1.0)

        # Drain active threads
        logger.info("Waiting for active jobs to finish on worker %s...", self.worker_id)
        for t in self._threads:
            if t.is_alive():
                t.join(timeout=10.0)

        self.store.deregister_worker(self.worker_id)
        logger.info("Worker %s shut down cleanly.", self.worker_id)

    def stop(self) -> None:
        self._running = False

    def _execute_job(
        self,
        job: Job,
        parent_seq: Optional[int] = None,
        use_heartbeat_thread: bool = True,
    ) -> None:
        with self._span(
            "thread",
            "Worker._execute_job",
            f"execute {job.id} (token={job.lease_token}, attempt={job.attempts})",
            variables={"job": job, "worker_id": self.worker_id},
            parent_seq=parent_seq,
        ) as exec_span:
            stop_heartbeat = threading.Event()
            hb_parent_seq = exec_span["seq"] if exec_span is not None else parent_seq

            def heartbeat_loop():
                while not stop_heartbeat.wait(self.heartbeat_interval_seconds):
                    with self._span(
                        "thread",
                        "Worker.heartbeat_loop",
                        f"heartbeat tick for {job.id} (token={job.lease_token})",
                        parent_seq=hb_parent_seq,
                    ):
                        renewed = self.store.heartbeat_lease(
                            job.id,
                            self.worker_id,
                            job.lease_token,
                            extension_seconds=self.lease_duration_seconds,
                        )
                        if not renewed:
                            logger.warning(
                                "Job %s lease heartbeat rejected; ownership lost", job.id
                            )
                            break

            hb_thread = None
            if use_heartbeat_thread:
                hb_thread = threading.Thread(
                    target=heartbeat_loop,
                    name=f"worker-{self.worker_id}-hb-{job.id}",
                    daemon=True,
                )
                hb_thread.start()

            try:
                handler = self._handlers.get(job.name)
                found = handler is not None
                self._branch(
                    "Worker._execute_job",
                    f"handler lookup '{job.name}' -> found={found}",
                    "handler is not None",
                    found,
                    variables={"job_name": job.name, "registered_handlers": sorted(self._handlers.keys())},
                )
                if not handler:
                    raise ValueError(f"No registered handler for job {job.name}")

                with self._span(
                    "call",
                    "Worker.handler",
                    f"handler '{job.name}'({job.id})",
                    variables={"payload": job.payload},
                ) as h_span:
                    result = handler(job.payload)
                    if h_span is not None and self.tracer is not None:
                        self.tracer.set_return(h_span, result)

                stop_heartbeat.set()
                if hb_thread is not None:
                    hb_thread.join(timeout=2.0)

                completed = self.store.complete_job(
                    job.id, self.worker_id, job.lease_token, result=result
                )
                if not completed:
                    logger.warning(
                        "Job %s completion rejected by store: lease token fencing prevented stale write",
                        job.id,
                    )
            except Exception as e:
                stop_heartbeat.set()
                if hb_thread is not None:
                    hb_thread.join(timeout=2.0)
                err_msg = str(e)
                logger.info("Job %s failed with error: %s", job.id, err_msg)
                # Permanent failures: value errors, explicit aborts
                permanent = isinstance(e, (ValueError, TypeError, KeyError))
                self._branch(
                    "Worker._execute_job",
                    f"classify {type(e).__name__} -> permanent={permanent}",
                    "isinstance(e, (ValueError, TypeError, KeyError))",
                    permanent,
                    variables={"exception_type": type(e).__name__, "error": err_msg},
                )
                self.store.fail_job(
                    job.id,
                    self.worker_id,
                    job.lease_token,
                    err_msg,
                    permanent=permanent,
                )
            finally:
                with self._lock:
                    self._active_jobs -= 1
