"""
Worker execution process and lease heartbeat management.

Features:
- Capabilities matching and concurrency control
- Background lease heartbeat thread per active job
- Fencing token check on job completion
- Graceful shutdown handling (SIGINT/SIGTERM) without dropping jobs
"""

from __future__ import annotations

import asyncio
import logging
import signal
import sys
import threading
import time
from typing import Any, Callable, Dict, Optional

from jobledger.models import Job
from jobledger.store import JobStore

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
    ):
        self.worker_id = worker_id
        self.store = store
        self.capabilities = capabilities or ["default"]
        self.queue = queue
        self.max_concurrency = max_concurrency
        self.lease_duration_seconds = lease_duration_seconds
        self.heartbeat_interval_seconds = heartbeat_interval_seconds
        self.poll_interval_seconds = poll_interval_seconds

        self._handlers: Dict[str, JobHandler] = {}
        self._running = False
        self._active_jobs = 0
        self._lock = threading.Lock()
        self._threads: list[threading.Thread] = []

    def register_handler(self, job_name: str, handler: JobHandler) -> None:
        self._handlers[job_name] = handler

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
                self.store.worker_heartbeat(self.worker_id, self._active_jobs)
                with self._lock:
                    available_slots = self.max_concurrency - self._active_jobs

                if available_slots > 0:
                    jobs = self.store.claim_jobs(
                        worker_id=self.worker_id,
                        capabilities=self.capabilities,
                        queue=self.queue,
                        batch_size=available_slots,
                        lease_duration_seconds=self.lease_duration_seconds,
                    )
                    for job in jobs:
                        with self._lock:
                            self._active_jobs += 1
                        t = threading.Thread(
                            target=self._execute_job,
                            args=(job,),
                            daemon=True,
                        )
                        t.start()
                        self._threads.append(t)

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

    def _execute_job(self, job: Job) -> None:
        stop_heartbeat = threading.Event()

        def heartbeat_loop():
            while not stop_heartbeat.wait(self.heartbeat_interval_seconds):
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

        hb_thread = threading.Thread(target=heartbeat_loop, daemon=True)
        hb_thread.start()

        try:
            handler = self._handlers.get(job.name)
            if not handler:
                raise ValueError(f"No registered handler for job {job.name}")

            result = handler(job.payload)

            stop_heartbeat.set()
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
            hb_thread.join(timeout=2.0)
            err_msg = str(e)
            logger.info("Job %s failed with error: %s", job.id, err_msg)
            # Permanent failures: value errors, explicit aborts
            permanent = isinstance(e, (ValueError, TypeError, KeyError))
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
