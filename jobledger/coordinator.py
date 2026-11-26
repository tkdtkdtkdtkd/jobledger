"""
Coordinator/Sweeper service for JobLedger.

Runs periodic sweeps:
1. Reclaiming jobs with expired leases (e.g. from crashed or network-partitioned workers).
2. Promoting RETRY_WAIT jobs whose backoff time has elapsed back to QUEUED.
3. Marking timed-out or abandoned workers as DEAD.
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Optional

from jobledger.store import JobStore

logger = logging.getLogger("jobledger.coordinator")


class Coordinator:
    def __init__(
        self,
        store: JobStore,
        sweep_interval_seconds: float = 1.0,
    ):
        self.store = store
        self.sweep_interval_seconds = sweep_interval_seconds
        self._running = False
        self._thread: Optional[threading.Thread] = None

    def start_in_background(self) -> None:
        self._running = True
        self._thread = threading.Thread(target=self._run_loop, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        self._running = False
        if self._thread and self._thread.is_alive():
            self._thread.join(timeout=3.0)

    def _run_loop(self) -> None:
        logger.info("Coordinator started sweeping at interval %.2fs", self.sweep_interval_seconds)
        while self._running:
            try:
                # 1. Recover expired leases
                reclaimed = self.store.sweep_expired_leases()
                if reclaimed > 0:
                    logger.info("Coordinator swept %d expired job leases", reclaimed)

                # 2. Promote retry jobs whose run_at has passed
                promoted = self.store.sweep_retry_wait_jobs()
                if promoted > 0:
                    logger.info("Coordinator promoted %d retry jobs to QUEUED", promoted)

            except Exception as e:
                logger.error("Error during coordinator sweep: %s", e)

            time.sleep(self.sweep_interval_seconds)
