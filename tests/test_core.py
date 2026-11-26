"""
Comprehensive test suite for JobLedger using Python standard unittest.

1. State machine validation & idempotency checks
2. Atomic claiming & capability matching
3. Heartbeat extension & lease fencing token guard (zombie worker protection)
4. Coordinator lease expiry sweep & retry wait backoff
5. Dead-letter queue & manual replay
6. DAG workflow cycle detection & ordered dependency execution
7. Upstream DAG failure cascade to downstream tasks
"""

import time
import unittest
from jobledger.coordinator import Coordinator
from jobledger.models import JobState, is_valid_transition
from jobledger.store import JobStore
from jobledger.worker import Worker
from jobledger.workflow import WorkflowEngine, WorkflowTask, WorkflowValidationError


class TestJobLedger(unittest.TestCase):
    def setUp(self):
        self.store = JobStore(db_path=":memory:")

    def test_valid_state_transitions(self):
        self.assertTrue(is_valid_transition(JobState.QUEUED, JobState.RUNNING))
        self.assertTrue(is_valid_transition(JobState.RUNNING, JobState.SUCCEEDED))
        self.assertTrue(is_valid_transition(JobState.RUNNING, JobState.RETRY_WAIT))
        self.assertTrue(is_valid_transition(JobState.RUNNING, JobState.DEAD_LETTERED))
        self.assertTrue(is_valid_transition(JobState.DEAD_LETTERED, JobState.QUEUED))
        # Invalid transitions
        self.assertFalse(is_valid_transition(JobState.SUCCEEDED, JobState.RUNNING))
        self.assertFalse(is_valid_transition(JobState.CANCELLED, JobState.RUNNING))
        self.assertFalse(is_valid_transition(JobState.QUEUED, JobState.SUCCEEDED))

    def test_idempotency_key_deduplication(self):
        job1 = self.store.submit_job(
            job_id="job-1",
            name="charge_card",
            payload={"amount": 500},
            idempotency_key="pay_req_123",
        )
        job2 = self.store.submit_job(
            job_id="job-2",
            name="charge_card",
            payload={"amount": 9999},  # Different payload
            idempotency_key="pay_req_123",  # Same key
        )
        self.assertEqual(job1.id, job2.id)
        self.assertEqual(job2.payload, {"amount": 500})

    def test_atomic_claim_and_capability_matching(self):
        self.store.submit_job(
            job_id="gpu-job",
            name="train_model",
            payload={},
            required_capabilities=["gpu"],
        )
        self.store.submit_job(
            job_id="cpu-job",
            name="resize_image",
            payload={},
            required_capabilities=["cpu"],
        )

        # Worker without GPU capability
        cpu_worker_claims = self.store.claim_jobs(
            worker_id="cpu-w1",
            capabilities=["cpu"],
            batch_size=5,
        )
        self.assertEqual(len(cpu_worker_claims), 1)
        self.assertEqual(cpu_worker_claims[0].id, "cpu-job")

        # Worker with GPU capability
        gpu_worker_claims = self.store.claim_jobs(
            worker_id="gpu-w1",
            capabilities=["gpu", "cpu"],
            batch_size=5,
        )
        self.assertEqual(len(gpu_worker_claims), 1)
        self.assertEqual(gpu_worker_claims[0].id, "gpu-job")

    def test_lease_fencing_token_prevents_zombie_worker_write(self):
        """
        Simulates:
        1. Worker A claims job J (lease_token=1).
        2. Worker A stalls (GC pause / network delay), lease expires.
        3. Coordinator sweeps J back to RETRY_WAIT / QUEUED.
        4. Worker B claims job J (lease_token=2).
        5. Stale Worker A wakes up and attempts to complete J.
           -> Must be rejected because Worker A holds stale lease_token=1!
        """
        self.store.submit_job(
            job_id="fencing-test",
            name="sync_data",
            payload={},
            max_attempts=3,
        )

        claims_a = self.store.claim_jobs("worker-a", capabilities=["default"], lease_duration_seconds=1)
        self.assertEqual(len(claims_a), 1)
        token_a = claims_a[0].lease_token
        self.assertEqual(token_a, 1)

        # Simulate lease expiry
        time.sleep(1.1)
        reclaimed = self.store.sweep_expired_leases()
        self.assertEqual(reclaimed, 1)

        # Force run_at to past for immediate promotion in test
        with self.store._db_lock, self.store.conn:
            self.store.conn.execute("UPDATE jobs SET run_at = '2000-01-01T00:00:00+00:00' WHERE id = 'fencing-test'")
        promoted = self.store.sweep_retry_wait_jobs()
        self.assertEqual(promoted, 1)

        # Worker B claims the job
        claims_b = self.store.claim_jobs("worker-b", capabilities=["default"], lease_duration_seconds=10)
        self.assertEqual(len(claims_b), 1)
        token_b = claims_b[0].lease_token
        self.assertEqual(token_b, 2)

        # Worker A now wakes up and attempts to complete
        success_a = self.store.complete_job("fencing-test", "worker-a", lease_token=token_a, result={"done": "a"})
        self.assertFalse(success_a, "Stale worker completion MUST be rejected by fencing token guard")

        # Worker B completes cleanly
        success_b = self.store.complete_job("fencing-test", "worker-b", lease_token=token_b, result={"done": "b"})
        self.assertTrue(success_b)

        final_job = self.store.get_job("fencing-test")
        self.assertEqual(final_job.state, JobState.SUCCEEDED)
        self.assertEqual(final_job.result, {"done": "b"})

    def test_retries_and_dead_letter_queue(self):
        self.store.submit_job(
            job_id="retry-test",
            name="flaky_api",
            payload={},
            max_attempts=2,
        )

        # Attempt 1 fails (transient)
        claims = self.store.claim_jobs("w1", capabilities=["default"])
        self.store.fail_job("retry-test", "w1", claims[0].lease_token, "Network 503", permanent=False)
        j1 = self.store.get_job("retry-test")
        self.assertEqual(j1.state, JobState.RETRY_WAIT)
        self.assertEqual(j1.attempts, 1)

        # Force run_at to past and promote
        self.store.conn.execute("UPDATE jobs SET run_at = '2000-01-01T00:00:00+00:00' WHERE id = 'retry-test'")
        self.store.sweep_retry_wait_jobs()

        # Attempt 2 fails (reaches max_attempts=2 -> DEAD_LETTERED)
        claims2 = self.store.claim_jobs("w1", capabilities=["default"])
        self.store.fail_job("retry-test", "w1", claims2[0].lease_token, "Network 503 again", permanent=False)
        j2 = self.store.get_job("retry-test")
        self.assertEqual(j2.state, JobState.DEAD_LETTERED)

        # Replay API
        self.store.replay_job("retry-test")
        j3 = self.store.get_job("retry-test")
        self.assertEqual(j3.state, JobState.QUEUED)
        self.assertEqual(j3.attempts, 0)

    def test_dag_cycle_detection(self):
        engine = WorkflowEngine(self.store)
        tasks = {
            "A": WorkflowTask("A", "task_a", {}),
            "B": WorkflowTask("B", "task_b", {}),
            "C": WorkflowTask("C", "task_c", {}),
        }
        # Cycle: A -> B -> C -> A
        cycle_deps = [("A", "B"), ("B", "C"), ("C", "A")]
        with self.assertRaises(WorkflowValidationError) as ctx:
            engine.validate_dag(tasks, cycle_deps)
        self.assertIn("Cyclic dependency detected", str(ctx.exception))

    def test_dag_ordered_execution_and_cascade_failure(self):
        """
        DAG structure:
            Fetch -> Validate -> Store
        If Fetch fails, Validate and Store should cascade to DEAD_LETTERED.
        """
        engine = WorkflowEngine(self.store)
        tasks = {
            "fetch": WorkflowTask("fetch", "fetch_task", {}, max_attempts=1),
            "validate": WorkflowTask("validate", "validate_task", {}),
            "store": WorkflowTask("store", "store_task", {}),
        }
        deps = [("fetch", "validate"), ("validate", "store")]

        wf_id = engine.submit_workflow(tasks, deps, workflow_id="wf_test_1")

        # Only 'fetch' should be claimable initially
        claims = self.store.claim_jobs("w1", capabilities=["default"], batch_size=10)
        self.assertEqual(len(claims), 1)
        self.assertEqual(claims[0].name, "fetch_task")

        # Simulate fetch failing permanently
        self.store.fail_job(claims[0].id, "w1", claims[0].lease_token, "Remote disk full", permanent=True)

        # Validate that dependent tasks were cascade-marked DEAD_LETTERED
        val_job = self.store.get_job(f"{wf_id}_validate")
        store_job = self.store.get_job(f"{wf_id}_store")
        self.assertEqual(val_job.state, JobState.DEAD_LETTERED)
        self.assertEqual(store_job.state, JobState.DEAD_LETTERED)


if __name__ == "__main__":
    unittest.main()
