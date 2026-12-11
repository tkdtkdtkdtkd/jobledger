from __future__ import annotations

import json
import sys
import threading
import time
from datetime import timedelta
from typing import Any, Callable, Dict, List, Optional

from jobledger.coordinator import Coordinator
from jobledger.models import JobState, is_valid_transition
from jobledger.store import JobStore, format_iso, utc_now
from jobledger.tracer import TraceRecorder
from jobledger.worker import Worker
from jobledger.workflow import WorkflowEngine, WorkflowTask, WorkflowValidationError


IS_EMSCRIPTEN = sys.platform == "emscripten"


def _summarize_trace(store: JobStore, tracer: TraceRecorder, extra: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    data = tracer.export()
    final_db = data["db_states"][-1] if data["db_states"] else {}
    jobs = final_db.get("jobs", [])
    state_counts: Dict[str, int] = {}
    for j in jobs:
        st = j.get("state", "UNKNOWN")
        state_counts[st] = state_counts.get(st, 0) + 1

    data["summary"] = {
        "total_jobs": len(jobs),
        "state_counts": state_counts,
        "total_events": len(final_db.get("job_events", [])),
        "total_dependencies": len(final_db.get("job_dependencies", [])),
        "total_workers": len(final_db.get("workers", [])),
        "runtime": "pyodide" if IS_EMSCRIPTEN else f"python-{sys.version.split()[0]}",
        **(extra or {}),
    }
    store.close()
    return data


def _drive_pool(
    store: JobStore,
    workers: List[Worker],
    coordinator: Optional[Coordinator],
    done_fn: Callable[[], bool],
    timeout_s: float = 4.0,
) -> None:
    deadline = time.perf_counter() + timeout_s
    if IS_EMSCRIPTEN:
        for w in workers:
            store.register_worker(w.worker_id, w.capabilities, w.max_concurrency)
        while not done_fn() and time.perf_counter() < deadline:
            for w in workers:
                w.poll_once(inline=True)
            if coordinator is not None:
                coordinator.sweep_once()
            time.sleep(0.015)
        for w in workers:
            store.deregister_worker(w.worker_id)
        return

    if coordinator is not None:
        coordinator.start_in_background()
    threads = [
        threading.Thread(target=w.start, name=f"worker-loop-{w.worker_id}", daemon=True)
        for w in workers
    ]
    for t in threads:
        t.start()
    while not done_fn() and time.perf_counter() < deadline:
        time.sleep(0.02)
    for w in workers:
        w.stop()
    for t in threads:
        t.join(timeout=2.0)
    if coordinator is not None:
        coordinator.stop()


def _make_handler(behavior: str, fail_budget: Dict[str, int], job_name: str):
    def handler(payload: Dict[str, Any]) -> Dict[str, Any]:
        work_ms = float(payload.get("work_ms", 5))
        if work_ms > 0:
            time.sleep(min(work_ms / 1000.0, 1.5))

        mode = payload.get("_behavior", behavior)
        if mode == "permanent_fail":
            raise ValueError(f"Invalid payload schema in {job_name}: {payload}")
        if mode == "transient_fail":
            key = payload.get("_job_key", job_name)
            rem = fail_budget.get(key, int(payload.get("fail_times", 1)))
            if rem > 0:
                fail_budget[key] = rem - 1
                raise ConnectionError(f"Upstream 503 Service Unavailable (remaining_fails={rem})")
        if mode == "type_error":
            raise TypeError(f"Unsupported argument type in {job_name}")
        if mode == "key_error":
            raise KeyError("missing_required_field")
        if mode == "stall_past_lease":
            stall_ms = float(payload.get("stall_ms", 300))
            time.sleep(min(stall_ms / 1000.0, 1.5))
        return {"ok": True, "processed": job_name, "echo": payload}

    return handler


def _preset_happy_priority_queues() -> Dict[str, Any]:
    tracer = TraceRecorder()
    store = JobStore(tracer=tracer)
    coord = Coordinator(store, sweep_interval_seconds=0.05, tracer=tracer)

    with tracer.span("call", "scenario", "happy_priority_queues", "Run multi-queue priority & delayed job scenario"):
        now = utc_now()
        store.submit_job("job-low", "resize_image", {"file": "a.png", "work_ms": 5}, queue="default", priority=1)
        store.submit_job("job-high", "charge_card", {"amount": 4200, "work_ms": 5}, queue="default", priority=10)
        store.submit_job("job-mid", "send_receipt", {"to": "ada@example.com", "work_ms": 5}, queue="default", priority=5)
        store.submit_job(
            "job-delayed",
            "send_followup",
            {"to": "ada@example.com", "work_ms": 5},
            queue="default",
            priority=99,
            run_at=now + timedelta(seconds=0.12),
        )

        worker = Worker(
            "w-primary",
            store,
            capabilities=["default"],
            max_concurrency=2,
            poll_interval_seconds=0.03,
            tracer=tracer,
        )
        for name in ("resize_image", "charge_card", "send_receipt", "send_followup"):
            worker.register_handler(name, _make_handler("succeed", {}, name))

        def done() -> bool:
            jobs = store.list_jobs(limit=10)
            return len(jobs) == 4 and all(j.state == JobState.SUCCEEDED for j in jobs)

        _drive_pool(store, [worker], coord, done, timeout_s=2.0)

    return _summarize_trace(store, tracer, {"preset_id": "happy_priority_queues"})


def _preset_idempotency_dedupe() -> Dict[str, Any]:
    tracer = TraceRecorder()
    store = JobStore(tracer=tracer)

    with tracer.span("call", "scenario", "idempotency_dedupe", "Run idempotency key deduplication scenario"):
        j1 = store.submit_job(
            job_id="pay-1",
            name="charge_card",
            payload={"amount": 500, "currency": "USD"},
            idempotency_key="req_pay_123",
        )
        j2 = store.submit_job(
            job_id="pay-2-dup",
            name="charge_card",
            payload={"amount": 99999, "currency": "USD"},
            idempotency_key="req_pay_123",
        )
        worker = Worker("w-1", store, poll_interval_seconds=0.02, tracer=tracer)
        worker.register_handler("charge_card", _make_handler("succeed", {}, "charge_card"))
        _drive_pool(
            store,
            [worker],
            None,
            lambda: store.get_job(j1.id).state == JobState.SUCCEEDED,
            timeout_s=1.5,
        )
        tracer.record_point(
            "branch",
            "scenario",
            "idempotency_dedupe",
            f"deduped job1.id == job2.id ({j1.id} == {j2.id})",
            branch_info={"condition": "j1.id == j2.id", "taken": j1.id == j2.id},
            variables={"j1": j1, "j2": j2},
        )

    return _summarize_trace(store, tracer, {"preset_id": "idempotency_dedupe"})


def _preset_capability_matching_starvation() -> Dict[str, Any]:
    tracer = TraceRecorder()
    store = JobStore(tracer=tracer)

    with tracer.span("call", "scenario", "capability_matching_starvation", "Run capability matching & candidate window starvation"):
        for i in range(3):
            store.submit_job(
                f"gpu-hi-{i}",
                "train_model",
                {"epoch": i},
                priority=100,
                required_capabilities=["gpu"],
            )
        store.submit_job(
            "cpu-lo-1",
            "resize_image",
            {"width": 512},
            priority=1,
            required_capabilities=["cpu"],
        )

        # batch_size=1 fetches LIMIT 3: all 3 candidates are GPU jobs, starving cpu-lo-1 for cpu-worker
        cpu_first = store.claim_jobs("cpu-worker", capabilities=["cpu"], batch_size=1)
        tracer.record_point(
            "branch",
            "scenario",
            "capability_matching_starvation",
            f"cpu-worker batch_size=1 starved by 3 high-priority GPU jobs (claimed={len(cpu_first)})",
            branch_info={"condition": "len(cpu_first) == 0 due to LIMIT batch_size*3", "taken": len(cpu_first) == 0},
            variables={"cpu_first": cpu_first},
        )

        # Now GPU worker clears the 3 GPU jobs
        gpu_claims = store.claim_jobs("gpu-worker", capabilities=["gpu", "cpu"], batch_size=3)
        for j in gpu_claims:
            store.complete_job(j.id, "gpu-worker", j.lease_token, {"trained": True})

        # Now CPU worker can claim cpu-lo-1
        cpu_second = store.claim_jobs("cpu-worker", capabilities=["cpu"], batch_size=1)
        for j in cpu_second:
            store.complete_job(j.id, "cpu-worker", j.lease_token, {"resized": True})

    return _summarize_trace(store, tracer, {"preset_id": "capability_matching_starvation"})


def _preset_zombie_fencing_token() -> Dict[str, Any]:
    tracer = TraceRecorder()
    store = JobStore(tracer=tracer)

    with tracer.span("call", "scenario", "zombie_fencing_token", "Run zombie worker & fencing token rejection"):
        store.submit_job("fence-1", "sync_ledger", {"batch": 7}, max_attempts=3)

        claims_a = store.claim_jobs("worker-a", capabilities=["default"], lease_duration_seconds=0.12)
        token_a = claims_a[0].lease_token

        with tracer.span("call", "scenario", "zombie_stall", "Simulate worker-a GC pause beyond 120ms lease"):
            time.sleep(0.16)

        store.sweep_expired_leases()
        # Fast-forward run_at so coordinator promotes immediately
        with store._db_lock, store.conn:
            store._exec(
                "UPDATE jobs SET run_at = '2000-01-01T00:00:00+00:00' WHERE id = ?",
                ("fence-1",),
                op_type="UPDATE",
                table="jobs",
                component="scenario.fast_forward_retry",
            )
        store.sweep_retry_wait_jobs()

        claims_b = store.claim_jobs("worker-b", capabilities=["default"], lease_duration_seconds=10)
        token_b = claims_b[0].lease_token

        # Stale worker-a wakes up and tries heartbeat + completion with old token_a=1
        hb_a = store.heartbeat_lease("fence-1", "worker-a", lease_token=token_a)
        done_a = store.complete_job("fence-1", "worker-a", lease_token=token_a, result={"writer": "zombie-a"})

        # Worker-b completes cleanly with token_b=2
        done_b = store.complete_job("fence-1", "worker-b", lease_token=token_b, result={"writer": "worker-b"})

        tracer.record_point(
            "branch",
            "scenario",
            "zombie_fencing_token",
            f"stale write rejected={not done_a and not hb_a}, fresh write accepted={done_b}",
            branch_info={"condition": "not done_a and done_b", "taken": (not done_a) and done_b},
            variables={"token_a": token_a, "token_b": token_b, "hb_a": hb_a, "done_a": done_a, "done_b": done_b},
        )

    return _summarize_trace(store, tracer, {"preset_id": "zombie_fencing_token"})


def _preset_lease_heartbeat_renewal() -> Dict[str, Any]:
    tracer = TraceRecorder()
    store = JobStore(tracer=tracer)
    coord = Coordinator(store, sweep_interval_seconds=0.1, tracer=tracer)

    with tracer.span("call", "scenario", "lease_heartbeat_renewal", "Run long job kept alive by lease heartbeats"):
        store.submit_job("long-job", "video_transcode", {"work_ms": 420})
        worker = Worker(
            "w-hb",
            store,
            lease_duration_seconds=0.28,
            heartbeat_interval_seconds=0.09,
            poll_interval_seconds=0.02,
            tracer=tracer,
        )
        worker.register_handler("video_transcode", _make_handler("succeed", {}, "video_transcode"))
        _drive_pool(
            store,
            [worker],
            coord,
            lambda: store.get_job("long-job").state == JobState.SUCCEEDED,
            timeout_s=2.5,
        )

    return _summarize_trace(store, tracer, {"preset_id": "lease_heartbeat_renewal"})


def _preset_transient_retry_dlq_replay() -> Dict[str, Any]:
    tracer = TraceRecorder()
    store = JobStore(tracer=tracer)

    with tracer.span("call", "scenario", "transient_retry_dlq_replay", "Run transient retries, DLQ exhaustion, and manual replay"):
        store.submit_job("flaky-1", "call_webhook", {"url": "https://api.example/hook"}, max_attempts=2)

        # Attempt 1: transient failure -> RETRY_WAIT
        c1 = store.claim_jobs("w1", ["default"])
        store.fail_job("flaky-1", "w1", c1[0].lease_token, "HTTP 503 Timeout", permanent=False)

        with store._db_lock, store.conn:
            store._exec(
                "UPDATE jobs SET run_at = '2000-01-01T00:00:00+00:00' WHERE id = ?",
                ("flaky-1",),
                op_type="UPDATE",
                table="jobs",
                component="scenario.fast_forward_retry",
            )
        store.sweep_retry_wait_jobs()

        # Attempt 2: hits max_attempts=2 -> DEAD_LETTERED
        c2 = store.claim_jobs("w1", ["default"])
        store.fail_job("flaky-1", "w1", c2[0].lease_token, "HTTP 503 Timeout again", permanent=False)

        # Operator replays from DLQ -> QUEUED (attempts reset to 0), then succeeds
        replayed = store.replay_job("flaky-1")
        c3 = store.claim_jobs("w1", ["default"])
        store.complete_job("flaky-1", "w1", c3[0].lease_token, {"status": 200, "replayed": replayed})

    return _summarize_trace(store, tracer, {"preset_id": "transient_retry_dlq_replay"})


def _preset_permanent_failure_fast_dlq() -> Dict[str, Any]:
    tracer = TraceRecorder()
    store = JobStore(tracer=tracer)

    with tracer.span("call", "scenario", "permanent_failure_fast_dlq", "Run permanent exception & missing handler fast-DLQ"):
        store.submit_job("bad-payload", "validate_order", {"_behavior": "permanent_fail", "work_ms": 0}, max_attempts=5)
        store.submit_job("unknown-handler", "unregistered_task", {"work_ms": 0}, max_attempts=5)

        worker = Worker("w-err", store, max_concurrency=2, poll_interval_seconds=0.02, tracer=tracer)
        worker.register_handler("validate_order", _make_handler("permanent_fail", {}, "validate_order"))

        def done() -> bool:
            jobs = store.list_jobs(limit=10)
            return len(jobs) == 2 and all(j.state == JobState.DEAD_LETTERED for j in jobs)

        _drive_pool(store, [worker], None, done, timeout_s=2.0)

    return _summarize_trace(store, tracer, {"preset_id": "permanent_failure_fast_dlq"})


def _preset_dag_diamond_workflow() -> Dict[str, Any]:
    tracer = TraceRecorder()
    store = JobStore(tracer=tracer)
    engine = WorkflowEngine(store, tracer=tracer)

    with tracer.span("call", "scenario", "dag_diamond_workflow", "Run diamond DAG workflow with parallel branches & fan-in"):
        tasks = {
            "extract": WorkflowTask("extract", "etl_step", {"stage": "extract", "work_ms": 10}),
            "transform_a": WorkflowTask("transform_a", "etl_step", {"stage": "transform_a", "work_ms": 15}),
            "transform_b": WorkflowTask("transform_b", "etl_step", {"stage": "transform_b", "work_ms": 15}),
            "load": WorkflowTask("load", "etl_step", {"stage": "load", "work_ms": 10}),
        }
        deps = [
            ("extract", "transform_a"),
            ("extract", "transform_b"),
            ("transform_a", "load"),
            ("transform_b", "load"),
        ]
        wf_id = engine.submit_workflow(tasks, deps, workflow_id="wf_diamond")

        worker = Worker("w-dag", store, max_concurrency=4, poll_interval_seconds=0.02, tracer=tracer)
        worker.register_handler("etl_step", _make_handler("succeed", {}, "etl_step"))

        def done() -> bool:
            jobs = store.list_jobs(workflow_id=wf_id, limit=10)
            return len(jobs) == 4 and all(j.state == JobState.SUCCEEDED for j in jobs)

        _drive_pool(store, [worker], None, done, timeout_s=2.5)

    return _summarize_trace(store, tracer, {"preset_id": "dag_diamond_workflow", "workflow_id": wf_id})


def _preset_dag_cycle_and_invalid_graph() -> Dict[str, Any]:
    tracer = TraceRecorder()
    store = JobStore(tracer=tracer)
    engine = WorkflowEngine(store, tracer=tracer)

    with tracer.span("call", "scenario", "dag_cycle_and_invalid_graph", "Run DAG validation rejecting missing nodes and cycles"):
        tasks = {
            "A": WorkflowTask("A", "step_a", {}),
            "B": WorkflowTask("B", "step_b", {}),
            "C": WorkflowTask("C", "step_c", {}),
        }
        try:
            engine.validate_dag(tasks, [("A", "MISSING_NODE")])
        except WorkflowValidationError as exc:
            tracer.record_point(
                "branch",
                "scenario",
                "dag_cycle_and_invalid_graph",
                f"caught expected validation error: {exc}",
                branch_info={"condition": "WorkflowValidationError raised", "taken": True},
                variables={"error": exc},
            )

        try:
            engine.submit_workflow(tasks, [("A", "B"), ("B", "C"), ("C", "A")], workflow_id="wf_cycle")
        except WorkflowValidationError as exc:
            tracer.record_point(
                "branch",
                "scenario",
                "dag_cycle_and_invalid_graph",
                f"cycle rejected before DB insert: {exc}",
                branch_info={"condition": "cycle rejected atomically", "taken": True},
                variables={"error": exc},
            )

    return _summarize_trace(store, tracer, {"preset_id": "dag_cycle_and_invalid_graph"})


def _preset_dag_cascade_failure() -> Dict[str, Any]:
    tracer = TraceRecorder()
    store = JobStore(tracer=tracer)
    engine = WorkflowEngine(store, tracer=tracer)

    with tracer.span("call", "scenario", "dag_cascade_failure", "Run upstream DAG permanent failure cascading to children"):
        tasks = {
            "fetch": WorkflowTask("fetch", "fetch_step", {}, max_attempts=1),
            "validate": WorkflowTask("validate", "validate_step", {}),
            "store": WorkflowTask("store", "store_step", {}),
            "notify": WorkflowTask("notify", "notify_step", {}),
        }
        deps = [
            ("fetch", "validate"),
            ("validate", "store"),
            ("fetch", "notify"),
        ]
        wf_id = engine.submit_workflow(tasks, deps, workflow_id="wf_cascade")

        claims = store.claim_jobs("w1", capabilities=["default"], batch_size=10)
        store.fail_job(claims[0].id, "w1", claims[0].lease_token, "Remote S3 bucket 403", permanent=True)

        # Replay only child 'validate' while parent 'fetch' is still DEAD_LETTERED: remains blocked!
        store.replay_job(f"{wf_id}_validate")
        blocked_claim = store.claim_jobs("w1", capabilities=["default"], batch_size=10)
        tracer.record_point(
            "branch",
            "scenario",
            "dag_cascade_failure",
            f"replaying child while parent is DEAD_LETTERED leaves child blocked (claimed={len(blocked_claim)})",
            branch_info={"condition": "parent != SUCCEEDED blocks replayed child", "taken": len(blocked_claim) == 0},
            variables={"blocked_claim": blocked_claim},
        )

    return _summarize_trace(store, tracer, {"preset_id": "dag_cascade_failure", "workflow_id": wf_id})


def _preset_cancel_and_state_machine() -> Dict[str, Any]:
    tracer = TraceRecorder()
    store = JobStore(tracer=tracer)

    with tracer.span("call", "scenario", "cancel_and_state_machine", "Run cancellation boundaries and state transition rules"):
        for src, dst in [
            (JobState.QUEUED, JobState.RUNNING),
            (JobState.RUNNING, JobState.SUCCEEDED),
            (JobState.DEAD_LETTERED, JobState.QUEUED),
            (JobState.SUCCEEDED, JobState.RUNNING),
            (JobState.CANCELLED, JobState.QUEUED),
            (JobState.FAILED, JobState.QUEUED),
        ]:
            is_valid_transition(src, dst, tracer=tracer)

        store.submit_job("job-cancel-queued", "task", {})
        store.submit_job("job-cancel-retry", "task", {}, max_attempts=3)
        store.submit_job("job-cancel-running", "task", {})

        c_queued = store.cancel_job("job-cancel-queued")

        c_retry_claim = store.claim_jobs("w1", ["default"], batch_size=1)
        store.fail_job(c_retry_claim[0].id, "w1", c_retry_claim[0].lease_token, "Temp error", permanent=False)
        c_retry = store.cancel_job("job-cancel-retry")

        c_running_claim = store.claim_jobs("w1", ["default"], batch_size=1)
        c_running = store.cancel_job("job-cancel-running")
        store.complete_job("job-cancel-running", "w1", c_running_claim[0].lease_token, {"done": True})
        replay_succeeded = store.replay_job("job-cancel-running")

        tracer.record_point(
            "branch",
            "scenario",
            "cancel_and_state_machine",
            f"cancel queued={c_queued}, retry={c_retry}, running={c_running}; replay succeeded={replay_succeeded}",
            branch_info={"condition": "running cancel and succeeded replay rejected", "taken": (not c_running) and (not replay_succeeded)},
            variables={
                "c_queued": c_queued,
                "c_retry": c_retry,
                "c_running": c_running,
                "replay_succeeded": replay_succeeded,
            },
        )

    return _summarize_trace(store, tracer, {"preset_id": "cancel_and_state_machine"})


def _preset_saturation_lease_dlq_shutdown() -> Dict[str, Any]:
    tracer = TraceRecorder()
    store = JobStore(tracer=tracer)
    coord = Coordinator(store, sweep_interval_seconds=0.05, tracer=tracer)

    with tracer.span("call", "scenario", "saturation_lease_dlq_shutdown", "Run concurrency saturation, lease-expiry DLQ, and worker drain"):
        # First demonstrate lease expiry reaching max_attempts=1 -> LEASE_EXPIRED_DLQ
        store.submit_job("expire-dlq", "fragile_task", {}, max_attempts=1)
        store.claim_jobs("dead-worker", ["default"], lease_duration_seconds=0.1)
        time.sleep(0.14)
        store.sweep_expired_leases()

        # Now saturate a worker with max_concurrency=2 across 4 jobs
        for i in range(4):
            store.submit_job(f"sat-{i}", "batch_work", {"idx": i, "work_ms": 35})

        worker = Worker(
            "w-capped",
            store,
            max_concurrency=2,
            poll_interval_seconds=0.02,
            tracer=tracer,
        )
        worker.register_handler("batch_work", _make_handler("succeed", {}, "batch_work"))

        def done() -> bool:
            jobs = [store.get_job(f"sat-{i}") for i in range(4)]
            return all(j and j.state == JobState.SUCCEEDED for j in jobs)

        _drive_pool(store, [worker], coord, done, timeout_s=2.5)

    return _summarize_trace(store, tracer, {"preset_id": "saturation_lease_dlq_shutdown"})


PRESETS: List[Dict[str, Any]] = [
    {
        "id": "happy_priority_queues",
        "category": "Core Queue & Scheduling",
        "title": "Priority Ordering & Delayed run_at",
        "summary": "Runs 4 jobs with mixed priorities (1, 10, 5) and a future run_at timestamp through a concurrent Worker + Coordinator.",
        "why_it_matters": "Proves jobs execute in (priority DESC, run_at ASC) order and future-scheduled jobs stay queued until run_at <= now.",
        "code_paths": [
            "JobStore.submit_job",
            "JobStore.claim_jobs (run_at <= now, ORDER BY priority DESC)",
            "Worker.poll_once & _execute_job",
            "JobStore.complete_job & deregister_worker",
        ],
        "tags": ["happy-path", "priority", "delayed-job"],
        "sandbox_config": {
            "mode": "jobs",
            "worker": {
                "worker_id": "w-primary",
                "capabilities": ["default"],
                "max_concurrency": 2,
                "lease_duration_seconds": 15,
                "heartbeat_interval_seconds": 4.0,
                "poll_interval_seconds": 0.03,
            },
            "coordinator_sweep_interval": 0.05,
            "jobs": [
                {"id": "job-low", "name": "resize_image", "queue": "default", "priority": 1, "max_attempts": 3, "delay_ms": 0, "required_capabilities": [], "behavior": "succeed", "payload": {"file": "a.png", "work_ms": 5}},
                {"id": "job-high", "name": "charge_card", "queue": "default", "priority": 10, "max_attempts": 3, "delay_ms": 0, "required_capabilities": [], "behavior": "succeed", "payload": {"amount": 4200, "work_ms": 5}},
                {"id": "job-mid", "name": "send_receipt", "queue": "default", "priority": 5, "max_attempts": 3, "delay_ms": 0, "required_capabilities": [], "behavior": "succeed", "payload": {"to": "ada@example.com", "work_ms": 5}},
                {"id": "job-delayed", "name": "send_followup", "queue": "default", "priority": 99, "max_attempts": 3, "delay_ms": 120, "required_capabilities": [], "behavior": "succeed", "payload": {"to": "ada@example.com", "work_ms": 5}},
            ],
        },
        "runner": _preset_happy_priority_queues,
    },
    {
        "id": "idempotency_dedupe",
        "category": "Core Queue & Scheduling",
        "title": "Idempotency Key Deduplication",
        "summary": "Submits two different job requests sharing idempotency_key='req_pay_123' and runs the deduplicated job.",
        "why_it_matters": "Network retries on submission must never double-charge or enqueue duplicate work; the second call returns the original Job unchanged.",
        "code_paths": [
            "JobStore.submit_job (idempotency_key lookup branch)",
            "jobs.idempotency_key UNIQUE constraint",
        ],
        "tags": ["idempotency", "dedupe"],
        "sandbox_config": {
            "mode": "jobs",
            "worker": {"worker_id": "w-1", "capabilities": ["default"], "max_concurrency": 1, "lease_duration_seconds": 15, "heartbeat_interval_seconds": 4.0, "poll_interval_seconds": 0.02},
            "coordinator_sweep_interval": 0.1,
            "jobs": [
                {"id": "pay-1", "name": "charge_card", "queue": "default", "priority": 0, "max_attempts": 3, "delay_ms": 0, "idempotency_key": "req_pay_123", "required_capabilities": [], "behavior": "succeed", "payload": {"amount": 500, "work_ms": 5}},
                {"id": "pay-2-dup", "name": "charge_card", "queue": "default", "priority": 0, "max_attempts": 3, "delay_ms": 0, "idempotency_key": "req_pay_123", "required_capabilities": [], "behavior": "succeed", "payload": {"amount": 99999, "work_ms": 5}},
            ],
        },
        "runner": _preset_idempotency_dedupe,
    },
    {
        "id": "capability_matching_starvation",
        "category": "Core Queue & Scheduling",
        "title": "Capability Routing & Candidate Starvation",
        "summary": "3 high-priority GPU jobs sit ahead of 1 CPU job. A batch_size=1 CPU worker sees only the 3 GPU candidates and starves until a GPU worker drains them.",
        "why_it_matters": "Exposes the real LIMIT batch_size*3 + Python capability-filter trade-off in store.py: incompatible high-priority jobs can starve lower-priority work.",
        "code_paths": [
            "JobStore.claim_jobs (LIMIT batch_size * 3)",
            "job_caps.issubset(worker_caps) skip branch",
        ],
        "tags": ["capabilities", "boundary", "starvation"],
        "sandbox_config": {
            "mode": "jobs",
            "worker": {"worker_id": "cpu-worker", "capabilities": ["cpu"], "max_concurrency": 1, "lease_duration_seconds": 15, "heartbeat_interval_seconds": 4.0, "poll_interval_seconds": 0.02},
            "coordinator_sweep_interval": 0.1,
            "jobs": [
                {"id": "gpu-hi-0", "name": "train_model", "queue": "default", "priority": 100, "max_attempts": 3, "delay_ms": 0, "required_capabilities": ["gpu"], "behavior": "succeed", "payload": {"epoch": 0}},
                {"id": "gpu-hi-1", "name": "train_model", "queue": "default", "priority": 100, "max_attempts": 3, "delay_ms": 0, "required_capabilities": ["gpu"], "behavior": "succeed", "payload": {"epoch": 1}},
                {"id": "gpu-hi-2", "name": "train_model", "queue": "default", "priority": 100, "max_attempts": 3, "delay_ms": 0, "required_capabilities": ["gpu"], "behavior": "succeed", "payload": {"epoch": 2}},
                {"id": "cpu-lo-1", "name": "resize_image", "queue": "default", "priority": 1, "max_attempts": 3, "delay_ms": 0, "required_capabilities": ["cpu"], "behavior": "succeed", "payload": {"width": 512}},
            ],
        },
        "runner": _preset_capability_matching_starvation,
    },
    {
        "id": "zombie_fencing_token",
        "category": "Leases & Fencing",
        "title": "Zombie Worker & Fencing Token Guard",
        "summary": "Worker A claims with token=1 and stalls past lease expiry. Coordinator recovers, Worker B claims token=2, then stale Worker A's heartbeat and completion are both rejected.",
        "why_it_matters": "Demonstrates how monotonic lease_token prevents a paused or partitioned zombie worker from overwriting a newer worker's result.",
        "code_paths": [
            "JobStore.sweep_expired_leases (RETRY_WAIT)",
            "JobStore.sweep_retry_wait_jobs",
            "JobStore.heartbeat_lease (rejected token=1)",
            "JobStore.complete_job (fencing guard rowcount=0)",
        ],
        "tags": ["race-condition", "fencing-token", "lease-expiry"],
        "sandbox_config": {
            "mode": "jobs",
            "worker": {"worker_id": "worker-b", "capabilities": ["default"], "max_concurrency": 2, "lease_duration_seconds": 10, "heartbeat_interval_seconds": 4.0, "poll_interval_seconds": 0.02},
            "coordinator_sweep_interval": 0.05,
            "jobs": [
                {"id": "fence-1", "name": "sync_ledger", "queue": "default", "priority": 0, "max_attempts": 3, "delay_ms": 0, "required_capabilities": [], "behavior": "succeed", "payload": {"batch": 7}},
            ],
        },
        "runner": _preset_zombie_fencing_token,
    },
    {
        "id": "lease_heartbeat_renewal",
        "category": "Leases & Fencing",
        "title": "Active Lease Heartbeat Extension",
        "summary": "A 420ms job runs on a 280ms lease while a background heartbeat thread renews the lease every 90ms and Coordinator sweeps concurrently.",
        "why_it_matters": "Verifies long-running legitimate jobs do not get reclaimed by Coordinator as long as their heartbeat thread keeps extending lease_expires_at.",
        "code_paths": [
            "Worker._execute_job heartbeat_loop",
            "JobStore.heartbeat_lease (HEARTBEAT event)",
            "Coordinator.sweep_once (0 expired)",
        ],
        "tags": ["heartbeat", "concurrency", "happy-path"],
        "sandbox_config": {
            "mode": "jobs",
            "worker": {"worker_id": "w-hb", "capabilities": ["default"], "max_concurrency": 1, "lease_duration_seconds": 0.28, "heartbeat_interval_seconds": 0.09, "poll_interval_seconds": 0.02},
            "coordinator_sweep_interval": 0.1,
            "jobs": [
                {"id": "long-job", "name": "video_transcode", "queue": "default", "priority": 0, "max_attempts": 3, "delay_ms": 0, "required_capabilities": [], "behavior": "succeed", "payload": {"work_ms": 420}},
            ],
        },
        "runner": _preset_lease_heartbeat_renewal,
    },
    {
        "id": "transient_retry_dlq_replay",
        "category": "Retries & Error Recovery",
        "title": "Transient Backoff, DLQ & Manual Replay",
        "summary": "Job fails with ConnectionError (RETRY_WAIT with jitter), exhausts max_attempts=2 into DEAD_LETTERED, then is manually replayed and succeeds.",
        "why_it_matters": "Exercises the full retry-backoff -> DLQ -> manual replay recovery cycle including attempts=0 reset.",
        "code_paths": [
            "JobStore.fail_job (transient branch)",
            "compute_retry_delay",
            "JobStore.sweep_retry_wait_jobs",
            "JobStore.fail_job (attempts >= max_attempts -> DEAD_LETTERED)",
            "JobStore.replay_job",
        ],
        "tags": ["retry", "backoff-jitter", "dlq", "replay"],
        "sandbox_config": {
            "mode": "jobs",
            "worker": {"worker_id": "w1", "capabilities": ["default"], "max_concurrency": 1, "lease_duration_seconds": 15, "heartbeat_interval_seconds": 4.0, "poll_interval_seconds": 0.02},
            "coordinator_sweep_interval": 0.05,
            "jobs": [
                {"id": "flaky-1", "name": "call_webhook", "queue": "default", "priority": 0, "max_attempts": 2, "delay_ms": 0, "required_capabilities": [], "behavior": "transient_fail", "fail_times": 2, "payload": {"url": "https://api.example/hook", "work_ms": 2}},
            ],
        },
        "runner": _preset_transient_retry_dlq_replay,
    },
    {
        "id": "permanent_failure_fast_dlq",
        "category": "Retries & Error Recovery",
        "title": "Permanent Error & Missing Handler Fast-DLQ",
        "summary": "Submits a job raising ValueError and a job whose name has no registered handler; both bypass retries despite max_attempts=5.",
        "why_it_matters": "Non-retryable schema bugs and missing handlers should dead-letter immediately instead of wasting retry budget.",
        "code_paths": [
            "Worker._execute_job (handler lookup miss)",
            "Worker._execute_job (permanent=isinstance(e, (ValueError, TypeError, KeyError)))",
            "JobStore.fail_job (permanent=True -> DEAD_LETTERED)",
        ],
        "tags": ["error-handling", "dlq", "malformed-input"],
        "sandbox_config": {
            "mode": "jobs",
            "worker": {"worker_id": "w-err", "capabilities": ["default"], "max_concurrency": 2, "lease_duration_seconds": 15, "heartbeat_interval_seconds": 4.0, "poll_interval_seconds": 0.02},
            "coordinator_sweep_interval": 0.1,
            "jobs": [
                {"id": "bad-payload", "name": "validate_order", "queue": "default", "priority": 0, "max_attempts": 5, "delay_ms": 0, "required_capabilities": [], "behavior": "permanent_fail", "payload": {"work_ms": 0}},
                {"id": "unknown-handler", "name": "unregistered_task", "queue": "default", "priority": 0, "max_attempts": 5, "delay_ms": 0, "required_capabilities": [], "behavior": "missing_handler", "payload": {"work_ms": 0}},
            ],
        },
        "runner": _preset_permanent_failure_fast_dlq,
    },
    {
        "id": "dag_diamond_workflow",
        "category": "DAG Workflows",
        "title": "Diamond DAG: Fan-Out & Fan-In",
        "summary": "Executes extract -> [transform_a, transform_b] -> load. transform_a/b run in parallel; load stays locked until both parents succeed.",
        "why_it_matters": "Shows Kahn's topological sort validation and SQL NOT EXISTS parent-completion gating on multi-parent join nodes.",
        "code_paths": [
            "WorkflowEngine.validate_dag (Kahn's algorithm)",
            "WorkflowEngine.submit_workflow",
            "JobStore.claim_jobs (NOT EXISTS parent != SUCCEEDED)",
        ],
        "tags": ["dag", "fan-out", "fan-in", "happy-path"],
        "sandbox_config": {
            "mode": "dag",
            "workflow_id": "wf_diamond",
            "worker": {"worker_id": "w-dag", "capabilities": ["default"], "max_concurrency": 4, "lease_duration_seconds": 15, "heartbeat_interval_seconds": 4.0, "poll_interval_seconds": 0.02},
            "tasks": [
                {"task_id": "extract", "name": "etl_step", "priority": 0, "max_attempts": 3, "required_capabilities": [], "behavior": "succeed", "payload": {"stage": "extract", "work_ms": 10}},
                {"task_id": "transform_a", "name": "etl_step", "priority": 0, "max_attempts": 3, "required_capabilities": [], "behavior": "succeed", "payload": {"stage": "transform_a", "work_ms": 15}},
                {"task_id": "transform_b", "name": "etl_step", "priority": 0, "max_attempts": 3, "required_capabilities": [], "behavior": "succeed", "payload": {"stage": "transform_b", "work_ms": 15}},
                {"task_id": "load", "name": "etl_step", "priority": 0, "max_attempts": 3, "required_capabilities": [], "behavior": "succeed", "payload": {"stage": "load", "work_ms": 10}},
            ],
            "dependencies": [
                ["extract", "transform_a"],
                ["extract", "transform_b"],
                ["transform_a", "load"],
                ["transform_b", "load"],
            ],
        },
        "runner": _preset_dag_diamond_workflow,
    },
    {
        "id": "dag_cycle_and_invalid_graph",
        "category": "DAG Workflows",
        "title": "DAG Cycle & Undefined Node Rejection",
        "summary": "Validates an edge referencing an undefined node, then attempts to submit a 3-node cycle A -> B -> C -> A.",
        "why_it_matters": "Corrupt graphs must be caught in O(V+E) upfront before any rows hit jobs or job_dependencies.",
        "code_paths": [
            "WorkflowEngine.validate_dag (missing parent/child branch)",
            "WorkflowEngine.validate_dag (len(topological_order) != len(task_ids))",
            "WorkflowValidationError",
        ],
        "tags": ["dag", "cycle-detection", "validation-error"],
        "sandbox_config": {
            "mode": "dag",
            "workflow_id": "wf_cycle",
            "worker": {"worker_id": "w-dag", "capabilities": ["default"], "max_concurrency": 2, "lease_duration_seconds": 15, "heartbeat_interval_seconds": 4.0, "poll_interval_seconds": 0.02},
            "tasks": [
                {"task_id": "A", "name": "step_a", "priority": 0, "max_attempts": 3, "required_capabilities": [], "behavior": "succeed", "payload": {}},
                {"task_id": "B", "name": "step_b", "priority": 0, "max_attempts": 3, "required_capabilities": [], "behavior": "succeed", "payload": {}},
                {"task_id": "C", "name": "step_c", "priority": 0, "max_attempts": 3, "required_capabilities": [], "behavior": "succeed", "payload": {}},
            ],
            "dependencies": [["A", "B"], ["B", "C"], ["C", "A"]],
        },
        "runner": _preset_dag_cycle_and_invalid_graph,
    },
    {
        "id": "dag_cascade_failure",
        "category": "DAG Workflows",
        "title": "DAG Upstream Cascade Failure & Replay Nuance",
        "summary": "Root 'fetch' fails permanently, cascading DEAD_LETTERED to validate -> store and notify. Replaying 'validate' alone still leaves it blocked.",
        "why_it_matters": "Exercises BFS cascade failure and highlights why replaying a cascaded child without replaying its dead-lettered parent keeps it unclaimable.",
        "code_paths": [
            "JobStore._cascade_workflow_failure (BFS while queue)",
            "CASCADE_FAILED job_events",
            "JobStore.replay_job + claim_jobs dependency check",
        ],
        "tags": ["dag", "cascade-failure", "edge-case"],
        "sandbox_config": {
            "mode": "dag",
            "workflow_id": "wf_cascade",
            "worker": {"worker_id": "w-dag", "capabilities": ["default"], "max_concurrency": 2, "lease_duration_seconds": 15, "heartbeat_interval_seconds": 4.0, "poll_interval_seconds": 0.02},
            "tasks": [
                {"task_id": "fetch", "name": "fetch_step", "priority": 0, "max_attempts": 1, "required_capabilities": [], "behavior": "permanent_fail", "payload": {}},
                {"task_id": "validate", "name": "validate_step", "priority": 0, "max_attempts": 3, "required_capabilities": [], "behavior": "succeed", "payload": {}},
                {"task_id": "store", "name": "store_step", "priority": 0, "max_attempts": 3, "required_capabilities": [], "behavior": "succeed", "payload": {}},
                {"task_id": "notify", "name": "notify_step", "priority": 0, "max_attempts": 3, "required_capabilities": [], "behavior": "succeed", "payload": {}},
            ],
            "dependencies": [["fetch", "validate"], ["validate", "store"], ["fetch", "notify"]],
        },
        "runner": _preset_dag_cascade_failure,
    },
    {
        "id": "cancel_and_state_machine",
        "category": "Concurrency & Boundaries",
        "title": "Cancellation Guards & State Machine Matrix",
        "summary": "Tests is_valid_transition() on valid/invalid pairs, cancels QUEUED & RETRY_WAIT jobs, and rejects cancelling RUNNING or replaying SUCCEEDED.",
        "why_it_matters": "Verifies terminal states (SUCCEEDED, CANCELLED, FAILED) and RUNNING leases cannot be hijacked by cancel or replay APIs.",
        "code_paths": [
            "models.is_valid_transition & VALID_TRANSITIONS",
            "JobStore.cancel_job (QUEUED/RETRY_WAIT vs RUNNING)",
            "JobStore.replay_job (DEAD_LETTERED guard)",
        ],
        "tags": ["state-machine", "cancel", "boundary"],
        "sandbox_config": {
            "mode": "jobs",
            "worker": {"worker_id": "w1", "capabilities": ["default"], "max_concurrency": 1, "lease_duration_seconds": 15, "heartbeat_interval_seconds": 4.0, "poll_interval_seconds": 0.02},
            "coordinator_sweep_interval": 0.1,
            "jobs": [
                {"id": "job-cancel-queued", "name": "task", "queue": "default", "priority": 0, "max_attempts": 3, "delay_ms": 0, "required_capabilities": [], "behavior": "cancel_queued", "payload": {}},
                {"id": "job-cancel-running", "name": "task", "queue": "default", "priority": 0, "max_attempts": 3, "delay_ms": 0, "required_capabilities": [], "behavior": "succeed", "payload": {}},
            ],
        },
        "runner": _preset_cancel_and_state_machine,
    },
    {
        "id": "saturation_lease_dlq_shutdown",
        "category": "Concurrency & Boundaries",
        "title": "Worker Saturation, Lease-Expiry DLQ & Drain",
        "summary": "Expires a max_attempts=1 lease directly to DLQ (LEASE_EXPIRED_DLQ), saturates max_concurrency=2 with 4 jobs, then drains cleanly to STOPPED.",
        "why_it_matters": "Covers the remaining branch in sweep_expired_leases, Worker slot-saturation throttling, and graceful shutdown deregistration.",
        "code_paths": [
            "JobStore.sweep_expired_leases (attempts >= max_attempts -> DLQ)",
            "Worker.poll_once (available_slots == 0 branch)",
            "Worker.stop & JobStore.deregister_worker",
        ],
        "tags": ["saturation", "lease-dlq", "shutdown"],
        "sandbox_config": {
            "mode": "jobs",
            "worker": {"worker_id": "w-capped", "capabilities": ["default"], "max_concurrency": 2, "lease_duration_seconds": 15, "heartbeat_interval_seconds": 4.0, "poll_interval_seconds": 0.02},
            "coordinator_sweep_interval": 0.05,
            "jobs": [
                {"id": "sat-0", "name": "batch_work", "queue": "default", "priority": 0, "max_attempts": 3, "delay_ms": 0, "required_capabilities": [], "behavior": "succeed", "payload": {"idx": 0, "work_ms": 35}},
                {"id": "sat-1", "name": "batch_work", "queue": "default", "priority": 0, "max_attempts": 3, "delay_ms": 0, "required_capabilities": [], "behavior": "succeed", "payload": {"idx": 1, "work_ms": 35}},
                {"id": "sat-2", "name": "batch_work", "queue": "default", "priority": 0, "max_attempts": 3, "delay_ms": 0, "required_capabilities": [], "behavior": "succeed", "payload": {"idx": 2, "work_ms": 35}},
                {"id": "sat-3", "name": "batch_work", "queue": "default", "priority": 0, "max_attempts": 3, "delay_ms": 0, "required_capabilities": [], "behavior": "succeed", "payload": {"idx": 3, "work_ms": 35}},
            ],
        },
        "runner": _preset_saturation_lease_dlq_shutdown,
    },
]

PRESET_BY_ID = {p["id"]: p for p in PRESETS}


def get_presets_metadata() -> List[Dict[str, Any]]:
    return [
        {k: v for k, v in p.items() if k != "runner"}
        for p in PRESETS
    ]


def run_preset(preset_id: str) -> Dict[str, Any]:
    preset = PRESET_BY_ID.get(preset_id)
    if not preset:
        raise KeyError(f"Unknown preset: {preset_id}")
    return preset["runner"]()


def run_custom(config: Dict[str, Any]) -> Dict[str, Any]:
    tracer = TraceRecorder()
    store = JobStore(tracer=tracer)
    mode = config.get("mode", "jobs")
    worker_cfg = config.get("worker", {})
    sweep_interval = float(config.get("coordinator_sweep_interval", 0.05))
    coord = Coordinator(store, sweep_interval_seconds=sweep_interval, tracer=tracer)
    fail_budget: Dict[str, int] = {}

    worker = Worker(
        worker_id=str(worker_cfg.get("worker_id", "custom-worker")),
        store=store,
        capabilities=list(worker_cfg.get("capabilities") or ["default"]),
        queue=worker_cfg.get("queue") or None,
        max_concurrency=max(1, int(worker_cfg.get("max_concurrency", 2))),
        lease_duration_seconds=float(worker_cfg.get("lease_duration_seconds", 15)),
        heartbeat_interval_seconds=float(worker_cfg.get("heartbeat_interval_seconds", 4.0)),
        poll_interval_seconds=float(worker_cfg.get("poll_interval_seconds", 0.02)),
        tracer=tracer,
    )

    if mode == "dag":
        engine = WorkflowEngine(store, tracer=tracer)
        tasks_cfg = config.get("tasks", [])
        deps_cfg = config.get("dependencies", [])
        wf_id_input = config.get("workflow_id") or None

        tasks: Dict[str, WorkflowTask] = {}
        registered_names = set()
        for t in tasks_cfg:
            tid = str(t["task_id"])
            tname = str(t.get("name") or tid)
            behavior = str(t.get("behavior", "succeed"))
            payload = dict(t.get("payload") or {})
            payload["_behavior"] = behavior
            payload["_job_key"] = tid
            if "fail_times" in t:
                fail_budget[tid] = int(t["fail_times"])
            tasks[tid] = WorkflowTask(
                task_id=tid,
                name=tname,
                payload=payload,
                queue=str(t.get("queue", "default")),
                priority=int(t.get("priority", 0)),
                max_attempts=max(1, int(t.get("max_attempts", 3))),
                required_capabilities=list(t.get("required_capabilities") or []),
            )
            if behavior != "missing_handler":
                registered_names.add(tname)

        for name in registered_names:
            worker.register_handler(name, _make_handler("succeed", fail_budget, name))

        deps = [(str(pair[0]), str(pair[1])) for pair in deps_cfg]
        with tracer.span("call", "sandbox", "run_custom_dag", f"Custom DAG ({len(tasks)} tasks, {len(deps)} edges)"):
            try:
                wf_id = engine.submit_workflow(tasks, deps, workflow_id=wf_id_input)
            except WorkflowValidationError as exc:
                return _summarize_trace(store, tracer, {"mode": "dag", "validation_error": str(exc)})

            def dag_done() -> bool:
                jobs = store.list_jobs(workflow_id=wf_id, limit=200)
                if not jobs:
                    return True
                for j in jobs:
                    if j.state == JobState.RETRY_WAIT:
                        with store._db_lock, store.conn:
                            store._exec(
                                "UPDATE jobs SET run_at = '2000-01-01T00:00:00+00:00' WHERE id = ?",
                                (j.id,),
                                op_type="UPDATE",
                                table="jobs",
                                component="sandbox.fast_forward_retry",
                            )
                        coord.sweep_once()
                return all(
                    j.state in (JobState.SUCCEEDED, JobState.DEAD_LETTERED, JobState.CANCELLED)
                    for j in store.list_jobs(workflow_id=wf_id, limit=200)
                )

            _drive_pool(store, [worker], coord, dag_done, timeout_s=3.5)
        return _summarize_trace(store, tracer, {"mode": "dag", "workflow_id": wf_id})

    jobs_cfg = config.get("jobs", [])
    with tracer.span("call", "sandbox", "run_custom_jobs", f"Custom Jobs ({len(jobs_cfg)} jobs)"):
        now = utc_now()
        to_cancel: List[str] = []
        registered_names = set()
        submitted_ids: List[str] = []

        for idx, jc in enumerate(jobs_cfg):
            jid = str(jc.get("id") or f"custom-job-{idx + 1}")
            jname = str(jc.get("name") or "custom_task")
            behavior = str(jc.get("behavior", "succeed"))
            payload = dict(jc.get("payload") or {})
            payload["_behavior"] = behavior
            payload["_job_key"] = jid
            if "fail_times" in jc:
                fail_budget[jid] = int(jc["fail_times"])

            delay_ms = float(jc.get("delay_ms", 0))
            run_at = now + timedelta(milliseconds=delay_ms) if delay_ms > 0 else now
            submitted = store.submit_job(
                job_id=jid,
                name=jname,
                payload=payload,
                queue=str(jc.get("queue", "default")),
                priority=int(jc.get("priority", 0)),
                run_at=run_at,
                max_attempts=max(1, int(jc.get("max_attempts", 3))),
                idempotency_key=jc.get("idempotency_key") or None,
                required_capabilities=list(jc.get("required_capabilities") or []),
            )
            if submitted.id not in submitted_ids:
                submitted_ids.append(submitted.id)
            if behavior == "cancel_queued":
                to_cancel.append(submitted.id)
            elif behavior != "missing_handler":
                registered_names.add(jname)

        for cid in to_cancel:
            store.cancel_job(cid)

        for name in registered_names:
            worker.register_handler(name, _make_handler("succeed", fail_budget, name))

        def jobs_done() -> bool:
            rows = [store.get_job(jid) for jid in submitted_ids]
            for j in rows:
                if j and j.state == JobState.RETRY_WAIT:
                    with store._db_lock, store.conn:
                        store._exec(
                            "UPDATE jobs SET run_at = '2000-01-01T00:00:00+00:00' WHERE id = ?",
                            (j.id,),
                            op_type="UPDATE",
                            table="jobs",
                            component="sandbox.fast_forward_retry",
                        )
                    coord.sweep_once()
            rows = [store.get_job(jid) for jid in submitted_ids]
            worker_caps = set(worker.capabilities)
            for j in rows:
                if not j:
                    continue
                if j.state in (JobState.QUEUED, JobState.RUNNING, JobState.RETRY_WAIT):
                    if j.state == JobState.QUEUED and not set(j.required_capabilities).issubset(worker_caps):
                        continue
                    return False
            return True

        _drive_pool(store, [worker], coord, jobs_done, timeout_s=3.5)

    return _summarize_trace(store, tracer, {"mode": "jobs"})
