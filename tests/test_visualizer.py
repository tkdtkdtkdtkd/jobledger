import json
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from jobledger.coordinator import Coordinator
from jobledger.models import JobState
from jobledger.store import JobStore
from jobledger.tracer import TraceRecorder
from jobledger.worker import Worker
from visualizer.scenarios import get_presets_metadata, run_custom, run_preset
from visualizer.server import create_server


class TestVisualizer(unittest.TestCase):
    def test_all_presets_produce_valid_traces(self):
        presets = get_presets_metadata()
        self.assertEqual(len(presets), 12)

        for p in presets:
            pid = p["id"]
            trace = run_preset(pid)
            events = trace["events"]
            db_states = trace["db_states"]

            self.assertGreater(len(events), 0, f"Preset {pid} produced 0 events")
            self.assertGreater(len(db_states), 0, f"Preset {pid} produced 0 db_states")

            for i, ev in enumerate(events):
                self.assertEqual(ev["seq"], i)
                self.assertGreaterEqual(ev["end_ns"], ev["start_ns"])
                self.assertGreaterEqual(ev["db_state_idx"], 0)
                self.assertLess(ev["db_state_idx"], len(db_states))
                for var_info in ev["variables"].values():
                    self.assertIn("type", var_info)
                    self.assertIn("value", var_info)

            # Verify JSON round-trip succeeds cleanly
            encoded = json.dumps(trace)
            self.assertGreater(len(encoded), 100)

    def test_preset_specific_outcomes(self):
        dedupe = run_preset("idempotency_dedupe")
        self.assertEqual(dedupe["summary"]["total_jobs"], 1)
        self.assertEqual(dedupe["summary"]["state_counts"].get("SUCCEEDED"), 1)

        zombie = run_preset("zombie_fencing_token")
        final_jobs = zombie["db_states"][-1]["jobs"]
        self.assertEqual(len(final_jobs), 1)
        self.assertEqual(final_jobs[0]["state"], "SUCCEEDED")
        self.assertEqual(final_jobs[0]["lease_token"], 2)
        self.assertEqual(json.loads(final_jobs[0]["result"]), {"writer": "worker-b"})

        cycle = run_preset("dag_cycle_and_invalid_graph")
        self.assertEqual(cycle["summary"]["total_jobs"], 0)

        cascade = run_preset("dag_cascade_failure")
        sc = cascade["summary"]["state_counts"]
        self.assertEqual(sc.get("DEAD_LETTERED"), 3)
        self.assertEqual(sc.get("QUEUED"), 1)  # 'validate' replayed but still blocked by parent

        diamond = run_preset("dag_diamond_workflow")
        self.assertEqual(diamond["summary"]["state_counts"].get("SUCCEEDED"), 4)

    def test_custom_sandbox_jobs_and_dag(self):
        jobs_trace = run_custom({
            "mode": "jobs",
            "worker": {
                "worker_id": "test-w",
                "capabilities": ["default"],
                "max_concurrency": 2,
                "poll_interval_seconds": 0.01,
            },
            "coordinator_sweep_interval": 0.02,
            "jobs": [
                {"id": "c-ok", "name": "work", "priority": 5, "max_attempts": 2, "behavior": "succeed", "payload": {"work_ms": 1}},
                {"id": "c-flaky", "name": "flaky", "priority": 1, "max_attempts": 3, "behavior": "transient_fail", "fail_times": 1, "payload": {"work_ms": 1}},
                {"id": "c-perm", "name": "bad", "priority": 1, "max_attempts": 3, "behavior": "permanent_fail", "payload": {"work_ms": 0}},
                {"id": "c-cancel", "name": "work", "priority": 0, "max_attempts": 3, "behavior": "cancel_queued", "payload": {}},
            ],
        })
        sc = jobs_trace["summary"]["state_counts"]
        self.assertEqual(sc.get("SUCCEEDED"), 2)
        self.assertEqual(sc.get("DEAD_LETTERED"), 1)
        self.assertEqual(sc.get("CANCELLED"), 1)

        dag_cycle_trace = run_custom({
            "mode": "dag",
            "tasks": [
                {"task_id": "X", "name": "x", "behavior": "succeed", "payload": {}},
                {"task_id": "Y", "name": "y", "behavior": "succeed", "payload": {}},
            ],
            "dependencies": [["X", "Y"], ["Y", "X"]],
        })
        self.assertIn("Cyclic dependency", dag_cycle_trace["summary"]["validation_error"])

    def test_inline_worker_and_coordinator_sweep(self):
        tracer = TraceRecorder()
        store = JobStore(tracer=tracer)
        coord = Coordinator(store, tracer=tracer)
        worker = Worker("inline-w", store, tracer=tracer)
        worker.register_handler("echo", lambda p: {"echo": p})
        store.submit_job("j1", "echo", {"x": 1})

        claimed = worker.poll_once(inline=True)
        self.assertEqual(claimed, 1)
        self.assertEqual(store.get_job("j1").state, JobState.SUCCEEDED)
        reclaimed, promoted = coord.sweep_once()
        self.assertEqual((reclaimed, promoted), (0, 0))

    def test_http_server_endpoints(self):
        server = create_server(host="127.0.0.1", port=0)
        port = server.server_address[1]
        t = threading.Thread(target=server.serve_forever, daemon=True)
        t.start()
        try:
            with urlopen(f"http://127.0.0.1:{port}/api/health") as resp:
                self.assertEqual(resp.status, 200)
                health = json.loads(resp.read().decode("utf-8"))
                self.assertTrue(health["ok"])

            with urlopen(f"http://127.0.0.1:{port}/api/presets") as resp:
                self.assertEqual(resp.status, 200)
                presets = json.loads(resp.read().decode("utf-8"))["presets"]
                self.assertEqual(len(presets), 12)

            req = Request(
                f"http://127.0.0.1:{port}/api/run-preset",
                data=json.dumps({"preset_id": "idempotency_dedupe"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urlopen(req) as resp:
                self.assertEqual(resp.status, 200)
                trace = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(trace["summary"]["preset_id"], "idempotency_dedupe")

            req_bad = Request(
                f"http://127.0.0.1:{port}/api/run-preset",
                data=json.dumps({"preset_id": "does_not_exist"}).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with self.assertRaises(HTTPError) as ctx:
                urlopen(req_bad)
            self.assertEqual(ctx.exception.code, 404)
        finally:
            server.shutdown()
            server.server_close()


if __name__ == "__main__":
    unittest.main()
