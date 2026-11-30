import contextlib
import io
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from automation_examples.job_queue import Queue, demo


class QueueTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)
        self.path = Path(self.folder.name) / "jobs.sqlite3"
        self.now = 100.0
        self.queue = Queue(self.path, clock=lambda: self.now)
        self.addCleanup(self.queue.db.close)

    def test_deduplication_survives_restart_and_completion(self):
        self.assertTrue(self.queue.enqueue("daily:1", {"day": 1}))
        self.queue.complete(self.queue.claim(), {"rows": 2})
        with Queue(self.path) as reopened:
            self.assertFalse(reopened.enqueue("daily:1", {"day": 1}))
            self.assertIsNone(reopened.claim())
            self.assertEqual(reopened.get("daily:1")["result"], {"rows": 2})

    def test_same_key_with_different_payload_is_rejected(self):
        self.queue.enqueue("daily:1", {"day": 1})
        with self.assertRaisesRegex(ValueError, "different payload"):
            self.queue.enqueue("daily:1", {"day": 2})
        self.assertEqual(self.queue.get("daily:1")["payload"], {"day": 1})
        self.assertTrue(self.queue.enqueue("daily:2", {"day": 2}))

    def test_two_workers_do_not_claim_the_same_job(self):
        self.queue.enqueue("daily:1", {})
        barrier = threading.Barrier(2)

        def claim():
            with Queue(self.path, clock=lambda: self.now) as queue:
                barrier.wait(timeout=5)
                return queue.claim()

        with ThreadPoolExecutor(max_workers=2) as pool:
            results = list(pool.map(lambda _: claim(), range(2)))
        self.assertEqual(sum(result is not None for result in results), 1)
        self.assertEqual(self.queue.get("daily:1")["attempts"], 1)

    def test_retry_waits_without_blocking_other_jobs(self):
        self.queue.enqueue("a", {})
        self.queue.enqueue("b", {})
        first = self.queue.claim()
        self.queue.fail(first, "network", delay=10)
        second = self.queue.claim()
        self.assertEqual(second.key, "b")
        self.queue.complete(second, {})
        self.assertIsNone(self.queue.claim())
        self.now += 10
        retried = self.queue.claim()
        self.assertEqual((retried.key, retried.attempt), ("a", 2))

    def test_retry_limit_is_terminal(self):
        self.queue.enqueue("a", {}, max_attempts=2)
        for _ in range(2):
            self.queue.fail(self.queue.claim(), "network", delay=0)
        self.assertEqual(self.queue.get("a")["status"], "failed")
        self.assertIsNone(self.queue.claim())

    def test_nonretryable_failure_stops_immediately(self):
        self.queue.enqueue("a", {})
        self.queue.fail(self.queue.claim(), "invalid_input", retryable=False)
        self.assertEqual(self.queue.get("a")["status"], "failed")
        self.assertIsNone(self.queue.claim())

    def test_crashed_job_requires_explicit_recovery(self):
        self.queue.enqueue("a", {})
        abandoned = self.queue.claim()
        with Queue(self.path, clock=lambda: self.now) as reopened:
            self.assertIsNone(reopened.claim())
            self.assertEqual(reopened.recover_running(), 1)
            recovered = reopened.claim()
            self.assertEqual(recovered.attempt, 2)
            with self.assertRaises(ValueError):
                self.queue.complete(abandoned, {"stale": True})
            reopened.complete(recovered, {"ok": True})
        self.assertEqual(self.queue.get("a")["result"], {"ok": True})

    def test_recovery_does_not_exceed_attempt_limit(self):
        self.queue.enqueue("a", {}, max_attempts=1)
        self.queue.claim()
        self.queue.recover_running()
        self.assertEqual(self.queue.get("a")["status"], "failed")
        self.assertIsNone(self.queue.claim())

    def test_cannot_complete_job_twice(self):
        self.queue.enqueue("a", {})
        job = self.queue.claim()
        self.queue.complete(job, {"ok": True})
        with self.assertRaises(ValueError):
            self.queue.complete(job, {"ok": False})
        self.assertEqual(self.queue.get("a")["result"], {"ok": True})

    def test_demo_is_repeatable_and_does_not_consume_unrelated_jobs(self):
        self.queue.enqueue("other-project", {"do_not_touch": True})
        with contextlib.redirect_stdout(io.StringIO()):
            demo(self.queue)
            demo(self.queue)
        self.assertEqual(self.queue.get("demo-report:2026-11-01")["attempts"], 2)
        self.assertEqual(self.queue.get("demo-report:2026-11-01")["status"], "done")
        self.assertEqual(self.queue.get("other-project")["status"], "pending")


if __name__ == "__main__":
    unittest.main()
