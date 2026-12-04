import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

from jobqueue import Queue, run_once


class QueueTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "jobs.db"
        self.now = 100.0
        self.queue = Queue(self.path, clock=lambda: self.now)

    def test_persistence_and_idempotent_enqueue(self):
        job_id = self.queue.enqueue("email", {"b": 2, "a": 1}, dedupe_key="request-1")
        restarted = Queue(self.path, clock=lambda: self.now)
        self.assertEqual(
            restarted.enqueue("email", {"a": 1, "b": 2}, dedupe_key="request-1"), job_id
        )
        with self.assertRaises(ValueError):
            restarted.enqueue("email", {"a": 9}, dedupe_key="request-1")
        job = restarted.claim()
        self.assertEqual(job.id, job_id)
        self.assertTrue(restarted.ack(job))
        self.assertEqual(self.queue.status(job_id)["status"], "done")

    def test_two_workers_cannot_claim_the_same_active_lease(self):
        job_id = self.queue.enqueue("email", {})
        workers = [Queue(self.path, clock=lambda: self.now) for _ in range(2)]
        start = Barrier(len(workers), timeout=5)

        def claim(worker):
            start.wait()
            return worker.claim()

        with ThreadPoolExecutor(max_workers=len(workers)) as pool:
            results = list(pool.map(claim, workers))
        self.assertEqual([job.id for job in results if job is not None], [job_id])

    def test_concurrent_producers_share_one_idempotency_key(self):
        producers = [Queue(self.path, clock=lambda: self.now) for _ in range(2)]
        start = Barrier(len(producers), timeout=5)

        def enqueue(producer):
            start.wait()
            return producer.enqueue("email", {}, dedupe_key="same-request")

        with ThreadPoolExecutor(max_workers=len(producers)) as pool:
            first, second = list(pool.map(enqueue, producers))
        self.assertEqual(first, second)
        self.assertEqual(self.queue.claim().id, first)
        self.assertIsNone(self.queue.claim())

    def test_stale_owner_cannot_finish_or_renew_reclaimed_work(self):
        self.queue.enqueue("email", {})
        expired = self.queue.claim(lease_seconds=5)
        self.now += 5
        self.assertFalse(self.queue.ack(expired))
        current = self.queue.claim()
        self.assertEqual(current.attempt, 2)
        self.assertNotEqual(current.lease_token, expired.lease_token)
        self.assertFalse(self.queue.fail(expired, "stale"))
        self.assertFalse(self.queue.renew(expired))
        self.assertTrue(self.queue.ack(current))

    def test_renewal_extends_the_lease(self):
        self.queue.enqueue("email", {})
        active = self.queue.claim(lease_seconds=10)
        self.now += 2
        self.assertTrue(self.queue.renew(active, lease_seconds=1))
        self.now += 2
        self.assertTrue(self.queue.renew(active, lease_seconds=10))
        self.now += 6
        self.assertIsNone(self.queue.claim())
        self.assertTrue(self.queue.ack(active))

    def test_final_expired_lease_moves_to_dead(self):
        job_id = self.queue.enqueue("email", {}, max_attempts=1)
        self.queue.claim(lease_seconds=1)
        self.now += 1
        self.assertIsNone(self.queue.claim())
        self.assertEqual(self.queue.status(job_id)["status"], "dead")

    def test_retry_backoff_and_attempt_budget(self):
        job_id = self.queue.enqueue("email", {}, max_attempts=3)
        first = self.queue.claim()
        self.assertTrue(self.queue.fail(first, "temporary failure"))
        self.assertIsNone(self.queue.claim())
        self.now += 1
        second = self.queue.claim()
        self.assertTrue(self.queue.fail(second, "temporary failure"))
        self.now += 1
        self.assertIsNone(self.queue.claim())
        self.now += 1
        third = self.queue.claim()
        self.assertTrue(self.queue.fail(third, "permanent failure"))
        result = self.queue.status(job_id)
        self.assertEqual(result["status"], "dead")
        self.assertEqual(result["attempts"], 3)
        self.assertEqual(result["last_error"], "permanent failure")

    def test_ready_time_then_id_orders_claims(self):
        delayed = self.queue.enqueue("email", {}, delay=10)
        first = self.queue.enqueue("email", {})
        second = self.queue.enqueue("email", {})
        self.assertEqual(self.queue.claim().id, first)
        self.assertEqual(self.queue.claim().id, second)
        self.assertIsNone(self.queue.claim())
        self.now += 10
        self.assertEqual(self.queue.claim().id, delayed)

    def test_worker_records_handler_failure(self):
        job_id = self.queue.enqueue("email", {}, max_attempts=1)

        def handler(job):
            raise RuntimeError("provider unavailable")

        self.assertEqual(run_once(self.queue, {"email": handler}), "failed")
        self.assertEqual(self.queue.status(job_id)["last_error"], "RuntimeError: provider unavailable")
        self.assertEqual(run_once(self.queue, {"email": handler}), "idle")


if __name__ == "__main__":
    unittest.main()
