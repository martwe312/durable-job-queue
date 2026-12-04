import json
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Barrier

from jobqueue import Queue, run_once


ROOT = Path(__file__).resolve().parents[1]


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

    def test_operator_cli_replays_an_old_database_with_the_original_job_id(self):
        job_id = self.queue.enqueue("email", {}, max_attempts=1, dedupe_key="send-once")
        active = self.queue.claim()
        self.queue.fail(active, "upstream unavailable")
        with closing(sqlite3.connect(self.path)) as connection, connection:
            connection.execute("DROP TABLE job_replays")
            connection.execute("DROP INDEX jobs_dead")

        def admin(*args):
            return subprocess.run(
                [sys.executable, "queue_admin.py", str(self.path), *args],
                cwd=ROOT, capture_output=True, text=True,
            )

        dead = admin("dead", "--limit", "1")
        self.assertEqual(dead.returncode, 0, dead.stderr)
        self.assertEqual([entry["id"] for entry in json.loads(dead.stdout)], [job_id])
        replay = admin("replay", str(job_id))
        self.assertEqual(replay.returncode, 0, replay.stderr)
        self.assertEqual(json.loads(replay.stdout), {"job_id": job_id, "requeued": True})
        self.assertEqual(admin("replay", str(job_id)).returncode, 1)
        history = admin("history", str(job_id))
        self.assertEqual(history.returncode, 0, history.stderr)
        archived = json.loads(history.stdout)
        self.assertEqual(len(archived), 1)
        self.assertEqual(archived[0]["previous_error"], "upstream unavailable")
        self.assertEqual(archived[0]["previous_attempts"], 1)

        self.now = archived[0]["replayed_at"]
        job = self.queue.claim()
        self.assertEqual(job.id, job_id)
        self.assertEqual(job.attempt, 1)
        self.assertFalse(self.queue.ack(active))
        self.assertTrue(self.queue.ack(job))
        self.assertEqual(self.queue.enqueue("email", {}, max_attempts=1, dedupe_key="send-once"), job_id)

    def test_only_one_operator_can_replay_a_dead_job(self):
        job_id = self.queue.enqueue("email", {}, max_attempts=1)
        self.queue.fail(self.queue.claim(), "failed")
        operators = [Queue(self.path, clock=lambda: self.now) for _ in range(2)]
        start = Barrier(len(operators), timeout=5)

        def replay(operator):
            start.wait()
            return operator.replay_dead(job_id)

        with ThreadPoolExecutor(max_workers=2) as pool:
            self.assertCountEqual(list(pool.map(replay, operators)), [True, False])
        self.assertEqual(len(self.queue.replay_history(job_id)), 1)

    def test_an_exited_worker_leaves_a_recoverable_lease(self):
        job_id = self.queue.enqueue("email", {})
        worker = subprocess.run(
            [sys.executable, "-c", """
import os
import sys
from jobqueue import Queue
job = Queue(sys.argv[1], clock=lambda: 100.0).claim(lease_seconds=2)
os._exit(40 if job is not None else 41)
""", str(self.path)],
            cwd=ROOT, capture_output=True, text=True,
        )
        self.assertEqual(worker.returncode, 40, worker.stderr)
        self.assertIsNone(self.queue.claim())
        self.now += 2
        recovered = self.queue.claim()
        self.assertEqual(recovered.id, job_id)
        self.assertEqual(recovered.attempt, 2)
        self.assertTrue(self.queue.ack(recovered))


if __name__ == "__main__":
    unittest.main()
