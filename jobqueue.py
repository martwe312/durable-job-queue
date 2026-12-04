"""A durable SQLite queue for processes sharing one local database."""

import json
import math
import sqlite3
import time
import uuid
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, Iterator, List, Mapping, Optional, Union


@dataclass(frozen=True)
class Job:
    id: int
    kind: str
    payload: Dict[str, Any]
    attempt: int
    lease_token: str


class Queue:
    def __init__(
        self, path: Union[str, Path], *, clock: Callable[[], float] = time.time
    ) -> None:
        if str(path) in ("", ":memory:"):
            raise ValueError("a filesystem database path is required")
        self.path = str(path)
        self.clock = clock
        connection = self._connect()
        try:
            connection.execute("PRAGMA journal_mode = WAL")
            connection.executescript("""
                CREATE TABLE IF NOT EXISTS jobs (
                    id INTEGER PRIMARY KEY,
                    kind TEXT NOT NULL,
                    payload TEXT NOT NULL,
                    dedupe_key TEXT UNIQUE,
                    status TEXT NOT NULL DEFAULT 'queued'
                        CHECK (status IN ('queued', 'running', 'done', 'dead')),
                    attempts INTEGER NOT NULL DEFAULT 0,
                    max_attempts INTEGER NOT NULL CHECK (max_attempts > 0),
                    ready_at REAL NOT NULL,
                    lease_until REAL,
                    lease_token TEXT,
                    last_error TEXT
                );
                CREATE INDEX IF NOT EXISTS jobs_ready
                    ON jobs (ready_at, id) WHERE status = 'queued';
                CREATE INDEX IF NOT EXISTS jobs_leased
                    ON jobs (lease_until, id) WHERE status = 'running';
                CREATE INDEX IF NOT EXISTS jobs_dead
                    ON jobs (id) WHERE status = 'dead';
                CREATE TABLE IF NOT EXISTS job_replays (
                    id INTEGER PRIMARY KEY,
                    job_id INTEGER NOT NULL REFERENCES jobs (id),
                    replayed_at REAL NOT NULL,
                    previous_attempts INTEGER NOT NULL,
                    previous_error TEXT
                );
                CREATE INDEX IF NOT EXISTS job_replays_job ON job_replays (job_id, id);
            """)
        finally:
            connection.close()

    def _connect(self) -> sqlite3.Connection:
        connection = sqlite3.connect(self.path, timeout=5, isolation_level=None)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA foreign_keys = ON")
        return connection

    @contextmanager
    def _write(self) -> Iterator[sqlite3.Connection]:
        connection = self._connect()
        try:
            with connection:
                connection.execute("BEGIN IMMEDIATE")
                yield connection
        finally:
            connection.close()

    def enqueue(
        self,
        kind: str,
        payload: Dict[str, Any],
        *,
        dedupe_key: Optional[str] = None,
        delay: float = 0,
        max_attempts: int = 3,
    ) -> int:
        if not isinstance(kind, str) or not kind.strip():
            raise ValueError("kind must be a non-empty string")
        if not isinstance(payload, dict):
            raise ValueError("payload must be a JSON object")
        if dedupe_key is not None and (
            not isinstance(dedupe_key, str) or not dedupe_key.strip()
        ):
            raise ValueError("dedupe_key must be a non-empty string")
        if not math.isfinite(delay) or delay < 0:
            raise ValueError("delay must be finite and nonnegative")
        if type(max_attempts) is not int or not 1 <= max_attempts <= 2 ** 63 - 1:
            raise ValueError("max_attempts must be a positive SQLite integer")

        serialized = json.dumps(payload, sort_keys=True, allow_nan=False)
        with self._write() as connection:
            if dedupe_key is not None:
                existing = connection.execute(
                    "SELECT id, kind, payload, max_attempts FROM jobs WHERE dedupe_key = ?",
                    (dedupe_key,),
                ).fetchone()
                if existing is not None:
                    if (existing["kind"], existing["payload"], existing["max_attempts"]) != (
                        kind, serialized, max_attempts
                    ):
                        raise ValueError("dedupe_key already belongs to a different job")
                    return existing["id"]

            cursor = connection.execute(
                """INSERT INTO jobs (kind, payload, dedupe_key, ready_at, max_attempts)
                   VALUES (?, ?, ?, ?, ?)""",
                (kind, serialized, dedupe_key, self.clock() + delay, max_attempts),
            )
            return cursor.lastrowid

    def claim(self, *, lease_seconds: float = 30) -> Optional[Job]:
        self._validate_lease(lease_seconds)
        with self._write() as connection:
            now = self.clock()
            connection.execute(
                """UPDATE jobs SET status = 'dead', lease_token = NULL, lease_until = NULL,
                       last_error = 'lease expired after final attempt'
                   WHERE status = 'running' AND lease_until <= ? AND attempts >= max_attempts""",
                (now,),
            )
            row = connection.execute(
                """SELECT id, kind, payload, attempts FROM (
                       SELECT id, kind, payload, attempts, ready_at AS eligible_at
                       FROM jobs WHERE status = 'queued' AND ready_at <= ?
                       UNION ALL
                       SELECT id, kind, payload, attempts, lease_until AS eligible_at
                       FROM jobs WHERE status = 'running' AND lease_until <= ?
                   ) ORDER BY eligible_at, id LIMIT 1""",
                (now, now),
            ).fetchone()
            if row is None:
                return None
            lease_token = uuid.uuid4().hex
            connection.execute(
                """UPDATE jobs SET status = 'running', attempts = attempts + 1,
                       lease_until = ?, lease_token = ? WHERE id = ?""",
                (now + lease_seconds, lease_token, row["id"]),
            )
            return Job(
                row["id"], row["kind"], json.loads(row["payload"]),
                row["attempts"] + 1, lease_token,
            )

    def renew(self, job: Job, *, lease_seconds: float = 30) -> bool:
        self._validate_lease(lease_seconds)
        with self._write() as connection:
            now = self.clock()
            cursor = connection.execute(
                """UPDATE jobs SET lease_until = MAX(lease_until, ?)
                   WHERE id = ? AND status = 'running' AND lease_token = ?
                   AND lease_until > ?""",
                (now + lease_seconds, job.id, job.lease_token, now),
            )
            return cursor.rowcount == 1

    def ack(self, job: Job) -> bool:
        with self._write() as connection:
            cursor = connection.execute(
                """UPDATE jobs SET status = 'done', lease_token = NULL, lease_until = NULL,
                       last_error = NULL
                   WHERE id = ? AND status = 'running' AND lease_token = ?
                   AND lease_until > ?""",
                (job.id, job.lease_token, self.clock()),
            )
            return cursor.rowcount == 1

    def fail(self, job: Job, error: str) -> bool:
        delay = min(2 ** min(job.attempt - 1, 6), 60)
        with self._write() as connection:
            now = self.clock()
            cursor = connection.execute(
                """UPDATE jobs SET
                       status = CASE WHEN attempts >= max_attempts THEN 'dead' ELSE 'queued' END,
                       ready_at = ?, lease_token = NULL, lease_until = NULL, last_error = ?
                   WHERE id = ? AND status = 'running' AND lease_token = ?
                   AND lease_until > ?""",
                (now + delay, error, job.id, job.lease_token, now),
            )
            return cursor.rowcount == 1

    def status(self, job_id: int) -> Optional[Dict[str, Any]]:
        connection = self._connect()
        try:
            row = connection.execute(
                "SELECT id, kind, status, attempts, max_attempts, last_error FROM jobs WHERE id = ?",
                (job_id,),
            ).fetchone()
            return dict(row) if row is not None else None
        finally:
            connection.close()

    def list_dead(self, *, limit: int = 50) -> List[Dict[str, Any]]:
        """Return terminally failed jobs in descending job ID order."""
        if type(limit) is not int or not 1 <= limit <= 2 ** 63 - 1:
            raise ValueError("limit must be a positive SQLite integer")
        connection = self._connect()
        try:
            rows = connection.execute(
                """SELECT id, kind, attempts, max_attempts, last_error
                   FROM jobs WHERE status = 'dead' ORDER BY id DESC LIMIT ?""",
                (limit,),
            )
            return [dict(row) for row in rows]
        finally:
            connection.close()

    def replay_dead(self, job_id: int) -> bool:
        """Requeue a dead job with a fresh attempt budget and the original ID."""
        with self._write() as connection:
            job = connection.execute(
                "SELECT attempts, last_error FROM jobs WHERE id = ? AND status = 'dead'",
                (job_id,),
            ).fetchone()
            if job is None:
                return False
            now = self.clock()
            connection.execute(
                """INSERT INTO job_replays (job_id, replayed_at, previous_attempts, previous_error)
                   VALUES (?, ?, ?, ?)""",
                (job_id, now, job["attempts"], job["last_error"]),
            )
            connection.execute(
                """UPDATE jobs SET status = 'queued', attempts = 0, ready_at = ?,
                       lease_token = NULL, lease_until = NULL, last_error = NULL
                   WHERE id = ?""",
                (now, job_id),
            )
            return True

    def replay_history(self, job_id: int) -> List[Dict[str, Any]]:
        """Return archived failure details in replay order."""
        connection = self._connect()
        try:
            rows = connection.execute(
                """SELECT replayed_at, previous_attempts, previous_error
                   FROM job_replays WHERE job_id = ? ORDER BY id""",
                (job_id,),
            )
            return [dict(row) for row in rows]
        finally:
            connection.close()

    @staticmethod
    def _validate_lease(seconds: float) -> None:
        if not math.isfinite(seconds) or seconds <= 0:
            raise ValueError("lease_seconds must be finite and positive")


def run_once(
    queue: Queue,
    handlers: Mapping[str, Callable[[Job], None]],
    *,
    lease_seconds: float = 30,
) -> str:
    """Handle one job and return idle, done, failed, or lease_lost."""
    job = queue.claim(lease_seconds=lease_seconds)
    if job is None:
        return "idle"
    try:
        handlers[job.kind](job)
    except Exception as error:
        message = f"{type(error).__name__}: {error}"
        return "failed" if queue.fail(job, message) else "lease_lost"
    return "done" if queue.ack(job) else "lease_lost"
