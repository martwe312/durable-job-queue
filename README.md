# Durable Job Queue

[![CI](https://github.com/martwe312/durable-job-queue/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/martwe312/durable-job-queue/actions/workflows/ci.yml)

A persistent background job queue using Python and SQLite. Producers can retry a submission with an idempotency key, and workers can recover jobs left behind by a crashed process.

[Queue implementation](jobqueue.py) · [Tests](tests/test_jobqueue.py) · [Operator CLI](queue_admin.py)

## Run locally

Requires Python 3.9 or newer. The queue and tests use the standard library.

```sh
python3 demo.py
python3 -m unittest discover -s tests -v
```

```python
from jobqueue import Queue, run_once

queue = Queue("jobs.db")
queue.enqueue("welcome", {"name": "Ada"}, dedupe_key="signup-42")
run_once(queue, {"welcome": lambda job: print(job.payload["name"])})
```

## Job lifecycle

| State | Behavior |
| --- | --- |
| Queued | The job is eligible at its scheduled time. Workers take the earliest eligible job. |
| Running | A worker holds a time-limited lease. It can renew the lease and can acknowledge or fail the job while the lease is valid. |
| Done | The worker completed the handler and acknowledged the job. |
| Dead | The job used all attempts. An operator can inspect the failure and requeue the same job. A worker's next claim marks final expired leases as dead. |

Claiming a job and assigning its lease happen in one SQLite write transaction. Workers run handlers outside the transaction so slow work does not hold the database lock. Each claim creates a new lease token. The current token and deadline must match when a worker updates the job.

Explicit handler failures retry after 1, 2, 4 seconds and continue doubling up to 60 seconds, subject to the attempt budget. A job whose worker crashes is eligible again when its lease expires. Repeated submissions with the same key and job details return the original ID and preserve the original schedule. Conflicting submissions with that key raise an error.

## Recover a failed job

The demo sends a job to the dead queue, replays it after the handler recovers, and shows the final result and archived error.

For an existing queue database:

```sh
python3 queue_admin.py jobs.db dead --limit 20
python3 queue_admin.py jobs.db replay 42
python3 queue_admin.py jobs.db history 42
```

Replaying a dead job resets its attempt budget and records the previous failure in the same transaction. The job keeps its original ID and deduplication key, so a handler can reuse the same downstream idempotency key. A second operator attempting to replay the same failure gets a `requeued: false` result.

## Delivery guarantees and scope

Delivery is at least once within the configured attempt budget. A worker can finish an external side effect and crash before acknowledging the job, so handlers should use the job ID as an idempotency key where the downstream service supports it. Use the same local database file across processes on one host. WAL allows concurrent reads, while SQLite serializes writes. The single-file design suits local tools and small background workloads.

Tests exercise concurrent claims and submissions, lease recovery after a worker process exits, bounded retries, and concurrent replay. The operator CLI test also opens a database created with the earlier schema and recovers an existing failed job.
