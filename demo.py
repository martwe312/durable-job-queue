from pathlib import Path
from tempfile import TemporaryDirectory

from jobqueue import Job, Queue, run_once


def greet(job: Job) -> None:
    print(f"worker processed job {job.id}: hello, {job.payload['name']}!")


def unavailable(job: Job) -> None:
    raise RuntimeError("email provider unavailable")


def main() -> None:
    with TemporaryDirectory() as directory:
        path = Path(directory) / "jobs.db"
        producer = Queue(path)
        job_id = producer.enqueue("greet", {"name": "Ada"}, dedupe_key="welcome-ada", max_attempts=1)
        duplicate = producer.enqueue("greet", {"name": "Ada"}, dedupe_key="welcome-ada", max_attempts=1)
        print(f"producer received job IDs {job_id} and {duplicate}")

        worker = Queue(path)
        print(f"first worker result: {run_once(worker, {'greet': unavailable})}")
        print(f"dead jobs: {producer.list_dead()}")

        print(f"requeued original job: {producer.replay_dead(job_id)}")
        print(f"worker result after recovery: {run_once(worker, {'greet': greet})}")
        print(f"database status: {producer.status(job_id)}")
        print(f"archived failure: {producer.replay_history(job_id)}")


if __name__ == "__main__":
    main()
