from pathlib import Path
from tempfile import TemporaryDirectory

from jobqueue import Job, Queue, run_once


def greet(job: Job) -> None:
    print(f"worker processed job {job.id}: hello, {job.payload['name']}!")


def main() -> None:
    with TemporaryDirectory() as directory:
        path = Path(directory) / "jobs.db"
        producer = Queue(path)
        job_id = producer.enqueue("greet", {"name": "Ada"}, dedupe_key="welcome-ada")
        duplicate = producer.enqueue("greet", {"name": "Ada"}, dedupe_key="welcome-ada")
        print(f"producer received job IDs {job_id} and {duplicate}")

        worker = Queue(path)
        print(f"worker result: {run_once(worker, {'greet': greet})}")
        print(f"database status: {producer.status(job_id)}")


if __name__ == "__main__":
    main()
