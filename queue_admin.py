"""Inspect and replay failed jobs in an existing queue database."""

import argparse
import json
import sqlite3
from pathlib import Path

from jobqueue import Queue


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    commands = parser.add_subparsers(dest="command", required=True)
    dead = commands.add_parser("dead", help="list terminally failed jobs")
    dead.add_argument("--limit", type=int, default=50)
    replay = commands.add_parser("replay", help="requeue one failed job")
    replay.add_argument("job_id", type=int)
    history = commands.add_parser("history", help="show a job's archived failures")
    history.add_argument("job_id", type=int)
    args = parser.parse_args()
    if not args.database.is_file():
        parser.error("database file does not exist")

    try:
        queue = Queue(args.database)
        if args.command == "dead":
            result = queue.list_dead(limit=args.limit)
        elif args.command == "history":
            result = queue.replay_history(args.job_id)
        else:
            result = {"job_id": args.job_id, "requeued": queue.replay_dead(args.job_id)}
            print(json.dumps(result))
            return 0 if result["requeued"] else 1
    except (ValueError, OverflowError, sqlite3.Error) as error:
        parser.error(str(error))

    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
