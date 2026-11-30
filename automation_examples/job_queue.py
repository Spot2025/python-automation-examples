"""Persistent SQLite jobs with deduplication, bounded retries and explicit recovery."""

from __future__ import annotations

import argparse
import json
import math
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable


def encode(value: object) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False)


@dataclass(frozen=True)
class Job:
    key: str
    payload: dict
    attempt: int


class Queue:
    def __init__(self, path: Path, *, clock: Callable[[], float] = time.time) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self.clock = clock
        self.db = sqlite3.connect(path, isolation_level=None, timeout=5)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS jobs (
                key TEXT PRIMARY KEY,
                payload TEXT NOT NULL,
                status TEXT NOT NULL CHECK(status IN ('pending','running','retry','done','failed')),
                attempts INTEGER NOT NULL DEFAULT 0,
                max_attempts INTEGER NOT NULL,
                due REAL NOT NULL,
                created REAL NOT NULL,
                error TEXT,
                result TEXT
            );
            CREATE INDEX IF NOT EXISTS jobs_due ON jobs(status, due, created);
        """)

    def __enter__(self) -> Queue:
        return self

    def __exit__(self, *_: object) -> None:
        self.db.close()

    def enqueue(self, key: str, payload: dict, *, max_attempts: int = 3) -> bool:
        if not key or len(key) > 200 or not isinstance(payload, dict) or max_attempts < 1:
            raise ValueError("A key, object payload and positive attempt limit are required")
        serialized = encode(payload)
        now = self.clock()
        self.db.execute("BEGIN IMMEDIATE")
        try:
            row = self.db.execute("SELECT payload, max_attempts FROM jobs WHERE key=?", (key,)).fetchone()
            if row:
                if row["payload"] != serialized or row["max_attempts"] != max_attempts:
                    raise ValueError("Existing job key has a different payload or retry limit")
                added = False
            else:
                self.db.execute(
                    "INSERT INTO jobs(key,payload,status,max_attempts,due,created) VALUES(?,?,'pending',?,?,?)",
                    (key, serialized, max_attempts, now, now),
                )
                added = True
            self.db.execute("COMMIT")
            return added
        except BaseException:
            self.db.execute("ROLLBACK")
            raise

    def claim(self, *, key: str | None = None) -> Job | None:
        # Selection and state change share a write transaction, including across connections.
        self.db.execute("BEGIN IMMEDIATE")
        try:
            row = self.db.execute(
                "SELECT * FROM jobs WHERE status IN ('pending','retry') AND due<=? "
                "AND attempts<max_attempts AND (? IS NULL OR key=?) ORDER BY due,created,key LIMIT 1",
                (self.clock(), key, key),
            ).fetchone()
            if row is not None:
                self.db.execute("UPDATE jobs SET status='running',attempts=attempts+1 WHERE key=?", (row["key"],))
            self.db.execute("COMMIT")
        except BaseException:
            self.db.execute("ROLLBACK")
            raise
        return None if row is None else Job(row["key"], json.loads(row["payload"]), row["attempts"] + 1)

    def complete(self, job: Job, result: object) -> None:
        changed = self.db.execute(
            "UPDATE jobs SET status='done',result=?,error=NULL WHERE key=? AND status='running' AND attempts=?",
            (encode(result), job.key, job.attempt),
        ).rowcount
        if changed != 1:
            raise ValueError("Job is not running at this attempt")

    def fail(self, job: Job, code: str, *, delay: float = 60, retryable: bool = True) -> None:
        if not math.isfinite(delay) or delay < 0:
            raise ValueError("Retry delay must be finite and non-negative")
        changed = self.db.execute(
            "UPDATE jobs SET status=CASE WHEN ? AND attempts<max_attempts THEN 'retry' ELSE 'failed' END, "
            "due=?,error=? WHERE key=? AND status='running' AND attempts=?",
            (retryable, self.clock() + delay, code, job.key, job.attempt),
        ).rowcount
        if changed != 1:
            raise ValueError("Job is not running at this attempt")

    def recover_running(self) -> int:
        """Call only after stopping all workers; a running external action may have succeeded."""
        return self.db.execute(
            "UPDATE jobs SET status=CASE WHEN attempts<max_attempts THEN 'retry' ELSE 'failed' END, "
            "due=?,error='interrupted' WHERE status='running'", (self.clock(),),
        ).rowcount

    def get(self, key: str) -> dict | None:
        row = self.db.execute("SELECT * FROM jobs WHERE key=?", (key,)).fetchone()
        if row is None:
            return None
        result = dict(row)
        result["payload"] = json.loads(result["payload"])
        result["result"] = json.loads(result["result"]) if result["result"] is not None else None
        return result

    def counts(self) -> dict[str, int]:
        counts = dict.fromkeys(("pending", "running", "retry", "done", "failed"), 0)
        counts.update({row["status"]: row["n"] for row in self.db.execute("SELECT status,count(*) AS n FROM jobs GROUP BY status")})
        return counts


def demo(queue: Queue) -> None:
    """No network or external side effects: one simulated failure then a result."""
    added = queue.enqueue("demo-report:2026-11-01", {"date": "2026-11-01", "source": "synthetic"})
    print("Job added:", added)
    print("Duplicate added:", queue.enqueue("demo-report:2026-11-01", {"date": "2026-11-01", "source": "synthetic"}))
    while (job := queue.claim(key="demo-report:2026-11-01")) is not None:
        if job.attempt == 1:
            queue.fail(job, "simulated_api_unavailable", delay=0)
            print(f"Attempt {job.attempt}: simulated failure; scheduled retry")
        else:
            queue.complete(job, {"paid_orders": 2, "total_amount": "1600.00", "currency": "RUB"})
            print(f"Attempt {job.attempt}: completed")
    print(json.dumps(queue.counts(), ensure_ascii=False, sort_keys=True))


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--db", type=Path, default=Path("out/demo-jobs.sqlite3"))
    parser.add_argument("command", choices=("demo", "status", "recover"))
    parser.add_argument("--workers-stopped", action="store_true", help="Confirm all workers are stopped before recovery")
    args = parser.parse_args(argv)
    if args.command == "recover" and not args.workers_stopped:
        parser.error("Recovery requires --workers-stopped; stop workers and reconcile side effects first")
    with Queue(args.db) as queue:
        if args.command == "demo":
            demo(queue)
        elif args.command == "recover":
            print("Recovered jobs:", queue.recover_running())
        else:
            print(json.dumps(queue.counts(), sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
