"""Minimal durable journal extracted from the curator Store and Failure types."""

import hashlib
import json
import sqlite3
import time
from pathlib import Path


class Failure(Exception):
    def __init__(self, service, code, retry_after=60, ambiguous=False):
        self.service = service
        self.code = code
        self.retry_after = retry_after
        self.ambiguous = ambiguous
        super().__init__(f"{service}:{code}")


def dumps(value):
    return json.dumps(
        value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


class SyncStore:
    def __init__(self, path):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(path, isolation_level=None)
        self.db.row_factory = sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=FULL")
        self.db.execute("PRAGMA busy_timeout=5000")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS operations (
                id TEXT PRIMARY KEY, job_id TEXT NOT NULL, kind TEXT NOT NULL,
                payload TEXT NOT NULL, status TEXT NOT NULL, remote_id TEXT, updated REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS task_links (
                task_key TEXT PRIMARY KEY, task_id TEXT, project_id TEXT NOT NULL,
                state TEXT NOT NULL, data TEXT NOT NULL, updated REAL NOT NULL
            );
        """)

    def op(self, job_id, kind, payload):
        key = hashlib.sha256(dumps([kind, payload]).encode()).hexdigest()
        self.db.execute(
            "INSERT OR IGNORE INTO operations VALUES(?,?,?,?,?,?,?)",
            (key, job_id, kind, dumps(payload), "planned", None, time.time()),
        )
        return dict(self.db.execute("SELECT * FROM operations WHERE id=?", (key,)).fetchone())

    def op_state(self, key, state, remote_id=None):
        self.db.execute(
            "UPDATE operations SET status=?,remote_id=COALESCE(?,remote_id),updated=? WHERE id=?",
            (state, remote_id, time.time(), key),
        )

    def close(self):
        self.db.close()
