import json
import os
import sqlite3
import threading
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS viewers (
    viewer TEXT PRIMARY KEY,
    username TEXT,
    slug TEXT,
    access_token TEXT,
    refresh_token TEXT,
    expires_at INTEGER NOT NULL DEFAULT 0,
    needs_reconnect INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS pending_devices (
    viewer TEXT PRIMARY KEY,
    device_code TEXT NOT NULL,
    user_code TEXT NOT NULL,
    verification_url TEXT NOT NULL,
    expires_at INTEGER NOT NULL,
    interval_seconds INTEGER NOT NULL DEFAULT 5,
    last_poll_at INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS seen_events (
    viewer TEXT NOT NULL,
    event_id TEXT NOT NULL,
    seen_at INTEGER NOT NULL,
    PRIMARY KEY (viewer, event_id)
);
CREATE TABLE IF NOT EXISTS jobs (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    viewer TEXT NOT NULL,
    event_id TEXT,
    payload TEXT NOT NULL,
    attempts INTEGER NOT NULL DEFAULT 0,
    next_run_at INTEGER NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending',
    last_error TEXT,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS jobs_due ON jobs (status, next_run_at);
CREATE TABLE IF NOT EXISTS ledger (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    viewer TEXT NOT NULL,
    item_key TEXT NOT NULL,
    path_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    season INTEGER,
    episode INTEGER,
    watched_at INTEGER NOT NULL,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS ledger_item ON ledger (viewer, item_key);
CREATE TABLE IF NOT EXISTS pull_cache (
    viewer TEXT PRIMARY KEY,
    version TEXT NOT NULL,
    blocks TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);
"""


def now_seconds():
    return int(time.time())


class Store:
    def __init__(self, data_dir):
        os.makedirs(data_dir, exist_ok=True)
        self._path = os.path.join(data_dir, "tracker.sqlite3")
        self._local = threading.local()
        self._write_lock = threading.Lock()
        conn = self._conn()
        conn.executescript(SCHEMA)
        conn.commit()

    def _conn(self):
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(self._path, timeout=30)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA busy_timeout=30000")
            self._local.conn = conn
        return conn

    def _write(self, sql, params=()):
        with self._write_lock:
            conn = self._conn()
            cur = conn.execute(sql, params)
            conn.commit()
            return cur

    def ensure_viewer(self, viewer):
        self._write(
            "INSERT OR IGNORE INTO viewers (viewer, created_at) VALUES (?, ?)",
            (viewer, now_seconds()),
        )

    def get_viewer(self, viewer):
        row = self._conn().execute(
            "SELECT * FROM viewers WHERE viewer = ?", (viewer,)
        ).fetchone()
        return dict(row) if row is not None else None

    def viewer_connected(self, viewer):
        row = self.get_viewer(viewer)
        return bool(
            row and row["access_token"] and not row["needs_reconnect"]
        )

    def connected_viewer_count(self):
        row = self._conn().execute(
            "SELECT COUNT(*) AS n FROM viewers WHERE access_token IS NOT NULL AND needs_reconnect = 0"
        ).fetchone()
        return row["n"]

    def save_tokens(self, viewer, access_token, refresh_token, expires_at):
        self._write(
            "UPDATE viewers SET access_token = ?, refresh_token = ?, expires_at = ?, needs_reconnect = 0 WHERE viewer = ?",
            (access_token, refresh_token, expires_at, viewer),
        )

    def save_identity(self, viewer, username, slug):
        self._write(
            "UPDATE viewers SET username = ?, slug = ? WHERE viewer = ?",
            (username, slug, viewer),
        )

    def mark_needs_reconnect(self, viewer):
        self._write(
            "UPDATE viewers SET needs_reconnect = 1 WHERE viewer = ?", (viewer,)
        )

    def save_pending_device(self, viewer, device_code, user_code, verification_url, expires_at, interval_seconds):
        self._write(
            "INSERT OR REPLACE INTO pending_devices (viewer, device_code, user_code, verification_url, expires_at, interval_seconds, last_poll_at) VALUES (?, ?, ?, ?, ?, ?, 0)",
            (viewer, device_code, user_code, verification_url, expires_at, interval_seconds),
        )

    def get_pending_device(self, viewer):
        row = self._conn().execute(
            "SELECT * FROM pending_devices WHERE viewer = ?", (viewer,)
        ).fetchone()
        return dict(row) if row is not None else None

    def touch_pending_poll(self, viewer):
        self._write(
            "UPDATE pending_devices SET last_poll_at = ? WHERE viewer = ?",
            (now_seconds(), viewer),
        )

    def clear_pending_device(self, viewer):
        self._write("DELETE FROM pending_devices WHERE viewer = ?", (viewer,))

    def record_event(self, viewer, event_id, payload):
        with self._write_lock:
            conn = self._conn()
            cur = conn.execute(
                "INSERT OR IGNORE INTO seen_events (viewer, event_id, seen_at) VALUES (?, ?, ?)",
                (viewer, event_id, now_seconds()),
            )
            if cur.rowcount == 0:
                conn.commit()
                return False
            conn.execute(
                "INSERT INTO jobs (viewer, event_id, payload, next_run_at, created_at) VALUES (?, ?, ?, ?, ?)",
                (viewer, event_id, json.dumps(payload), now_seconds(), now_seconds()),
            )
            conn.commit()
            return True

    def enqueue_event(self, viewer, event_id, payload):
        self._write(
            "INSERT INTO jobs (viewer, event_id, payload, next_run_at, created_at) VALUES (?, ?, ?, ?, ?)",
            (viewer, event_id, json.dumps(payload), now_seconds(), now_seconds()),
        )

    def due_jobs(self, limit=20):
        rows = self._conn().execute(
            "SELECT * FROM jobs WHERE status = 'pending' AND next_run_at <= ? ORDER BY id LIMIT ?",
            (now_seconds(), limit),
        ).fetchall()
        return [dict(r) for r in rows]

    def complete_job(self, job_id):
        self._write(
            "UPDATE jobs SET status = 'done', last_error = NULL WHERE id = ?", (job_id,)
        )

    def kill_job(self, job_id, error):
        self._write(
            "UPDATE jobs SET status = 'dead', last_error = ? WHERE id = ?",
            (error, job_id),
        )

    def defer_job(self, job_id, attempts, next_run_at, error):
        self._write(
            "UPDATE jobs SET attempts = ?, next_run_at = ?, last_error = ? WHERE id = ?",
            (attempts, next_run_at, error, job_id),
        )

    def add_ledger(self, viewer, item_key, path_id, kind, season, episode, watched_at):
        self._write(
            "INSERT INTO ledger (viewer, item_key, path_id, kind, season, episode, watched_at, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (viewer, item_key, path_id, kind, season, episode, watched_at, now_seconds()),
        )

    def ledger_rows(self, viewer, item_key):
        rows = self._conn().execute(
            "SELECT * FROM ledger WHERE viewer = ? AND item_key = ? ORDER BY watched_at",
            (viewer, item_key),
        ).fetchall()
        return [dict(r) for r in rows]

    def delete_ledger_rows(self, row_ids):
        if not row_ids:
            return
        marks = ",".join("?" for _ in row_ids)
        with self._write_lock:
            conn = self._conn()
            conn.execute(f"DELETE FROM ledger WHERE id IN ({marks})", row_ids)
            conn.commit()

    def get_pull_cache(self, viewer):
        row = self._conn().execute(
            "SELECT * FROM pull_cache WHERE viewer = ?", (viewer,)
        ).fetchone()
        if row is None:
            return None
        return {"version": row["version"], "blocks": json.loads(row["blocks"])}

    def save_pull_cache(self, viewer, version, blocks):
        self._write(
            "INSERT OR REPLACE INTO pull_cache (viewer, version, blocks, updated_at) VALUES (?, ?, ?, ?)",
            (viewer, version, json.dumps(blocks), now_seconds()),
        )
