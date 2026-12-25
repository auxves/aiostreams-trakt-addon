"""Typed SQLite persistence for viewers, jobs, ledger, pull cache, and discovery."""

from __future__ import annotations

import json
import logging
import os
import sqlite3
import threading
import time
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Any

from .events import is_scrobble
from .mapping import JsonDict

log = logging.getLogger("aiostreams_trakt_addon")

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
    created_at INTEGER NOT NULL,
    dead_at INTEGER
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
    watched_at INTEGER,
    created_at INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS ledger_item ON ledger (viewer, item_key);
CREATE TABLE IF NOT EXISTS pull_cache (
    viewer TEXT PRIMARY KEY,
    version TEXT NOT NULL,
    blocks TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS discovered_viewers (
    viewer TEXT PRIMARY KEY,
    first_seen INTEGER NOT NULL,
    last_seen INTEGER NOT NULL
);
"""

def _int_or_zero(value: Any) -> int:
    try:
        return int(value)
    except (TypeError, ValueError):
        return 0


def _opt_int(value: Any) -> int | None:
    if value is None:
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


@dataclass(frozen=True)
class Viewer:
    viewer: str
    username: str | None
    slug: str | None
    access_token: str | None
    refresh_token: str | None
    expires_at: int
    needs_reconnect: bool
    created_at: int

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> Viewer:
        return cls(
            viewer=str(row["viewer"]),
            username=row["username"],
            slug=row["slug"],
            access_token=row["access_token"],
            refresh_token=row["refresh_token"],
            expires_at=_int_or_zero(row["expires_at"]),
            needs_reconnect=bool(row["needs_reconnect"]),
            created_at=_int_or_zero(row["created_at"]),
        )


@dataclass(frozen=True)
class PendingDevice:
    viewer: str
    device_code: str
    user_code: str
    verification_url: str
    expires_at: int
    interval_seconds: int
    last_poll_at: int

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> PendingDevice:
        return cls(
            viewer=str(row["viewer"]),
            device_code=str(row["device_code"]),
            user_code=str(row["user_code"]),
            verification_url=str(row["verification_url"]),
            expires_at=_int_or_zero(row["expires_at"]),
            interval_seconds=_int_or_zero(row["interval_seconds"]),
            last_poll_at=_int_or_zero(row["last_poll_at"]),
        )


@dataclass(frozen=True)
class Job:
    id: int
    viewer: str
    event_id: str | None
    payload: str
    attempts: int
    next_run_at: int
    status: str
    last_error: str | None
    created_at: int
    dead_at: int | None

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> Job:
        return cls(
            id=_int_or_zero(row["id"]),
            viewer=str(row["viewer"]),
            event_id=row["event_id"],
            payload=str(row["payload"]),
            attempts=_int_or_zero(row["attempts"]),
            next_run_at=_int_or_zero(row["next_run_at"]),
            status=str(row["status"]),
            last_error=row["last_error"],
            created_at=_int_or_zero(row["created_at"]),
            dead_at=_opt_int(row["dead_at"]),
        )


@dataclass(frozen=True)
class LedgerRow:
    id: int
    viewer: str
    item_key: str
    path_id: str
    kind: str
    season: int | None
    episode: int | None
    watched_at: int | None
    created_at: int

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> LedgerRow:
        return cls(
            id=_int_or_zero(row["id"]),
            viewer=str(row["viewer"]),
            item_key=str(row["item_key"]),
            path_id=str(row["path_id"]),
            kind=str(row["kind"]),
            season=_opt_int(row["season"]),
            episode=_opt_int(row["episode"]),
            watched_at=_opt_int(row["watched_at"]),
            created_at=_int_or_zero(row["created_at"]),
        )


@dataclass(frozen=True)
class PullCache:
    version: str
    blocks: JsonDict


@dataclass(frozen=True)
class DiscoveredViewer:
    viewer: str
    first_seen: int
    last_seen: int
    username: str | None
    connected: bool
    needs_reconnect: bool

    @classmethod
    def from_row(cls, row: sqlite3.Row) -> DiscoveredViewer:
        return cls(
            viewer=str(row["viewer"]),
            first_seen=_int_or_zero(row["first_seen"]),
            last_seen=_int_or_zero(row["last_seen"]),
            username=row["username"],
            connected=bool(row["connected"]),
            needs_reconnect=bool(row["needs_reconnect"]),
        )


@dataclass(frozen=True)
class HealthCounts:
    dead_jobs: int
    pending_jobs: int
    needs_reconnect: int


@dataclass(frozen=True)
class DeadStats:
    count: int
    last_at: int | None
    last_event: str | None
    last_error: str | None


@dataclass(frozen=True)
class DeadJobInfo:
    viewer: str
    event: str
    error: str | None
    at: int


def _job_event_name(payload: str) -> str:
    try:
        parsed = json.loads(payload)
    except (TypeError, ValueError):
        return "unknown"
    if isinstance(parsed, dict):
        name = parsed.get("event")
        if isinstance(name, str) and name:
            return name
    return "unknown"


def _payload_is_scrobble(payload: str) -> bool:
    try:
        parsed = json.loads(payload)
    except (TypeError, ValueError):
        return False
    return isinstance(parsed, dict) and is_scrobble(parsed)


_EVENT_NAME_SQL = """
CASE
    WHEN json_valid(payload)
        AND json_type(payload, '$.event') = 'text'
        AND length(json_extract(payload, '$.event')) > 0
    THEN json_extract(payload, '$.event')
    ELSE 'unknown'
END
"""

_PLAYED_SQL = """
CASE json_type(payload, '$.played')
    WHEN 'true' THEN 1
    WHEN 'integer' THEN json_extract(payload, '$.played') != 0
    WHEN 'real' THEN json_extract(payload, '$.played') != 0
    WHEN 'text' THEN length(json_extract(payload, '$.played')) > 0
    ELSE 0
END
"""

_SCROBBLE_SQL = f"""
(
    json_valid(payload)
    AND (
        json_extract(payload, '$.event') IN ('start', 'pause')
        OR (
            json_extract(payload, '$.event') = 'stop'
            AND NOT ({_PLAYED_SQL})
        )
    )
)
"""

LAST_SEEN_THROTTLE_SECONDS = 300


def now_seconds() -> int:
    return int(time.time())


class Store:
    """SQLite-backed store for viewer state, jobs, and caches."""

    def __init__(self, data_dir: str) -> None:
        os.makedirs(data_dir, exist_ok=True)
        self._path = os.path.join(data_dir, "tracker.sqlite3")
        self._local = threading.local()
        self._write_lock = threading.Lock()
        self.wake: Any = None
        conn = self._conn()
        conn.executescript(SCHEMA)
        for index in ("seen_events_viewer", "jobs_viewer", "ledger_watched_at"):
            conn.execute(f"DROP INDEX IF EXISTS {index}")
        columns = {row["name"] for row in conn.execute("PRAGMA table_info(jobs)")}
        if "dead_at" not in columns:
            conn.execute("ALTER TABLE jobs ADD COLUMN dead_at INTEGER")
        conn.commit()

    def _notify(self) -> None:
        if self.wake is not None:
            self.wake()

    def _conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(self._path, timeout=30)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA busy_timeout=30000")
            self._local.conn = conn
        return conn

    def close(self) -> None:
        """Close the thread-local connection, if any."""
        conn = getattr(self._local, "conn", None)
        if conn is not None:
            conn.close()
            self._local.conn = None

    def _write(self, sql: str, params: tuple[Any, ...] = ()) -> sqlite3.Cursor:
        with self._write_lock:
            conn = self._conn()
            cur = conn.execute(sql, params)
            conn.commit()
            return cur

    def ensure_viewer(self, viewer: str) -> None:
        self._write(
            "INSERT OR IGNORE INTO viewers (viewer, created_at) VALUES (?, ?)",
            (viewer, now_seconds()),
        )

    def get_viewer(self, viewer: str) -> Viewer | None:
        row = self._conn().execute("SELECT * FROM viewers WHERE viewer = ?", (viewer,)).fetchone()
        return Viewer.from_row(row) if row is not None else None

    def viewers(self) -> list[Viewer]:
        rows = self._conn().execute("SELECT * FROM viewers ORDER BY viewer").fetchall()
        return [Viewer.from_row(row) for row in rows]

    def health_counts(self) -> HealthCounts:
        conn = self._conn()
        dead = conn.execute(
            "SELECT COUNT(*) AS n FROM jobs "
            f"WHERE status = 'dead' AND NOT {_SCROBBLE_SQL}"
        ).fetchone()
        pending = conn.execute(
            "SELECT COUNT(*) AS n FROM jobs WHERE status = 'pending'"
        ).fetchone()
        flagged = conn.execute(
            "SELECT COUNT(*) AS n FROM viewers WHERE needs_reconnect = 1"
        ).fetchone()
        return HealthCounts(
            dead_jobs=int(dead["n"]),
            pending_jobs=int(pending["n"]),
            needs_reconnect=int(flagged["n"]),
        )

    def dead_job_stats(self) -> dict[str, DeadStats]:
        rows = (
            self._conn()
            .execute(
                "SELECT j.viewer AS viewer, c.n AS n, j.last_error AS last_error, "
                "COALESCE(j.dead_at, j.created_at) AS at, "
                f"{_EVENT_NAME_SQL} AS event "
                "FROM jobs j JOIN ("
                "SELECT viewer, COUNT(*) AS n, MAX(id) AS max_id FROM jobs "
                f"WHERE status = 'dead' AND NOT {_SCROBBLE_SQL} GROUP BY viewer"
                ") c ON c.max_id = j.id"
            )
            .fetchall()
        )
        return {
            str(row["viewer"]): DeadStats(
                count=int(row["n"]),
                last_at=_opt_int(row["at"]),
                last_event=str(row["event"]),
                last_error=row["last_error"],
            )
            for row in rows
        }

    def recent_dead_job(self) -> DeadJobInfo | None:
        row = (
            self._conn()
            .execute(
                "SELECT viewer, last_error, COALESCE(dead_at, created_at) AS at, "
                f"{_EVENT_NAME_SQL} AS event FROM jobs "
                f"WHERE status = 'dead' AND NOT {_SCROBBLE_SQL} "
                "ORDER BY COALESCE(dead_at, created_at) DESC, id DESC LIMIT 1"
            )
            .fetchone()
        )
        if row is None:
            return None
        return DeadJobInfo(
            viewer=str(row["viewer"]),
            event=str(row["event"]),
            error=row["last_error"],
            at=int(row["at"]),
        )

    def viewer_connected(self, viewer: str) -> bool:
        row = self.get_viewer(viewer)
        return bool(row and row.access_token and not row.needs_reconnect)

    def connected_viewer_count(self) -> int:
        row = (
            self._conn()
            .execute(
                "SELECT COUNT(*) AS n FROM viewers "
                "WHERE access_token IS NOT NULL AND needs_reconnect = 0"
            )
            .fetchone()
        )
        return int(row["n"])

    def save_tokens(
        self, viewer: str, access_token: str, refresh_token: str, expires_at: int
    ) -> None:
        row = self.get_viewer(viewer)
        was_flagged = bool(row and row.needs_reconnect)
        self._write(
            "UPDATE viewers SET access_token = ?, refresh_token = ?, expires_at = ?, "
            "needs_reconnect = 0 WHERE viewer = ?",
            (access_token, refresh_token, expires_at, viewer),
        )
        if was_flagged:
            log.info("viewer reconnected viewer=%s", viewer)

    def save_identity(self, viewer: str, username: str | None, slug: str | None) -> None:
        self._write(
            "UPDATE viewers SET username = ?, slug = ? WHERE viewer = ?",
            (username, slug, viewer),
        )

    def mark_needs_reconnect(self, viewer: str) -> None:
        row = self.get_viewer(viewer)
        was_flagged = bool(row and row.needs_reconnect)
        self._write("UPDATE viewers SET needs_reconnect = 1 WHERE viewer = ?", (viewer,))
        if not was_flagged:
            log.warning("viewer needs reconnect viewer=%s", viewer)

    def save_pending_device(
        self,
        viewer: str,
        device_code: str,
        user_code: str,
        verification_url: str,
        expires_at: int,
        interval_seconds: int,
    ) -> None:
        self._write(
            "INSERT OR REPLACE INTO pending_devices (viewer, device_code, user_code, "
            "verification_url, expires_at, interval_seconds, last_poll_at) "
            "VALUES (?, ?, ?, ?, ?, ?, 0)",
            (viewer, device_code, user_code, verification_url, expires_at, interval_seconds),
        )

    def get_pending_device(self, viewer: str) -> PendingDevice | None:
        row = (
            self._conn()
            .execute("SELECT * FROM pending_devices WHERE viewer = ?", (viewer,))
            .fetchone()
        )
        return PendingDevice.from_row(row) if row is not None else None

    def touch_pending_poll(self, viewer: str) -> None:
        self._write(
            "UPDATE pending_devices SET last_poll_at = ? WHERE viewer = ?",
            (now_seconds(), viewer),
        )

    def disconnect_viewer(self, viewer: str) -> bool:
        if self.get_viewer(viewer) is None:
            return False
        self._write(
            "UPDATE viewers SET access_token = NULL, refresh_token = NULL, "
            "username = NULL, slug = NULL, expires_at = 0, needs_reconnect = 0 "
            "WHERE viewer = ?",
            (viewer,),
        )
        self.clear_pending_device(viewer)
        log.info("viewer disconnected viewer=%s", viewer)
        return True

    def clear_pending_device(self, viewer: str) -> None:
        self._write("DELETE FROM pending_devices WHERE viewer = ?", (viewer,))

    def record_event(self, viewer: str, event_id: str, payload: JsonDict) -> bool:
        try:
            encoded = json.dumps(payload)
        except (TypeError, ValueError):
            return False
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
                "INSERT INTO jobs (viewer, event_id, payload, next_run_at, created_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (viewer, event_id, encoded, now_seconds(), now_seconds()),
            )
            conn.commit()
            self._notify()
            return True

    def enqueue_event(self, viewer: str, event_id: str, payload: JsonDict) -> None:
        self._write(
            "INSERT INTO jobs (viewer, event_id, payload, next_run_at, created_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (viewer, event_id, json.dumps(payload), now_seconds(), now_seconds()),
        )
        self._notify()

    def due_jobs(self, limit: int = 20) -> list[Job]:
        query = """
            SELECT * FROM jobs
            WHERE status = 'pending'
            AND next_run_at <= ? ORDER BY id LIMIT ?
        """
        rows = (
            self._conn()
            .execute(
                query,
                (now_seconds(), limit),
            )
            .fetchall()
        )
        return [Job.from_row(r) for r in rows]

    def complete_job(self, job_id: int) -> None:
        self._write("UPDATE jobs SET status = 'done', last_error = NULL WHERE id = ?", (job_id,))

    def kill_job(self, job_id: int, error: str) -> None:
        row = (
            self._conn()
            .execute("SELECT viewer, payload FROM jobs WHERE id = ?", (job_id,))
            .fetchone()
        )
        self._write(
            "UPDATE jobs SET status = 'dead', last_error = ?, dead_at = ? WHERE id = ?",
            (error, now_seconds(), job_id),
        )
        if row is not None:
            viewer = str(row["viewer"])
            payload = str(row["payload"])
            event = _job_event_name(payload)
            if _payload_is_scrobble(payload):
                log.warning(
                    "dropped scrobble viewer=%s event=%s error=%s", viewer, event, error
                )
            else:
                log.error(
                    "dead job viewer=%s event=%s error=%s", viewer, event, error
                )

    def dismiss_dead_jobs(self) -> int:
        cursor = self._write("DELETE FROM jobs WHERE status = 'dead'")
        return cursor.rowcount

    def prune_done_jobs(self, older_than: int) -> int:
        cursor = self._write(
            "DELETE FROM jobs WHERE status = 'done' AND created_at < ?", (older_than,)
        )
        return cursor.rowcount

    def defer_job(self, job_id: int, attempts: int, next_run_at: int, error: str) -> None:
        self._write(
            "UPDATE jobs SET attempts = ?, next_run_at = ?, last_error = ? WHERE id = ?",
            (attempts, next_run_at, error, job_id),
        )

    def add_ledger_rows(
        self,
        rows: Sequence[
            tuple[str, str, str, str, int | None, int | None, int | None]
        ],
    ) -> None:
        if not rows:
            return
        now = now_seconds()
        with self._write_lock:
            conn = self._conn()
            try:
                conn.executemany(
                    "INSERT INTO ledger (viewer, item_key, path_id, kind, season, "
                    "episode, watched_at, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    [(*row, now) for row in rows],
                )
                conn.commit()
            except Exception:
                conn.rollback()
                raise

    def ledger_rows(self, viewer: str, item_key: str) -> list[LedgerRow]:
        rows = (
            self._conn()
            .execute(
                "SELECT * FROM ledger WHERE viewer = ? AND item_key = ? ORDER BY watched_at",
                (viewer, item_key),
            )
            .fetchall()
        )
        return [LedgerRow.from_row(r) for r in rows]

    def delete_ledger_rows(self, row_ids: list[int]) -> None:
        ids = [int(r) for r in row_ids]
        if not ids:
            return
        marks = ",".join("?" for _ in ids)
        with self._write_lock:
            conn = self._conn()
            conn.execute(f"DELETE FROM ledger WHERE id IN ({marks})", ids)
            conn.commit()

    def get_pull_cache(self, viewer: str) -> PullCache | None:
        row = (
            self._conn().execute("SELECT * FROM pull_cache WHERE viewer = ?", (viewer,)).fetchone()
        )
        if row is None:
            return None
        try:
            blocks = json.loads(row["blocks"])
        except (TypeError, json.JSONDecodeError):
            return None
        if not isinstance(blocks, dict):
            return None
        return PullCache(version=str(row["version"]), blocks=blocks)

    def save_pull_cache(self, viewer: str, version: str, blocks: JsonDict) -> None:
        self._write(
            "INSERT OR REPLACE INTO pull_cache (viewer, version, blocks, updated_at) "
            "VALUES (?, ?, ?, ?)",
            (viewer, version, json.dumps(blocks), now_seconds()),
        )

    def record_discovered_viewer(self, viewer: str) -> None:
        now = now_seconds()
        self._write(
            "INSERT INTO discovered_viewers (viewer, first_seen, last_seen) VALUES (?, ?, ?) "
            "ON CONFLICT(viewer) DO UPDATE SET last_seen = excluded.last_seen "
            "WHERE discovered_viewers.last_seen <= excluded.last_seen - ?",
            (viewer, now, now, LAST_SEEN_THROTTLE_SECONDS),
        )

    def discovered_viewers(self) -> list[DiscoveredViewer]:
        rows = (
            self._conn()
            .execute(
                "SELECT d.viewer AS viewer, d.first_seen AS first_seen, "
                "d.last_seen AS last_seen, v.username AS username, "
                "CASE WHEN v.access_token IS NOT NULL AND v.needs_reconnect = 0 "
                "THEN 1 ELSE 0 END AS connected, "
                "COALESCE(v.needs_reconnect, 0) AS needs_reconnect "
                "FROM discovered_viewers d "
                "LEFT JOIN viewers v ON v.viewer = d.viewer "
                "ORDER BY d.last_seen DESC"
            )
            .fetchall()
        )
        return [DiscoveredViewer.from_row(r) for r in rows]
