"""Push handling: drains the job queue and dispatches events to Trakt writes."""

from __future__ import annotations

import json
import logging
from typing import Any

from . import mapping
from .store import RowDict, Store, now_seconds
from .trakt import NeedsReconnect, TraktError
from .writes import TraktWrites

log = logging.getLogger("aiostreams_trakt_addon")

JsonDict = dict[str, Any]

BACKOFF_SECONDS = [30, 120, 600, 3600, 21600]
MAX_ATTEMPTS = 10
MAX_JOB_BATCHES = 50


class PushService:
    def __init__(self, store: Store, writes: TraktWrites) -> None:
        self._store = store
        self._writes = writes

    def process_due_jobs(self) -> int:
        processed = 0
        for _ in range(MAX_JOB_BATCHES):
            jobs = self._store.due_jobs(limit=100)
            if not jobs:
                break
            for job in jobs:
                self.process_job(job)
                processed += 1
            if len(jobs) < 100:
                break
        return processed

    def process_job(self, job: RowDict) -> None:
        viewer = str(job["viewer"])
        row = self._store.get_viewer(viewer)
        if row is None or not row["access_token"] or row["needs_reconnect"]:
            self._store.defer_job(
                int(job["id"]),
                int(job["attempts"]),
                now_seconds() + 3600,
                "waiting for Trakt connection",
            )
            return
        try:
            payload = json.loads(job["payload"])
        except (TypeError, json.JSONDecodeError) as err:
            log.warning("job %s has corrupt payload, killing: %s", job["id"], err)
            self._store.kill_job(int(job["id"]), f"corrupt payload: {err}")
            return
        if not isinstance(payload, dict):
            log.warning("job %s payload is not an object, killing", job["id"])
            self._store.kill_job(int(job["id"]), "payload is not a JSON object")
            return
        event: JsonDict = payload
        try:
            self.handle_event(viewer, event)
            self._store.complete_job(int(job["id"]))
        except NeedsReconnect:
            self._store.defer_job(
                int(job["id"]), int(job["attempts"]), now_seconds() + 3600, "needs reconnect"
            )
        except TraktError as err:
            self._handle_failure(job, event, err)
        except Exception as err:
            log.exception("job %s failed unexpectedly", job["id"])
            self._handle_failure(job, event, err)

    def _handle_failure(self, job: RowDict, event: JsonDict, err: BaseException) -> None:
        status = getattr(err, "status", None)
        if mapping.is_scrobble_job(event):
            log.warning("dropping scrobble job %s after failure: %s", job["id"], err)
            self._store.kill_job(int(job["id"]), str(err))
            return
        if status is not None and status != 429 and 400 <= status < 500:
            log.warning("dropping job %s after Trakt %s: %s", job["id"], status, err)
            self._store.kill_job(int(job["id"]), str(err))
            return
        attempts = int(job["attempts"]) + 1
        if attempts >= MAX_ATTEMPTS:
            log.warning("job %s exhausted retries: %s", job["id"], err)
            self._store.kill_job(int(job["id"]), str(err))
            return
        delay = mapping.parse_retry_after(getattr(err, "retry_after", None))
        if delay is None:
            delay = BACKOFF_SECONDS[min(attempts - 1, len(BACKOFF_SECONDS) - 1)]
        self._store.defer_job(int(job["id"]), attempts, now_seconds() + delay, str(err))

    def handle_event(self, viewer: str, event: JsonDict) -> None:
        if not isinstance(event, dict):
            log.info("ignoring non-object event for viewer %s", viewer)
            return
        name = event.get("event")
        ids = event.get("ids") or {}
        if not isinstance(ids, dict):
            log.info("ignoring event %s for viewer %s: ids is not an object", name, viewer)
            return
        if not mapping.usable_ids(ids):
            log.info(
                "skipping event %s for viewer %s: ids %s carry no imdb/tmdb/tvdb",
                name,
                viewer,
                sorted(ids),
            )
            return
        if name == "start":
            self._writes.scrobble(viewer, event, "start")
        elif name == "pause":
            self._writes.scrobble(viewer, event, "pause")
        elif name == "stop":
            if event.get("played"):
                self._writes.history_add(viewer, event, [mapping.single_target(event)])
            else:
                self._writes.scrobble(viewer, event, "stop")
        elif name == "played":
            self._writes.history_add(viewer, event, mapping.event_targets(event))
        elif name == "unplayed":
            self._writes.history_remove(viewer, event, mapping.event_targets(event))
        elif name == "watchlisted":
            self._writes.watchlist(viewer, event, remove=False)
        elif name == "unwatchlisted":
            self._writes.watchlist(viewer, event, remove=True)
        elif name == "dropped":
            self._writes.dropped(viewer, event, remove=False)
        elif name == "undropped":
            self._writes.dropped(viewer, event, remove=True)
        elif name == "rated":
            self._writes.ratings(viewer, event, remove=False)
        elif name == "unrated":
            self._writes.ratings(viewer, event, remove=True)
        else:
            log.info("ignoring unknown event %s for viewer %s", name, viewer)
