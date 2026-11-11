"""Periodic read-only validation of the Trakt response shapes the pull reads."""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from .store import Store
from .trakt import NeedsReconnect, TraktClient, TraktError

log = logging.getLogger("aiostreams_trakt_addon")

CHECK_INTERVAL_SECONDS = 6 * 3600
EMPTY_RETRY_SECONDS = 60
PAGE_SIZE = 5

HISTORY_PATH = "/sync/history/episodes"
WATCHED_PATH = "/sync/watched/movies"
WATCHLIST_PATH = "/sync/watchlist/movies/rank/asc"
DROPPED_PATH = "/users/hidden/dropped"


@dataclass(frozen=True)
class DriftInfo:
    viewer: str
    endpoint: str
    problem: str
    at: int


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _ids_problem(entry: dict[str, Any], key: str) -> str | None:
    media = entry.get(key)
    if not isinstance(media, dict):
        return f"entry missing {key}"
    if not isinstance(media.get("ids"), dict):
        return f"entry missing {key}.ids"
    return None


def _history_problem(entry: dict[str, Any]) -> str | None:
    episode = entry.get("episode")
    if not isinstance(episode, dict):
        return "entry missing episode"
    if not _is_int(episode.get("season")):
        return "entry missing episode.season"
    if not _is_int(episode.get("number")):
        return "entry missing episode.number"
    problem = _ids_problem(entry, "show")
    if problem is not None:
        return problem
    if not isinstance(entry.get("watched_at"), str):
        return "entry missing watched_at"
    return None


def _movie_problem(entry: dict[str, Any]) -> str | None:
    return _ids_problem(entry, "movie")


def _dropped_problem(entry: dict[str, Any]) -> str | None:
    return _ids_problem(entry, "show")


_CHECKS: tuple[tuple[str, Callable[[dict[str, Any]], str | None]], ...] = (
    (HISTORY_PATH, _history_problem),
    (WATCHED_PATH, _movie_problem),
    (WATCHLIST_PATH, _movie_problem),
    (DROPPED_PATH, _dropped_problem),
)


def _payload_problem(
    data: Any, check_entry: Callable[[dict[str, Any]], str | None]
) -> str | None:
    if not isinstance(data, list):
        return "response is not a list"
    for entry in data:
        if not isinstance(entry, dict):
            return "entry is not an object"
        problem = check_entry(entry)
        if problem is not None:
            return problem
    return None


class ShapeChecker:
    """Validates Trakt list shapes per connected viewer on a slow cadence."""

    def __init__(self, store: Store, client: TraktClient) -> None:
        self._store = store
        self._client = client
        self.drift: dict[str, DriftInfo] = {}
        self._next_run_at = 0

    def maybe_run(self, now: int) -> None:
        if now < self._next_run_at:
            return
        viewers = [
            row.viewer
            for row in self._store.viewers()
            if row.access_token and not row.needs_reconnect
        ]
        if not viewers:
            self._next_run_at = now + EMPTY_RETRY_SECONDS
            return
        self._next_run_at = now + CHECK_INTERVAL_SECONDS
        for viewer in viewers:
            self.check_viewer(viewer, now)

    def check_viewer(self, viewer: str, now: int) -> None:
        row = self._store.get_viewer(viewer)
        if row is None or not row.access_token or row.needs_reconnect:
            return
        for path, check_entry in _CHECKS:
            try:
                data = self._client.call(viewer, "GET", f"{path}?limit={PAGE_SIZE}&page=1")
            except NeedsReconnect:
                return
            except TraktError as err:
                log.warning("trakt shape check failed viewer=%s error=%s", viewer, err)
                return
            problem = _payload_problem(data, check_entry)
            if problem is not None:
                if viewer not in self.drift:
                    log.error(
                        "trakt shape drift viewer=%s endpoint=%s problem=%s",
                        viewer,
                        path,
                        problem,
                    )
                self.drift[viewer] = DriftInfo(
                    viewer=viewer, endpoint=path, problem=problem, at=now
                )
                return
        if viewer in self.drift:
            del self.drift[viewer]
            log.info("trakt shape drift cleared viewer=%s", viewer)
