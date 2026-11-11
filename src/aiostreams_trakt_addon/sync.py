"""Typed sync engine: push watch-state events to Trakt, answer pull queries."""

from __future__ import annotations

import hashlib
import json
import logging
import re
from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from .config import Config
from .store import RowDict, Store, now_seconds
from .trakt import NeedsReconnect, TraktClient, TraktError

log = logging.getLogger("aiostreams_trakt_addon")

BACKOFF_SECONDS = [30, 120, 600, 3600, 21600]
MAX_ATTEMPTS = 10
SCROBBLE_EVENTS = {"start", "pause"}
RETRY_AFTER_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*s?\s*$", re.IGNORECASE)

JsonDict = dict[str, Any]


def trakt_ids(ids: JsonDict | None) -> JsonDict:
    """Normalize raw ids to the subset Trakt accepts."""
    out: JsonDict = {}
    if not ids:
        return out
    imdb = ids.get("imdb")
    if isinstance(imdb, str) and imdb:
        out["imdb"] = imdb
    for key in ("tmdb", "tvdb"):
        value = ids.get(key)
        if value is not None and str(value).isdigit():
            out[key] = int(str(value))
    return out


def usable_ids(ids: JsonDict | None) -> bool:
    return bool(trakt_ids(ids))


def base_id(ids: JsonDict | None) -> str | None:
    """Canonical item key: imdb id or prefixed tmdb:/tvdb: id."""
    if not ids:
        return None
    imdb = ids.get("imdb")
    if isinstance(imdb, str) and imdb:
        return imdb
    tmdb = ids.get("tmdb")
    if tmdb is not None and str(tmdb).isdigit():
        return f"tmdb:{tmdb}"
    tvdb = ids.get("tvdb")
    if tvdb is not None and str(tvdb).isdigit():
        return f"tvdb:{tvdb}"
    return None


def path_id(ids: JsonDict | None) -> str | None:
    """History-lookup path segment, prefixed to avoid tmdb/tvdb collisions."""
    if not ids:
        return None
    imdb = ids.get("imdb")
    if isinstance(imdb, str) and imdb:
        return imdb
    tmdb = ids.get("tmdb")
    if tmdb is not None and str(tmdb).isdigit():
        return f"tmdb:{tmdb}"
    tvdb = ids.get("tvdb")
    if tvdb is not None and str(tvdb).isdigit():
        return f"tvdb:{tvdb}"
    return None


def all_id_forms(ids: JsonDict | None) -> list[str]:
    forms: list[str] = []
    if not ids:
        return forms
    imdb = ids.get("imdb")
    if isinstance(imdb, str) and imdb:
        forms.append(imdb)
    tmdb = ids.get("tmdb")
    if tmdb is not None and str(tmdb).isdigit():
        forms.append(f"tmdb:{tmdb}")
    tvdb = ids.get("tvdb")
    if tvdb is not None and str(tvdb).isdigit():
        forms.append(f"tvdb:{tvdb}")
    return forms


def unix_to_iso(ts: int) -> str:
    return datetime.fromtimestamp(int(ts), tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def iso_to_unix(value: Any) -> int | None:
    """Parse an ISO timestamp; return None for missing/invalid input."""
    if not value or not isinstance(value, str):
        return None
    text = value.strip().replace("Z", "+00:00")
    try:
        return int(datetime.fromisoformat(text).timestamp())
    except ValueError:
        return None


def parse_retry_after(value: Any) -> int | None:
    """Parse Retry-After header values: '30', '30.0', '30s'."""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return max(0, int(value))
    if isinstance(value, str):
        match = RETRY_AFTER_RE.match(value)
        if match:
            try:
                return max(0, int(float(match.group(1))))
            except ValueError:
                return None
    return None


def is_scrobble_job(event: JsonDict) -> bool:
    name = event.get("event")
    if name in SCROBBLE_EVENTS:
        return True
    return bool(name == "stop" and not event.get("played"))


def _as_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str) and value.strip().lstrip("-").isdigit():
        try:
            return int(value.strip())
        except ValueError:
            return None
    return None


def _as_float(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


def _event_time(event: JsonDict) -> int | None:
    at = event.get("at")
    ts = _as_int(at)
    if ts is not None and ts > 0:
        return ts
    return None


class SyncService:
    """Processes queued push events and answers pull queries."""

    def __init__(self, config: Config, store: Store, client: TraktClient) -> None:
        self._config = config
        self._store = store
        self._client = client

    def process_due_jobs(self) -> None:
        for job in self._store.due_jobs():
            self.process_job(job)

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
        if is_scrobble_job(event):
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
        delay = parse_retry_after(getattr(err, "retry_after", None))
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
        if not usable_ids(ids):
            log.info(
                "skipping event %s for viewer %s: ids %s carry no imdb/tmdb/tvdb",
                name,
                viewer,
                sorted(ids),
            )
            return
        if name == "start":
            self._scrobble(viewer, event, "start")
        elif name == "pause":
            self._scrobble(viewer, event, "pause")
        elif name == "stop":
            if event.get("played"):
                self._history_add(viewer, event, [self._single_target(event)])
            else:
                self._scrobble(viewer, event, "stop")
        elif name == "played":
            self._history_add(viewer, event, self._targets(event))
        elif name == "unplayed":
            self._history_remove(viewer, event, self._targets(event))
        elif name == "watchlisted":
            self._watchlist(viewer, event, remove=False)
        elif name == "unwatchlisted":
            self._watchlist(viewer, event, remove=True)
        elif name == "dropped":
            self._hidden(viewer, event, remove=False)
        elif name == "undropped":
            self._hidden(viewer, event, remove=True)
        elif name == "rated":
            self._ratings(viewer, event, remove=False)
        elif name == "unrated":
            self._ratings(viewer, event, remove=True)
        else:
            log.info("ignoring unknown event %s for viewer %s", name, viewer)

    def _single_target(self, event: JsonDict) -> JsonDict:
        return {
            "videoId": event.get("videoId"),
            "season": _as_int(event.get("season")),
            "episode": _as_int(event.get("episode")),
        }

    def _targets(self, event: JsonDict) -> list[JsonDict]:
        scope = event.get("scope") or "movie"
        videos = event.get("videos")
        if scope in ("season", "series") and isinstance(videos, list):
            out: list[JsonDict] = []
            for video in videos:
                if isinstance(video, dict):
                    out.append(
                        {
                            "videoId": video.get("videoId"),
                            "season": _as_int(video.get("season")),
                            "episode": _as_int(video.get("episode")),
                        }
                    )
            if out:
                return out
        return [self._single_target(event)]

    def _scrobble(self, viewer: str, event: JsonDict, action: str) -> None:
        duration = _as_float(event.get("durationMs"))
        position = _as_float(event.get("positionMs"))
        if not duration or duration <= 0 or position is None or position < 0:
            log.info("skipping scrobble/%s for viewer %s: progress unknown", action, viewer)
            return
        progress = round(min(position, duration) / duration * 100, 2)
        ids = trakt_ids(event.get("ids") or {})
        scope = event.get("scope") or "movie"
        if scope == "movie":
            body: JsonDict = {"movie": {"ids": ids}, "progress": progress}
        else:
            season = _as_int(event.get("season"))
            episode = _as_int(event.get("episode"))
            if season is None or episode is None:
                log.info(
                    "skipping scrobble/%s for viewer %s: season/episode unknown", action, viewer
                )
                return
            body = {
                "show": {"ids": ids},
                "episode": {"season": season, "number": episode},
                "progress": progress,
            }
        self._client.call(viewer, "POST", f"/scrobble/{action}", body)

    def _history_add(self, viewer: str, event: JsonDict, targets: list[JsonDict]) -> None:
        ids = event.get("ids") or {}
        tids = trakt_ids(ids if isinstance(ids, dict) else {})
        base = base_id(ids if isinstance(ids, dict) else {})
        pid = path_id(ids if isinstance(ids, dict) else {})
        if base is None or pid is None:
            return
        at = _event_time(event)
        watched_at = unix_to_iso(at) if at is not None else unix_to_iso(now_seconds())
        scope = event.get("scope") or "movie"
        movie_targets = [t for t in targets if scope == "movie"]
        episode_targets = [t for t in targets if scope != "movie"]
        if movie_targets:
            movie_body: JsonDict = {"movies": [{"ids": tids, "watched_at": watched_at}]}
            self._client.call(viewer, "POST", "/sync/history", movie_body)
            self._store.add_ledger(viewer, f"movie:{base}", pid, "movie", None, None, at)
        if episode_targets:
            seasons: dict[Any, list[JsonDict]] = {}
            for target in episode_targets:
                seasons.setdefault(target.get("season"), []).append(
                    {"number": target.get("episode"), "watched_at": watched_at}
                )
            season_entries: list[JsonDict] = [
                {"number": number, "episodes": episodes}
                for number, episodes in sorted(
                    seasons.items(), key=lambda kv: (kv[0] is None, kv[0] or 0)
                )
            ]
            body: JsonDict = {"shows": [{"ids": tids, "seasons": season_entries}]}
            self._client.call(viewer, "POST", "/sync/history", body)
            for target in episode_targets:
                self._store.add_ledger(
                    viewer,
                    f"episode:{base}:{target.get('season')}:{target.get('episode')}",
                    pid,
                    "episode",
                    target.get("season"),
                    target.get("episode"),
                    at,
                )

    def _history_remove(self, viewer: str, event: JsonDict, targets: list[JsonDict]) -> None:
        ids = event.get("ids") or {}
        ids_dict = ids if isinstance(ids, dict) else {}
        base = base_id(ids_dict)
        pid = path_id(ids_dict)
        if base is None or pid is None:
            return
        scope = event.get("scope") or "movie"
        if scope == "movie":
            keys = [f"movie:{base}"]
            if not self._store.ledger_rows(viewer, keys[0]):
                return
            history = self._client.call(viewer, "GET", f"/sync/history/movies/{pid}")
            entries = history or []
            self._remove_matching(viewer, keys, entries, lambda e: keys[0])
            return
        keys = [f"episode:{base}:{t.get('season')}:{t.get('episode')}" for t in targets]
        if not any(self._store.ledger_rows(viewer, key) for key in keys):
            return
        history = self._client.call(viewer, "GET", f"/sync/history/shows/{pid}")
        entries = history or []

        def key_of(entry: JsonDict) -> str:
            episode = entry.get("episode") or {}
            if not isinstance(episode, dict):
                return ""
            return f"episode:{base}:{episode.get('season')}:{episode.get('number')}"

        self._remove_matching(viewer, keys, entries, key_of)

    def _remove_matching(
        self,
        viewer: str,
        keys: list[str],
        entries: Any,
        key_of: Callable[[JsonDict], str],
    ) -> None:
        wanted: dict[str, dict[int, int]] = {}
        for key in keys:
            for row in self._store.ledger_rows(viewer, key):
                watched_at = row["watched_at"]
                # Only exact, known timestamps match. Rows with unknown
                # timestamps (None) never match, so two missing timestamps
                # can never delete the wrong history entry.
                if watched_at is None:
                    continue
                try:
                    stamp = int(watched_at)
                except (TypeError, ValueError):
                    continue
                wanted.setdefault(key, {})[stamp] = int(row["id"])
        if not wanted:
            return
        remove_ids: list[Any] = []
        used_rows: list[int] = []
        if not isinstance(entries, list):
            return
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            key = key_of(entry)
            rows = wanted.get(key)
            if not rows:
                continue
            watched_at = iso_to_unix(entry.get("watched_at"))
            if watched_at is None or watched_at not in rows:
                continue
            entry_id = entry.get("id")
            if entry_id is None:
                continue
            remove_ids.append(entry_id)
            used_rows.append(rows.pop(watched_at))
        if remove_ids:
            self._client.call(viewer, "POST", "/sync/history/remove", {"ids": remove_ids})
            self._store.delete_ledger_rows(used_rows)

    def _watchlist(self, viewer: str, event: JsonDict, remove: bool) -> None:
        ids = trakt_ids(event.get("ids") or {})
        scope = event.get("scope") or "movie"
        key = "movies" if scope == "movie" else "shows"
        path = "/sync/watchlist/remove" if remove else "/sync/watchlist"
        self._client.call(viewer, "POST", path, {key: [{"ids": ids}]})

    def _hidden(self, viewer: str, event: JsonDict, remove: bool) -> None:
        row = self._store.get_viewer(viewer)
        slug = (row or {}).get("slug")
        if not slug:
            # Identity should have been fetched at connect time; re-fetch
            # once instead of deferring forever on a missing slug.
            me = self._client.call(viewer, "GET", "/users/me")
            if isinstance(me, dict):
                slug = ((me.get("ids") or {}) if isinstance(me.get("ids"), dict) else {}).get(
                    "slug"
                )
                username = me.get("username") if isinstance(me.get("username"), str) else None
                if slug:
                    self._store.save_identity(viewer, username, slug)
            if not slug:
                log.warning("dropping hidden-section job for viewer %s: no Trakt slug", viewer)
                return
        ids = trakt_ids(event.get("ids") or {})
        path = f"/users/{slug}/hidden/progress_watched"
        if remove:
            path += "/remove"
        self._client.call(viewer, "POST", path, {"shows": [{"ids": ids}]})

    def _ratings(self, viewer: str, event: JsonDict, remove: bool) -> None:
        ids = trakt_ids(event.get("ids") or {})
        scope = event.get("scope") or "movie"
        path = "/sync/ratings/remove" if remove else "/sync/ratings"
        if scope == "movie":
            entry: JsonDict = {"ids": ids}
            body: JsonDict = {"movies": [entry]}
        elif scope == "series":
            entry = {"ids": ids}
            body = {"shows": [entry]}
        elif scope == "season":
            season = _as_int(event.get("season"))
            if season is None:
                log.info("ignoring rating with missing season for viewer %s", viewer)
                return
            entry = {"ids": ids, "number": season}
            body = {"seasons": [entry]}
        elif scope == "episode":
            season = _as_int(event.get("season"))
            episode = _as_int(event.get("episode"))
            if season is None or episode is None:
                log.info("ignoring rating with missing season/episode for viewer %s", viewer)
                return
            entry = {"ids": ids, "season": season, "number": episode}
            body = {"episodes": [entry]}
        else:
            log.info("ignoring rating with scope %s for viewer %s", scope, viewer)
            return
        if not remove:
            rating = _as_int(event.get("rating"))
            if rating is None or not 1 <= rating <= 10:
                log.info("ignoring rating with invalid value for viewer %s", viewer)
                return
            entry["rating"] = rating
            at = _event_time(event)
            entry["rated_at"] = unix_to_iso(at) if at is not None else unix_to_iso(now_seconds())
        self._client.call(viewer, "POST", path, body)

    def pull_answer(self, viewer: str, since: str | None) -> JsonDict:
        row = self._store.get_viewer(viewer)
        if row is None or not row["access_token"] or row["needs_reconnect"]:
            return self._empty_pull("trakt:none")
        if not self._config.trakt_configured:
            return self._empty_pull("trakt:none")
        try:
            version = self._pull_version(viewer)
        except (TraktError, NeedsReconnect) as err:
            log.warning("pull version failed for viewer %s: %s", viewer, err)
            cache = self._store.get_pull_cache(viewer)
            fallback = cache["version"] if cache else "trakt:unknown"
            answer = self._empty_pull(fallback)
            answer["items"] = self._pull_items(viewer)
            return answer
        items = self._pull_items(viewer)
        if since is not None and since == version:
            answer = self._empty_pull(version)
            answer["items"] = items
            return answer
        cache = self._store.get_pull_cache(viewer)
        if cache and cache["version"] == version:
            blocks = cache["blocks"]
        else:
            blocks = self._pull_blocks(viewer)
            self._store.save_pull_cache(viewer, version, blocks)
        answer = self._empty_pull(version)
        answer["items"] = items
        answer.update(blocks)
        return answer

    @staticmethod
    def _empty_pull(version: str) -> JsonDict:
        return {"version": version, "items": [], "watched": None, "watchlist": [], "ratings": []}

    def _pull_version(self, viewer: str) -> str:
        data = self._client.call(viewer, "GET", "/sync/last_activities") or {}
        if not isinstance(data, dict):
            data = {}
        digest_input = {key: data.get(key) for key in ("movies", "episodes", "shows", "seasons")}
        raw = "trakt|" + json.dumps(digest_input, sort_keys=True)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]

    def _pull_items(self, viewer: str) -> list[JsonDict]:
        try:
            entries = self._client.call(viewer, "GET", "/sync/playback?limit=100") or []
        except (TraktError, NeedsReconnect):
            return []
        items: list[JsonDict] = []
        if not isinstance(entries, list):
            return items
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            item = self._playback_item(entry)
            if item is not None:
                items.append(item)
        return items

    def _playback_item(self, entry: JsonDict) -> JsonDict | None:
        kind = entry.get("type")
        if kind == "movie":
            media = entry.get("movie") or {}
            ids = media.get("ids") or {} if isinstance(media, dict) else {}
            base = base_id(ids if isinstance(ids, dict) else {})
            if base is None:
                return None
            return {
                "type": "movie",
                "metaId": base,
                "videoId": base,
                "progressPercent": entry.get("progress"),
                "at": iso_to_unix(entry.get("paused_at")),
                "played": False,
            }
        if kind == "episode":
            show = entry.get("show") or {}
            episode = entry.get("episode") or {}
            show_ids = show.get("ids") or {} if isinstance(show, dict) else {}
            base = base_id(show_ids if isinstance(show_ids, dict) else {})
            if base is None:
                return None
            season = episode.get("season") if isinstance(episode, dict) else None
            number = episode.get("number") if isinstance(episode, dict) else None
            return {
                "type": "series",
                "metaId": base,
                "videoId": f"{base}:{season}:{number}",
                "season": season,
                "episode": number,
                "progressPercent": entry.get("progress"),
                "at": iso_to_unix(entry.get("paused_at")),
                "played": False,
            }
        return None

    def _pull_blocks(self, viewer: str) -> JsonDict:
        blocks: JsonDict = {}
        watched = self._pull_watched(viewer)
        if watched is not None:
            blocks["watched"] = watched
        watchlist = self._pull_watchlist(viewer)
        if watchlist is not None:
            blocks["watchlist"] = watchlist
        ratings = self._pull_ratings(viewer)
        if ratings is not None:
            blocks["ratings"] = ratings
        return blocks

    def _pull_watched(self, viewer: str) -> JsonDict | None:
        try:
            movies = self._client.call(viewer, "GET", "/sync/watched/movies") or []
            shows = self._client.call(viewer, "GET", "/sync/watched/shows") or []
        except (TraktError, NeedsReconnect):
            return None
        if not isinstance(movies, list):
            movies = []
        if not isinstance(shows, list):
            shows = []
        watched: JsonDict = {"movies": [], "episodes": [], "counts": {}, "nextUp": []}
        for entry in movies:
            if not isinstance(entry, dict):
                continue
            media = entry.get("movie") or {}
            ids = media.get("ids") or {} if isinstance(media, dict) else {}
            base = base_id(ids if isinstance(ids, dict) else {})
            if base is not None:
                watched["movies"].append(base)
        for entry in shows:
            if not isinstance(entry, dict):
                continue
            show = entry.get("show") or {}
            ids = show.get("ids") or {} if isinstance(show, dict) else {}
            ids_dict = ids if isinstance(ids, dict) else {}
            base = base_id(ids_dict)
            if base is None:
                continue
            count = 0
            last: tuple[int, int, int, str] | None = None
            for season in entry.get("seasons") or []:
                if not isinstance(season, dict):
                    continue
                for episode in season.get("episodes") or []:
                    if not isinstance(episode, dict):
                        continue
                    if (episode.get("plays") or 0) < 1:
                        continue
                    count += 1
                    video = f"{base}:{season.get('number')}:{episode.get('number')}"
                    watched["episodes"].append(video)
                    stamp = iso_to_unix(episode.get("last_watched_at")) or 0
                    candidate = (
                        stamp,
                        _as_int(season.get("number")) or 0,
                        _as_int(episode.get("number")) or 0,
                        video,
                    )
                    if last is None or candidate > last:
                        last = candidate
            for form in all_id_forms(ids_dict):
                watched["counts"][form] = {"watched": count, "total": 0}
            if last is not None:
                watched["nextUp"].append(
                    {
                        "type": "series",
                        "metaId": base,
                        "videoId": last[3],
                        "season": last[1],
                        "episode": last[2],
                        "at": last[0] or iso_to_unix(entry.get("last_watched_at")),
                    }
                )
        slug = (self._store.get_viewer(viewer) or {}).get("slug")
        if slug:
            try:
                hidden = (
                    self._client.call(viewer, "GET", f"/users/{slug}/hidden/progress_watched") or []
                )
                dropped: list[str] = []
                if isinstance(hidden, list):
                    for entry in hidden:
                        if not isinstance(entry, dict):
                            continue
                        show = entry.get("show") or {}
                        show_ids = show.get("ids") or {} if isinstance(show, dict) else {}
                        dropped.extend(all_id_forms(show_ids if isinstance(show_ids, dict) else {}))
                watched["dropped"] = dropped
            except (TraktError, NeedsReconnect):
                pass
        return watched

    def _pull_watchlist(self, viewer: str) -> list[JsonDict] | None:
        try:
            movies = self._client.call(viewer, "GET", "/sync/watchlist/movies") or []
            shows = self._client.call(viewer, "GET", "/sync/watchlist/shows") or []
        except (TraktError, NeedsReconnect):
            return None
        out: list[JsonDict] = []
        if isinstance(movies, list):
            for entry in movies:
                if not isinstance(entry, dict):
                    continue
                media = entry.get("movie") or {}
                ids = media.get("ids") or {} if isinstance(media, dict) else {}
                base = base_id(ids if isinstance(ids, dict) else {})
                if base is not None:
                    out.append(
                        {"type": "movie", "metaId": base, "at": iso_to_unix(entry.get("listed_at"))}
                    )
        if isinstance(shows, list):
            for entry in shows:
                if not isinstance(entry, dict):
                    continue
                show = entry.get("show") or {}
                ids = show.get("ids") or {} if isinstance(show, dict) else {}
                base = base_id(ids if isinstance(ids, dict) else {})
                if base is not None:
                    out.append(
                        {
                            "type": "series",
                            "metaId": base,
                            "at": iso_to_unix(entry.get("listed_at")),
                        }
                    )
        return out

    def _pull_ratings(self, viewer: str) -> list[JsonDict] | None:
        try:
            movies = self._client.call(viewer, "GET", "/sync/ratings/movies") or []
            shows = self._client.call(viewer, "GET", "/sync/ratings/shows") or []
            seasons = self._client.call(viewer, "GET", "/sync/ratings/seasons") or []
            episodes = self._client.call(viewer, "GET", "/sync/ratings/episodes") or []
        except (TraktError, NeedsReconnect):
            return None
        out: list[JsonDict] = []
        if isinstance(movies, list):
            for entry in movies:
                if not isinstance(entry, dict):
                    continue
                media = entry.get("movie") or {}
                ids = media.get("ids") or {} if isinstance(media, dict) else {}
                base = base_id(ids if isinstance(ids, dict) else {})
                if base is not None:
                    out.append(
                        {
                            "type": "movie",
                            "metaId": base,
                            "rating": entry.get("rating"),
                            "at": iso_to_unix(entry.get("rated_at")),
                        }
                    )
        if isinstance(shows, list):
            for entry in shows:
                if not isinstance(entry, dict):
                    continue
                show = entry.get("show") or {}
                ids = show.get("ids") or {} if isinstance(show, dict) else {}
                base = base_id(ids if isinstance(ids, dict) else {})
                if base is not None:
                    out.append(
                        {
                            "type": "series",
                            "metaId": base,
                            "rating": entry.get("rating"),
                            "at": iso_to_unix(entry.get("rated_at")),
                        }
                    )
        if isinstance(seasons, list):
            for entry in seasons:
                if not isinstance(entry, dict):
                    continue
                show = entry.get("show") or {}
                ids = show.get("ids") or {} if isinstance(show, dict) else {}
                base = base_id(ids if isinstance(ids, dict) else {})
                season = entry.get("season") or {}
                number = season.get("number") if isinstance(season, dict) else None
                if base is not None:
                    out.append(
                        {
                            "type": "series",
                            "metaId": base,
                            "season": number,
                            "rating": entry.get("rating"),
                            "at": iso_to_unix(entry.get("rated_at")),
                        }
                    )
        if isinstance(episodes, list):
            for entry in episodes:
                if not isinstance(entry, dict):
                    continue
                show = entry.get("show") or {}
                ids = show.get("ids") or {} if isinstance(show, dict) else {}
                base = base_id(ids if isinstance(ids, dict) else {})
                episode = entry.get("episode") or {}
                season_no = episode.get("season") if isinstance(episode, dict) else None
                ep_no = episode.get("number") if isinstance(episode, dict) else None
                if base is not None:
                    out.append(
                        {
                            "type": "series",
                            "metaId": base,
                            "videoId": f"{base}:{season_no}:{ep_no}",
                            "rating": entry.get("rating"),
                            "at": iso_to_unix(entry.get("rated_at")),
                        }
                    )
        return out
