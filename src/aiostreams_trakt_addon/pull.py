"""Pull assembly: builds the watch_state pull answer from Trakt reads."""

from __future__ import annotations

import hashlib
import json
import logging
from typing import Any

from . import mapping
from .config import Config
from .store import Store
from .trakt import NeedsReconnect, TraktClient, TraktError

log = logging.getLogger("aiostreams_trakt_addon")

JsonDict = dict[str, Any]


class PullService:
    def __init__(self, config: Config, store: Store, client: TraktClient) -> None:
        self._config = config
        self._store = store
        self._client = client

    def pull_answer(self, viewer: str, since: str | None) -> JsonDict:
        row = self._store.get_viewer(viewer)
        if row is None or not row["access_token"] or row["needs_reconnect"]:
            return {"version": "trakt:none", "items": []}
        if not self._config.trakt_configured:
            return {"version": "trakt:none", "items": []}
        try:
            version = self._pull_version(viewer)
        except (TraktError, NeedsReconnect) as err:
            log.warning("pull version failed for viewer %s: %s", viewer, err)
            cache = self._store.get_pull_cache(viewer)
            fallback = cache["version"] if cache else "trakt:unknown"
            return {"version": fallback, "items": self._pull_items(viewer)}
        items = self._pull_items(viewer)
        if since is not None and since == version:
            return {"version": version, "items": items}
        cache = self._store.get_pull_cache(viewer)
        if cache and cache["version"] == version:
            blocks = cache["blocks"]
        else:
            blocks = self._pull_blocks(viewer)
            if all(key in blocks for key in ("watched", "watchlist", "ratings")):
                self._store.save_pull_cache(viewer, version, blocks)
        answer: JsonDict = {"version": version, "items": items}
        answer.update(blocks)
        return answer

    def _pull_version(self, viewer: str) -> str:
        data = self._client.call(viewer, "GET", "/sync/last_activities") or {}
        if not isinstance(data, dict):
            data = {}
        raw = "trakt|" + json.dumps(data, sort_keys=True)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]

    def _pull_items(self, viewer: str) -> list[JsonDict]:
        try:
            entries = self._client.get_all(viewer, "/sync/playback")
        except (TraktError, NeedsReconnect):
            return []
        items: list[JsonDict] = []
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            item = self._playback_item(entry)
            if item is not None:
                items.append(item)
        items.sort(key=lambda item: item["at"] or 0, reverse=True)
        return items

    def _playback_item(self, entry: JsonDict) -> JsonDict | None:
        kind = entry.get("type")
        if kind == "movie":
            base = mapping.base_id(mapping.media_ids(entry, "movie"))
            if base is None:
                return None
            return {
                "type": "movie",
                "metaId": base,
                "videoId": base,
                "progressPercent": entry.get("progress"),
                "at": mapping.iso_to_unix(entry.get("paused_at")),
                "played": False,
            }
        if kind == "episode":
            base = mapping.base_id(mapping.media_ids(entry, "show"))
            if base is None:
                return None
            episode = entry.get("episode")
            season = episode.get("season") if isinstance(episode, dict) else None
            number = episode.get("number") if isinstance(episode, dict) else None
            if not isinstance(season, int) or not isinstance(number, int):
                return None
            return {
                "type": "series",
                "metaId": base,
                "videoId": f"{base}:{season}:{number}",
                "season": season,
                "episode": number,
                "progressPercent": entry.get("progress"),
                "at": mapping.iso_to_unix(entry.get("paused_at")),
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
            hidden = self._client.get_all(viewer, "/users/hidden/dropped")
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
            base = mapping.base_id(mapping.media_ids(entry, "movie"))
            if base is not None:
                watched["movies"].append(base)
        for entry in shows:
            if not isinstance(entry, dict):
                continue
            ids_dict = mapping.media_ids(entry, "show")
            base = mapping.base_id(ids_dict)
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
                    stamp = mapping.iso_to_unix(episode.get("last_watched_at")) or 0
                    candidate = (
                        stamp,
                        mapping.as_int(season.get("number")) or 0,
                        mapping.as_int(episode.get("number")) or 0,
                        video,
                    )
                    if last is None or candidate > last:
                        last = candidate
            for form in mapping.all_id_forms(ids_dict):
                watched["counts"][form] = {"watched": count, "total": 0}
            if last is not None:
                watched["nextUp"].append(
                    {
                        "type": "series",
                        "metaId": base,
                        "videoId": last[3],
                        "season": last[1],
                        "episode": last[2],
                        "at": last[0] or mapping.iso_to_unix(entry.get("last_watched_at")),
                    }
                )
        dropped: list[str] = []
        for entry in hidden:
            if not isinstance(entry, dict):
                continue
            dropped.extend(mapping.all_id_forms(mapping.media_ids(entry, "show")))
        watched["dropped"] = dropped
        return watched

    def _pull_watchlist(self, viewer: str) -> list[JsonDict] | None:
        try:
            movies = self._client.get_all(viewer, "/sync/watchlist/movies/rank/asc")
            shows = self._client.get_all(viewer, "/sync/watchlist/shows/rank/asc")
        except (TraktError, NeedsReconnect):
            return None
        out: list[JsonDict] = []
        for entry in movies:
            if not isinstance(entry, dict):
                continue
            base = mapping.base_id(mapping.media_ids(entry, "movie"))
            if base is not None:
                out.append(
                    {
                        "type": "movie",
                        "metaId": base,
                        "at": mapping.iso_to_unix(entry.get("listed_at")),
                    }
                )
        for entry in shows:
            if not isinstance(entry, dict):
                continue
            base = mapping.base_id(mapping.media_ids(entry, "show"))
            if base is not None:
                out.append(
                    {
                        "type": "series",
                        "metaId": base,
                        "at": mapping.iso_to_unix(entry.get("listed_at")),
                    }
                )
        return out

    def _pull_ratings(self, viewer: str) -> list[JsonDict] | None:
        row = self._store.get_viewer(viewer)
        username = row["username"] if row else None
        if not username:
            try:
                username, slug = self._client.identity(viewer)
            except (TraktError, NeedsReconnect):
                return None
            if username:
                self._store.save_identity(viewer, username, slug)
        if not username:
            return None
        try:
            movies = self._client.get_all(viewer, f"/users/{username}/ratings/movies")
            shows = self._client.get_all(viewer, f"/users/{username}/ratings/shows")
            episodes = self._client.get_all(viewer, f"/users/{username}/ratings/episodes")
            seasons: list[Any] = []
            for rating in range(1, 11):
                seasons.extend(self._client.get_all(viewer, f"/sync/ratings/seasons/{rating}"))
        except (TraktError, NeedsReconnect):
            return None
        out: list[JsonDict] = []
        for entry in movies:
            if not isinstance(entry, dict):
                continue
            base = mapping.base_id(mapping.media_ids(entry, "movie"))
            if base is not None:
                out.append(
                    {
                        "type": "movie",
                        "metaId": base,
                        "rating": entry.get("rating"),
                        "at": mapping.iso_to_unix(entry.get("rated_at")),
                    }
                )
        for entry in shows:
            if not isinstance(entry, dict):
                continue
            base = mapping.base_id(mapping.media_ids(entry, "show"))
            if base is not None:
                out.append(
                    {
                        "type": "series",
                        "metaId": base,
                        "rating": entry.get("rating"),
                        "at": mapping.iso_to_unix(entry.get("rated_at")),
                    }
                )
        for entry in seasons:
            if not isinstance(entry, dict):
                continue
            base = mapping.base_id(mapping.media_ids(entry, "show"))
            season = entry.get("season")
            number = season.get("number") if isinstance(season, dict) else None
            if base is not None and number is not None:
                out.append(
                    {
                        "type": "series",
                        "metaId": base,
                        "season": number,
                        "rating": entry.get("rating"),
                        "at": mapping.iso_to_unix(entry.get("rated_at")),
                    }
                )
        for entry in episodes:
            if not isinstance(entry, dict):
                continue
            base = mapping.base_id(mapping.media_ids(entry, "show"))
            episode = entry.get("episode")
            season_no = episode.get("season") if isinstance(episode, dict) else None
            ep_no = episode.get("number") if isinstance(episode, dict) else None
            if base is not None and season_no is not None and ep_no is not None:
                out.append(
                    {
                        "type": "series",
                        "metaId": base,
                        "videoId": f"{base}:{season_no}:{ep_no}",
                        "rating": entry.get("rating"),
                        "at": mapping.iso_to_unix(entry.get("rated_at")),
                    }
                )
        return out
