"""Trakt write mapping: turns push events into Trakt writes and ledger rows."""

from __future__ import annotations

import logging
import math
from typing import Any

from . import mapping
from .store import RowDict, Store, now_seconds
from .trakt import TraktClient

log = logging.getLogger("aiostreams_trakt_addon")

JsonDict = dict[str, Any]


class TraktWrites:
    def __init__(self, store: Store, client: TraktClient) -> None:
        self._store = store
        self._client = client

    def scrobble(self, viewer: str, event: JsonDict, action: str) -> None:
        duration = mapping.as_float(event.get("durationMs"))
        position = mapping.as_float(event.get("positionMs"))
        if not duration or duration <= 0 or position is None or position < 0:
            log.info("skipping scrobble/%s for viewer %s: progress unknown", action, viewer)
            return
        progress = round(min(position, duration) / duration * 100, 2)
        ids = mapping.trakt_ids(event.get("ids") or {})
        scope = event.get("scope") or "movie"
        if scope == "movie":
            body: JsonDict = {"movie": {"ids": ids}, "progress": progress}
        else:
            season = mapping.as_int(event.get("season"))
            episode = mapping.as_int(event.get("episode"))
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

    def history_add(self, viewer: str, event: JsonDict, targets: list[JsonDict]) -> None:
        ids = event.get("ids") or {}
        ids_dict = ids if isinstance(ids, dict) else {}
        tids = mapping.trakt_ids(ids_dict)
        base = mapping.base_id(ids_dict)
        if base is None:
            return
        at = mapping.event_time(event)
        if at is None:
            at = now_seconds()
        watched_at = mapping.unix_to_iso(at)
        scope = event.get("scope") or "movie"
        if scope == "movie":
            body: JsonDict = {"movies": [{"ids": tids, "watched_at": watched_at}]}
            self._client.call(viewer, "POST", "/sync/history", body)
            self._store.add_ledger(viewer, f"movie:{base}", base, "movie", None, None, at)
            return
        seasons: dict[int, list[JsonDict]] = {}
        written: list[JsonDict] = []
        for target in targets:
            season = target.get("season")
            episode = target.get("episode")
            if not isinstance(season, int) or not isinstance(episode, int):
                log.info("skipping history write for unnumbered video %s", target.get("videoId"))
                continue
            seasons.setdefault(season, []).append({"number": episode, "watched_at": watched_at})
            written.append(target)
        if not written:
            return
        season_entries = [
            {"number": number, "episodes": episodes}
            for number, episodes in sorted(seasons.items())
        ]
        body = {"shows": [{"ids": tids, "seasons": season_entries}]}
        self._client.call(viewer, "POST", "/sync/history", body)
        for target in written:
            self._store.add_ledger(
                viewer,
                f"episode:{base}:{target.get('season')}:{target.get('episode')}",
                base,
                "episode",
                target.get("season"),
                target.get("episode"),
                at,
            )

    def history_remove(self, viewer: str, event: JsonDict, targets: list[JsonDict]) -> None:
        ids = event.get("ids") or {}
        ids_dict = ids if isinstance(ids, dict) else {}
        tids = mapping.trakt_ids(ids_dict)
        base = mapping.base_id(ids_dict)
        if base is None:
            return
        scope = event.get("scope") or "movie"
        if scope == "movie":
            rows = self._store.ledger_rows(viewer, f"movie:{base}")
            stamped = [r for r in rows if r["watched_at"] is not None]
            if not stamped:
                return
            body: JsonDict = {
                "movies": [
                    {"ids": tids, "watched_at": mapping.unix_to_iso(int(r["watched_at"]))}
                    for r in stamped
                ]
            }
            self._client.call(viewer, "POST", "/sync/history/remove", body)
            self._store.delete_ledger_rows([int(r["id"]) for r in stamped])
            return
        keys = [f"episode:{base}:{t.get('season')}:{t.get('episode')}" for t in targets]
        rows_by_key: dict[str, list[RowDict]] = {}
        for key in keys:
            rows = self._store.ledger_rows(viewer, key)
            if rows:
                rows_by_key[key] = rows
        if not rows_by_key:
            return
        seasons: dict[int, dict[int, list[int]]] = {}
        used_rows: list[int] = []
        for target in targets:
            key = f"episode:{base}:{target.get('season')}:{target.get('episode')}"
            season = target.get("season")
            episode = target.get("episode")
            if not isinstance(season, int) or not isinstance(episode, int):
                continue
            for row in rows_by_key.get(key, []):
                if row["watched_at"] is None:
                    continue
                seasons.setdefault(season, {}).setdefault(episode, []).append(
                    int(row["watched_at"])
                )
                used_rows.append(int(row["id"]))
        if not used_rows:
            return
        season_entries: list[JsonDict] = []
        for number in sorted(seasons):
            episodes = [
                {"number": ep, "watched_at": mapping.unix_to_iso(ts)}
                for ep in sorted(seasons[number])
                for ts in seasons[number][ep]
            ]
            season_entries.append({"number": number, "episodes": episodes})
        body = {"shows": [{"ids": tids, "seasons": season_entries}]}
        self._client.call(viewer, "POST", "/sync/history/remove", body)
        self._store.delete_ledger_rows(used_rows)

    def watchlist(self, viewer: str, event: JsonDict, remove: bool) -> None:
        ids = mapping.trakt_ids(event.get("ids") or {})
        scope = event.get("scope") or "movie"
        key = "movies" if scope == "movie" else "shows"
        path = "/sync/watchlist/remove" if remove else "/sync/watchlist"
        self._client.call(viewer, "POST", path, {key: [{"ids": ids}]})

    def dropped(self, viewer: str, event: JsonDict, remove: bool) -> None:
        ids = mapping.trakt_ids(event.get("ids") or {})
        path = "/users/hidden/dropped/remove" if remove else "/users/hidden/dropped"
        self._client.call(viewer, "POST", path, {"shows": [{"ids": ids}]})

    def ratings(self, viewer: str, event: JsonDict, remove: bool) -> None:
        ids = mapping.trakt_ids(event.get("ids") or {})
        scope = event.get("scope") or "movie"
        path = "/sync/ratings/remove" if remove else "/sync/ratings"
        extra: JsonDict = {}
        if not remove:
            raw = mapping.as_float(event.get("rating"))
            if raw is None or not 0 < raw <= 10:
                log.info("ignoring rating with invalid value for viewer %s", viewer)
                return
            rating = min(10, max(1, math.floor(raw + 0.5)))
            at = mapping.event_time(event)
            extra = {
                "rating": rating,
                "rated_at": mapping.unix_to_iso(at)
                if at is not None
                else mapping.unix_to_iso(now_seconds()),
            }
        if scope == "movie":
            body: JsonDict = {"movies": [{"ids": ids, **extra}]}
        elif scope == "series":
            body = {"shows": [{"ids": ids, **extra}]}
        elif scope == "season":
            season = mapping.as_int(event.get("season"))
            if season is None:
                log.info("ignoring rating with missing season for viewer %s", viewer)
                return
            body = {"shows": [{"ids": ids, "seasons": [{"number": season, **extra}]}]}
        elif scope == "episode":
            season = mapping.as_int(event.get("season"))
            episode = mapping.as_int(event.get("episode"))
            if season is None or episode is None:
                log.info("ignoring rating with missing season/episode for viewer %s", viewer)
                return
            body = {
                "shows": [
                    {
                        "ids": ids,
                        "seasons": [
                            {"number": season, "episodes": [{"number": episode, **extra}]}
                        ],
                    }
                ]
            }
        else:
            log.info("ignoring rating with scope %s for viewer %s", scope, viewer)
            return
        self._client.call(viewer, "POST", path, body)
