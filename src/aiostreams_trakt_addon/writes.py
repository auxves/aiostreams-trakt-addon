"""Trakt write mapping: turns typed push events into Trakt writes and ledger rows."""

from __future__ import annotations

import logging
import math
from collections.abc import Sequence

from . import mapping
from .events import Event, Target
from .mapping import JsonDict
from .store import LedgerRow, Store, now_seconds
from .trakt import TraktClient

log = logging.getLogger("aiostreams_trakt_addon")

DUPLICATE_PLAY_WINDOW_SECONDS = 86400


class TraktWrites:
    def __init__(self, store: Store, client: TraktClient) -> None:
        self._store = store
        self._client = client

    def _recently_played(self, viewer: str, item_key: str, at: int) -> bool:
        for row in self._store.ledger_rows(viewer, item_key):
            if (
                row.watched_at is not None
                and at - DUPLICATE_PLAY_WINDOW_SECONDS < row.watched_at <= at
            ):
                return True
        return False

    def scrobble(self, viewer: str, event: Event, action: str) -> None:
        duration = event.duration_ms
        position = event.position_ms
        if not duration or duration <= 0 or position is None or position < 0:
            log.info("skipping scrobble/%s for viewer %s: progress unknown", action, viewer)
            return
        progress = round(max(1, min(position, duration) / duration * 100), 2)
        if action == "pause" and progress >= 80:
            log.info("skipping scrobble/%s for viewer %s: progress at or above 80", action, viewer)
            return
        if action == "start" and progress >= 100:
            log.info("skipping scrobble/%s for viewer %s: progress at 100", action, viewer)
            return
        ids = event.ids.trakt
        if event.scope == "movie":
            body: JsonDict = {"movie": {"ids": ids}, "progress": progress}
        else:
            if event.season is None or event.episode is None:
                log.info(
                    "skipping scrobble/%s for viewer %s: season/episode unknown", action, viewer
                )
                return
            body = {
                "show": {"ids": ids},
                "episode": {"season": event.season, "number": event.episode},
                "progress": progress,
            }
        self._client.call(viewer, "POST", f"/scrobble/{action}", body)

    def history_add(self, viewer: str, event: Event, targets: Sequence[Target]) -> None:
        base = event.ids.base
        if base is None:
            return
        at = event.at if event.at is not None else now_seconds()
        watched_at = mapping.unix_to_iso(at)
        row = self._store.get_viewer(viewer)
        slug = row.slug if row else None
        if event.scope == "movie":
            item_key = f"movie:{base}"
            if self._recently_played(viewer, item_key, at):
                log.info("skipping duplicate play for %s: already played within 24h", item_key)
                return
            body: JsonDict = {"movies": [{"ids": event.ids.trakt, "watched_at": watched_at}]}
            self._client.call(viewer, "POST", "/sync/history", body)
            self._store.add_ledger(viewer, item_key, base, "movie", None, None, at, slug=slug)
            return
        seasons: dict[int, list[JsonDict]] = {}
        written: list[Target] = []
        for target in targets:
            season = target.season
            episode = target.episode
            if season is None or episode is None:
                log.info("skipping history write for unnumbered video %s", target.video_id)
                continue
            item_key = f"episode:{base}:{season}:{episode}"
            if self._recently_played(viewer, item_key, at):
                log.info("skipping duplicate play for %s: already played within 24h", item_key)
                continue
            seasons.setdefault(season, []).append({"number": episode, "watched_at": watched_at})
            written.append(target)
        if not written:
            return
        season_entries = [
            {"number": number, "episodes": episodes}
            for number, episodes in sorted(seasons.items())
        ]
        body = {"shows": [{"ids": event.ids.trakt, "seasons": season_entries}]}
        self._client.call(viewer, "POST", "/sync/history", body)
        for target in written:
            self._store.add_ledger(
                viewer,
                f"episode:{base}:{target.season}:{target.episode}",
                base,
                "episode",
                target.season,
                target.episode,
                at,
                slug=slug,
            )

    def history_remove(self, viewer: str, event: Event, targets: Sequence[Target]) -> None:
        base = event.ids.base
        if base is None:
            return
        if event.scope == "movie":
            rows = self._store.ledger_rows(viewer, f"movie:{base}")
            stamps = [(r.id, r.watched_at) for r in rows if r.watched_at is not None]
            if not stamps:
                return
            body: JsonDict = {
                "movies": [
                    {"ids": event.ids.trakt, "watched_at": mapping.unix_to_iso(ts)}
                    for _row_id, ts in stamps
                ]
            }
            self._client.call(viewer, "POST", "/sync/history/remove", body)
            self._store.delete_ledger_rows([row_id for row_id, _ts in stamps])
            return
        keys = [f"episode:{base}:{t.season}:{t.episode}" for t in targets]
        rows_by_key: dict[str, list[LedgerRow]] = {}
        for key in keys:
            rows = self._store.ledger_rows(viewer, key)
            if rows:
                rows_by_key[key] = rows
        if not rows_by_key:
            return
        seasons: dict[int, dict[int, list[int]]] = {}
        used_rows: list[int] = []
        for target in targets:
            key = f"episode:{base}:{target.season}:{target.episode}"
            season = target.season
            episode = target.episode
            if season is None or episode is None:
                continue
            for row in rows_by_key.get(key, []):
                if row.watched_at is None:
                    continue
                seasons.setdefault(season, {}).setdefault(episode, []).append(row.watched_at)
                used_rows.append(row.id)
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
        body = {"shows": [{"ids": event.ids.trakt, "seasons": season_entries}]}
        self._client.call(viewer, "POST", "/sync/history/remove", body)
        self._store.delete_ledger_rows(used_rows)

    def watchlist(self, viewer: str, event: Event, remove: bool) -> None:
        ids = event.ids.trakt
        key = "movies" if event.scope == "movie" else "shows"
        path = "/sync/watchlist/remove" if remove else "/sync/watchlist"
        self._client.call(viewer, "POST", path, {key: [{"ids": ids}]})

    def dropped(self, viewer: str, event: Event, remove: bool) -> None:
        ids = event.ids.trakt
        path = "/users/hidden/dropped/remove" if remove else "/users/hidden/dropped"
        self._client.call(viewer, "POST", path, {"shows": [{"ids": ids}]})

    def ratings(self, viewer: str, event: Event, remove: bool) -> None:
        ids = event.ids.trakt
        scope = event.scope
        path = "/sync/ratings/remove" if remove else "/sync/ratings"
        extra: JsonDict = {}
        if not remove:
            raw = event.rating
            if raw is None or not 0 < raw <= 10:
                log.info("ignoring rating with invalid value for viewer %s", viewer)
                return
            rating = min(10, max(1, math.floor(raw + 0.5)))
            at = event.at if event.at is not None else now_seconds()
            extra = {"rating": rating, "rated_at": mapping.unix_to_iso(at)}
        if scope == "movie":
            body: JsonDict = {"movies": [{"ids": ids, **extra}]}
        elif scope == "series":
            body = {"shows": [{"ids": ids, **extra}]}
        elif scope == "season":
            season = event.season
            if season is None:
                log.info("ignoring rating with missing season for viewer %s", viewer)
                return
            body = {"shows": [{"ids": ids, "seasons": [{"number": season, **extra}]}]}
        elif scope == "episode":
            season = event.season
            episode = event.episode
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
