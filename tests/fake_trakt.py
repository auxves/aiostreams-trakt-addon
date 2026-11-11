"""Strict, stateful Trakt API simulator built from the official OpenAPI spec.

Route table: only verb+path combinations present in the spec resolve.
Anything else returns 404 and is recorded in ``not_found`` so the suite can
assert the addon never called a nonexistent endpoint. List endpoints
paginate with a default limit of 10 when the caller passes no limit.
"""

from __future__ import annotations

import json
import re
import threading
import time
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any
from urllib.parse import parse_qs, urlparse

JsonDict = dict[str, Any]

HIDDEN_SECTIONS = {
    "calendar",
    "progress_watched",
    "progress_collected",
    "recommendations",
    "comments",
    "dropped",
}

DEFAULT_LIMIT = 10


def _iso(ts: int) -> str:
    return datetime.fromtimestamp(int(ts), tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _unix(value: Any) -> int:
    if isinstance(value, str):
        try:
            return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp())
        except ValueError:
            return 0
    return 0


def ids_key(ids: JsonDict | None) -> str:
    if not ids:
        return ""
    for key in ("imdb", "trakt", "tmdb", "tvdb", "slug"):
        value = ids.get(key)
        if value is not None:
            return f"{key}:{value}"
    return ""


class FakeTrakt:
    def __init__(self) -> None:
        self.calls: list[JsonDict] = []
        self.not_found: list[JsonDict] = []
        self.fail_paths: set[str] = set()
        self.device_approved = False
        self.refresh_fails = False
        self.username = "arno"
        self.slug = "arno"
        self.history: list[JsonDict] = []
        self.watchlist: list[JsonDict] = []
        self.ratings: dict[tuple[Any, ...], JsonDict] = {}
        self.hidden: dict[str, list[JsonDict]] = {section: [] for section in HIDDEN_SECTIONS}
        self.playback: list[JsonDict] = []
        self.scrobbles: list[JsonDict] = []
        self.activities: JsonDict = {
            "all": "2026-09-01T00:00:00.000Z",
            "movies": {"watched_at": "2026-09-01T00:00:00.000Z"},
            "episodes": {"watched_at": "2026-09-01T00:00:00.000Z"},
            "shows": {"watched_at": "2026-09-01T00:00:00.000Z"},
            "seasons": {},
            "watchlist": {"updated_at": "2026-09-01T00:00:00.000Z"},
        }
        self._entry_id = 0
        self._token_counter = 1
        self._activity_ms = 0
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt: str, *args: Any) -> None:
                pass

            def _reply(self, status: int, payload: Any, headers: JsonDict | None = None) -> None:
                body = json.dumps(payload).encode() if payload is not None else b""
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                for key, value in (headers or {}).items():
                    self.send_header(key, str(value))
                self.end_headers()
                if body:
                    self.wfile.write(body)

            def _dispatch(self, method: str) -> None:
                parsed = urlparse(self.path)
                path = parsed.path
                query = parse_qs(parsed.query)
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length else b""
                body = json.loads(raw.decode()) if raw else None
                outer.calls.append(
                    {
                        "method": method,
                        "path": path,
                        "query": query,
                        "body": body,
                        "auth": self.headers.get("Authorization"),
                    }
                )
                if path in outer.fail_paths:
                    self._reply(500, {"error": "boom"})
                    return
                status, payload, headers = outer.handle(method, path, query, body)
                if status == 404:
                    outer.not_found.append({"method": method, "path": path})
                self._reply(status, payload, headers)

            def do_GET(self) -> None:
                self._dispatch("GET")

            def do_POST(self) -> None:
                self._dispatch("POST")

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def base(self) -> str:
        return f"http://127.0.0.1:{self.port}"

    def stop(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def calls_to(self, method: str, path: str) -> list[JsonDict]:
        return [c for c in self.calls if c["method"] == method and c["path"] == path]

    def _now_iso(self) -> str:
        return _iso(int(time.time()))

    def _activity_iso(self) -> str:
        self._activity_ms = max(int(time.time() * 1000), self._activity_ms + 1)
        seconds, ms = divmod(self._activity_ms, 1000)
        base = datetime.fromtimestamp(seconds, tz=UTC).strftime("%Y-%m-%dT%H:%M:%S")
        return f"{base}.{ms:03d}Z"

    def _touch(self, *fields: str) -> None:
        now = self._activity_iso()
        self.activities["all"] = now
        for field in fields:
            section, _, key = field.partition(".")
            bucket = self.activities.setdefault(section, {})
            if isinstance(bucket, dict):
                bucket[key] = now

    def _paginate(
        self, entries: list[JsonDict], query: JsonDict
    ) -> tuple[int, list[JsonDict], JsonDict]:
        limit = int(query.get("limit", [DEFAULT_LIMIT])[0])
        page = int(query.get("page", [1])[0])
        total = len(entries)
        page_count = max(1, -(-total // limit)) if limit > 0 else 1
        start = (page - 1) * limit
        headers = {
            "X-Pagination-Page": page,
            "X-Pagination-Limit": limit,
            "X-Pagination-Page-Count": page_count,
            "X-Pagination-Item-Count": total,
        }
        return 200, entries[start : start + limit], headers

    def seed_history_movie(self, ids: JsonDict, watched_at: int) -> JsonDict:
        self._entry_id += 1
        entry = {
            "entry_id": self._entry_id,
            "kind": "movie",
            "ids": dict(ids),
            "season": None,
            "episode": None,
            "watched_at": int(watched_at),
        }
        self.history.append(entry)
        return entry

    def seed_history_episode(
        self, show_ids: JsonDict, season: int, episode: int, watched_at: int
    ) -> JsonDict:
        self._entry_id += 1
        entry = {
            "entry_id": self._entry_id,
            "kind": "episode",
            "ids": dict(show_ids),
            "season": season,
            "episode": episode,
            "watched_at": int(watched_at),
        }
        self.history.append(entry)
        return entry

    def seed_watchlist(self, kind: str, ids: JsonDict, listed_at: int) -> None:
        self.watchlist.append({"kind": kind, "ids": dict(ids), "listed_at": int(listed_at)})

    def seed_rating(
        self,
        kind: str,
        ids: JsonDict,
        rating: int,
        rated_at: int,
        season: int | None = None,
        episode: int | None = None,
    ) -> None:
        key = (kind, ids_key(ids), season, episode)
        self.ratings[key] = {
            "kind": kind,
            "ids": dict(ids),
            "season": season,
            "episode": episode,
            "rating": rating,
            "rated_at": int(rated_at),
        }

    def seed_hidden(self, section: str, ids: JsonDict, hidden_at: int) -> None:
        self.hidden[section].append({"ids": dict(ids), "hidden_at": int(hidden_at)})

    def handle(
        self, method: str, path: str, query: JsonDict, body: Any
    ) -> tuple[int, Any, JsonDict | None]:
        if method == "POST" and path == "/oauth/device/code":
            return 200, {
                "device_code": "dc-1",
                "user_code": "UC-123",
                "verification_url": "https://trakt.tv/activate",
                "interval": 0,
                "expires_in": 600,
            }, None
        if method == "POST" and path == "/oauth/device/token":
            if not self.device_approved:
                return 400, {"error": "authorization_pending"}, None
            return 200, {
                "access_token": "at1",
                "refresh_token": "rt1",
                "expires_in": 7776000,
                "created_at": int(time.time()),
            }, None
        if method == "POST" and path == "/oauth/token":
            if self.refresh_fails:
                return 400, {"error": "invalid_grant"}, None
            self._token_counter += 1
            n = self._token_counter
            return 200, {
                "access_token": f"at{n}",
                "refresh_token": f"rt{n}",
                "expires_in": 7776000,
                "created_at": int(time.time()),
            }, None
        if method == "GET" and path == "/users/settings":
            return 200, {
                "user": {
                    "username": self.username,
                    "name": "Arno",
                    "ids": {"slug": self.slug, "uuid": "u-1"},
                },
                "permissions": {},
                "account": {},
            }, None
        match = re.fullmatch(r"/scrobble/(start|pause|stop)", path)
        if method == "POST" and match:
            self.scrobbles.append({"action": match.group(1), "body": body})
            return 200, {"action": match.group(1)}, None
        if method == "POST" and path == "/sync/history":
            self._history_add(body or {})
            return 200, {"added": {}}, None
        if method == "POST" and path == "/sync/history/remove":
            deleted = self._history_remove(body or {})
            return 200, {"deleted": deleted}, None
        match = re.fullmatch(r"/sync/history/(movies|shows|seasons|episodes)/(.+)", path)
        if method == "GET" and match:
            return self._history_get(match.group(1), match.group(2), query)
        if method == "POST" and path == "/sync/watchlist":
            self._watchlist_apply(body or {}, remove=False)
            return 200, {}, None
        if method == "POST" and path == "/sync/watchlist/remove":
            self._watchlist_apply(body or {}, remove=True)
            return 200, {}, None
        match = re.fullmatch(r"/sync/watchlist/(movies|shows)/([^/]+)/([^/]+)", path)
        if method == "GET" and match:
            kind = "movie" if match.group(1) == "movies" else "show"
            entries = [
                {
                    "listed_at": _iso(e["listed_at"]),
                    "rank": i + 1,
                    "id": i + 1,
                    "type": kind,
                    kind: {"ids": e["ids"]},
                }
                for i, e in enumerate(x for x in self.watchlist if x["kind"] == kind)
            ]
            return self._paginate(entries, query)
        if method == "POST" and path == "/sync/ratings":
            self._ratings_apply(body or {}, remove=False)
            return 200, {}, None
        if method == "POST" and path == "/sync/ratings/remove":
            self._ratings_apply(body or {}, remove=True)
            return 200, {}, None
        match = re.fullmatch(r"/sync/ratings/(movies|shows|seasons|episodes)/(\d+)", path)
        if method == "GET" and match:
            return self._ratings_get(match.group(1), int(match.group(2)), query)
        match = re.fullmatch(r"/users/[^/]+/ratings/(movies|shows|episodes)", path)
        if method == "GET" and match:
            return self._ratings_get(match.group(1), None, query)
        if method == "GET" and path in ("/sync/watched/movies", "/sync/watched/shows"):
            return 200, self._watched(path.rsplit("/", 1)[1]), None
        if method == "GET" and path == "/sync/playback":
            return self._paginate(list(self.playback), query)
        if method == "GET" and path == "/sync/last_activities":
            return 200, self.activities, None
        match = re.fullmatch(r"/users/hidden/([^/]+)", path)
        if method == "POST" and match and match.group(1) in HIDDEN_SECTIONS:
            self._hidden_apply(match.group(1), body or {}, remove=False)
            return 200, {}, None
        match = re.fullmatch(r"/users/hidden/([^/]+)/remove", path)
        if method == "POST" and match and match.group(1) in HIDDEN_SECTIONS:
            self._hidden_apply(match.group(1), body or {}, remove=True)
            return 200, {}, None
        match = re.fullmatch(r"/users/hidden/(progress_watched|dropped)", path)
        if method == "GET" and match:
            entries = [
                {"hidden_at": _iso(e["hidden_at"]), "type": "show", "show": {"ids": e["ids"]}}
                for e in self.hidden[match.group(1)]
            ]
            return self._paginate(entries, query)
        return 404, {"error": "no route"}, None

    def _history_add(self, body: JsonDict) -> None:
        for movie in body.get("movies") or []:
            self.seed_history_movie(movie.get("ids") or {}, _unix(movie.get("watched_at")))
        for show in body.get("shows") or []:
            for season in show.get("seasons") or []:
                for episode in season.get("episodes") or []:
                    self.seed_history_episode(
                        show.get("ids") or {},
                        season.get("number"),
                        episode.get("number"),
                        _unix(episode.get("watched_at")),
                    )
        for season in body.get("seasons") or []:
            self._entry_id += 1
            self.history.append(
                {
                    "entry_id": self._entry_id,
                    "kind": "season",
                    "ids": dict(season.get("ids") or {}),
                    "season": None,
                    "episode": None,
                    "watched_at": _unix(season.get("watched_at")),
                }
            )
        for episode in body.get("episodes") or []:
            self._entry_id += 1
            self.history.append(
                {
                    "entry_id": self._entry_id,
                    "kind": "episode",
                    "ids": dict(episode.get("ids") or {}),
                    "season": None,
                    "episode": None,
                    "watched_at": _unix(episode.get("watched_at")),
                }
            )
        self._touch("movies.watched_at", "episodes.watched_at", "shows.watched_at")

    def _history_remove(self, body: JsonDict) -> JsonDict:
        deleted = 0
        entry_ids = set(body.get("ids") or [])
        if entry_ids:
            before = len(self.history)
            self.history = [e for e in self.history if e["entry_id"] not in entry_ids]
            deleted += before - len(self.history)
        targets: list[tuple[str, str, Any, Any, int]] = []
        for movie in body.get("movies") or []:
            targets.append(
                ("movie", ids_key(movie.get("ids")), None, None, _unix(movie.get("watched_at")))
            )
        for show in body.get("shows") or []:
            for season in show.get("seasons") or []:
                for episode in season.get("episodes") or []:
                    targets.append(
                        (
                            "episode",
                            ids_key(show.get("ids")),
                            season.get("number"),
                            episode.get("number"),
                            _unix(episode.get("watched_at")),
                        )
                    )
        for kind, key, season, episode, watched_at in targets:
            before = len(self.history)
            self.history = [
                e
                for e in self.history
                if not (
                    e["kind"] == kind
                    and ids_key(e["ids"]) == key
                    and e["season"] == season
                    and e["episode"] == episode
                    and e["watched_at"] == watched_at
                )
            ]
            deleted += before - len(self.history)
        if deleted:
            self._touch("movies.watched_at", "episodes.watched_at")
        return {"movies": deleted, "episodes": deleted}

    def _history_get(
        self, type_: str, raw_id: str, query: JsonDict
    ) -> tuple[int, Any, JsonDict | None]:
        kind = {"movies": "movie", "shows": "episode"}.get(type_)
        entries = []
        for e in self.history:
            if kind is not None and e["kind"] != kind:
                continue
            forms = {
                str(e["ids"].get("trakt") or ""),
                e["ids"].get("imdb") or "",
                f"tmdb:{e['ids'].get('tmdb')}" if e["ids"].get("tmdb") else "",
                f"tvdb:{e['ids'].get('tvdb')}" if e["ids"].get("tvdb") else "",
            }
            if raw_id not in forms:
                continue
            entry: JsonDict = {
                "id": e["entry_id"],
                "watched_at": _iso(e["watched_at"]),
                "action": "watch",
                "type": e["kind"],
            }
            if e["kind"] == "episode":
                entry["episode"] = {"season": e["season"], "number": e["episode"]}
                entry["show"] = {"ids": e["ids"]}
            else:
                entry["movie"] = {"ids": e["ids"]}
            entries.append(entry)
        return self._paginate(entries, query)

    def _watchlist_apply(self, body: JsonDict, remove: bool) -> None:
        for kind, key in (("movie", "movies"), ("show", "shows")):
            for item in body.get(key) or []:
                target = ids_key(item.get("ids"))
                if remove:
                    self.watchlist = [
                        e
                        for e in self.watchlist
                        if not (e["kind"] == kind and ids_key(e["ids"]) == target)
                    ]
                elif not any(
                    e["kind"] == kind and ids_key(e["ids"]) == target for e in self.watchlist
                ):
                    self.watchlist.append(
                        {"kind": kind, "ids": dict(item.get("ids") or {}), "listed_at": int(time.time())}
                    )
        self._touch("watchlist.updated_at")

    def _ratings_apply(self, body: JsonDict, remove: bool) -> None:
        def put(kind: str, ids: JsonDict, season: Any, episode: Any, entry: JsonDict) -> None:
            key = (kind, ids_key(ids), season, episode)
            if remove:
                self.ratings.pop(key, None)
            else:
                self.ratings[key] = {
                    "kind": kind,
                    "ids": dict(ids),
                    "season": season,
                    "episode": episode,
                    "rating": entry.get("rating"),
                    "rated_at": _unix(entry.get("rated_at")),
                }

        for movie in body.get("movies") or []:
            put("movie", movie.get("ids") or {}, None, None, movie)
        for show in body.get("shows") or []:
            show_ids = show.get("ids") or {}
            if remove or "rating" in show:
                put("show", show_ids, None, None, show)
            for season in show.get("seasons") or []:
                if remove or "rating" in season:
                    put("season", show_ids, season.get("number"), None, season)
                for episode in season.get("episodes") or []:
                    put("episode", show_ids, season.get("number"), episode.get("number"), episode)
        for season in body.get("seasons") or []:
            put("season", season.get("ids") or {}, None, None, season)
        for episode in body.get("episodes") or []:
            put("episode", episode.get("ids") or {}, None, None, episode)
        self._touch("movies.rated_at", "shows.rated_at", "seasons.rated_at", "episodes.rated_at")

    def _ratings_get(
        self, type_: str, rating: int | None, query: JsonDict
    ) -> tuple[int, Any, JsonDict | None]:
        kind = {"movies": "movie", "shows": "show", "seasons": "season", "episodes": "episode"}[type_]
        entries = []
        for r in self.ratings.values():
            if r["kind"] != kind:
                continue
            if rating is not None and r["rating"] != rating:
                continue
            entry: JsonDict = {
                "rated_at": _iso(r["rated_at"]),
                "rating": r["rating"],
                "type": kind,
            }
            if kind == "movie":
                entry["movie"] = {"ids": r["ids"]}
            elif kind == "show":
                entry["show"] = {"ids": r["ids"]}
            elif kind == "season":
                entry["season"] = {"number": r["season"]}
                entry["show"] = {"ids": r["ids"]}
            else:
                entry["episode"] = {"season": r["season"], "number": r["episode"]}
                entry["show"] = {"ids": r["ids"]}
            entries.append(entry)
        return self._paginate(entries, query)

    def _watched(self, type_: str) -> list[JsonDict]:
        out: list[JsonDict] = []
        if type_ == "movies":
            grouped: dict[str, list[JsonDict]] = {}
            for e in self.history:
                if e["kind"] == "movie":
                    grouped.setdefault(ids_key(e["ids"]), []).append(e)
            for entries in grouped.values():
                out.append(
                    {
                        "plays": len(entries),
                        "last_watched_at": _iso(max(e["watched_at"] for e in entries)),
                        "type": "movie",
                        "movie": {"ids": entries[0]["ids"]},
                    }
                )
            return out
        grouped: dict[str, dict[tuple[int, int], list[JsonDict]]] = {}
        show_ids: dict[str, JsonDict] = {}
        for e in self.history:
            if e["kind"] != "episode":
                continue
            key = ids_key(e["ids"])
            show_ids[key] = e["ids"]
            grouped.setdefault(key, {}).setdefault((e["season"], e["episode"]), []).append(e)
        for key, episodes in grouped.items():
            seasons: dict[int, list[JsonDict]] = {}
            total = 0
            latest = 0
            for (season, number), entries in sorted(episodes.items()):
                plays = len(entries)
                total += plays
                last = max(e["watched_at"] for e in entries)
                latest = max(latest, last)
                seasons.setdefault(season, []).append(
                    {"number": number, "plays": plays, "last_watched_at": _iso(last)}
                )
            out.append(
                {
                    "plays": total,
                    "last_watched_at": _iso(latest),
                    "type": "show",
                    "show": {"ids": show_ids[key]},
                    "seasons": [
                        {"number": number, "episodes": eps}
                        for number, eps in sorted(seasons.items())
                    ],
                }
            )
        return out

    def _hidden_apply(self, section: str, body: JsonDict, remove: bool) -> None:
        entries = self.hidden[section]
        for key in ("movies", "shows"):
            for item in body.get(key) or []:
                target = ids_key(item.get("ids"))
                if remove:
                    entries[:] = [e for e in entries if ids_key(e["ids"]) != target]
                elif not any(ids_key(e["ids"]) == target for e in entries):
                    entries.append({"ids": dict(item.get("ids") or {}), "hidden_at": int(time.time())})
        if section == "dropped":
            self._touch("shows.dropped_at", "shows.hidden_at")
        else:
            self._touch("shows.hidden_at", "movies.hidden_at")
