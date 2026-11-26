"""Strict, stateful Trakt API simulator built from the official OpenAPI spec.

Route table: only verb+path combinations present in the spec resolve.
Anything else returns 404 and is recorded in ``not_found`` so the suite can
assert the addon never called a nonexistent endpoint. List endpoints
paginate at a default limit of 100 when the caller passes no limit (the
live sync behavior); an explicit limit is honored up to 250. Watched-show
entries carry no seasons detail, matching the live response.
"""

from __future__ import annotations

import contextlib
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

DEFAULT_LIMIT = 100
MAX_LIMIT = 250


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


def _valid_ids(ids: Any) -> bool:
    return isinstance(ids, dict) and len(ids) > 0 and all(
        isinstance(value, (str, int)) and not isinstance(value, bool) and value != ""
        for value in ids.values()
    )


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _valid_rating(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool) and 1 <= value <= 10


def validate_body(path: str, body: JsonDict) -> list[str]:
    errors: list[str] = []

    def entry_ids(entries: Any, label: str) -> None:
        if not isinstance(entries, list):
            errors.append(f"{label} must be a list")
            return
        for entry in entries:
            if not isinstance(entry, dict) or not _valid_ids(entry.get("ids")):
                errors.append(f"{label} entry needs a non-empty ids object")

    if path.startswith("/scrobble/"):
        progress = body.get("progress")
        if not _is_number(progress) or not 0 <= progress <= 100:
            errors.append("scrobble progress must be a number in [0, 100]")
        has_movie = isinstance(body.get("movie"), dict)
        has_episode = isinstance(body.get("episode"), dict)
        if has_movie == has_episode:
            errors.append("scrobble needs exactly one of movie or episode")
        if has_movie and not _valid_ids(body["movie"].get("ids")):
            errors.append("scrobble movie needs ids")
        if has_episode:
            episode = body["episode"]
            show = body.get("show")
            if not isinstance(show, dict) or not _valid_ids(show.get("ids")):
                errors.append("episode scrobble needs show ids")
            numbered = isinstance(episode.get("season"), int) and isinstance(
                episode.get("number"), int
            )
            if not numbered and not _valid_ids(episode.get("ids")):
                errors.append("episode scrobble needs season/number or ids")
    elif path in ("/sync/history", "/sync/history/remove"):
        entry_ids(body.get("movies", []), "movies")
        shows = body.get("shows", [])
        entry_ids(shows, "shows")
        if isinstance(shows, list):
            for show in shows:
                if not isinstance(show, dict):
                    continue
                for season in show.get("seasons", []):
                    if not isinstance(season.get("number"), int):
                        errors.append("history season needs an integer number")
                    for episode in season.get("episodes", []):
                        if not isinstance(episode.get("number"), int):
                            errors.append("history episode needs an integer number")
        if "ids" in body and not (
            isinstance(body["ids"], list)
            and all(isinstance(i, int) and not isinstance(i, bool) for i in body["ids"])
        ):
            errors.append("history remove ids must be history entry ids")
    elif path in ("/sync/watchlist", "/sync/watchlist/remove"):
        entry_ids(body.get("movies", []), "movies")
        entry_ids(body.get("shows", []), "shows")
    elif path in ("/sync/ratings", "/sync/ratings/remove"):
        rating_required = path == "/sync/ratings"
        for kind in ("movies", "shows"):
            entries = body.get(kind, [])
            entry_ids(entries, kind)
            if not isinstance(entries, list):
                continue
            for entry in entries:
                if not isinstance(entry, dict):
                    continue
                if rating_required and kind == "movies" and not _valid_rating(
                    entry.get("rating")
                ):
                    errors.append("movies entry needs an integer rating in [1, 10]")
                if rating_required and kind == "shows":
                    nested = any(
                        _valid_rating(season.get("rating"))
                        or any(
                            _valid_rating(episode.get("rating"))
                            for episode in season.get("episodes", [])
                            if isinstance(episode, dict)
                        )
                        for season in entry.get("seasons", [])
                        if isinstance(season, dict)
                    )
                    if not _valid_rating(entry.get("rating")) and not nested:
                        errors.append(
                            "shows entry needs a rating or a rated season or episode"
                        )
                for season in entry.get("seasons", []):
                    if not isinstance(season.get("number"), int):
                        errors.append("rating season needs an integer number")
                    if (
                        rating_required
                        and "rating" in season
                        and not _valid_rating(season["rating"])
                    ):
                        errors.append("season rating must be an integer in [1, 10]")
                    for episode in season.get("episodes", []):
                        if not isinstance(episode.get("number"), int):
                            errors.append("rating episode needs an integer number")
                        if (
                            rating_required
                            and "rating" in episode
                            and not _valid_rating(episode["rating"])
                        ):
                            errors.append("episode rating must be an integer in [1, 10]")
    elif path.startswith("/users/hidden/"):
        entry_ids(body.get("movies", []), "movies")
        entry_ids(body.get("shows", []), "shows")
    elif path == "/oauth/device/code":
        if not isinstance(body.get("client_id"), str) or not body["client_id"]:
            errors.append("device code needs a client_id")
    elif path == "/oauth/device/token":
        if not isinstance(body.get("code"), str) or not isinstance(
            body.get("client_id"), str
        ):
            errors.append("device token needs code and client_id")
    elif path == "/oauth/token" and (
        body.get("grant_type") != "refresh_token"
        or not isinstance(body.get("refresh_token"), str)
    ):
        errors.append("refresh needs grant_type refresh_token and a refresh_token")
    return errors


class FakeTrakt:
    def __init__(self) -> None:
        self.calls: list[JsonDict] = []
        self.not_found: list[JsonDict] = []
        self.schema_errors: list[str] = []
        self.fail_paths: set[str] = set()
        self.fail_modes: dict[str, list[tuple[Any, ...]]] = {}
        self.latency_ms = 0.0
        self.device_approved = False
        self.refresh_fails = False
        self.refresh_delay = 0.0
        self.history_shape_broken = False
        self.username = "testuser"
        self.slug = "testuser"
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
                modes = outer.fail_modes.get(path)
                if outer.latency_ms:
                    time.sleep(outer.latency_ms / 1000)
                if modes:
                    mode = modes.pop(0)
                    kind = mode[0]
                    if kind == "status":
                        headers = mode[2] if len(mode) > 2 else None
                        self._reply(mode[1], {"error": "injected"}, headers)
                        return
                    if kind == "garbage":
                        payload = b"this is not json"
                        self.send_response(200)
                        self.send_header("Content-Type", "application/json")
                        self.send_header("Content-Length", str(len(payload)))
                        self.end_headers()
                        self.wfile.write(payload)
                        return
                    if kind == "empty":
                        self._reply(200, None)
                        return
                    if kind == "reset":
                        self.close_connection = True
                        with contextlib.suppress(OSError):
                            self.connection.shutdown(2)
                        self.connection.close()
                        return
                if path in outer.fail_paths:
                    self._reply(500, {"error": "boom"})
                    return
                if method == "POST" and isinstance(body, dict):
                    problems = validate_body(path, body)
                    if problems:
                        outer.schema_errors.extend(
                            f"{path}: {problem}" for problem in problems
                        )
                        self._reply(422, {"error": "request body failed schema validation"})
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
        limit = min(int(query.get("limit", [DEFAULT_LIMIT])[0]), MAX_LIMIT)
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

    def seed_watchlist(self, kind: str, ids: JsonDict, listed_at: int | None) -> None:
        self.watchlist.append(
            {
                "kind": kind,
                "ids": dict(ids),
                "listed_at": None if listed_at is None else int(listed_at),
            }
        )

    def seed_rating(
        self,
        kind: str,
        ids: JsonDict,
        rating: int,
        rated_at: int | None,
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
            "rated_at": None if rated_at is None else int(rated_at),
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
            if self.refresh_delay:
                time.sleep(self.refresh_delay)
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
                    "name": "Test User",
                    "ids": {"slug": self.slug, "uuid": "u-1"},
                },
                "permissions": {},
                "account": {},
            }, None
        match = re.fullmatch(r"/scrobble/(start|pause|stop)", path)
        if method == "POST" and match:
            action = match.group(1)
            progress = body.get("progress") if isinstance(body, dict) else None
            if (
                action == "pause"
                and isinstance(progress, (int, float))
                and not isinstance(progress, bool)
                and progress >= 80
            ):
                return 422, {"error": "progress_too_high"}, None
            self.scrobbles.append({"action": action, "body": body})
            payload: JsonDict = {
                "id": 0,
                "action": action,
                "progress": progress,
                "sharing": {},
            }
            if isinstance(body, dict):
                if isinstance(body.get("movie"), dict):
                    payload["movie"] = body["movie"]
                elif isinstance(body.get("episode"), dict):
                    payload["episode"] = body["episode"]
                    if isinstance(body.get("show"), dict):
                        payload["show"] = body["show"]
            return 201, payload, None
        if method == "POST" and path == "/sync/history":
            added = self._history_add(body or {})
            return 201, {
                "added": added,
                "updated": {"movies": 0, "episodes": 0},
                "not_found": {
                    "movies": [],
                    "shows": [],
                    "seasons": [],
                    "episodes": [],
                    "people": [],
                    "users": [],
                },
            }, None
        if method == "POST" and path == "/sync/history/remove":
            deleted = self._history_remove(body or {})
            return 200, {
                "deleted": deleted,
                "not_found": {
                    "movies": [],
                    "shows": [],
                    "seasons": [],
                    "episodes": [],
                    "people": [],
                    "users": [],
                },
            }, None
        if method == "GET" and path == "/sync/history/episodes":
            entries = [
                {
                    "id": e["entry_id"],
                    "watched_at": _iso(e["watched_at"]),
                    "action": "watch",
                    "type": "episode",
                    "episode": {
                        "season": e["season"],
                        "number": e["episode"],
                        "ids": dict(e["ids"]),
                    },
                    "show": {"ids": e["ids"]},
                }
                for e in self.history
                if e["kind"] == "episode"
            ]
            if self.history_shape_broken:
                for entry in entries:
                    episode = entry.get("episode")
                    if isinstance(episode, dict):
                        episode.pop("season", None)
            return self._paginate(entries, query)
        match = re.fullmatch(r"/sync/history/(movies|shows|seasons|episodes)/(.+)", path)
        if method == "GET" and match:
            return self._history_get(match.group(1), match.group(2), query)
        if method == "POST" and path == "/sync/watchlist":
            added, existing = self._watchlist_apply(body or {}, remove=False)
            return 201, {
                "added": added,
                "existing": existing,
                "not_found": {
                    "movies": [],
                    "shows": [],
                    "seasons": [],
                    "episodes": [],
                    "people": [],
                },
                "list": {
                    "updated_at": self._now_iso(),
                    "item_count": len(self.watchlist),
                },
            }, None
        if method == "POST" and path == "/sync/watchlist/remove":
            deleted, _existing = self._watchlist_apply(body or {}, remove=True)
            return 200, {
                "deleted": deleted,
                "not_found": {
                    "movies": [],
                    "shows": [],
                    "seasons": [],
                    "episodes": [],
                    "people": [],
                },
                "list": {
                    "updated_at": self._now_iso(),
                    "item_count": len(self.watchlist),
                },
            }, None
        match = re.fullmatch(r"/sync/watchlist/(movies|shows)/([^/]+)/([^/]+)", path)
        if method == "GET" and match:
            kind = "movie" if match.group(1) == "movies" else "show"
            entries = [
                {
                    "listed_at": _iso(e["listed_at"]) if e.get("listed_at") is not None else None,
                    "rank": i + 1,
                    "id": i + 1,
                    "type": kind,
                    kind: {"ids": e["ids"]},
                }
                for i, e in enumerate(x for x in self.watchlist if x["kind"] == kind)
            ]
            return self._paginate(entries, query)
        if method == "POST" and path == "/sync/ratings":
            added = self._ratings_apply(body or {}, remove=False)
            return 201, {
                "added": added,
                "not_found": {
                    "movies": [],
                    "shows": [],
                    "seasons": [],
                    "episodes": [],
                },
            }, None
        if method == "POST" and path == "/sync/ratings/remove":
            deleted = self._ratings_apply(body or {}, remove=True)
            return 200, {
                "deleted": deleted,
                "not_found": {
                    "movies": [],
                    "shows": [],
                    "seasons": [],
                    "episodes": [],
                },
            }, None
        match = re.fullmatch(r"/sync/ratings/(movies|shows|seasons|episodes)/(\d+)", path)
        if method == "GET" and match:
            return self._ratings_get(match.group(1), int(match.group(2)), query)
        match = re.fullmatch(r"/users/[^/]+/ratings/(movies|shows|episodes)", path)
        if method == "GET" and match:
            return self._ratings_get(match.group(1), None, query)
        if method == "GET" and path in ("/sync/watched/movies", "/sync/watched/shows"):
            entries = self._watched(path.rsplit("/", 1)[1])
            return self._paginate(entries, query)
        if method == "GET" and path == "/sync/playback":
            return self._paginate(list(self.playback), query)
        if method == "GET" and path == "/sync/last_activities":
            return 200, self.activities, None
        match = re.fullmatch(r"/users/hidden/([^/]+)", path)
        if method == "POST" and match and match.group(1) in HIDDEN_SECTIONS:
            added = self._hidden_apply(match.group(1), body or {}, remove=False)
            return 201, {
                "added": added,
                "not_found": {
                    "movies": [],
                    "shows": [],
                    "seasons": [],
                    "episodes": [],
                    "people": [],
                    "users": [],
                },
            }, None
        match = re.fullmatch(r"/users/hidden/([^/]+)/remove", path)
        if method == "POST" and match and match.group(1) in HIDDEN_SECTIONS:
            deleted = self._hidden_apply(match.group(1), body or {}, remove=True)
            return 200, {
                "deleted": deleted,
                "not_found": {
                    "movies": [],
                    "shows": [],
                    "seasons": [],
                    "episodes": [],
                    "people": [],
                    "users": [],
                },
            }, None
        match = re.fullmatch(r"/users/hidden/(progress_watched|dropped)", path)
        if method == "GET" and match:
            entries = [
                {"hidden_at": _iso(e["hidden_at"]), "type": "show", "show": {"ids": e["ids"]}}
                for e in self.hidden[match.group(1)]
            ]
            return self._paginate(entries, query)
        return 404, {"error": "no route"}, None

    def _history_add(self, body: JsonDict) -> JsonDict:
        added = {"movies": 0, "episodes": 0}
        for movie in body.get("movies") or []:
            self.seed_history_movie(movie.get("ids") or {}, _unix(movie.get("watched_at")))
            added["movies"] += 1
        for show in body.get("shows") or []:
            for season in show.get("seasons") or []:
                for episode in season.get("episodes") or []:
                    self.seed_history_episode(
                        show.get("ids") or {},
                        season.get("number"),
                        episode.get("number"),
                        _unix(episode.get("watched_at")),
                    )
                    added["episodes"] += 1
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
            added["episodes"] += 1
        self._touch("movies.watched_at", "episodes.watched_at", "shows.watched_at")
        return added

    def _history_remove(self, body: JsonDict) -> JsonDict:
        deleted = {"movies": 0, "episodes": 0}
        entry_ids = set(body.get("ids") or [])
        if entry_ids:
            removed = [e for e in self.history if e["entry_id"] in entry_ids]
            for e in removed:
                if e["kind"] == "movie":
                    deleted["movies"] += 1
                elif e["kind"] == "episode":
                    deleted["episodes"] += 1
            self.history = [e for e in self.history if e["entry_id"] not in entry_ids]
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
            removed_count = before - len(self.history)
            if kind == "movie":
                deleted["movies"] += removed_count
            else:
                deleted["episodes"] += removed_count
        if deleted["movies"] or deleted["episodes"]:
            self._touch("movies.watched_at", "episodes.watched_at")
        return deleted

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

    def _watchlist_apply(
        self, body: JsonDict, remove: bool
    ) -> tuple[JsonDict, JsonDict]:
        changed = {"movies": 0, "shows": 0, "seasons": 0, "episodes": 0}
        existing = {"movies": 0, "shows": 0, "seasons": 0, "episodes": 0}
        for kind, key in (("movie", "movies"), ("show", "shows")):
            for item in body.get(key) or []:
                target = ids_key(item.get("ids"))
                present = any(
                    e["kind"] == kind and ids_key(e["ids"]) == target for e in self.watchlist
                )
                if remove:
                    if present:
                        changed[key] += 1
                    self.watchlist = [
                        e
                        for e in self.watchlist
                        if not (e["kind"] == kind and ids_key(e["ids"]) == target)
                    ]
                elif present:
                    existing[key] += 1
                else:
                    self.watchlist.append(
                        {"kind": kind, "ids": dict(item.get("ids") or {}), "listed_at": int(time.time())}
                    )
                    changed[key] += 1
        self._touch("watchlist.updated_at")
        return changed, existing

    def _ratings_apply(self, body: JsonDict, remove: bool) -> JsonDict:
        changed = {"movies": 0, "shows": 0, "seasons": 0, "episodes": 0}

        def put(kind: str, ids: JsonDict, season: Any, episode: Any, entry: JsonDict) -> None:
            key = (kind, ids_key(ids), season, episode)
            if remove:
                if key in self.ratings:
                    self.ratings.pop(key, None)
                    changed[{"movie": "movies", "show": "shows", "season": "seasons", "episode": "episodes"}[kind]] += 1
            else:
                is_new = key not in self.ratings
                self.ratings[key] = {
                    "kind": kind,
                    "ids": dict(ids),
                    "season": season,
                    "episode": episode,
                    "rating": entry.get("rating"),
                    "rated_at": _unix(entry.get("rated_at")),
                }
                if is_new:
                    changed[{"movie": "movies", "show": "shows", "season": "seasons", "episode": "episodes"}[kind]] += 1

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
        return changed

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
                "rated_at": _iso(r["rated_at"]) if r.get("rated_at") is not None else None,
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
        grouped: dict[str, list[JsonDict]] = {}
        show_ids: dict[str, JsonDict] = {}
        for e in self.history:
            if e["kind"] != "episode":
                continue
            key = ids_key(e["ids"])
            show_ids[key] = e["ids"]
            grouped.setdefault(key, []).append(e)
        for key, entries in grouped.items():
            latest = max(e["watched_at"] for e in entries)
            out.append(
                {
                    "plays": len(entries),
                    "last_watched_at": _iso(latest),
                    "last_updated_at": _iso(latest),
                    "reset_at": None,
                    "type": "show",
                    "show": {"ids": show_ids[key]},
                }
            )
        return out

    def _hidden_apply(self, section: str, body: JsonDict, remove: bool) -> JsonDict:
        changed = {"movies": 0, "shows": 0, "seasons": 0, "users": 0}
        entries = self.hidden[section]
        for key in ("movies", "shows"):
            for item in body.get(key) or []:
                target = ids_key(item.get("ids"))
                present = any(ids_key(e["ids"]) == target for e in entries)
                if remove:
                    if present:
                        changed[key] += 1
                    entries[:] = [e for e in entries if ids_key(e["ids"]) != target]
                elif not present:
                    entries.append({"ids": dict(item.get("ids") or {}), "hidden_at": int(time.time())})
                    changed[key] += 1
        if section == "dropped":
            self._touch("shows.dropped_at", "shows.hidden_at")
        else:
            self._touch("shows.hidden_at", "movies.hidden_at")
        return changed
