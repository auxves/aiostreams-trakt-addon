import hashlib
import json
import logging
import time
from datetime import datetime, timezone

from .trakt import NeedsReconnect, TraktError

log = logging.getLogger("aiostreams_trakt_addon")

BACKOFF_SECONDS = [30, 120, 600, 3600, 21600]
MAX_ATTEMPTS = 10
SCROBBLE_EVENTS = {"start", "pause"}


def trakt_ids(ids):
    out = {}
    if not ids:
        return out
    if ids.get("imdb"):
        out["imdb"] = ids["imdb"]
    for key in ("tmdb", "tvdb"):
        value = ids.get(key)
        if value is not None and str(value).isdigit():
            out[key] = int(value)
    return out


def usable_ids(ids):
    return bool(trakt_ids(ids))


def base_id(ids):
    if not ids:
        return None
    if ids.get("imdb"):
        return ids["imdb"]
    if ids.get("tmdb"):
        return f"tmdb:{ids['tmdb']}"
    if ids.get("tvdb"):
        return f"tvdb:{ids['tvdb']}"
    return None


def path_id(ids):
    if not ids:
        return None
    for key in ("imdb", "tmdb", "tvdb"):
        if ids.get(key):
            return str(ids[key])
    return None


def all_id_forms(ids):
    forms = []
    if not ids:
        return forms
    if ids.get("imdb"):
        forms.append(ids["imdb"])
    if ids.get("tmdb"):
        forms.append(f"tmdb:{ids['tmdb']}")
    if ids.get("tvdb"):
        forms.append(f"tvdb:{ids['tvdb']}")
    return forms


def unix_to_iso(ts):
    return datetime.fromtimestamp(int(ts), tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def iso_to_unix(value):
    if not value:
        return 0
    text = value.strip().replace("Z", "+00:00")
    try:
        return int(datetime.fromisoformat(text).timestamp())
    except ValueError:
        return 0


def is_scrobble_job(event):
    name = event.get("event")
    if name in SCROBBLE_EVENTS:
        return True
    return name == "stop" and not event.get("played")


class SyncService:
    def __init__(self, config, store, client):
        self._config = config
        self._store = store
        self._client = client

    def process_due_jobs(self):
        for job in self._store.due_jobs():
            self.process_job(job)

    def process_job(self, job):
        viewer = job["viewer"]
        row = self._store.get_viewer(viewer)
        if row is None or not row["access_token"] or row["needs_reconnect"]:
            self._store.defer_job(job["id"], job["attempts"], int(time.time()) + 3600, "waiting for Trakt connection")
            return
        event = json.loads(job["payload"])
        try:
            self.handle_event(viewer, event)
            self._store.complete_job(job["id"])
        except NeedsReconnect:
            self._store.defer_job(job["id"], job["attempts"], int(time.time()) + 3600, "needs reconnect")
        except TraktError as err:
            self._handle_failure(job, event, err)
        except Exception as err:
            log.exception("job %s failed unexpectedly", job["id"])
            self._handle_failure(job, event, err)

    def _handle_failure(self, job, event, err):
        status = getattr(err, "status", None)
        if is_scrobble_job(event):
            log.warning("dropping scrobble job %s after failure: %s", job["id"], err)
            self._store.kill_job(job["id"], str(err))
            return
        if status is not None and status != 429 and 400 <= status < 500:
            log.warning("dropping job %s after Trakt %s: %s", job["id"], status, err)
            self._store.kill_job(job["id"], str(err))
            return
        attempts = job["attempts"] + 1
        if attempts >= MAX_ATTEMPTS:
            log.warning("job %s exhausted retries: %s", job["id"], err)
            self._store.kill_job(job["id"], str(err))
            return
        retry_after = getattr(err, "retry_after", None)
        if retry_after is not None and str(retry_after).isdigit():
            delay = int(retry_after)
        else:
            delay = BACKOFF_SECONDS[min(attempts - 1, len(BACKOFF_SECONDS) - 1)]
        self._store.defer_job(job["id"], attempts, int(time.time()) + delay, str(err))

    def handle_event(self, viewer, event):
        name = event.get("event")
        ids = event.get("ids") or {}
        if not usable_ids(ids):
            log.info("skipping event %s for viewer %s: ids %s carry no imdb/tmdb/tvdb", name, viewer, sorted(ids))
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

    def _single_target(self, event):
        return {
            "videoId": event.get("videoId"),
            "season": event.get("season"),
            "episode": event.get("episode"),
        }

    def _targets(self, event):
        scope = event.get("scope") or "movie"
        if scope in ("season", "series") and event.get("videos"):
            return [dict(v) for v in event["videos"]]
        return [self._single_target(event)]

    def _scrobble(self, viewer, event, action):
        duration = event.get("durationMs")
        position = event.get("positionMs")
        if not duration or position is None:
            log.info("skipping scrobble/%s for viewer %s: progress unknown", action, viewer)
            return
        progress = round(position / duration * 100, 2)
        ids = trakt_ids(event.get("ids") or {})
        scope = event.get("scope") or "movie"
        if scope == "movie":
            body = {"movie": {"ids": ids}, "progress": progress}
        else:
            body = {
                "show": {"ids": ids},
                "episode": {"season": event.get("season"), "number": event.get("episode")},
                "progress": progress,
            }
        self._client.call(viewer, "POST", f"/scrobble/{action}", body)

    def _history_add(self, viewer, event, targets):
        ids = event.get("ids") or {}
        tids = trakt_ids(ids)
        base = base_id(ids)
        pid = path_id(ids)
        watched_at = unix_to_iso(event.get("at") or int(time.time()))
        scope = event.get("scope") or "movie"
        movie_targets = [t for t in targets if scope == "movie"]
        episode_targets = [t for t in targets if scope != "movie"]
        if movie_targets:
            body = {"movies": [{"ids": tids, "watched_at": watched_at}]}
            self._client.call(viewer, "POST", "/sync/history", body)
            self._store.add_ledger(viewer, f"movie:{base}", pid, "movie", None, None, int(event.get("at") or 0))
        if episode_targets:
            seasons = {}
            for target in episode_targets:
                seasons.setdefault(target.get("season"), []).append(
                    {"number": target.get("episode"), "watched_at": watched_at}
                )
            body = {
                "shows": [
                    {
                        "ids": tids,
                        "seasons": [
                            {"number": number, "episodes": episodes}
                            for number, episodes in sorted(seasons.items(), key=lambda kv: (kv[0] is None, kv[0]))
                        ],
                    }
                ]
            }
            self._client.call(viewer, "POST", "/sync/history", body)
            for target in episode_targets:
                self._store.add_ledger(
                    viewer,
                    f"episode:{base}:{target.get('season')}:{target.get('episode')}",
                    pid,
                    "episode",
                    target.get("season"),
                    target.get("episode"),
                    int(event.get("at") or 0),
                )

    def _history_remove(self, viewer, event, targets):
        ids = event.get("ids") or {}
        base = base_id(ids)
        pid = path_id(ids)
        scope = event.get("scope") or "movie"
        if scope == "movie":
            keys = [f"movie:{base}"]
            if not self._store.ledger_rows(viewer, keys[0]):
                return
            history = self._client.call(viewer, "GET", f"/sync/history/movies/{pid}")
            entries = history or []
            self._remove_matching(viewer, keys, entries, lambda e: keys[0])
            return
        keys = [
            f"episode:{base}:{t.get('season')}:{t.get('episode')}" for t in targets
        ]
        if not any(self._store.ledger_rows(viewer, key) for key in keys):
            return
        history = self._client.call(viewer, "GET", f"/sync/history/shows/{pid}")
        entries = history or []

        def key_of(entry):
            episode = entry.get("episode") or {}
            return f"episode:{base}:{episode.get('season')}:{episode.get('number')}"

        self._remove_matching(viewer, keys, entries, key_of)

    def _remove_matching(self, viewer, keys, entries, key_of):
        wanted = {}
        for key in keys:
            for row in self._store.ledger_rows(viewer, key):
                wanted.setdefault(key, {})[row["watched_at"]] = row["id"]
        if not wanted:
            return
        remove_ids = []
        used_rows = []
        for entry in entries:
            key = key_of(entry)
            rows = wanted.get(key)
            if not rows:
                continue
            watched_at = iso_to_unix(entry.get("watched_at"))
            if watched_at in rows:
                remove_ids.append(entry["id"])
                used_rows.append(rows.pop(watched_at))
        if remove_ids:
            self._client.call(viewer, "POST", "/sync/history/remove", {"ids": remove_ids})
            self._store.delete_ledger_rows(used_rows)

    def _watchlist(self, viewer, event, remove):
        ids = trakt_ids(event.get("ids") or {})
        scope = event.get("scope") or "movie"
        key = "movies" if scope == "movie" else "shows"
        path = "/sync/watchlist/remove" if remove else "/sync/watchlist"
        self._client.call(viewer, "POST", path, {key: [{"ids": ids}]})

    def _hidden(self, viewer, event, remove):
        row = self._store.get_viewer(viewer)
        slug = (row or {}).get("slug")
        if not slug:
            raise NeedsReconnect(f"viewer {viewer!r} has no Trakt slug yet")
        ids = trakt_ids(event.get("ids") or {})
        path = f"/users/{slug}/hidden/progress_watched"
        if remove:
            path += "/remove"
        self._client.call(viewer, "POST", path, {"shows": [{"ids": ids}]})

    def _ratings(self, viewer, event, remove):
        ids = trakt_ids(event.get("ids") or {})
        scope = event.get("scope") or "movie"
        path = "/sync/ratings/remove" if remove else "/sync/ratings"
        if scope == "movie":
            entry = {"ids": ids}
            body = {"movies": [entry]}
        elif scope == "series":
            entry = {"ids": ids}
            body = {"shows": [entry]}
        elif scope == "season":
            entry = {"ids": ids, "number": event.get("season")}
            body = {"seasons": [entry]}
        elif scope == "episode":
            entry = {"ids": ids, "season": event.get("season"), "number": event.get("episode")}
            body = {"episodes": [entry]}
        else:
            log.info("ignoring rating with scope %s for viewer %s", scope, viewer)
            return
        if not remove:
            entry["rating"] = event.get("rating")
            entry["rated_at"] = unix_to_iso(event.get("at") or int(time.time()))
        self._client.call(viewer, "POST", path, body)

    def pull_answer(self, viewer, since):
        row = self._store.get_viewer(viewer)
        if row is None or not row["access_token"] or row["needs_reconnect"] or not self._config.trakt_configured:
            return {"version": "trakt:none", "items": []}
        try:
            version = self._pull_version(viewer)
        except (TraktError, NeedsReconnect):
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
            self._store.save_pull_cache(viewer, version, blocks)
        answer = {"version": version, "items": items}
        answer.update(blocks)
        return answer

    def _pull_version(self, viewer):
        data = self._client.call(viewer, "GET", "/sync/last_activities") or {}
        digest_input = {
            key: data.get(key)
            for key in ("movies", "episodes", "shows", "seasons")
        }
        raw = "trakt|" + json.dumps(digest_input, sort_keys=True)
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:24]

    def _pull_items(self, viewer):
        try:
            entries = self._client.call(viewer, "GET", "/sync/playback?limit=100") or []
        except (TraktError, NeedsReconnect):
            return []
        items = []
        for entry in entries:
            item = self._playback_item(entry)
            if item is not None:
                items.append(item)
        return items

    def _playback_item(self, entry):
        kind = entry.get("type")
        if kind == "movie":
            media = entry.get("movie") or {}
            ids = media.get("ids") or {}
            base = base_id(ids)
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
            ids = show.get("ids") or {}
            base = base_id(ids)
            if base is None:
                return None
            season = episode.get("season")
            number = episode.get("number")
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

    def _pull_blocks(self, viewer):
        blocks = {}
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

    def _pull_watched(self, viewer):
        try:
            movies = self._client.call(viewer, "GET", "/sync/watched/movies") or []
            shows = self._client.call(viewer, "GET", "/sync/watched/shows") or []
        except (TraktError, NeedsReconnect):
            return None
        watched = {"movies": [], "episodes": [], "counts": {}, "nextUp": []}
        for entry in movies:
            base = base_id((entry.get("movie") or {}).get("ids") or {})
            if base is not None:
                watched["movies"].append(base)
        for entry in shows:
            show = entry.get("show") or {}
            ids = show.get("ids") or {}
            base = base_id(ids)
            if base is None:
                continue
            count = 0
            last = None
            for season in entry.get("seasons") or []:
                for episode in season.get("episodes") or []:
                    if (episode.get("plays") or 0) < 1:
                        continue
                    count += 1
                    video = f"{base}:{season.get('number')}:{episode.get('number')}"
                    watched["episodes"].append(video)
                    stamp = iso_to_unix(episode.get("last_watched_at"))
                    candidate = (stamp, season.get("number") or 0, episode.get("number") or 0, video)
                    if last is None or candidate > last:
                        last = candidate
            for form in all_id_forms(ids):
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
                hidden = self._client.call(viewer, "GET", f"/users/{slug}/hidden/progress_watched") or []
                dropped = []
                for entry in hidden:
                    show = entry.get("show") or {}
                    dropped.extend(all_id_forms(show.get("ids") or {}))
                watched["dropped"] = dropped
            except (TraktError, NeedsReconnect):
                pass
        return watched

    def _pull_watchlist(self, viewer):
        try:
            movies = self._client.call(viewer, "GET", "/sync/watchlist/movies") or []
            shows = self._client.call(viewer, "GET", "/sync/watchlist/shows") or []
        except (TraktError, NeedsReconnect):
            return None
        out = []
        for entry in movies:
            base = base_id((entry.get("movie") or {}).get("ids") or {})
            if base is not None:
                out.append({"type": "movie", "metaId": base, "at": iso_to_unix(entry.get("listed_at"))})
        for entry in shows:
            base = base_id((entry.get("show") or {}).get("ids") or {})
            if base is not None:
                out.append({"type": "series", "metaId": base, "at": iso_to_unix(entry.get("listed_at"))})
        return out

    def _pull_ratings(self, viewer):
        try:
            movies = self._client.call(viewer, "GET", "/sync/ratings/movies") or []
            shows = self._client.call(viewer, "GET", "/sync/ratings/shows") or []
            seasons = self._client.call(viewer, "GET", "/sync/ratings/seasons") or []
            episodes = self._client.call(viewer, "GET", "/sync/ratings/episodes") or []
        except (TraktError, NeedsReconnect):
            return None
        out = []
        for entry in movies:
            base = base_id((entry.get("movie") or {}).get("ids") or {})
            if base is not None:
                out.append({"type": "movie", "metaId": base, "rating": entry.get("rating"), "at": iso_to_unix(entry.get("rated_at"))})
        for entry in shows:
            base = base_id((entry.get("show") or {}).get("ids") or {})
            if base is not None:
                out.append({"type": "series", "metaId": base, "rating": entry.get("rating"), "at": iso_to_unix(entry.get("rated_at"))})
        for entry in seasons:
            base = base_id((entry.get("show") or {}).get("ids") or {})
            if base is not None:
                out.append({"type": "series", "metaId": base, "season": (entry.get("season") or {}).get("number"), "rating": entry.get("rating"), "at": iso_to_unix(entry.get("rated_at"))})
        for entry in episodes:
            base = base_id((entry.get("show") or {}).get("ids") or {})
            episode = entry.get("episode") or {}
            if base is not None:
                out.append(
                    {
                        "type": "series",
                        "metaId": base,
                        "videoId": f"{base}:{episode.get('season')}:{episode.get('number')}",
                        "rating": entry.get("rating"),
                        "at": iso_to_unix(entry.get("rated_at")),
                    }
                )
        return out
