import contextlib
import json
import logging
import os
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.client import HTTPConnection
from http.server import ThreadingHTTPServer

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from aiostreams_trakt_addon.config import Config
from aiostreams_trakt_addon.mapping import unix_to_iso
from aiostreams_trakt_addon.server import App, make_handler, run
from aiostreams_trakt_addon.store import Store
from aiostreams_trakt_addon.trakt import NeedsReconnect
from tests.fake_trakt import FakeTrakt

AT = 1757441718
SHOW_IDS = {"imdb": "tt0903747", "tmdb": "1396", "tvdb": "81189"}
MOVIE_IDS = {"imdb": "tt0111161", "tmdb": "278", "tvdb": "12345"}


def http(method, url, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method, headers={"Content-Type": "application/json"}
    )
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            raw = resp.read()
            return resp.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as err:
        raw = err.read()
        try:
            return err.code, (json.loads(raw) if raw else None)
        except ValueError:
            return err.code, None


class LogCapture(logging.Handler):
    def __init__(self):
        super().__init__(level=logging.DEBUG)
        self.records = []

    def emit(self, record):
        self.records.append(record)

    def messages(self, prefix=None, level=None):
        out = []
        for record in self.records:
            if level is not None and record.levelno != level:
                continue
            text = record.getMessage()
            if prefix is None or text.startswith(prefix):
                out.append(text)
        return out


@contextlib.contextmanager
def capture_logs():
    logger = logging.getLogger("aiostreams_trakt_addon")
    handler = LogCapture()
    old_level = logger.level
    logger.addHandler(handler)
    logger.setLevel(logging.DEBUG)
    try:
        yield handler
    finally:
        logger.removeHandler(handler)
        logger.setLevel(old_level)


class TrackerTestCase(unittest.TestCase):
    def setUp(self):
        self.fake = FakeTrakt()
        self.tmp = tempfile.mkdtemp()
        self.app = self.make_app(
            {
                "INSTALL_KEY": "testkey",
                "TRAKT_CLIENT_ID": "cid",
                "TRAKT_CLIENT_SECRET": "csecret",
                "TRAKT_API_BASE": self.fake.base,
                "DATA_DIR": self.tmp,
                "WORKER_POLL_SECONDS": "0.05",
            }
        )
        self.server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(self.app))
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def tearDown(self):
        self.server.shutdown()
        self.server.server_close()
        self.fake.stop()
        self.assertEqual(
            self.fake.not_found, [], "addon called a Trakt endpoint that does not exist"
        )
        self.assertEqual(
            self.fake.schema_errors, [], "addon sent a Trakt request body off schema"
        )

    def make_app(self, env):
        return App(Config.from_env(env))

    @property
    def base(self):
        return f"http://127.0.0.1:{self.port}/testkey"

    def connect_viewer(self, viewer="", access="at1", refresh="rt1", expires=None):
        self.app.store.ensure_viewer(viewer)
        self.app.store.save_tokens(
            viewer, access, refresh, expires if expires is not None else int(time.time()) + 86400
        )
        self.app.store.save_identity(viewer, "testuser", "testuser")

    def push(self, event, viewer=None, type_="series", path_id="tt0903747:3:7"):
        url = f"{self.base}/watch_state/push/{type_}/{path_id}.json"
        if viewer is not None:
            url += f"?viewer={viewer}"
        return http("POST", url, event)

    def process(self):
        self.app.push.process_due_jobs()

    def job_statuses(self):
        rows = self.app.store._conn().execute("SELECT status FROM jobs ORDER BY id").fetchall()
        return [r["status"] for r in rows]

    def played_movie(self, at=AT, event_id="m|tt0111161|played|1757441718000"):
        return {
            "id": event_id,
            "event": "played",
            "scope": "movie",
            "at": at,
            "metaId": "tt0111161",
            "ids": dict(MOVIE_IDS),
        }


class ManifestTests(TrackerTestCase):
    def test_manifest_shape(self):
        status, body = http("GET", f"{self.base}/manifest.json")
        self.assertEqual(status, 200)
        self.assertEqual(body["types"], ["movie", "series"])
        self.assertEqual(
            body["resources"],
            [
                {
                    "name": "watch_state",
                    "types": ["movie", "series"],
                    "idPrefixes": ["tt", "tmdb:", "tvdb:"],
                }
            ],
        )
        self.assertEqual(
            body["watchState"],
            {
                "version": 2,
                "viewers": True,
                "push": {
                    "events": [
                        "start",
                        "pause",
                        "stop",
                        "played",
                        "unplayed",
                        "watchlisted",
                        "unwatchlisted",
                        "dropped",
                        "undropped",
                        "rated",
                        "unrated",
                    ],
                    "bulk": True,
                },
                "pull": {
                    "items": True,
                    "watched": True,
                    "watchlist": True,
                    "ratings": True,
                    "ttlSeconds": 300,
                },
            },
        )

    def test_unknown_install_key_is_404(self):
        status, _ = http("GET", f"http://127.0.0.1:{self.port}/wrongkey/manifest.json")
        self.assertEqual(status, 404)
        status, body = http("GET", f"http://127.0.0.1:{self.port}/healthz")
        self.assertEqual(status, 200)
        self.assertTrue(body["ok"])
        self.assertTrue(body["trakt_configured"])


class PushTests(TrackerTestCase):
    def stop_event(self):
        return {
            "id": "e|tt0903747:3:7|stop|2680000|1757438900000",
            "event": "stop",
            "scope": "episode",
            "at": AT,
            "metaId": "tt0903747",
            "videoId": "tt0903747:3:7",
            "positionMs": 2680000,
            "durationMs": 2820000,
            "played": True,
            "season": 3,
            "episode": 7,
            "ids": dict(SHOW_IDS),
        }

    def test_push_without_connection_returns_401(self):
        status, _ = self.push(self.stop_event())
        self.assertEqual(status, 401)
        self.assertEqual(self.job_statuses(), [])

    def test_push_known_named_viewer_without_connection_returns_401(self):
        self.app.store.ensure_viewer("sam")
        status, _ = self.push(self.stop_event(), viewer="sam")
        self.assertEqual(status, 401)
        self.assertEqual(self.job_statuses(), [])

    def test_push_unknown_named_viewer_returns_204(self):
        status, _ = self.push(self.stop_event(), viewer="ghost")
        self.assertEqual(status, 204)
        self.assertEqual(self.job_statuses(), [])

    def test_push_unconfigured_trakt_returns_401(self):
        app = App(Config(install_key="k2", data_dir=tempfile.mkdtemp()))
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(app))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            port = server.server_address[1]
            status, _ = http(
                "POST",
                f"http://127.0.0.1:{port}/k2/watch_state/push/series/tt0903747:3:7.json",
                self.stop_event(),
            )
            self.assertEqual(status, 401)
            status, body = http("GET", f"http://127.0.0.1:{port}/healthz")
            self.assertEqual(status, 200)
            self.assertFalse(body["trakt_configured"])
        finally:
            server.shutdown()
            server.server_close()

    def test_dedupe_on_event_id(self):
        self.connect_viewer("")
        status, _ = self.push(self.stop_event())
        self.assertEqual(status, 204)
        status, _ = self.push(self.stop_event())
        self.assertEqual(status, 204)
        self.process()
        self.assertEqual(len(self.fake.calls_to("POST", "/sync/history")), 1)
        self.assertEqual(self.job_statuses(), ["done"])

    def test_stop_played_writes_history_once_and_ledger(self):
        self.connect_viewer("")
        self.push(self.stop_event())
        self.process()
        history = self.fake.calls_to("POST", "/sync/history")
        self.assertEqual(len(history), 1)
        shows = history[0]["body"]["shows"]
        self.assertEqual(shows[0]["ids"], {"imdb": "tt0903747", "tmdb": 1396, "tvdb": 81189})
        episode = shows[0]["seasons"][0]["episodes"][0]
        self.assertEqual(shows[0]["seasons"][0]["number"], 3)
        self.assertEqual(episode["number"], 7)
        self.assertEqual(episode["watched_at"], unix_to_iso(AT))
        self.assertEqual(self.fake.calls_to("POST", "/scrobble/stop"), [])
        self.assertEqual(len(self.fake.history), 1)
        self.assertEqual(self.fake.history[0]["kind"], "episode")
        self.assertEqual(self.fake.history[0]["watched_at"], AT)
        rows = self.app.store.ledger_rows("", "episode:tt0903747:3:7")
        self.assertEqual(len(rows), 1)
        assert rows[0].watched_at == AT

    def test_bulk_played_enumerates_videos_in_one_call(self):
        self.connect_viewer("")
        event = {
            "id": "b|tt0903747:3|played|1757441718000|1",
            "event": "played",
            "scope": "season",
            "at": AT,
            "metaId": "tt0903747",
            "season": 3,
            "videos": [
                {"videoId": "tt0903747:3:1", "season": 3, "episode": 1},
                {"videoId": "tt0903747:3:2", "season": 3, "episode": 2},
            ],
            "part": 1,
            "parts": 1,
            "ids": dict(SHOW_IDS),
        }
        status, _ = self.push(event, type_="series", path_id="tt0903747")
        self.assertEqual(status, 204)
        self.process()
        history = self.fake.calls_to("POST", "/sync/history")
        self.assertEqual(len(history), 1)
        episodes = history[0]["body"]["shows"][0]["seasons"][0]["episodes"]
        self.assertEqual([e["number"] for e in episodes], [1, 2])
        self.assertEqual(len(self.fake.history), 2)
        self.assertEqual(len(self.app.store.ledger_rows("", "episode:tt0903747:3:1")), 1)
        self.assertEqual(len(self.app.store.ledger_rows("", "episode:tt0903747:3:2")), 1)

    def test_unplayed_removes_ledger_play_and_leaves_foreign_play(self):
        self.connect_viewer("")
        self.push(self.played_movie(), type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(len(self.fake.history), 1)
        foreign = self.fake.seed_history_movie(MOVIE_IDS, AT - 86400 * 30)
        unplayed = self.played_movie(at=AT + 5000, event_id="m|tt0111161|unplayed|1757449999000")
        unplayed["event"] = "unplayed"
        self.push(unplayed, type_="movie", path_id="tt0111161")
        self.process()
        removes = self.fake.calls_to("POST", "/sync/history/remove")
        self.assertEqual(len(removes), 1)
        self.assertEqual(
            removes[0]["body"],
            {"movies": [{"ids": {"imdb": "tt0111161", "tmdb": 278, "tvdb": 12345},
                          "watched_at": unix_to_iso(AT)}]},
        )
        self.assertEqual(self.fake.history, [foreign])
        self.assertEqual(self.app.store.ledger_rows("", "movie:tt0111161"), [])

    def test_unplayed_episode_leaves_foreign_play_untouched(self):
        self.connect_viewer("")
        played = {
            "id": "e|tt0903747:3:7|played|1757441718000",
            "event": "played",
            "scope": "episode",
            "at": AT,
            "metaId": "tt0903747",
            "videoId": "tt0903747:3:7",
            "season": 3,
            "episode": 7,
            "ids": dict(SHOW_IDS),
        }
        self.push(played)
        self.process()
        foreign = self.fake.seed_history_episode(SHOW_IDS, 3, 7, AT - 86400 * 7)
        unplayed = dict(played)
        unplayed["id"] = "e|tt0903747:3:7|unplayed|1757449999000"
        unplayed["event"] = "unplayed"
        self.push(unplayed)
        self.process()
        self.assertEqual(self.fake.history, [foreign])
        self.assertEqual(self.app.store.ledger_rows("", "episode:tt0903747:3:7"), [])

    def test_bulk_unplayed_removes_every_video(self):
        self.connect_viewer("")
        bulk = {
            "id": "b|tt0903747:3|played|1757441718000|1",
            "event": "played",
            "scope": "season",
            "at": AT,
            "metaId": "tt0903747",
            "season": 3,
            "videos": [
                {"videoId": "tt0903747:3:1", "season": 3, "episode": 1},
                {"videoId": "tt0903747:3:2", "season": 3, "episode": 2},
            ],
            "part": 1,
            "parts": 1,
            "ids": dict(SHOW_IDS),
        }
        self.push(bulk, type_="series", path_id="tt0903747")
        self.process()
        self.assertEqual(len(self.fake.history), 2)
        unbulk = dict(bulk)
        unbulk["id"] = "b|tt0903747:3|unplayed|1757449999000|1"
        unbulk["event"] = "unplayed"
        self.push(unbulk, type_="series", path_id="tt0903747")
        self.process()
        self.assertEqual(self.fake.history, [])
        self.assertEqual(len(self.fake.calls_to("POST", "/sync/history/remove")), 1)

    def test_unplayed_without_ledger_is_noop(self):
        self.connect_viewer("")
        unplayed = self.played_movie(event_id="m|tt0111161|unplayed|1757449999000")
        unplayed["event"] = "unplayed"
        self.push(unplayed, type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(self.fake.calls, [])
        self.assertEqual(self.job_statuses(), ["done"])

    def test_anime_only_ids_skip_trakt_write(self):
        self.connect_viewer("")
        event = {
            "id": "a|kitsu:42323:7|played|1757441718000",
            "event": "played",
            "scope": "episode",
            "at": AT,
            "metaId": "kitsu:42323",
            "videoId": "kitsu:42323:7",
            "season": 1,
            "episode": 7,
            "ids": {"kitsu": "42323", "mal": "39535", "anilist": "108465"},
        }
        status, _ = self.push(event, type_="series", path_id="kitsu:42323:7")
        self.assertEqual(status, 204)
        self.process()
        self.assertEqual(self.fake.calls, [])
        self.assertEqual(self.job_statuses(), ["done"])

    def test_scrobble_start_and_pause(self):
        self.connect_viewer("")
        for name in ("start", "pause"):
            event = self.stop_event()
            event["id"] = f"e|tt0903747:3:7|{name}|1200000|1757438900000"
            event["event"] = name
            event["played"] = False
            event["positionMs"] = 1410000
            self.push(event)
        self.process()
        starts = [s for s in self.fake.scrobbles if s["action"] == "start"]
        pauses = [s for s in self.fake.scrobbles if s["action"] == "pause"]
        self.assertEqual(len(starts), 1)
        self.assertEqual(len(pauses), 1)
        self.assertEqual(starts[0]["body"]["progress"], 50.0)
        self.assertEqual(starts[0]["body"]["episode"], {"season": 3, "number": 7})
        self.assertEqual(
            starts[0]["body"]["show"]["ids"], {"imdb": "tt0903747", "tmdb": 1396, "tvdb": 81189}
        )

    def test_scrobble_stop_when_not_played(self):
        self.connect_viewer("")
        event = self.stop_event()
        event["played"] = False
        self.push(event)
        self.process()
        stops = [s for s in self.fake.scrobbles if s["action"] == "stop"]
        self.assertEqual(len(stops), 1)
        self.assertEqual(self.fake.calls_to("POST", "/sync/history"), [])
        self.assertEqual(self.fake.history, [])

    def test_scrobble_skipped_without_duration(self):
        self.connect_viewer("")
        event = self.stop_event()
        event["event"] = "start"
        event["played"] = False
        del event["durationMs"]
        self.push(event)
        self.process()
        self.assertEqual(self.fake.scrobbles, [])
        self.assertEqual(self.job_statuses(), ["done"])

    def test_watchlist_round_trip(self):
        self.connect_viewer("")
        event = {
            "id": "w|s|tt0903747|watchlisted|1757441718000",
            "event": "watchlisted",
            "scope": "series",
            "at": AT,
            "metaId": "tt0903747",
            "ids": dict(SHOW_IDS),
        }
        self.push(event, type_="series", path_id="tt0903747")
        self.process()
        self.assertEqual(len(self.fake.watchlist), 1)
        self.assertEqual(self.fake.watchlist[0]["kind"], "show")
        event["id"] = "w|s|tt0903747|unwatchlisted|1757449999000"
        event["event"] = "unwatchlisted"
        self.push(event, type_="series", path_id="tt0903747")
        self.process()
        self.assertEqual(self.fake.watchlist, [])
        movie = {
            "id": "w|m|tt0111161|watchlisted|1757441718000",
            "event": "watchlisted",
            "scope": "movie",
            "at": AT,
            "metaId": "tt0111161",
            "ids": dict(MOVIE_IDS),
        }
        self.push(movie, type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(len(self.fake.watchlist), 1)
        self.assertEqual(self.fake.watchlist[0]["kind"], "movie")

    def test_ratings_round_trip_all_scopes(self):
        self.connect_viewer("")

        def rated(scope, rating, **kw):
            event = {
                "id": f"r|{scope}|{kw.get('season')}|{kw.get('episode')}|rated|1757441718000",
                "event": "rated",
                "scope": scope,
                "at": AT,
                "rating": rating,
                "ids": dict(MOVIE_IDS if scope == "movie" else SHOW_IDS),
                **kw,
            }
            if scope == "movie":
                event["metaId"] = "tt0111161"
                self.push(event, type_="movie", path_id="tt0111161")
            elif scope == "episode":
                event["metaId"] = "tt0903747"
                event["videoId"] = "tt0903747:3:7"
                self.push(event)
            else:
                event["metaId"] = "tt0903747"
                self.push(event, type_="series", path_id="tt0903747")
            self.process()
            return event

        def unrated(event):
            event = dict(event)
            event["id"] = event["id"].replace("rated", "unrated")
            event["event"] = "unrated"
            event.pop("rating", None)
            scope = event["scope"]
            if scope == "movie":
                self.push(event, type_="movie", path_id="tt0111161")
            elif scope == "episode":
                self.push(event)
            else:
                self.push(event, type_="series", path_id="tt0903747")
            self.process()

        movie = rated("movie", 9)
        self.assertEqual(len(self.fake.ratings), 1)
        unrated(movie)
        self.assertEqual(self.fake.ratings, {})

        show = rated("series", 8)
        self.assertEqual(len(self.fake.ratings), 1)
        unrated(show)
        self.assertEqual(self.fake.ratings, {})

        season = rated("season", 7, season=3)
        self.assertEqual(len(self.fake.ratings), 1)
        stored = next(iter(self.fake.ratings.values()))
        self.assertEqual(stored["kind"], "season")
        self.assertEqual(stored["season"], 3)
        unrated(season)
        self.assertEqual(self.fake.ratings, {})

        episode = rated("episode", 8.5, season=3, episode=7)
        self.assertEqual(len(self.fake.ratings), 1)
        stored = next(iter(self.fake.ratings.values()))
        self.assertEqual(stored["kind"], "episode")
        self.assertEqual(stored["rating"], 9)
        unrated(episode)
        self.assertEqual(self.fake.ratings, {})

    def test_dropped_round_trip_uses_dropped_section(self):
        self.connect_viewer("")
        event = {
            "id": "d|tt0903747|dropped|1757441718000",
            "event": "dropped",
            "scope": "series",
            "at": AT,
            "metaId": "tt0903747",
            "ids": dict(SHOW_IDS),
        }
        self.push(event, type_="series", path_id="tt0903747")
        self.process()
        self.assertEqual(len(self.fake.calls_to("POST", "/users/hidden/dropped")), 1)
        self.assertEqual(len(self.fake.hidden["dropped"]), 1)
        self.assertEqual(self.fake.hidden["progress_watched"], [])
        event["id"] = "d|tt0903747|undropped|1757449999000"
        event["event"] = "undropped"
        self.push(event, type_="series", path_id="tt0903747")
        self.process()
        self.assertEqual(len(self.fake.calls_to("POST", "/users/hidden/dropped/remove")), 1)
        self.assertEqual(self.fake.hidden["dropped"], [])

    def test_token_refresh_rotates_and_persists(self):
        self.connect_viewer("", access="at1", refresh="rt1", expires=int(time.time()) - 10)
        self.push(self.played_movie(), type_="movie", path_id="tt0111161")
        self.process()
        refreshes = self.fake.calls_to("POST", "/oauth/token")
        self.assertEqual(len(refreshes), 1)
        self.assertEqual(refreshes[0]["body"]["refresh_token"], "rt1")
        self.assertEqual(refreshes[0]["body"]["client_secret"], "csecret")
        row = self.app.store.get_viewer("")
        assert row.access_token == "at2"
        assert row.refresh_token == "rt2"
        history = self.fake.calls_to("POST", "/sync/history")
        self.assertEqual(history[0]["auth"], "Bearer at2")


class LatencyTests(TrackerTestCase):
    def make_worker_app(self):
        app = self.make_app(
            {
                "INSTALL_KEY": "testkey",
                "TRAKT_CLIENT_ID": "cid",
                "TRAKT_CLIENT_SECRET": "csecret",
                "TRAKT_API_BASE": self.fake.base,
                "DATA_DIR": tempfile.mkdtemp(),
            }
        )
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(app))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        return app, server

    def test_event_reaches_trakt_within_two_seconds(self):
        app, server = self.make_worker_app()
        try:
            app.store.ensure_viewer("")
            app.store.save_tokens("", "at1", "rt1", int(time.time()) + 86400)
            app.start_worker()
            base = f"http://127.0.0.1:{server.server_address[1]}/testkey"
            started = time.monotonic()
            status, _ = http(
                "POST", f"{base}/watch_state/push/movie/tt0111161.json", self.played_movie()
            )
            self.assertEqual(status, 204)
            deadline = started + 2.0
            while time.monotonic() < deadline and not self.fake.history:
                time.sleep(0.01)
            elapsed = time.monotonic() - started
            self.assertEqual(len(self.fake.history), 1)
            self.assertLess(elapsed, 2.0)
        finally:
            app.stop_worker()
            server.shutdown()
            server.server_close()

    def test_burst_of_twenty_events_drains(self):
        app, server = self.make_worker_app()
        try:
            app.store.ensure_viewer("")
            app.store.save_tokens("", "at1", "rt1", int(time.time()) + 86400)
            app.start_worker()
            base = f"http://127.0.0.1:{server.server_address[1]}/testkey"
            started = time.monotonic()
            for i in range(20):
                imdb = f"tt2{i:06d}"
                event = {
                    "id": f"m|{imdb}|played|1757441718000",
                    "event": "played",
                    "scope": "movie",
                    "at": AT,
                    "metaId": imdb,
                    "ids": {"imdb": imdb},
                }
                status, _ = http(
                    "POST", f"{base}/watch_state/push/movie/{imdb}.json", event
                )
                self.assertEqual(status, 204)
            deadline = started + 5.0
            while time.monotonic() < deadline and len(self.fake.history) < 20:
                time.sleep(0.01)
            elapsed = time.monotonic() - started
            self.assertEqual(len(self.fake.history), 20)
            self.assertLess(elapsed, 5.0)
        finally:
            app.stop_worker()
            server.shutdown()
            server.server_close()


class ConnectTests(TrackerTestCase):
    def test_device_flow(self):
        status, body = http("POST", f"{self.base}/connect/start", {"viewer": "sam"})
        self.assertEqual(status, 200)
        self.assertEqual(body["user_code"], "UC-123")
        status, body = http("GET", f"{self.base}/connect/status?viewer=sam")
        self.assertEqual(body["status"], "pending")
        self.fake.device_approved = True
        self.app.store._write(
            "UPDATE pending_devices SET last_poll_at = 0 WHERE viewer = ?", ("sam",)
        )
        status, body = http("GET", f"{self.base}/connect/status?viewer=sam")
        self.assertEqual(body["status"], "connected")
        self.assertEqual(body["username"], "testuser")
        row = self.app.store.get_viewer("sam")
        assert row.slug == "testuser"
        assert row.access_token == "at1"
        settings = self.fake.calls_to("GET", "/users/settings")
        self.assertEqual(len(settings), 1)

    def test_pending_flow_takes_precedence_over_existing_token(self):
        self.connect_viewer("sam")
        self.app.store.save_tokens(
            "sam", "old-token", "old-refresh", int(time.time()) + 86400
        )
        http("POST", f"{self.base}/connect/start", {"viewer": "sam"})
        _status, body = http("GET", f"{self.base}/connect/status?viewer=sam")
        self.assertEqual(body["status"], "pending")
        self.assertEqual(len(self.fake.calls_to("POST", "/oauth/device/token")), 1)
        self.fake.device_approved = True
        self.app.store._write(
            "UPDATE pending_devices SET last_poll_at = 0 WHERE viewer = ?", ("sam",)
        )
        _status, body = http("GET", f"{self.base}/connect/status?viewer=sam")
        self.assertEqual(body["status"], "connected")
        row = self.app.store.get_viewer("sam")
        self.assertEqual(row.access_token, "at1")

    def test_expired_pending_with_existing_token_returns_expired(self):
        self.connect_viewer("sam")
        http("POST", f"{self.base}/connect/start", {"viewer": "sam"})
        self.app.store._write(
            "UPDATE pending_devices SET expires_at = ? WHERE viewer = ?",
            (int(time.time()) - 1, "sam"),
        )
        _status, body = http("GET", f"{self.base}/connect/status?viewer=sam")
        self.assertEqual(body["status"], "expired")
        self.assertIsNone(self.app.store.get_pending_device("sam"))

    def test_existing_token_without_pending_returns_connected(self):
        self.connect_viewer("sam")
        _status, body = http("GET", f"{self.base}/connect/status?viewer=sam")
        self.assertEqual(body["status"], "connected")
        self.assertEqual(body["username"], "testuser")

    def test_disconnect_clears_tokens_identity_and_pending(self):
        self.connect_viewer("sam")
        self.app.store.mark_needs_reconnect("sam")
        http("POST", f"{self.base}/connect/start", {"viewer": "sam"})
        self.assertIsNotNone(self.app.store.get_pending_device("sam"))
        status, body = http(
            "POST", f"{self.base}/connect/disconnect", {"viewer": "sam"}
        )
        self.assertEqual(status, 200)
        row = self.app.store.get_viewer("sam")
        self.assertIsNotNone(row)
        self.assertIsNone(row.access_token)
        self.assertIsNone(row.refresh_token)
        self.assertIsNone(row.username)
        self.assertIsNone(row.slug)
        self.assertFalse(row.needs_reconnect)
        self.assertIsNone(self.app.store.get_pending_device("sam"))
        _status, body = http("GET", f"{self.base}/connect/status?viewer=sam")
        self.assertEqual(body["status"], "expired")

    def test_disconnect_unknown_viewer_is_a_clean_error(self):
        status, body = http(
            "POST", f"{self.base}/connect/disconnect", {"viewer": "nobody"}
        )
        self.assertEqual(status, 404)
        self.assertEqual(body, {"error": "unknown viewer"})

    def test_reconnect_after_disconnect(self):
        self.connect_viewer("sam")
        http("POST", f"{self.base}/connect/disconnect", {"viewer": "sam"})
        status, body = http("POST", f"{self.base}/connect/start", {"viewer": "sam"})
        self.assertEqual(status, 200)
        self.fake.device_approved = True
        self.app.store._write(
            "UPDATE pending_devices SET last_poll_at = 0 WHERE viewer = ?", ("sam",)
        )
        _status, body = http("GET", f"{self.base}/connect/status?viewer=sam")
        self.assertEqual(body["status"], "connected")

    def test_configure_page_carries_disconnect_confirmation(self):
        conn = HTTPConnection("127.0.0.1", self.port, timeout=10)
        conn.request("GET", "/testkey/configure")
        page = conn.getresponse().read().decode("utf-8")
        conn.close()
        self.assertIn("at-confirm", page)
        self.assertIn("function buildConfirm(entry)", page)
        self.assertNotIn("Object.assign", page)
        self.assertIn("entry.connected || entry.needsReconnect", page)
        self.assertNotIn("at-dialog-backdrop", page)
        self.assertIn("at-disconnect-x", page)
        self.assertIn('fetch("connect/disconnect"', page)
        self.assertIn("prefers-reduced-motion", page)

    def test_device_flow_and_refresh_without_client_secret(self):
        app = self.make_app(
            {
                "INSTALL_KEY": "testkey",
                "TRAKT_CLIENT_ID": "cid",
                "TRAKT_API_BASE": self.fake.base,
                "DATA_DIR": tempfile.mkdtemp(),
                "WORKER_POLL_SECONDS": "0.05",
            }
        )
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(app))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            base = f"http://127.0.0.1:{server.server_address[1]}/testkey"
            status, body = http("GET", f"http://127.0.0.1:{server.server_address[1]}/healthz")
            self.assertTrue(body["trakt_configured"])
            status, body = http("POST", f"{base}/connect/start", {"viewer": "sam"})
            self.assertEqual(status, 200)
            self.fake.device_approved = True
            app.store._write(
                "UPDATE pending_devices SET last_poll_at = 0 WHERE viewer = ?", ("sam",)
            )
            status, body = http("GET", f"{base}/connect/status?viewer=sam")
            self.assertEqual(body["status"], "connected")
            token_calls = self.fake.calls_to("POST", "/oauth/device/token")
            self.assertEqual(len(token_calls), 1)
            self.assertNotIn("client_secret", token_calls[0]["body"])
            app.store.save_tokens("sam", "at1", "rt1", int(time.time()) - 10)
            app.client.call("sam", "GET", "/sync/playback")
            refreshes = self.fake.calls_to("POST", "/oauth/token")
            self.assertEqual(len(refreshes), 1)
            self.assertNotIn("client_secret", refreshes[0]["body"])
            assert app.store.get_viewer("sam").refresh_token == "rt2"
        finally:
            server.shutdown()
            server.server_close()


class AccountLifecycleTests(TrackerTestCase):
    def reconnect(self, viewer, username, slug):
        self.fake.username = username
        self.fake.slug = slug
        self.fake.device_approved = True
        status, _body = http("POST", f"{self.base}/connect/start", {"viewer": viewer})
        self.assertEqual(status, 200)
        _status, body = http("GET", f"{self.base}/connect/status?viewer={viewer}")
        self.assertEqual(body["status"], "connected")
        self.assertEqual(self.app.store.get_viewer(viewer).slug, slug)

    def ledger_count(self, viewer):
        row = self.app.store._conn().execute(
            "SELECT COUNT(*) AS n FROM ledger WHERE viewer = ?", (viewer,)
        ).fetchone()
        return row["n"]

    def test_disconnect_drops_queued_jobs_and_pull_cache(self):
        self.connect_viewer("sam")
        self.push(self.played_movie(), viewer="sam", type_="movie", path_id="tt0111161")
        self.app.store.enqueue_event("sam", "dead|1", self.played_movie(event_id="dead|1"))
        dead_id = self.app.store._conn().execute(
            "SELECT MAX(id) AS id FROM jobs"
        ).fetchone()["id"]
        self.app.store.kill_job(dead_id, "boom")
        self.app.store.save_pull_cache("sam", "v1", {"watched": []})
        self.app.store.add_ledger("sam", "movie:tt0111161", "tt0111161", "movie", None, None, AT)
        self.assertTrue(self.app.store.disconnect_viewer("sam"))
        self.assertEqual(self.job_statuses(), ["dead"])
        self.assertIsNone(self.app.store.get_pull_cache("sam"))
        seen = self.app.store._conn().execute(
            "SELECT COUNT(*) AS n FROM seen_events WHERE viewer = 'sam'"
        ).fetchone()["n"]
        self.assertEqual(seen, 1)
        self.assertEqual(self.ledger_count("sam"), 1)
        self.assertEqual(self.app.store.ledger_rows("sam", "movie:tt0111161"), [])

    def test_account_switch_isolation(self):
        self.connect_viewer("sam")
        self.push(self.played_movie(), viewer="sam", type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(len(self.fake.history), 1)
        rows = self.app.store.ledger_rows("sam", "movie:tt0111161")
        self.assertEqual([r.slug for r in rows], ["testuser"])
        self.app.store.disconnect_viewer("sam")
        self.reconnect("sam", "otheruser", "otheruser")
        unplayed = self.played_movie(at=AT + 5000, event_id="m|unplayed|other")
        unplayed["event"] = "unplayed"
        self.push(unplayed, viewer="sam", type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(self.fake.calls_to("POST", "/sync/history/remove"), [])
        self.assertEqual(self.ledger_count("sam"), 1)
        # Prior account's play does not dedupe the new account's play.
        self.push(
            self.played_movie(event_id="m|played|other"),
            viewer="sam",
            type_="movie",
            path_id="tt0111161",
        )
        self.process()
        self.assertEqual(len(self.fake.calls_to("POST", "/sync/history")), 2)
        self.app.store.disconnect_viewer("sam")
        self.reconnect("sam", "testuser", "testuser")
        unplayed = self.played_movie(at=AT + 9000, event_id="m|unplayed|back")
        unplayed["event"] = "unplayed"
        self.push(unplayed, viewer="sam", type_="movie", path_id="tt0111161")
        self.process()
        removes = self.fake.calls_to("POST", "/sync/history/remove")
        self.assertEqual(len(removes), 1)
        self.assertEqual(len(removes[0]["body"]["movies"]), 1)
        self.assertEqual(removes[0]["body"]["movies"][0]["watched_at"], unix_to_iso(AT))

    def test_same_account_reconnect_keeps_unmark(self):
        self.connect_viewer("sam")
        self.push(self.played_movie(), viewer="sam", type_="movie", path_id="tt0111161")
        self.process()
        self.app.store.disconnect_viewer("sam")
        self.reconnect("sam", "testuser", "testuser")
        unplayed = self.played_movie(at=AT + 5000, event_id="m|unplayed|same")
        unplayed["event"] = "unplayed"
        self.push(unplayed, viewer="sam", type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(len(self.fake.calls_to("POST", "/sync/history/remove")), 1)
        self.assertEqual(self.app.store.ledger_rows("sam", "movie:tt0111161"), [])

    def test_slug_change_without_disconnect_drops_queue_and_cache(self):
        self.connect_viewer("sam")
        self.push(self.played_movie(), viewer="sam", type_="movie", path_id="tt0111161")
        self.app.store.save_pull_cache("sam", "v1", {"watched": []})
        self.reconnect("sam", "otheruser", "otheruser")
        self.assertEqual(self.job_statuses(), [])
        self.assertIsNone(self.app.store.get_pull_cache("sam"))

    def test_disconnect_during_refresh_does_not_resurrect(self):
        self.connect_viewer("sam", expires=int(time.time()) - 10)
        self.fake.refresh_delay = 0.5
        refreshed = []
        refresher = threading.Thread(
            target=lambda: refreshed.append(self.app.client.refresh("sam")), daemon=True
        )
        refresher.start()
        deadline = time.time() + 5
        while not self.fake.calls_to("POST", "/oauth/token"):
            self.assertLess(time.time(), deadline)
            time.sleep(0.01)
        disconnecter = threading.Thread(
            target=lambda: self.app.store.disconnect_viewer("sam"), daemon=True
        )
        disconnecter.start()
        refresher.join(10)
        disconnecter.join(10)
        self.assertFalse(refresher.is_alive())
        self.assertFalse(disconnecter.is_alive())
        row = self.app.store.get_viewer("sam")
        self.assertIsNone(row.access_token)
        self.assertIsNone(row.refresh_token)
        self.assertIsNone(row.slug)
        self.assertFalse(row.needs_reconnect)
        saved = self.app.store.save_tokens(
            "sam", "atX", "rtX", int(time.time()) + 3600, expected_refresh_token="rt1"
        )
        self.assertFalse(saved)
        self.assertIsNone(self.app.store.get_viewer("sam").access_token)

    def test_disconnect_during_pending_completion(self):
        http("POST", f"{self.base}/connect/start", {"viewer": "sam"})
        self.fake.device_approved = True
        entered = threading.Event()
        release = threading.Event()
        original = self.app.client.device_token

        def blocking(device_code):
            entered.set()
            release.wait(10)
            return original(device_code)

        self.app.client.device_token = blocking
        results = []
        try:
            poller = threading.Thread(
                target=lambda: results.append(self.app.connect_status("sam")), daemon=True
            )
            poller.start()
            self.assertTrue(entered.wait(5))
            disconnecter = threading.Thread(
                target=lambda: self.app.store.disconnect_viewer("sam"), daemon=True
            )
            disconnecter.start()
            release.set()
            poller.join(10)
            disconnecter.join(10)
        finally:
            self.app.client.device_token = original
        self.assertFalse(poller.is_alive())
        self.assertFalse(disconnecter.is_alive())
        row = self.app.store.get_viewer("sam")
        self.assertIsNone(row.access_token)
        self.assertIsNone(row.refresh_token)
        self.assertIsNone(self.app.store.get_pending_device("sam"))

    def test_concurrent_status_polls_both_connected(self):
        http("POST", f"{self.base}/connect/start", {"viewer": "sam"})
        self.fake.device_approved = True
        barrier = threading.Barrier(2)
        results = []
        errors = []

        def poll():
            try:
                barrier.wait(5)
                results.append(self.app.connect_status("sam"))
            except Exception as err:
                errors.append(err)

        threads = [threading.Thread(target=poll, daemon=True) for _ in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(10)
        self.assertEqual(errors, [])
        self.assertEqual([r["status"] for r in results], ["connected", "connected"])
        self.assertEqual(len(self.fake.calls_to("POST", "/oauth/device/token")), 1)
        self.assertEqual(self.app.store.get_viewer("sam").access_token, "at1")

    def test_ledger_slug_migration_backfills_from_viewer(self):
        data_dir = tempfile.mkdtemp()
        store = Store(data_dir)
        store.ensure_viewer("sam")
        store.save_tokens("sam", "at1", "rt1", int(time.time()) + 3600)
        store.save_identity("sam", "testuser", "testuser")
        store.add_ledger("sam", "movie:tt0111161", "tt0111161", "movie", None, None, AT)
        conn = store._conn()
        conn.execute("ALTER TABLE ledger DROP COLUMN slug")
        conn.commit()
        store.close()
        reopened = Store(data_dir)
        try:
            rows = reopened.ledger_rows("sam", "movie:tt0111161")
            self.assertEqual([r.slug for r in rows], ["testuser"])
        finally:
            reopened.close()


class SecurityTests(TrackerTestCase):
    def test_non_ascii_key_segment_gets_a_clean_404(self):
        conn = HTTPConnection("127.0.0.1", self.port, timeout=10)
        conn.request("GET", "/%C3%A9abc/manifest.json")
        resp = conn.getresponse()
        body = json.loads(resp.read())
        conn.close()
        self.assertEqual(resp.status, 404)
        self.assertEqual(body, {"error": "not found"})
        status, body = http("GET", f"http://127.0.0.1:{self.port}/healthz")
        self.assertEqual(status, 200)
        self.assertTrue(body["ok"])

    def test_unread_body_does_not_poison_the_next_request(self):
        conn = HTTPConnection("127.0.0.1", self.port, timeout=10)
        conn.request(
            "POST",
            "/wrongkey/watch_state/push/movie/tt0111161.json",
            body=json.dumps({"id": "x", "event": "played"}),
            headers={"Content-Type": "application/json"},
        )
        resp = conn.getresponse()
        resp.read()
        self.assertEqual(resp.status, 404)
        conn.request("GET", "/healthz")
        resp = conn.getresponse()
        body = json.loads(resp.read())
        conn.close()
        self.assertEqual(resp.status, 200)
        self.assertTrue(body["ok"])

    def test_request_logs_redact_the_install_key(self):
        with self.assertLogs("aiostreams_trakt_addon", level="DEBUG") as captured:
            status, _ = http("GET", f"{self.base}/manifest.json")
            self.assertEqual(status, 200)
        messages = [record.getMessage() for record in captured.records]
        self.assertTrue(any("<key>" in message for message in messages))
        self.assertFalse(any("testkey" in message for message in messages))

    def test_configure_page_security_headers(self):
        conn = HTTPConnection("127.0.0.1", self.port, timeout=10)
        conn.request("GET", "/testkey/configure")
        resp = conn.getresponse()
        resp.read()
        conn.close()
        self.assertEqual(resp.status, 200)
        self.assertEqual(resp.getheader("X-Content-Type-Options"), "nosniff")
        policy = resp.getheader("Content-Security-Policy") or ""
        self.assertIn("default-src 'none'", policy)
        self.assertIn("connect-src 'self'", policy)


class OpsTests(TrackerTestCase):
    def config_for(self, data_dir, key="testkey"):
        return Config.from_env(
            {
                "INSTALL_KEY": key,
                "TRAKT_CLIENT_ID": "cid",
                "TRAKT_API_BASE": self.fake.base,
                "DATA_DIR": data_dir,
            }
        )

    def test_startup_with_unwritable_data_dir_fails_fast(self):
        blocker = os.path.join(self.tmp, "blocker")
        with open(blocker, "w") as handle:
            handle.write("not a directory")
        with self.assertRaises(SystemExit) as caught:
            run(self.config_for(os.path.join(blocker, "sub")))
        self.assertIn("DATA_DIR", str(caught.exception))

    def test_startup_with_corrupt_database_fails_fast(self):
        data_dir = tempfile.mkdtemp()
        with open(os.path.join(data_dir, "tracker.sqlite3"), "wb") as handle:
            handle.write(b"this is not a sqlite database")
        with self.assertRaises(SystemExit) as caught:
            run(self.config_for(data_dir))
        self.assertIn("database", str(caught.exception))

    def test_install_key_change_keeps_viewer_state(self):
        self.connect_viewer("")
        self.push(self.played_movie(), type_="movie", path_id="tt0111161")
        self.process()
        app2 = self.make_app(
            {
                "INSTALL_KEY": "newkey",
                "TRAKT_CLIENT_ID": "cid",
                "TRAKT_CLIENT_SECRET": "csecret",
                "TRAKT_API_BASE": self.fake.base,
                "DATA_DIR": self.tmp,
                "WORKER_POLL_SECONDS": "0.05",
            }
        )
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(app2))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            port = server.server_address[1]
            status, _ = http("GET", f"http://127.0.0.1:{port}/newkey/manifest.json")
            self.assertEqual(status, 200)
            status, _ = http("GET", f"http://127.0.0.1:{port}/testkey/manifest.json")
            self.assertEqual(status, 404)
            status, body = http("GET", f"http://127.0.0.1:{port}/newkey/watch_state/pull.json")
            self.assertEqual(status, 200)
            self.assertEqual(body["watched"]["movies"], ["tt0111161"])
            row = app2.store.get_viewer("")
            assert row.access_token == "at1"
        finally:
            server.shutdown()
            server.server_close()
            app2.close()


class AuthLifecycleTests(TrackerTestCase):
    def raw(self, method, path, body=None, headers=None):
        conn = HTTPConnection("127.0.0.1", self.port, timeout=10)
        conn.request(method, path, body=body, headers=headers or {})
        resp = conn.getresponse()
        data = resp.read()
        conn.close()
        return resp.status, data

    def start_connect(self, viewer):
        status, body = http("POST", f"{self.base}/connect/start", {"viewer": viewer})
        self.assertEqual(status, 200)
        return body

    def backdate_poll(self, viewer):
        self.app.store._write(
            "UPDATE pending_devices SET last_poll_at = 0 WHERE viewer = ?", (viewer,)
        )

    def test_device_code_expires(self):
        body = self.start_connect("sam")
        self.assertEqual(body["user_code"], "UC-123")
        self.app.store._write(
            "UPDATE pending_devices SET expires_at = ? WHERE viewer = ?",
            (int(time.time()) - 1, "sam"),
        )
        status, body = http("GET", f"{self.base}/connect/status?viewer=sam")
        self.assertEqual(status, 200)
        self.assertEqual(body["status"], "expired")
        self.assertIsNone(self.app.store.get_pending_device("sam"))

    def test_status_polls_respect_the_interval(self):
        self.start_connect("sam")
        self.app.store._write(
            "UPDATE pending_devices SET interval_seconds = 3600 WHERE viewer = ?",
            ("sam",),
        )
        _status, body = http("GET", f"{self.base}/connect/status?viewer=sam")
        self.assertEqual(body["status"], "pending")
        _status, body = http("GET", f"{self.base}/connect/status?viewer=sam")
        self.assertEqual(body["status"], "pending")
        self.assertEqual(len(self.fake.calls_to("POST", "/oauth/device/token")), 1)

    def test_unapproved_code_stays_pending(self):
        self.start_connect("sam")
        http("GET", f"{self.base}/connect/status?viewer=sam")
        self.backdate_poll("sam")
        _status, body = http("GET", f"{self.base}/connect/status?viewer=sam")
        self.assertEqual(body["status"], "pending")
        self.assertEqual(len(self.fake.calls_to("POST", "/oauth/device/token")), 2)

    def test_second_connect_issues_a_new_device_code(self):
        self.start_connect("sam")
        self.fake.device_approved = True
        self.backdate_poll("sam")
        _status, body = http("GET", f"{self.base}/connect/status?viewer=sam")
        self.assertEqual(body["status"], "connected")
        self.start_connect("sam")
        self.assertEqual(len(self.fake.calls_to("POST", "/oauth/device/code")), 2)

    def test_refresh_rotation_chain_uses_the_latest_token(self):
        self.connect_viewer("rot", expires=int(time.time()) - 10)
        for _ in range(3):
            self.app.client.call("rot", "GET", "/sync/playback")
            row = self.app.store.get_viewer("rot")
            self.app.store.save_tokens(
                "rot", row.access_token, row.refresh_token, int(time.time()) - 10
            )
        used = [
            c["body"]["refresh_token"] for c in self.fake.calls_to("POST", "/oauth/token")
        ]
        self.assertEqual(used, ["rt1", "rt2", "rt3"])
        assert self.app.store.get_viewer("rot").refresh_token == "rt4"

    def test_expiry_mid_burst_refreshes_once(self):
        self.connect_viewer("", expires=int(time.time()) + 30)
        for _ in range(20):
            self.app.client.call("", "GET", "/sync/playback")
        self.assertEqual(len(self.fake.calls_to("POST", "/oauth/token")), 1)

    def test_revoked_refresh_token_end_to_end(self):
        self.connect_viewer("")
        self.fake.refresh_fails = True
        self.app.store.save_tokens("", "at1", "rt1", int(time.time()) - 10)
        status, _ = self.push(self.played_movie(), type_="movie", path_id="tt0111161")
        self.assertEqual(status, 204)
        self.process()
        rows = self.app.store._conn().execute("SELECT * FROM jobs").fetchall()
        self.assertEqual(rows[0]["status"], "pending")
        assert self.app.store.get_viewer("").needs_reconnect
        status, _ = self.push(
            self.played_movie(event_id="after|revoke"), type_="movie", path_id="tt0111161"
        )
        self.assertEqual(status, 401)
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual(body, {"version": "trakt:none", "items": []})

    def test_wrong_install_key_is_404_on_every_route(self):
        bad = f"http://127.0.0.1:{self.port}/wrongkey"
        checks = [
            ("GET", f"{bad}/manifest.json", None),
            ("GET", f"{bad}/configure", None),
            ("GET", f"{bad}/connect/status?viewer=sam", None),
            ("GET", f"{bad}/watch_state/pull.json", None),
            ("POST", f"{bad}/connect/start", {"viewer": "sam"}),
            ("POST", f"{bad}/watch_state/push/movie/tt0111161.json", {"id": "x"}),
        ]
        for method, url, payload in checks:
            with self.subTest(url=url):
                status, _ = http(method, url, payload)
                self.assertEqual(status, 404)

    def test_oversized_body_is_rejected(self):
        self.connect_viewer("")
        status, _ = self.raw(
            "POST",
            "/testkey/watch_state/push/movie/tt0111161.json",
            body=b"x" * (1024 * 1024 + 1),
            headers={"Content-Type": "application/json"},
        )
        self.assertEqual(status, 400)
        self.assertEqual(self.job_statuses(), [])

    def test_missing_content_type_is_still_processed(self):
        self.connect_viewer("")
        payload = json.dumps(self.played_movie()).encode()
        status, _ = self.raw(
            "POST", "/testkey/watch_state/push/movie/tt0111161.json", body=payload
        )
        self.assertEqual(status, 204)
        self.process()
        self.assertEqual(len(self.fake.history), 1)

    def test_repeated_viewer_parameter_first_value_wins(self):
        self.connect_viewer("amy")
        status, body = http("GET", f"{self.base}/watch_state/pull.json?viewer=ghost&viewer=amy")
        self.assertEqual(status, 200)
        self.assertEqual(body, {"version": "trakt:none", "items": []})
        status, _ = http("GET", f"{self.base}/watch_state/pull.json?viewer=amy&viewer=ghost")
        self.assertEqual(status, 200)


class FailureTests(TrackerTestCase):
    def setUp(self):
        super().setUp()
        self.connect_viewer("")

    def fast_forward(self):
        self.app.store._write("UPDATE jobs SET next_run_at = 0 WHERE status = 'pending'")

    def job_rows(self):
        return self.app.store._conn().execute("SELECT * FROM jobs ORDER BY id").fetchall()

    def push_played_movie(self, event_id="f|1", at=AT):
        status, _ = self.push(
            self.played_movie(event_id=event_id, at=at), type_="movie", path_id="tt0111161"
        )
        self.assertEqual(status, 204)

    def test_history_500_retries_with_backoff_then_succeeds(self):
        self.fake.fail_modes["/sync/history"] = [("status", 500, None)]
        self.push_played_movie()
        before = int(time.time())
        self.process()
        row = self.job_rows()[0]
        self.assertEqual(row["status"], "pending")
        self.assertEqual(row["attempts"], 1)
        self.assertTrue(25 <= row["next_run_at"] - before <= 35)
        self.fast_forward()
        self.process()
        self.assertEqual(self.job_statuses(), ["done"])
        self.assertEqual(len(self.fake.history), 1)

    def test_429_retry_after_is_honored(self):
        self.fake.fail_modes["/sync/history"] = [("status", 429, {"Retry-After": "120"})]
        self.push_played_movie()
        before = int(time.time())
        self.process()
        row = self.job_rows()[0]
        self.assertEqual(row["status"], "pending")
        self.assertEqual(row["attempts"], 1)
        self.assertTrue(115 <= row["next_run_at"] - before <= 125)
        self.fast_forward()
        self.process()
        self.assertEqual(self.job_statuses(), ["done"])

    def test_429_without_retry_after_uses_backoff(self):
        self.fake.fail_modes["/sync/history"] = [("status", 429, None)]
        self.push_played_movie()
        before = int(time.time())
        self.process()
        row = self.job_rows()[0]
        self.assertEqual(row["status"], "pending")
        self.assertTrue(25 <= row["next_run_at"] - before <= 35)

    def test_400_never_retries(self):
        self.fake.fail_modes["/sync/history"] = [("status", 400, None)]
        self.push_played_movie()
        self.process()
        row = self.job_rows()[0]
        self.assertEqual(row["status"], "dead")
        self.assertEqual(row["attempts"], 0)
        self.assertEqual(self.fake.history, [])

    def test_scrobble_500_drops_the_job(self):
        self.fake.fail_modes["/scrobble/start"] = [("status", 500, None)]
        event = {
            "id": "f|scrobble",
            "event": "start",
            "scope": "movie",
            "at": AT,
            "metaId": "tt0111161",
            "ids": dict(MOVIE_IDS),
            "positionMs": 1000,
            "durationMs": 2000,
        }
        self.push(event, type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(self.job_statuses(), ["dead"])
        self.assertEqual(self.fake.scrobbles, [])

    def test_garbage_response_body_retries(self):
        self.fake.fail_modes["/sync/history"] = [("garbage",)]
        self.push_played_movie()
        self.process()
        self.assertEqual(self.job_statuses(), ["pending"])
        self.fast_forward()
        self.process()
        self.assertEqual(self.job_statuses(), ["done"])
        self.assertEqual(len(self.fake.history), 1)

    def test_empty_200_body_counts_as_written(self):
        self.fake.fail_modes["/sync/watchlist"] = [("empty",)]
        event = {
            "id": "f|watchlist",
            "event": "watchlisted",
            "scope": "movie",
            "at": AT,
            "metaId": "tt0111161",
            "ids": dict(MOVIE_IDS),
        }
        self.push(event, type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(self.job_statuses(), ["done"])

    def test_connection_reset_retries(self):
        self.fake.fail_modes["/sync/history"] = [("reset",)]
        self.push_played_movie()
        self.process()
        self.assertEqual(self.job_statuses(), ["pending"])
        self.fast_forward()
        self.process()
        self.assertEqual(self.job_statuses(), ["done"])
        self.assertEqual(len(self.fake.history), 1)

    def test_failed_history_remove_keeps_ledger_until_retry(self):
        self.push_played_movie()
        self.process()
        self.assertEqual(len(self.fake.history), 1)
        self.fake.fail_modes["/sync/history/remove"] = [("status", 500, None)]
        unplayed = self.played_movie(event_id="f|unplayed", at=AT + 60)
        unplayed["event"] = "unplayed"
        self.push(unplayed, type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(self.job_statuses(), ["done", "pending"])
        self.assertEqual(len(self.fake.history), 1)
        rows = self.app.store._conn().execute("SELECT COUNT(*) AS n FROM ledger").fetchone()
        self.assertEqual(rows["n"], 1)
        self.fast_forward()
        self.process()
        self.assertEqual(self.job_statuses(), ["done", "done"])
        self.assertEqual(self.fake.history, [])
        rows = self.app.store._conn().execute("SELECT COUNT(*) AS n FROM ledger").fetchone()
        self.assertEqual(rows["n"], 0)

    def test_outage_then_recovery_drains_backlog_in_order(self):
        self.fake.fail_paths.add("/sync/history")
        for n in range(3):
            self.push_played_movie(event_id=f"outage|{n}", at=AT + n * 86401)
        self.process()
        self.assertEqual(self.job_statuses(), ["pending"] * 3)
        self.fake.fail_paths.discard("/sync/history")
        self.fast_forward()
        self.process()
        self.assertEqual(self.job_statuses(), ["done"] * 3)
        stamps = [e["watched_at"] for e in self.fake.history]
        self.assertEqual(stamps, [AT, AT + 86401, AT + 172802])

    def test_refresh_500_is_transient_not_reconnect(self):
        self.app.store.save_tokens("", "at1", "rt1", int(time.time()) - 10)
        self.fake.fail_modes["/oauth/token"] = [("status", 500, None)]
        with self.assertRaises(Exception) as caught:
            self.app.client.call("", "GET", "/sync/playback")
        self.assertEqual(getattr(caught.exception, "status", None), 500)
        assert not self.app.store.get_viewer("").needs_reconnect
        data = self.app.client.call("", "GET", "/sync/playback")
        self.assertIsInstance(data, list)

    def test_pull_ratings_failure_omits_only_ratings(self):
        self.connect_viewer("")
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertIn("ratings", body)
        self.app.store._write("DELETE FROM pull_cache")
        self.fake.fail_paths.add("/users/testuser/ratings/movies")
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertIn("watched", body)
        self.assertIn("watchlist", body)
        self.assertNotIn("ratings", body)


class ConcurrencyTests(TrackerTestCase):
    def run_threads(self, count, fn):
        errors = []

        def wrapped(index):
            try:
                fn(index)
            except Exception as err:
                errors.append(err)

        threads = [threading.Thread(target=wrapped, args=(i,)) for i in range(count)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(30)
        self.assertEqual(errors, [])
        self.assertFalse(any(thread.is_alive() for thread in threads))

    def test_record_event_is_atomic_under_threads(self):
        self.connect_viewer("")
        event = self.played_movie(event_id="race|1")
        results = []
        self.run_threads(
            16, lambda _i: results.append(self.app.store.record_event("", "race|1", event))
        )
        self.assertEqual(sum(1 for r in results if r), 1)
        self.assertEqual(len(self.job_statuses()), 1)

    def test_concurrent_refresh_makes_one_token_call(self):
        self.connect_viewer("cc", expires=int(time.time()) - 10)
        self.fake.refresh_delay = 0.3
        self.run_threads(8, lambda _i: self.app.client.call("cc", "GET", "/sync/playback"))
        self.assertEqual(len(self.fake.calls_to("POST", "/oauth/token")), 1)
        assert self.app.store.get_viewer("cc").refresh_token == "rt2"

    def test_parallel_pushes_from_multiple_viewers(self):
        viewers = [f"v{i}" for i in range(4)]
        for viewer in viewers:
            self.connect_viewer(viewer)

        def push_batch(index):
            viewer = viewers[index]
            for n in range(10):
                status, _ = self.push(
                    self.played_movie(event_id=f"{viewer}|{n}", at=AT + n * 86401),
                    viewer=viewer,
                    type_="movie",
                    path_id="tt0111161",
                )
                self.assertEqual(status, 204)

        self.run_threads(4, push_batch)
        self.process()
        self.assertEqual(self.job_statuses(), ["done"] * 40)
        rows = self.app.store._conn().execute(
            "SELECT viewer, COUNT(*) AS n FROM ledger GROUP BY viewer"
        ).fetchall()
        self.assertEqual({r["viewer"]: r["n"] for r in rows}, {v: 10 for v in viewers})

    def test_restart_with_pending_jobs_drains_exactly_once(self):
        self.connect_viewer("")
        for n in range(5):
            self.push(
                self.played_movie(event_id=f"restart|{n}", at=AT + n * 86401),
                type_="movie",
                path_id="tt0111161",
            )
        env = {
            "INSTALL_KEY": "testkey",
            "TRAKT_CLIENT_ID": "cid",
            "TRAKT_CLIENT_SECRET": "csecret",
            "TRAKT_API_BASE": self.fake.base,
            "DATA_DIR": self.tmp,
            "WORKER_POLL_SECONDS": "0.05",
        }
        app2 = self.make_app(env)
        try:
            app2.push.process_due_jobs()
        finally:
            app2.close()
        self.assertEqual(self.job_statuses(), ["done"] * 5)
        self.assertEqual(len(self.fake.history), 5)
        self.process()
        self.assertEqual(len(self.fake.history), 5)

    def test_pushes_while_worker_drains(self):
        self.connect_viewer("")
        stop = threading.Event()

        def drain():
            while not stop.is_set():
                self.app.push.process_due_jobs()
                time.sleep(0.01)

        drainer = threading.Thread(target=drain, daemon=True)
        drainer.start()

        def push_batch(index):
            for n in range(25):
                status, _ = self.push(
                    self.played_movie(
                        event_id=f"drain|{index}|{n}",
                        at=AT + (index * 25 + n) * 86401,
                    ),
                    type_="movie",
                    path_id="tt0111161",
                )
                self.assertEqual(status, 204)

        try:
            self.run_threads(4, push_batch)
        finally:
            stop.set()
            drainer.join(30)
        self.process()
        self.assertEqual(self.job_statuses(), ["done"] * 100)
        self.assertEqual(len(self.fake.history), 100)

    def test_redelivery_while_job_is_processing(self):
        self.connect_viewer("")
        entered = threading.Event()
        release = threading.Event()
        original = self.app.writes.history_add

        def blocking(viewer, event, targets):
            entered.set()
            release.wait(10)
            return original(viewer, event, targets)

        self.app.writes.history_add = blocking
        try:
            self.push(self.played_movie(), type_="movie", path_id="tt0111161")
            worker = threading.Thread(target=self.process, daemon=True)
            worker.start()
            self.assertTrue(entered.wait(5))
            status, _ = self.push(self.played_movie(), type_="movie", path_id="tt0111161")
            self.assertEqual(status, 204)
            release.set()
            worker.join(30)
        finally:
            self.app.writes.history_add = original
        self.assertEqual(len(self.fake.history), 1)
        self.assertEqual(self.job_statuses(), ["done"])


class EdgeCaseTests(TrackerTestCase):
    def setUp(self):
        super().setUp()
        self.connect_viewer("")

    def base_event(self, **overrides):
        event = {
            "id": "x|1",
            "event": "played",
            "scope": "movie",
            "at": AT,
            "metaId": "tt0111161",
            "ids": dict(MOVIE_IDS),
        }
        event.update(overrides)
        return event

    def ledger_count(self):
        row = self.app.store._conn().execute(
            "SELECT COUNT(*) AS n FROM ledger"
        ).fetchone()
        return row["n"]

    def test_ids_not_an_object_is_ignored(self):
        status, _ = self.push(self.base_event(ids=["tt0111161"]), type_="movie", path_id="tt0111161")
        self.assertEqual(status, 204)
        self.process()
        self.assertEqual(self.job_statuses(), ["done"])
        self.assertEqual(self.fake.history, [])

    def test_missing_ids_is_ignored(self):
        event = self.base_event()
        del event["ids"]
        status, _ = self.push(event, type_="movie", path_id="tt0111161")
        self.assertEqual(status, 204)
        self.process()
        self.assertEqual(self.job_statuses(), ["done"])
        self.assertEqual(self.fake.history, [])

    def test_scrobble_progress_clamps_at_100(self):
        event = self.base_event(
            id="s|clamp",
            event="stop",
            scope="episode",
            videoId="tt0903747:3:7",
            season=3,
            episode=7,
            metaId="tt0903747",
            ids=dict(SHOW_IDS),
            positionMs=9999999,
            durationMs=2820000,
        )
        self.push(event, type_="series", path_id="tt0903747:3:7")
        self.process()
        self.assertEqual(len(self.fake.scrobbles), 1)
        self.assertEqual(self.fake.scrobbles[0]["body"]["progress"], 100.0)

    def test_scrobble_pause_above_80_is_skipped(self):
        cases = [
            ("pause-85", "pause", 2397000),
            ("pause-at-end", "pause", 2820000),
            ("pause-past-end", "pause", 9999999),
        ]
        for label, name, position in cases:
            with self.subTest(label=label):
                event = self.base_event(
                    id=f"s|skip-80-{label}",
                    event=name,
                    scope="episode",
                    videoId="tt0903747:3:7",
                    season=3,
                    episode=7,
                    metaId="tt0903747",
                    ids=dict(SHOW_IDS),
                    positionMs=position,
                    durationMs=2820000,
                )
                self.push(event, type_="series", path_id="tt0903747:3:7")
        self.process()
        self.assertEqual(self.fake.scrobbles, [])
        self.assertEqual(self.job_statuses(), ["done"] * 3)

    def test_scrobble_start_above_80_is_sent(self):
        cases = [
            ("start-85", "start", 2397000, 85.0),
        ]
        for label, name, position, _expected in cases:
            with self.subTest(label=label):
                event = self.base_event(
                    id=f"s|send-start-{label}",
                    event=name,
                    scope="episode",
                    videoId="tt0903747:3:7",
                    season=3,
                    episode=7,
                    metaId="tt0903747",
                    ids=dict(SHOW_IDS),
                    positionMs=position,
                    durationMs=2820000,
                )
                self.push(event, type_="series", path_id="tt0903747:3:7")
        self.process()
        self.assertEqual(len(self.fake.scrobbles), 1)
        self.assertEqual(
            [s["body"]["progress"] for s in self.fake.scrobbles],
            [85.0],
        )
        self.assertEqual(self.job_statuses(), ["done"])

    def test_scrobble_start_at_100_is_skipped(self):
        cases = [
            ("start-at-end", "start", 2820000),
            ("start-past-end", "start", 9999999),
        ]
        for label, name, position in cases:
            with self.subTest(label=label):
                event = self.base_event(
                    id=f"s|skip-start-100-{label}",
                    event=name,
                    scope="episode",
                    videoId="tt0903747:3:7",
                    season=3,
                    episode=7,
                    metaId="tt0903747",
                    ids=dict(SHOW_IDS),
                    positionMs=position,
                    durationMs=2820000,
                )
                self.push(event, type_="series", path_id="tt0903747:3:7")
        self.process()
        self.assertEqual(self.fake.scrobbles, [])
        self.assertEqual(self.job_statuses(), ["done"] * 2)

    def test_scrobble_start_and_pause_below_80_are_sent(self):
        cases = [
            ("start-75", "start", 2115000, 75.0),
            ("pause-75", "pause", 2115000, 75.0),
        ]
        for label, name, position, _expected in cases:
            with self.subTest(label=label):
                event = self.base_event(
                    id=f"s|send-80-{label}",
                    event=name,
                    scope="episode",
                    videoId="tt0903747:3:7",
                    season=3,
                    episode=7,
                    metaId="tt0903747",
                    ids=dict(SHOW_IDS),
                    positionMs=position,
                    durationMs=2820000,
                )
                self.push(event, type_="series", path_id="tt0903747:3:7")
        self.process()
        self.assertEqual(len(self.fake.scrobbles), 2)
        self.assertEqual(
            [s["body"]["progress"] for s in self.fake.scrobbles], [75.0, 75.0]
        )
        self.assertEqual(self.job_statuses(), ["done"] * 2)

    def test_second_play_within_24h_is_skipped(self):
        self.connect_viewer("")
        played = {
            "id": "e|tt0903747:3:7|played|1757441718000",
            "event": "played",
            "scope": "episode",
            "at": AT,
            "metaId": "tt0903747",
            "videoId": "tt0903747:3:7",
            "season": 3,
            "episode": 7,
            "ids": dict(SHOW_IDS),
        }
        self.push(played)
        self.process()
        self.assertEqual(len(self.fake.calls_to("POST", "/sync/history")), 1)
        again = dict(played)
        again["id"] = "e|tt0903747:3:7|played|1757445318000"
        again["at"] = AT + 3600
        with capture_logs() as logs:
            self.push(again)
            self.process()
        self.assertEqual(len(self.fake.calls_to("POST", "/sync/history")), 1)
        self.assertEqual(len(self.fake.history), 1)
        self.assertEqual(len(self.app.store.ledger_rows("", "episode:tt0903747:3:7")), 1)
        self.assertEqual(
            logs.messages(prefix="skipping duplicate play for episode:tt0903747:3:7"),
            ["skipping duplicate play for episode:tt0903747:3:7: already played within 24h"],
        )
        self.assertEqual(self.job_statuses(), ["done"] * 2)

    def test_play_after_24h_is_sent(self):
        self.connect_viewer("")
        played = {
            "id": "e|tt0903747:3:7|played|1757441718000",
            "event": "played",
            "scope": "episode",
            "at": AT,
            "metaId": "tt0903747",
            "videoId": "tt0903747:3:7",
            "season": 3,
            "episode": 7,
            "ids": dict(SHOW_IDS),
        }
        self.push(played)
        self.process()
        again = dict(played)
        again["id"] = "e|tt0903747:3:7|played|1757528119000"
        again["at"] = AT + 86401
        self.push(again)
        self.process()
        self.assertEqual(len(self.fake.calls_to("POST", "/sync/history")), 2)
        self.assertEqual(len(self.fake.history), 2)
        self.assertEqual(len(self.app.store.ledger_rows("", "episode:tt0903747:3:7")), 2)
        self.assertEqual(self.job_statuses(), ["done"] * 2)

    def test_fake_scrobble_matches_live_trakt(self):
        movie = {"movie": {"ids": dict(MOVIE_IDS)}}
        status, body = http(
            "POST",
            f"{self.fake.base}/scrobble/pause",
            {**movie, "progress": 85},
        )
        self.assertEqual(status, 422)
        self.assertEqual(body, {"error": "progress_too_high"})
        status, _ = http(
            "POST",
            f"{self.fake.base}/scrobble/pause",
            {**movie, "progress": 79.9},
        )
        self.assertEqual(status, 201)
        status, _ = http(
            "POST",
            f"{self.fake.base}/scrobble/start",
            {**movie, "progress": 100},
        )
        self.assertEqual(status, 201)
        status, _ = http(
            "POST",
            f"{self.fake.base}/scrobble/stop",
            {**movie, "progress": 100},
        )
        self.assertEqual(status, 201)

    def test_fake_write_adds_return_201(self):
        status, body = http(
            "POST",
            f"{self.fake.base}/sync/history",
            {"movies": [{"ids": dict(MOVIE_IDS), "watched_at": "2026-09-01T00:00:00Z"}]},
        )
        self.assertEqual(status, 201)
        self.assertEqual(body["added"], {"movies": 1, "episodes": 0})
        status, body = http(
            "POST",
            f"{self.fake.base}/sync/watchlist",
            {"movies": [{"ids": dict(MOVIE_IDS)}]},
        )
        self.assertEqual(status, 201)
        self.assertEqual(body["added"]["movies"], 1)
        status, body = http(
            "POST",
            f"{self.fake.base}/sync/ratings",
            {"movies": [{"ids": dict(MOVIE_IDS), "rating": 8}]},
        )
        self.assertEqual(status, 201)
        self.assertEqual(body["added"]["movies"], 1)
        status, body = http(
            "POST",
            f"{self.fake.base}/users/hidden/dropped",
            {"shows": [{"ids": dict(SHOW_IDS)}]},
        )
        self.assertEqual(status, 201)
        self.assertEqual(body["added"]["shows"], 1)

    def test_scrobble_progress_clamps_at_one(self):
        cases = [
            ("zero", {"positionMs": 0, "durationMs": 2820000}, 1),
            ("tiny", {"positionMs": 5000, "durationMs": 3600000}, 1),
            ("half", {"positionMs": 1410000, "durationMs": 2820000}, 50.0),
        ]
        for label, fields, _expected in cases:
            with self.subTest(label=label):
                event = self.base_event(
                    id=f"s|one-{label}",
                    event="start",
                    scope="movie",
                    **fields,
                )
                self.push(event, type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(len(self.fake.scrobbles), 3)
        for scrobble, (_label, _fields, expected) in zip(
            self.fake.scrobbles, cases, strict=True
        ):
            self.assertEqual(scrobble["body"]["progress"], expected)

    def test_scrobble_negative_position_and_bad_duration_are_skipped(self):
        cases = [
            ("neg-pos", {"positionMs": -5, "durationMs": 2820000}),
            ("zero-dur", {"positionMs": 100, "durationMs": 0}),
            ("neg-dur", {"positionMs": 100, "durationMs": -10}),
        ]
        for label, fields in cases:
            with self.subTest(label=label):
                event = self.base_event(
                    id=f"s|{label}", event="start", scope="movie", **fields
                )
                self.push(event, type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(self.fake.scrobbles, [])
        self.assertEqual(self.job_statuses(), ["done"] * 3)

    def test_rating_boundaries(self):
        cases = [
            ("zero", 0, None),
            ("ten", 10, 10),
            ("half-up", 8.5, 9),
            ("above", 10.5, None),
            ("negative", -3, None),
            ("string", "8", 8),
            ("bool", True, None),
        ]
        for label, value, expected in cases:
            with self.subTest(label=label):
                before = len(self.fake.ratings)
                event = self.base_event(id=f"r|{label}", event="rated", rating=value)
                self.push(event, type_="movie", path_id="tt0111161")
                self.process()
                if expected is None:
                    self.assertEqual(len(self.fake.ratings), before)
                else:
                    self.assertEqual(len(self.fake.ratings), before + 1)
                    stored = next(iter(self.fake.ratings.values()))
                    self.assertEqual(stored["rating"], expected)
                    self.fake.ratings.clear()
        self.assertNotIn("dead", self.job_statuses())

    def test_unplayed_before_played_then_played_then_unplayed(self):
        unplayed = self.base_event(id="u|1", event="unplayed")
        played = self.base_event(id="p|1", event="played", at=AT + 60)
        unplayed2 = self.base_event(id="u|2", event="unplayed", at=AT + 120)
        for event in (unplayed, played, unplayed2):
            self.push(event, type_="movie", path_id="tt0111161")
            self.process()
            if event is unplayed:
                self.assertEqual(self.fake.history, [])
            if event is played:
                self.assertEqual(len(self.fake.history), 1)
        self.assertEqual(self.fake.history, [])
        self.assertEqual(self.ledger_count(), 0)
        self.assertEqual(self.job_statuses(), ["done"] * 3)

    def test_stop_before_start_is_fine(self):
        stop = self.base_event(
            id="s|stop-first",
            event="stop",
            played=False,
            positionMs=1000,
            durationMs=2000,
        )
        self.push(stop, type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual([s["action"] for s in self.fake.scrobbles], ["stop"])
        self.assertEqual(self.job_statuses(), ["done"])

    def test_redelivery_with_different_payload_is_ignored(self):
        first = self.base_event(id="dup|1", at=AT)
        second = self.base_event(id="dup|1", at=AT + 9999)
        self.push(first, type_="movie", path_id="tt0111161")
        status, _ = self.push(second, type_="movie", path_id="tt0111161")
        self.assertEqual(status, 204)
        self.process()
        self.assertEqual(self.job_statuses(), ["done"])
        self.assertEqual(len(self.fake.history), 1)
        self.assertEqual(self.fake.history[0]["watched_at"], AT)

    def test_bulk_played_several_hundred_videos_one_call(self):
        videos = [
            {"videoId": f"tt0903747:1:{i}", "season": 1, "episode": i}
            for i in range(1, 601)
        ]
        event = {
            "id": "bulk|600",
            "event": "played",
            "scope": "series",
            "bulk": True,
            "at": AT,
            "metaId": "tt0903747",
            "ids": dict(SHOW_IDS),
            "videos": videos,
        }
        self.push(event, type_="series", path_id="tt0903747")
        self.process()
        self.assertEqual(len(self.fake.calls_to("POST", "/sync/history")), 1)
        self.assertEqual(len(self.fake.history), 600)
        self.assertEqual(self.ledger_count(), 600)
        self.assertEqual(self.job_statuses(), ["done"])

    def test_played_with_past_and_future_timestamps(self):
        past = self.base_event(id="t|past", at=1000000000)
        future = self.base_event(id="t|future", at=4102444800)
        self.push(past, type_="movie", path_id="tt0111161")
        self.push(future, type_="movie", path_id="tt0111161")
        self.process()
        stamps = sorted(e["watched_at"] for e in self.fake.history)
        self.assertEqual(stamps, [1000000000, 4102444800])

    def test_played_id_space_fallbacks(self):
        tmdb_only = self.base_event(
            id="sp|tmdb", metaId="tmdb:278", ids={"tmdb": "278"}
        )
        tvdb_only = self.base_event(
            id="sp|tvdb", metaId="tvdb:12345", ids={"tvdb": "12345"}
        )
        self.push(tmdb_only, type_="movie", path_id="tmdb:278")
        self.push(tvdb_only, type_="movie", path_id="tvdb:12345")
        self.process()
        keys = {
            r["item_key"]
            for r in self.app.store._conn().execute("SELECT item_key FROM ledger")
        }
        self.assertEqual(keys, {"movie:tmdb:278", "movie:tvdb:12345"})
        self.assertEqual(len(self.fake.history), 2)

    def test_season_played_without_videos_or_episode_is_skipped(self):
        event = {
            "id": "season|empty",
            "event": "played",
            "scope": "season",
            "at": AT,
            "metaId": "tt0903747",
            "season": 3,
            "ids": dict(SHOW_IDS),
        }
        self.push(event, type_="series", path_id="tt0903747:3")
        self.process()
        self.assertEqual(self.fake.history, [])
        self.assertEqual(self.fake.calls_to("POST", "/sync/history"), [])
        self.assertEqual(self.job_statuses(), ["done"])


class DiscoveryTests(TrackerTestCase):
    def discovered(self):
        return self.app.store.discovered_viewers()

    def test_push_with_unknown_viewer_records_it_and_accepts_it(self):
        status, _ = self.push(self.played_movie(), viewer="ghost", type_="movie",
                              path_id="tt0111161")
        self.assertEqual(status, 204)
        rows = self.discovered()
        self.assertEqual([row.viewer for row in rows], ["ghost"])
        self.assertIsNone(self.app.store.get_viewer("ghost"))

    def test_pull_and_connect_status_record_their_viewer(self):
        status, _ = http("GET", f"{self.base}/watch_state/pull.json?viewer=ghostpull")
        self.assertEqual(status, 200)
        status, _ = http("GET", f"{self.base}/connect/status?viewer=ghoststatus")
        self.assertEqual(status, 200)
        self.assertEqual(
            {row.viewer for row in self.discovered()}, {"ghostpull", "ghoststatus"}
        )

    def test_requests_without_a_viewer_param_record_nothing(self):
        self.connect_viewer("")
        status, _ = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        status, _ = self.push(self.played_movie(), type_="movie", path_id="tt0111161")
        self.assertEqual(status, 204)
        self.assertEqual(self.discovered(), [])
        status, body = http("GET", f"{self.base}/viewers")
        self.assertEqual(status, 200)
        self.assertEqual(
            body,
            {
                "viewers": [
                    {
                        "viewer": "",
                        "connected": True,
                        "username": "testuser",
                        "lastSeen": None,
                        "owner": True,
                        "deadJobs": 0,
                        "needsReconnect": False,
                        "lastDeadAt": None,
                        "lastDeadEvent": None,
                        "lastDeadError": None,
                    }
                ],
                "drift": None,
                "recentDead": None,
            },
        )

    def test_repeat_sighting_updates_last_seen_and_keeps_first_seen(self):
        http("GET", f"{self.base}/watch_state/pull.json?viewer=regular")
        conn = self.app.store._conn()
        conn.execute(
            "UPDATE discovered_viewers SET first_seen = 1000, last_seen = 1000 "
            "WHERE viewer = 'regular'"
        )
        conn.commit()
        http("GET", f"{self.base}/watch_state/pull.json?viewer=regular")
        rows = self.discovered()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0].first_seen, 1000)
        self.assertGreater(rows[0].last_seen, 1000)

    def test_viewers_endpoint_orders_by_recency_and_joins_state(self):
        http("GET", f"{self.base}/watch_state/pull.json?viewer=old")
        http("GET", f"{self.base}/watch_state/pull.json?viewer=new")
        self.connect_viewer("new")
        conn = self.app.store._conn()
        conn.execute(
            "UPDATE discovered_viewers SET last_seen = 1000 WHERE viewer = 'old'"
        )
        conn.execute(
            "UPDATE discovered_viewers SET last_seen = 2000 WHERE viewer = 'new'"
        )
        conn.commit()
        status, body = http("GET", f"{self.base}/viewers")
        self.assertEqual(status, 200)
        self.assertEqual(
            body,
            {
                "viewers": [
                    {
                        "viewer": "new",
                        "connected": True,
                        "username": "testuser",
                        "lastSeen": 2000,
                        "owner": False,
                        "deadJobs": 0,
                        "needsReconnect": False,
                        "lastDeadAt": None,
                        "lastDeadEvent": None,
                        "lastDeadError": None,
                    },
                    {
                        "viewer": "old",
                        "connected": False,
                        "username": None,
                        "lastSeen": 1000,
                        "owner": False,
                        "deadJobs": 0,
                        "needsReconnect": False,
                        "lastDeadAt": None,
                        "lastDeadEvent": None,
                        "lastDeadError": None,
                    },
                ],
                "drift": None,
                "recentDead": None,
            },
        )

    def test_viewers_endpoint_rejects_a_wrong_key(self):
        status, _ = http("GET", f"http://127.0.0.1:{self.port}/wrongkey/viewers")
        self.assertEqual(status, 404)

    def test_configure_page_carries_the_discovery_wiring(self):
        conn = HTTPConnection("127.0.0.1", self.port, timeout=10)
        conn.request("GET", "/testkey/configure")
        resp = conn.getresponse()
        page = resp.read().decode("utf-8")
        conn.close()
        self.assertEqual(resp.status, 200)
        self.assertIn('fetch("viewers")', page)
        self.assertIn("Configuration owner", page)
        self.assertIn("at-viewer-row", page)
        self.assertIn('id="at-notices"', page)
        self.assertIn("renderNotices", page)
        self.assertIn("Reconnect needed", page)
        self.assertIn("failed permanently", page)
        self.assertIn("Trakt changed a response shape", page)
        self.assertIn('fetch("dead-jobs/dismiss"', page)
        self.assertIn("Dismiss", page)
        self.assertIn("dismissDeadJobs", page)

    def test_configure_polling_survives_render_damage(self):
        conn = HTTPConnection("127.0.0.1", self.port, timeout=10)
        conn.request("GET", "/testkey/configure")
        page = conn.getresponse().read().decode("utf-8")
        conn.close()
        # Polling is scheduled before the pending render, and every render
        # entry point is wrapped so DOM damage cannot break connect state.
        self.assertIn("schedulePoll(3000);\n        showPending(url, code);", page)
        for name in ("markSelected", "renderNotices", "renderViewers"):
            self.assertIn(f"=> {name}Impl(", page)
        for generic in ('class="card"', 'class="notices"', 'id="out"'):
            self.assertNotIn(generic, page)
        # The output box is static markup updated through textContent only.
        self.assertIn('id="at-out-link"', page)
        self.assertIn('id="at-out-code"', page)
        self.assertIn("outCode.textContent = code", page)
        self.assertNotIn("showPendingImpl", page)


class PullTests(TrackerTestCase):
    def seed_pull_data(self):
        self.fake.seed_history_movie(MOVIE_IDS, AT)
        self.fake.seed_history_episode(SHOW_IDS, 3, 7, AT)
        self.fake.seed_history_episode(SHOW_IDS, 3, 8, AT - 100)
        for i in range(15):
            self.fake.seed_watchlist("movie", {"imdb": f"tt3{i:06d}"}, AT - 1000 - i)
        self.fake.seed_watchlist("show", SHOW_IDS, AT - 500)
        self.fake.seed_watchlist("movie", MOVIE_IDS, AT - 1000)
        for i in range(12):
            self.fake.seed_rating("movie", {"imdb": f"tt4{i:06d}"}, 5 + (i % 5), AT - 2000 - i)
        self.fake.seed_rating("movie", MOVIE_IDS, 9, AT - 2000)
        self.fake.seed_rating("show", SHOW_IDS, 8, AT - 2100)
        self.fake.seed_rating("season", SHOW_IDS, 7, AT - 2200, season=3)
        self.fake.seed_rating("episode", SHOW_IDS, 10, AT - 2300, season=3, episode=7)
        dropped_ids = {"imdb": "tt0460681", "tmdb": "1622", "tvdb": "78901"}
        self.fake.seed_hidden("dropped", dropped_ids, AT - 3000)
        self.fake.seed_hidden("progress_watched", SHOW_IDS, AT - 3000)
        self.fake.playback = [
            {
                "type": "episode",
                "progress": 42.5,
                "paused_at": unix_to_iso(AT),
                "id": 1,
                "show": {"ids": dict(SHOW_IDS)},
                "episode": {"season": 3, "number": 11},
            }
        ]

    def test_pull_full(self):
        self.connect_viewer("")
        self.seed_pull_data()
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual(body["watched"]["movies"], ["tt0111161"])
        self.assertEqual(sorted(body["watched"]["episodes"]), ["tt0903747:3:7", "tt0903747:3:8"])
        self.assertEqual(body["watched"]["counts"]["tt0903747"], {"watched": 2, "total": 0})
        self.assertEqual(body["watched"]["counts"]["tmdb:1396"], {"watched": 2, "total": 0})
        self.assertEqual(body["watched"]["nextUp"][0]["videoId"], "tt0903747:3:7")
        self.assertEqual(body["watched"]["nextUp"][0]["at"], AT)
        self.assertIn("tt0460681", body["watched"]["dropped"])
        self.assertIn("tmdb:1622", body["watched"]["dropped"])
        self.assertNotIn("tt0903747", body["watched"]["dropped"])
        self.assertEqual(len(body["watchlist"]), 17)
        self.assertIn({"type": "movie", "metaId": "tt0111161", "at": AT - 1000}, body["watchlist"])
        self.assertEqual(len(body["ratings"]), 16)
        self.assertIn(
            {"type": "movie", "metaId": "tt0111161", "rating": 9, "at": AT - 2000},
            body["ratings"],
        )
        self.assertIn(
            {"type": "series", "metaId": "tt0903747", "season": 3, "rating": 7, "at": AT - 2200},
            body["ratings"],
        )
        self.assertIn(
            {
                "type": "series",
                "metaId": "tt0903747",
                "videoId": "tt0903747:3:7",
                "rating": 10,
                "at": AT - 2300,
            },
            body["ratings"],
        )
        self.assertEqual(len(body["items"]), 1)
        self.assertEqual(body["items"][0]["videoId"], "tt0903747:3:11")
        self.assertEqual(body["items"][0]["progressPercent"], 42.5)
        list_gets = [
            c
            for c in self.fake.calls
            if c["method"] == "GET" and c["path"].startswith("/sync/watchlist/")
        ]
        self.assertTrue(list_gets)
        for call in list_gets:
            self.assertEqual(call["query"].get("limit"), ["250"])

    def test_pull_since_match_returns_only_version_and_items(self):
        self.connect_viewer("")
        self.seed_pull_data()
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        version = body["version"]
        status, body = http("GET", f"{self.base}/watch_state/pull.json?since={version}")
        self.assertEqual(status, 200)
        self.assertEqual(set(body.keys()), {"version", "items"})
        self.assertEqual(body["version"], version)
        self.assertEqual(len(body["items"]), 1)

    def test_pull_watched_failure_omits_watched_block(self):
        self.connect_viewer("")
        self.seed_pull_data()
        self.fake.fail_paths.add("/sync/watched/movies")
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertNotIn("watched", body)
        self.assertIn("watchlist", body)
        self.assertIn("ratings", body)

    def test_pull_dropped_failure_omits_watched_block(self):
        self.connect_viewer("")
        self.seed_pull_data()
        self.fake.fail_paths.add("/users/hidden/dropped")
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertNotIn("watched", body)

    def test_pull_watchlist_failure_omits_watchlist_block(self):
        self.connect_viewer("")
        self.seed_pull_data()
        self.fake.fail_paths.add("/sync/watchlist/movies/rank/asc")
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertNotIn("watchlist", body)
        self.assertIn("watched", body)

    def test_pull_without_connection_is_empty_and_safe(self):
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual(body, {"version": "trakt:none", "items": []})

    def test_pull_unknown_named_viewer_returns_empty_answer(self):
        # A 404 here used to be the protocol-conformant answer. Live
        # AIOStreams treats any non-2xx pull as a failure, logs it, and
        # disables the sink after 20 consecutive failures, so an unknown
        # viewer gets the same empty answer as an unconnected one.
        status, body = http("GET", f"{self.base}/watch_state/pull.json?viewer=ghost")
        self.assertEqual(status, 200)
        self.assertEqual(body, {"version": "trakt:none", "items": []})

    def test_pull_known_but_unconnected_viewer_returns_empty_answer(self):
        self.app.store.ensure_viewer("sam")
        status, body = http("GET", f"{self.base}/watch_state/pull.json?viewer=sam")
        self.assertEqual(status, 200)
        self.assertEqual(body, {"version": "trakt:none", "items": []})

    def test_pull_items_newest_first(self):
        self.connect_viewer("")
        self.fake.playback = [
            {
                "type": "movie",
                "progress": 10.0,
                "paused_at": unix_to_iso(AT - 5000),
                "id": 1,
                "movie": {"ids": dict(MOVIE_IDS)},
            },
            {
                "type": "episode",
                "progress": 42.5,
                "paused_at": unix_to_iso(AT),
                "id": 2,
                "show": {"ids": dict(SHOW_IDS)},
                "episode": {"season": 3, "number": 11},
            },
            {
                "type": "movie",
                "progress": 55.0,
                "paused_at": unix_to_iso(AT - 100),
                "id": 3,
                "movie": {"ids": {"imdb": "tt0000001"}},
            },
        ]
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual(
            [item["videoId"] for item in body["items"]],
            ["tt0903747:3:11", "tt0000001", "tt0111161"],
        )

    def test_pull_playback_episode_without_numbers_is_skipped(self):
        self.connect_viewer("")
        self.fake.playback = [
            {
                "type": "episode",
                "progress": 42.5,
                "paused_at": unix_to_iso(AT),
                "id": 1,
                "show": {"ids": dict(SHOW_IDS)},
                "episode": {"title": "unnumbered"},
            },
            {
                "type": "movie",
                "progress": 10.0,
                "paused_at": unix_to_iso(AT - 5),
                "id": 2,
                "movie": {"ids": dict(MOVIE_IDS)},
            },
        ]
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual([item["videoId"] for item in body["items"]], ["tt0111161"])

    def test_pull_skips_playback_item_with_null_progress(self):
        self.connect_viewer("")
        self.fake.playback = [
            {
                "type": "movie",
                "progress": None,
                "paused_at": unix_to_iso(AT),
                "id": 1,
                "movie": {"ids": dict(MOVIE_IDS)},
            }
        ]
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual(body["items"], [])

    def test_pull_watchlist_entry_without_timestamp_omits_at(self):
        self.connect_viewer("")
        self.fake.seed_watchlist("movie", MOVIE_IDS, None)
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        entries = [e for e in body["watchlist"] if e["metaId"] == "tt0111161"]
        self.assertEqual(entries, [{"type": "movie", "metaId": "tt0111161"}])

    def test_pull_rating_without_timestamp_omits_at(self):
        self.connect_viewer("")
        self.fake.seed_rating("movie", MOVIE_IDS, 9, None)
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        entries = [e for e in body["ratings"] if e["metaId"] == "tt0111161"]
        self.assertEqual(entries, [{"type": "movie", "metaId": "tt0111161", "rating": 9}])

    def test_pull_episode_data_comes_from_history_not_watched_shows(self):
        self.connect_viewer("")
        self.fake.seed_history_episode(SHOW_IDS, 3, 7, AT)
        self.fake.seed_history_episode(SHOW_IDS, None, None, AT + 10)
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual(self.fake.calls_to("GET", "/sync/watched/shows"), [])
        self.assertEqual(body["watched"]["episodes"], ["tt0903747:3:7"])
        self.assertEqual(body["watched"]["counts"]["tt0903747"], {"watched": 1, "total": 0})
        self.assertEqual(body["watched"]["nextUp"][0]["videoId"], "tt0903747:3:7")

    def test_pull_watched_movies_beyond_one_default_page(self):
        self.connect_viewer("")
        for i in range(150):
            self.fake.seed_history_movie({"imdb": f"tt6{i:06d}"}, AT - i)
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual(len(body["watched"]["movies"]), 150)
        pages = [
            c["query"].get("page")
            for c in self.fake.calls
            if c["method"] == "GET" and c["path"] == "/sync/watched/movies"
        ]
        self.assertEqual(pages, [["1"]])
        for call in self.fake.calls:
            if call["method"] == "GET" and call["path"] == "/sync/watched/movies":
                self.assertEqual(call["query"].get("limit"), ["250"])

    def test_pull_history_only_show_appears_with_its_own_counts(self):
        self.connect_viewer("")
        other = {"imdb": "tt0773262", "tmdb": "1405", "tvdb": "79349"}
        self.fake.seed_history_episode(SHOW_IDS, 3, 7, AT)
        self.fake.seed_history_episode(other, 1, 1, AT - 50)
        self.fake.seed_history_episode(other, 1, 2, AT - 40)
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual(
            sorted(body["watched"]["episodes"]),
            ["tt0773262:1:1", "tt0773262:1:2", "tt0903747:3:7"],
        )
        self.assertEqual(body["watched"]["counts"]["tt0773262"], {"watched": 2, "total": 0})
        self.assertEqual(body["watched"]["counts"]["tt0903747"], {"watched": 1, "total": 0})
        anchors = {entry["metaId"]: entry["videoId"] for entry in body["watched"]["nextUp"]}
        self.assertEqual(
            anchors, {"tt0903747": "tt0903747:3:7", "tt0773262": "tt0773262:1:2"}
        )

    def test_pull_history_failure_omits_watched_block(self):
        self.connect_viewer("")
        self.seed_pull_data()
        self.fake.fail_paths.add("/sync/history/episodes")
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertNotIn("watched", body)
        self.assertIn("watchlist", body)
        self.assertIn("ratings", body)

    def test_pull_history_over_250_plays_reads_every_page(self):
        self.connect_viewer("")
        for episode in range(1, 301):
            self.fake.seed_history_episode(SHOW_IDS, 1, episode, AT + episode)
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual(len(body["watched"]["episodes"]), 300)
        self.assertEqual(body["watched"]["counts"]["tt0903747"], {"watched": 300, "total": 0})
        self.assertEqual(body["watched"]["nextUp"][0]["videoId"], "tt0903747:1:300")
        pages = [
            c["query"].get("page")
            for c in self.fake.calls
            if c["method"] == "GET" and c["path"] == "/sync/history/episodes"
        ]
        self.assertEqual(sorted(pages), [["1"], ["2"]])

    def test_pull_watchlist_pages_concatenate_in_page_order(self):
        self.connect_viewer("")
        for i in range(300):
            self.fake.seed_watchlist("movie", {"imdb": f"tt7{i:06d}"}, AT - i)
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual(
            [entry["metaId"] for entry in body["watchlist"]],
            [f"tt7{i:06d}" for i in range(300)],
        )
        pages = [
            c["query"].get("page")
            for c in self.fake.calls
            if c["method"] == "GET" and c["path"] == "/sync/watchlist/movies/rank/asc"
        ]
        self.assertEqual(sorted(pages), [["1"], ["2"]])

    def test_pull_repeated_plays_count_the_episode_once(self):
        self.connect_viewer("")
        for offset in (0, 100, 200):
            self.fake.seed_history_episode(SHOW_IDS, 3, 7, AT + offset)
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual(body["watched"]["episodes"], ["tt0903747:3:7"])
        self.assertEqual(body["watched"]["counts"]["tt0903747"], {"watched": 1, "total": 0})
        self.assertEqual(body["watched"]["nextUp"][0]["videoId"], "tt0903747:3:7")
        self.assertEqual(body["watched"]["nextUp"][0]["at"], AT + 200)

    def test_pull_nextup_anchor_follows_recency_not_numbering(self):
        self.connect_viewer("")
        self.fake.seed_history_episode(SHOW_IDS, 3, 8, AT)
        self.fake.seed_history_episode(SHOW_IDS, 3, 7, AT + 100)
        self.fake.seed_history_episode(SHOW_IDS, 2, 1, AT + 200)
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual(
            sorted(body["watched"]["episodes"]),
            ["tt0903747:2:1", "tt0903747:3:7", "tt0903747:3:8"],
        )
        self.assertEqual(body["watched"]["counts"]["tt0903747"], {"watched": 3, "total": 0})
        self.assertEqual(body["watched"]["nextUp"][0]["videoId"], "tt0903747:2:1")
        self.assertEqual(body["watched"]["nextUp"][0]["at"], AT + 200)

    def test_pull_dropped_show_with_plays_appears_in_both(self):
        self.connect_viewer("")
        self.fake.seed_history_episode(SHOW_IDS, 1, 1, AT)
        self.fake.seed_hidden("dropped", SHOW_IDS, AT + 50)
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual(body["watched"]["episodes"], ["tt0903747:1:1"])
        self.assertIn("tt0903747", body["watched"]["dropped"])
        self.assertIn("tmdb:1396", body["watched"]["dropped"])
        self.assertIn("tvdb:81189", body["watched"]["dropped"])

    def test_pull_nextup_at_season_finale(self):
        self.connect_viewer("")
        self.fake.seed_history_episode(SHOW_IDS, 3, 11, AT)
        self.fake.seed_history_episode(SHOW_IDS, 3, 12, AT + 100)
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual(body["watched"]["nextUp"][0]["videoId"], "tt0903747:3:12")
        self.assertEqual(body["watched"]["nextUp"][0]["season"], 3)
        self.assertEqual(body["watched"]["nextUp"][0]["episode"], 12)

    def test_pull_watchlist_over_250_items_uses_two_pages(self):
        self.connect_viewer("")
        for i in range(260):
            self.fake.seed_watchlist("movie", {"imdb": f"tt5{i:06d}"}, AT - i)
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual(len(body["watchlist"]), 260)
        pages = [
            c["query"].get("page")
            for c in self.fake.calls
            if c["method"] == "GET" and c["path"] == "/sync/watchlist/movies/rank/asc"
        ]
        self.assertEqual(pages, [["1"], ["2"]])

    def test_pull_tmdb_only_show_uses_tmdb_space(self):
        self.connect_viewer("")
        self.fake.seed_history_episode({"tmdb": "1396"}, 3, 7, AT)
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual(body["watched"]["episodes"], ["tmdb:1396:3:7"])
        self.assertEqual(set(body["watched"]["counts"].keys()), {"tmdb:1396"})
        self.assertEqual(body["watched"]["nextUp"][0]["metaId"], "tmdb:1396")

    def test_pull_version_uses_format_epoch_not_the_legacy_digest(self):
        import hashlib
        import json

        self.connect_viewer("")
        _status, body = http("GET", f"{self.base}/watch_state/pull.json")
        activities = self.fake.activities
        legacy_raw = "trakt|" + json.dumps(activities, sort_keys=True)
        legacy = hashlib.sha256(legacy_raw.encode("utf-8")).hexdigest()[:24]
        self.assertNotEqual(body["version"], legacy)
        _status, again = http("GET", f"{self.base}/watch_state/pull.json?since={legacy}")
        self.assertIn("watched", again)

    def test_pull_version_changes_on_watched_activity_and_is_stable_otherwise(self):
        self.connect_viewer("")
        _status, body = http("GET", f"{self.base}/watch_state/pull.json")
        first = body["version"]
        _status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(body["version"], first)
        self.push(self.played_movie(event_id="v|change"), type_="movie", path_id="tt0111161")
        self.process()
        _status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertNotEqual(body["version"], first)
        second = body["version"]
        _status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(body["version"], second)

    def test_pull_midseason_playback_item(self):
        self.connect_viewer("")
        for episode in range(1, 5):
            self.fake.seed_history_episode(SHOW_IDS, 3, episode, AT + episode)
        self.fake.playback = [
            {
                "type": "episode",
                "progress": 30.0,
                "paused_at": unix_to_iso(AT + 1000),
                "id": 9,
                "show": {"ids": dict(SHOW_IDS)},
                "episode": {"season": 3, "number": 5},
            }
        ]
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertEqual(body["items"][0]["videoId"], "tt0903747:3:5")
        self.assertEqual(body["items"][0]["progressPercent"], 30.0)
        self.assertEqual(body["watched"]["counts"]["tt0903747"], {"watched": 4, "total": 0})

    def test_drop_changes_version_and_appears_in_pull(self):
        self.connect_viewer("")
        _status, body = http("GET", f"{self.base}/watch_state/pull.json")
        first_version = body["version"]
        self.assertEqual(body["watched"]["dropped"], [])
        event = {
            "id": "d|tt0903747|dropped|1757441718000",
            "event": "dropped",
            "scope": "series",
            "at": AT,
            "metaId": "tt0903747",
            "ids": dict(SHOW_IDS),
        }
        self.push(event, type_="series", path_id="tt0903747")
        self.process()
        _status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertNotEqual(body["version"], first_version)
        self.assertIn("tt0903747", body["watched"]["dropped"])

    def test_unplayed_removes_title_from_watched_pull(self):
        self.connect_viewer("")
        self.push(self.played_movie(), type_="movie", path_id="tt0111161")
        self.process()
        _status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(body["watched"]["movies"], ["tt0111161"])
        unplayed = self.played_movie(at=AT + 5000, event_id="m|tt0111161|unplayed|1757449999000")
        unplayed["event"] = "unplayed"
        self.push(unplayed, type_="movie", path_id="tt0111161")
        self.process()
        _status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(body["watched"]["movies"], [])


class ObservabilityTests(TrackerTestCase):
    def healthz(self):
        status, body = http("GET", f"http://127.0.0.1:{self.port}/healthz")
        self.assertEqual(status, 200)
        return body

    def push_played_movie(self, viewer=None, event_id="o|1"):
        status, _ = self.push(
            self.played_movie(event_id=event_id), viewer=viewer,
            type_="movie", path_id="tt0111161",
        )
        self.assertEqual(status, 204)

    def test_healthz_starts_clean(self):
        body = self.healthz()
        self.assertEqual(body["status"], "ok")
        self.assertTrue(body["ok"])
        self.assertEqual(body["deadJobs"], 0)
        self.assertEqual(body["needsReconnect"], 0)
        self.assertEqual(body["pendingJobs"], 0)
        self.assertFalse(body["shapeDrift"])

    def test_healthz_counts_pending_dead_and_flagged(self):
        self.connect_viewer("")
        self.push_played_movie()
        self.assertEqual(self.healthz()["pendingJobs"], 1)
        self.fake.fail_modes["/sync/history"] = [("status", 400, None)]
        self.process()
        body = self.healthz()
        self.assertEqual(body["pendingJobs"], 0)
        self.assertEqual(body["deadJobs"], 1)
        self.app.store.mark_needs_reconnect("")
        self.assertEqual(self.healthz()["needsReconnect"], 1)

    def test_healthz_shape_drift_flag_follows_checker_state(self):
        self.connect_viewer("")
        self.fake.history_shape_broken = True
        self.fake.seed_history_episode(SHOW_IDS, 3, 7, AT)
        self.assertFalse(self.healthz()["shapeDrift"])
        self.app.shape_checker.maybe_run(int(time.time()))
        self.assertTrue(self.healthz()["shapeDrift"])

    def test_dropped_scrobble_line_for_scrobble_drop(self):
        self.connect_viewer("")
        self.fake.fail_modes["/scrobble/start"] = [("status", 500, None)]
        event = {
            "id": "o|scrobble",
            "event": "start",
            "scope": "movie",
            "at": AT,
            "metaId": "tt0111161",
            "ids": dict(MOVIE_IDS),
            "positionMs": 1000,
            "durationMs": 2000,
        }
        self.push(event, type_="movie", path_id="tt0111161")
        with capture_logs() as logs:
            self.process()
        dropped = logs.messages(prefix="dropped scrobble", level=logging.WARNING)
        self.assertEqual(len(dropped), 1)
        self.assertTrue(
            dropped[0].startswith("dropped scrobble viewer= event=start error=")
        )
        self.assertIn("500", dropped[0])
        self.assertEqual(logs.messages(prefix="dead job", level=logging.ERROR), [])
        self.assertEqual(self.job_statuses(), ["dead"])

    def test_dead_job_line_for_played_stop(self):
        self.connect_viewer("")
        self.fake.fail_modes["/sync/history"] = [("status", 422, None)]
        event = {
            "id": "o|stop-played",
            "event": "stop",
            "scope": "episode",
            "at": AT,
            "metaId": "tt0903747",
            "videoId": "tt0903747:3:7",
            "positionMs": 2680000,
            "durationMs": 2820000,
            "played": True,
            "season": 3,
            "episode": 7,
            "ids": dict(SHOW_IDS),
        }
        self.push(event)
        with capture_logs() as logs:
            self.process()
        dead = logs.messages(prefix="dead job", level=logging.ERROR)
        self.assertEqual(len(dead), 1)
        self.assertTrue(dead[0].startswith("dead job viewer= event=stop error="))
        self.assertIn("422", dead[0])
        self.assertEqual(
            logs.messages(prefix="dropped scrobble", level=logging.WARNING), []
        )
        self.assertEqual(self.job_statuses(), ["dead"])

    def test_dead_counts_exclude_dropped_scrobbles(self):
        self.connect_viewer("")
        self.fake.fail_modes["/scrobble/start"] = [("status", 500, None)]
        event = {
            "id": "o|scrobble-counts",
            "event": "start",
            "scope": "movie",
            "at": AT,
            "metaId": "tt0111161",
            "ids": dict(MOVIE_IDS),
            "positionMs": 1000,
            "durationMs": 2000,
        }
        self.push(event, type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(self.job_statuses(), ["dead"])
        self.assertEqual(self.healthz()["deadJobs"], 0)
        status, body = http("GET", f"{self.base}/viewers")
        self.assertEqual(status, 200)
        self.assertIsNone(body["recentDead"])
        owners = [entry for entry in body["viewers"] if entry["owner"]]
        self.assertEqual(owners[0]["deadJobs"], 0)
        self.fake.fail_modes["/sync/history"] = [("status", 422, None)]
        self.push_played_movie()
        self.process()
        self.assertEqual(self.healthz()["deadJobs"], 1)
        status, body = http("GET", f"{self.base}/viewers")
        self.assertEqual(status, 200)
        self.assertEqual(body["recentDead"]["event"], "played")
        owners = [entry for entry in body["viewers"] if entry["owner"]]
        self.assertEqual(owners[0]["deadJobs"], 1)
        self.assertEqual(owners[0]["lastDeadEvent"], "played")

    def dismiss(self, key="testkey"):
        return http(
            "POST", f"http://127.0.0.1:{self.port}/{key}/dead-jobs/dismiss"
        )

    def make_dead_played_job(self, viewer=None, event_id="o|1"):
        self.connect_viewer(viewer or "")
        self.fake.fail_modes["/sync/history"] = [("status", 422, None)]
        self.push_played_movie(viewer=viewer, event_id=event_id)
        self.process()
        self.assertEqual(self.healthz()["deadJobs"], 1)

    def make_dead_scrobble_job(self, viewer="sam"):
        self.connect_viewer(viewer)
        self.fake.fail_modes["/scrobble/start"] = [("status", 500, None)]
        event = {
            "id": "o|scrobble-dismiss",
            "event": "start",
            "scope": "movie",
            "at": AT,
            "metaId": "tt0111161",
            "ids": dict(MOVIE_IDS),
            "positionMs": 1000,
            "durationMs": 2000,
        }
        self.push(event, viewer=viewer, type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(self.job_statuses(), ["dead"])

    def test_dismiss_rejects_a_wrong_key(self):
        self.make_dead_played_job()
        status, _ = self.dismiss(key="wrongkey")
        self.assertEqual(status, 404)
        self.assertEqual(self.healthz()["deadJobs"], 1)

    def test_dismiss_with_no_dead_jobs_returns_zero(self):
        with capture_logs() as logs:
            status, body = self.dismiss()
        self.assertEqual(status, 200)
        self.assertEqual(body, {"dismissed": 0})
        self.assertEqual(
            logs.messages(prefix="dead jobs dismissed", level=logging.INFO), []
        )

    def test_dismiss_deletes_dead_jobs_for_two_viewers(self):
        self.make_dead_scrobble_job()
        self.make_dead_played_job()
        self.assertEqual(self.job_statuses(), ["dead", "dead"])
        with capture_logs() as logs:
            status, body = self.dismiss()
        self.assertEqual(status, 200)
        self.assertEqual(body, {"dismissed": 2})
        self.assertEqual(
            logs.messages(prefix="dead jobs dismissed", level=logging.INFO),
            ["dead jobs dismissed count=2"],
        )
        self.assertEqual(self.job_statuses(), [])
        self.assertEqual(self.healthz()["deadJobs"], 0)
        status, body = http("GET", f"{self.base}/viewers")
        self.assertEqual(status, 200)
        self.assertIsNone(body["recentDead"])
        entries = {entry["viewer"]: entry for entry in body["viewers"]}
        self.assertEqual(entries[""]["deadJobs"], 0)
        self.assertEqual(entries["sam"]["deadJobs"], 0)

    def test_startup_clears_dead_jobs(self):
        now = int(time.time())
        for viewer in ("", "sam"):
            cursor = self.app.store._write(
                "INSERT INTO jobs (viewer, payload, next_run_at, created_at) "
                "VALUES (?, ?, ?, ?)",
                (
                    viewer,
                    json.dumps(self.played_movie(event_id=f"seed|{viewer or 'owner'}")),
                    now,
                    now,
                ),
            )
            self.app.store.kill_job(cursor.lastrowid, "boom")
        self.assertEqual(self.healthz()["deadJobs"], 2)
        with capture_logs() as logs:
            fresh = self.make_app(
                {
                    "INSTALL_KEY": "testkey",
                    "TRAKT_CLIENT_ID": "cid",
                    "TRAKT_CLIENT_SECRET": "csecret",
                    "TRAKT_API_BASE": self.fake.base,
                    "DATA_DIR": self.tmp,
                    "WORKER_POLL_SECONDS": "0.05",
                }
            )
        try:
            self.assertEqual(
                logs.messages(
                    prefix="dead jobs cleared on startup", level=logging.INFO
                ),
                ["dead jobs cleared on startup count=2"],
            )
            self.assertEqual(fresh.store.health_counts().dead_jobs, 0)
        finally:
            fresh.close()

    def test_clean_startup_logs_nothing(self):
        clean = tempfile.mkdtemp()
        with capture_logs() as logs:
            fresh = self.make_app(
                {
                    "INSTALL_KEY": "testkey",
                    "TRAKT_CLIENT_ID": "cid",
                    "TRAKT_CLIENT_SECRET": "csecret",
                    "TRAKT_API_BASE": self.fake.base,
                    "DATA_DIR": clean,
                    "WORKER_POLL_SECONDS": "0.05",
                }
            )
        try:
            self.assertEqual(
                logs.messages(
                    prefix="dead jobs cleared on startup", level=logging.INFO
                ),
                [],
            )
        finally:
            fresh.close()

    def test_dead_job_line_for_4xx_drop(self):
        self.connect_viewer("")
        self.fake.fail_modes["/sync/history"] = [("status", 422, None)]
        self.push_played_movie()
        with capture_logs() as logs:
            self.process()
        dead = logs.messages(prefix="dead job", level=logging.ERROR)
        self.assertEqual(len(dead), 1)
        self.assertTrue(dead[0].startswith("dead job viewer= event=played error="))
        self.assertIn("422", dead[0])
        self.assertEqual(
            logs.messages(prefix="dropped scrobble", level=logging.WARNING), []
        )
        self.assertEqual(self.job_statuses(), ["dead"])

    def test_dead_job_line_after_retries_are_exhausted(self):
        self.connect_viewer("")
        self.fake.fail_paths.add("/sync/history")
        self.push_played_movie()
        self.app.store._write("UPDATE jobs SET attempts = 9")
        with capture_logs() as logs:
            self.process()
        dead = logs.messages(prefix="dead job", level=logging.ERROR)
        self.assertEqual(len(dead), 1)
        self.assertIn("event=played", dead[0])
        self.assertEqual(self.job_statuses(), ["dead"])

    def test_dead_job_line_for_corrupt_payloads(self):
        self.connect_viewer("")
        now = int(time.time())
        self.app.store._write(
            "INSERT INTO jobs (viewer, payload, next_run_at, created_at) VALUES (?, ?, ?, ?)",
            ("", "{not json", now, now),
        )
        self.app.store._write(
            "INSERT INTO jobs (viewer, payload, next_run_at, created_at) VALUES (?, ?, ?, ?)",
            ("", "[1,2,3]", now, now),
        )
        with capture_logs() as logs:
            self.process()
        dead = logs.messages(prefix="dead job", level=logging.ERROR)
        self.assertEqual(len(dead), 2)
        for line in dead:
            self.assertIn("event=unknown", line)
        self.assertEqual(self.job_statuses(), ["dead", "dead"])

    def test_needs_reconnect_logs_once_on_transition_and_on_recovery(self):
        self.app.store.ensure_viewer("sam")
        with capture_logs() as logs:
            self.app.store.mark_needs_reconnect("sam")
            self.app.store.mark_needs_reconnect("sam")
        flagged = logs.messages(prefix="viewer needs reconnect", level=logging.WARNING)
        self.assertEqual(flagged, ["viewer needs reconnect viewer=sam"])
        with capture_logs() as logs:
            self.app.store.save_tokens("sam", "at1", "rt1", int(time.time()) + 3600)
            self.app.store.save_tokens("sam", "at2", "rt2", int(time.time()) + 3600)
        back = logs.messages(prefix="viewer reconnected", level=logging.INFO)
        self.assertEqual(back, ["viewer reconnected viewer=sam"])

    def test_repeated_refresh_failures_log_one_transition(self):
        self.connect_viewer("", expires=int(time.time()) - 10)
        self.fake.refresh_fails = True
        with capture_logs() as logs:
            for _ in range(2):
                with self.assertRaises(NeedsReconnect):
                    self.app.client.call("", "GET", "/sync/playback")
        flagged = logs.messages(prefix="viewer needs reconnect", level=logging.WARNING)
        self.assertEqual(flagged, ["viewer needs reconnect viewer="])

    def test_viewers_payload_owner_entry_only_with_state(self):
        status, body = http("GET", f"{self.base}/viewers")
        self.assertEqual(status, 200)
        self.assertEqual(body, {"viewers": [], "drift": None, "recentDead": None})
        self.connect_viewer("")
        status, body = http("GET", f"{self.base}/viewers")
        owners = [entry for entry in body["viewers"] if entry["owner"]]
        self.assertEqual(len(owners), 1)
        self.assertEqual(owners[0]["viewer"], "")
        self.assertTrue(owners[0]["connected"])
        self.assertEqual(owners[0]["username"], "testuser")

    def test_viewers_payload_dead_fields_and_recent_dead(self):
        self.connect_viewer("sam")
        status, _ = http("GET", f"{self.base}/connect/status?viewer=sam")
        self.assertEqual(status, 200)
        self.fake.fail_modes["/sync/history"] = [("status", 422, None)]
        self.push_played_movie(viewer="sam")
        before = int(time.time())
        self.process()
        status, body = http("GET", f"{self.base}/viewers")
        self.assertEqual(status, 200)
        entries = {entry["viewer"]: entry for entry in body["viewers"]}
        sam = entries["sam"]
        self.assertEqual(sam["deadJobs"], 1)
        self.assertEqual(sam["lastDeadEvent"], "played")
        self.assertIn("422", sam["lastDeadError"])
        self.assertGreaterEqual(sam["lastDeadAt"], before)
        recent = body["recentDead"]
        self.assertEqual(recent["viewer"], "sam")
        self.assertEqual(recent["event"], "played")
        self.assertEqual(recent["error"], sam["lastDeadError"])
        self.assertEqual(recent["at"], sam["lastDeadAt"])
        self.assertIsNone(body["drift"])

    def seed_shape_data(self):
        self.fake.seed_history_episode(SHOW_IDS, 3, 7, AT)
        self.fake.seed_history_movie(MOVIE_IDS, AT)
        self.fake.seed_watchlist("movie", MOVIE_IDS, AT)
        self.fake.seed_hidden("dropped", SHOW_IDS, AT)

    def test_shape_check_passes_against_the_healthy_fake(self):
        self.connect_viewer("")
        self.seed_shape_data()
        with capture_logs() as logs:
            self.app.shape_checker.maybe_run(int(time.time()))
        self.assertEqual(self.app.shape_checker.drift, {})
        self.assertEqual(logs.messages(prefix="trakt shape drift"), [])
        calls = self.fake.calls_to("GET", "/sync/history/episodes")
        self.assertEqual(len(calls), 1)
        self.assertEqual(calls[0]["query"].get("limit"), ["5"])
        for path in (
            "/sync/watched/movies",
            "/sync/watchlist/movies/rank/asc",
            "/users/hidden/dropped",
        ):
            self.assertEqual(len(self.fake.calls_to("GET", path)), 1, path)

    def test_shape_check_sets_drift_and_logs_the_signature_once(self):
        self.connect_viewer("")
        self.seed_shape_data()
        self.fake.history_shape_broken = True
        now = int(time.time())
        with capture_logs() as logs:
            self.app.shape_checker.check_viewer("", now)
            self.app.shape_checker.check_viewer("", now)
        drifted = logs.messages(prefix="trakt shape drift", level=logging.ERROR)
        self.assertEqual(
            drifted,
            [
                "trakt shape drift viewer= endpoint=/sync/history/episodes "
                "problem=entry missing episode.season"
            ],
        )
        info = self.app.shape_checker.drift[""]
        self.assertEqual(info.endpoint, "/sync/history/episodes")
        self.assertEqual(info.problem, "entry missing episode.season")
        _status, body = http("GET", f"{self.base}/viewers")
        self.assertEqual(
            body["drift"],
            {
                "endpoint": "/sync/history/episodes",
                "problem": "entry missing episode.season",
                "at": now,
                "viewer": "",
            },
        )

    def test_shape_check_clears_after_repair(self):
        self.connect_viewer("")
        self.seed_shape_data()
        self.fake.history_shape_broken = True
        self.app.shape_checker.check_viewer("", int(time.time()))
        self.assertIn("", self.app.shape_checker.drift)
        self.fake.history_shape_broken = False
        with capture_logs() as logs:
            self.app.shape_checker.check_viewer("", int(time.time()))
        self.assertEqual(self.app.shape_checker.drift, {})
        cleared = logs.messages(prefix="trakt shape drift cleared", level=logging.INFO)
        self.assertEqual(cleared, ["trakt shape drift cleared viewer="])
        _status, body = http("GET", f"{self.base}/viewers")
        self.assertIsNone(body["drift"])

    def test_shape_check_trakt_error_is_not_drift_and_keeps_state(self):
        self.connect_viewer("")
        self.seed_shape_data()
        self.fake.history_shape_broken = True
        self.app.shape_checker.check_viewer("", int(time.time()))
        self.assertIn("", self.app.shape_checker.drift)
        self.fake.history_shape_broken = False
        self.fake.fail_paths.add("/sync/history/episodes")
        with capture_logs() as logs:
            self.app.shape_checker.check_viewer("", int(time.time()))
        failed = logs.messages(prefix="trakt shape check failed", level=logging.WARNING)
        self.assertEqual(len(failed), 1)
        self.assertTrue(failed[0].startswith("trakt shape check failed viewer= error="))
        self.assertIn("", self.app.shape_checker.drift)
        self.assertEqual(logs.messages(prefix="trakt shape drift cleared"), [])

    def test_shape_check_skips_unconnected_and_flagged_viewers(self):
        self.app.store.ensure_viewer("ghost")
        self.connect_viewer("sam")
        self.app.store.mark_needs_reconnect("sam")
        self.app.shape_checker.maybe_run(int(time.time()))
        self.assertEqual(self.fake.calls, [])
        self.assertEqual(self.app.shape_checker.drift, {})


if __name__ == "__main__":
    unittest.main()
