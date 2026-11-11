import json
import os
import sys
import tempfile
import threading
import time
import unittest
import urllib.error
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from aiostreams_trakt_addon.config import Config
from aiostreams_trakt_addon.server import App, make_handler
from aiostreams_trakt_addon.sync import unix_to_iso

AT = 1757441718
SHOW_IDS = {"imdb": "tt0903747", "tmdb": "1396", "tvdb": "81189"}
MOVIE_IDS = {"imdb": "tt0111161", "tmdb": "278", "tvdb": "12345"}


class FakeTrakt:
    def __init__(self):
        self.calls = []
        self.device_approved = False
        self.refresh_fails = False
        self.fail_reads = set()
        self.history_movies = []
        self.history_shows = []
        self.playback = []
        self.watched_movies = []
        self.watched_shows = []
        self.watchlist_movies = []
        self.watchlist_shows = []
        self.ratings = {"movies": [], "shows": [], "seasons": [], "episodes": []}
        self.hidden = []
        self.last_activities = {
            "movies": {"watched_at": "2026-09-01T00:00:00.000Z"},
            "episodes": {"watched_at": "2026-09-02T00:00:00.000Z"},
            "shows": {"watched_at": "2026-09-02T00:00:00.000Z"},
            "seasons": {"watched_at": "2026-09-02T00:00:00.000Z"},
        }
        outer = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt, *args):
                pass

            def _reply(self, status, payload):
                body = json.dumps(payload).encode() if payload is not None else b""
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                if body:
                    self.wfile.write(body)

            def _dispatch(self, method):
                path = self.path.split("?")[0]
                length = int(self.headers.get("Content-Length") or 0)
                raw = self.rfile.read(length) if length else b""
                body = json.loads(raw.decode()) if raw else None
                outer.calls.append(
                    {
                        "method": method,
                        "path": path,
                        "body": body,
                        "auth": self.headers.get("Authorization"),
                    }
                )
                status, payload = outer.handle(method, path, body)
                self._reply(status, payload)

            def do_GET(self):
                self._dispatch("GET")

            def do_POST(self):
                self._dispatch("POST")

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = self.server.server_address[1]
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    @property
    def base(self):
        return f"http://127.0.0.1:{self.port}"

    def stop(self):
        self.server.shutdown()
        self.server.server_close()

    def calls_to(self, method, path):
        return [c for c in self.calls if c["method"] == method and c["path"] == path]

    def handle(self, method, path, body):
        if method == "POST" and path == "/oauth/device/code":
            return 200, {
                "device_code": "dc-1",
                "user_code": "UC-123",
                "verification_url": "https://trakt.tv/activate",
                "interval": 0,
                "expires_in": 600,
            }
        if method == "POST" and path == "/oauth/device/token":
            if not self.device_approved:
                return 400, {"error": "authorization_pending"}
            return 200, {
                "access_token": "at1",
                "refresh_token": "rt1",
                "expires_in": 7776000,
                "created_at": int(time.time()),
            }
        if method == "POST" and path == "/oauth/token":
            if self.refresh_fails:
                return 400, {"error": "invalid_grant"}
            return 200, {
                "access_token": "at2",
                "refresh_token": "rt2",
                "expires_in": 7776000,
                "created_at": int(time.time()),
            }
        if method == "GET" and path == "/users/me":
            return 200, {"username": "arno", "ids": {"slug": "arno", "uuid": "u-1"}}
        if path in self.fail_reads:
            return 500, {"error": "boom"}
        if method == "GET" and path == "/sync/last_activities":
            return 200, self.last_activities
        if method == "GET" and path == "/sync/playback":
            return 200, self.playback
        if method == "GET" and path == "/sync/watched/movies":
            return 200, self.watched_movies
        if method == "GET" and path == "/sync/watched/shows":
            return 200, self.watched_shows
        if method == "GET" and path == "/sync/watchlist/movies":
            return 200, self.watchlist_movies
        if method == "GET" and path == "/sync/watchlist/shows":
            return 200, self.watchlist_shows
        if method == "GET" and path.startswith("/sync/ratings/"):
            return 200, self.ratings[path.rsplit("/", 1)[1]]
        if method == "GET" and path.startswith("/sync/history/movies/"):
            return 200, self.history_movies
        if method == "GET" and path.startswith("/sync/history/shows/"):
            return 200, self.history_shows
        if method == "GET" and path.endswith("/hidden/progress_watched"):
            return 200, self.hidden
        if method == "POST":
            return 200, {}
        return 404, {"error": "no route"}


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

    def make_app(self, env):
        return App(Config(env))

    @property
    def base(self):
        return f"http://127.0.0.1:{self.port}/testkey"

    def connect_viewer(self, viewer="", access="at1", refresh="rt1", expires=None):
        self.app.store.ensure_viewer(viewer)
        self.app.store.save_tokens(
            viewer, access, refresh, expires if expires is not None else int(time.time()) + 86400
        )
        self.app.store.save_identity(viewer, "arno", "arno")

    def push(self, event, viewer=None, type_="series", path_id="tt0903747:3:7"):
        url = f"{self.base}/watch_state/push/{type_}/{path_id}.json"
        if viewer is not None:
            url += f"?viewer={viewer}"
        return http("POST", url, event)

    def process(self):
        self.app.sync.process_due_jobs()

    def job_statuses(self):
        rows = self.app.store._conn().execute("SELECT status FROM jobs ORDER BY id").fetchall()
        return [r["status"] for r in rows]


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
        status, _ = self.push(self.stop_event(), viewer="ghost")
        self.assertEqual(status, 401)
        self.assertEqual(self.job_statuses(), [])

    def test_push_unconfigured_trakt_returns_401(self):
        app = self.make_app({"INSTALL_KEY": "k2", "DATA_DIR": tempfile.mkdtemp()})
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
        rows = self.app.store.ledger_rows("", "episode:tt0903747:3:7")
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["watched_at"], AT)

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
        self.assertEqual(len(self.app.store.ledger_rows("", "episode:tt0903747:3:1")), 1)
        self.assertEqual(len(self.app.store.ledger_rows("", "episode:tt0903747:3:2")), 1)

    def test_unplayed_removes_only_ledger_matched_play(self):
        self.connect_viewer("")
        played = {
            "id": "m|tt0111161|played|1757441718000",
            "event": "played",
            "scope": "movie",
            "at": AT,
            "metaId": "tt0111161",
            "ids": dict(MOVIE_IDS),
        }
        self.push(played, type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(len(self.app.store.ledger_rows("", "movie:tt0111161")), 1)
        foreign_at = AT - 86400 * 30
        self.fake.history_movies = [
            {
                "id": 111,
                "watched_at": unix_to_iso(AT),
                "type": "movie",
                "movie": {"ids": MOVIE_IDS},
            },
            {
                "id": 222,
                "watched_at": unix_to_iso(foreign_at),
                "type": "movie",
                "movie": {"ids": MOVIE_IDS},
            },
        ]
        unplayed = dict(played)
        unplayed["id"] = "m|tt0111161|unplayed|1757449999000"
        unplayed["event"] = "unplayed"
        unplayed["at"] = AT + 5000
        self.push(unplayed, type_="movie", path_id="tt0111161")
        self.process()
        removes = self.fake.calls_to("POST", "/sync/history/remove")
        self.assertEqual(len(removes), 1)
        self.assertEqual(removes[0]["body"], {"ids": [111]})
        self.assertEqual(self.app.store.ledger_rows("", "movie:tt0111161"), [])

    def test_unplayed_without_ledger_is_noop(self):
        self.connect_viewer("")
        unplayed = {
            "id": "m|tt0111161|unplayed|1757449999000",
            "event": "unplayed",
            "scope": "movie",
            "at": AT,
            "metaId": "tt0111161",
            "ids": dict(MOVIE_IDS),
        }
        self.push(unplayed, type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(self.fake.calls_to("POST", "/sync/history/remove"), [])
        self.assertEqual(self.fake.calls_to("GET", "/sync/history/movies/tt0111161"), [])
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
        self.assertEqual(self.fake.calls_to("POST", "/sync/history"), [])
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
        starts = self.fake.calls_to("POST", "/scrobble/start")
        pauses = self.fake.calls_to("POST", "/scrobble/pause")
        self.assertEqual(len(starts), 1)
        self.assertEqual(len(pauses), 1)
        self.assertEqual(starts[0]["body"]["progress"], 50.0)
        self.assertEqual(starts[0]["body"]["episode"], {"season": 3, "number": 7})

    def test_scrobble_skipped_without_duration(self):
        self.connect_viewer("")
        event = self.stop_event()
        event["event"] = "start"
        event["played"] = False
        del event["durationMs"]
        self.push(event)
        self.process()
        self.assertEqual(self.fake.calls_to("POST", "/scrobble/start"), [])
        self.assertEqual(self.job_statuses(), ["done"])

    def test_token_refresh_rotates_and_persists(self):
        self.connect_viewer("", access="at1", refresh="rt1", expires=int(time.time()) - 10)
        played = {
            "id": "m|tt0111161|played|1757441718000",
            "event": "played",
            "scope": "movie",
            "at": AT,
            "metaId": "tt0111161",
            "ids": dict(MOVIE_IDS),
        }
        self.push(played, type_="movie", path_id="tt0111161")
        self.process()
        refreshes = self.fake.calls_to("POST", "/oauth/token")
        self.assertEqual(len(refreshes), 1)
        self.assertEqual(refreshes[0]["body"]["refresh_token"], "rt1")
        row = self.app.store.get_viewer("")
        self.assertEqual(row["access_token"], "at2")
        self.assertEqual(row["refresh_token"], "rt2")
        history = self.fake.calls_to("POST", "/sync/history")
        self.assertEqual(history[0]["auth"], "Bearer at2")


class ConnectTests(TrackerTestCase):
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
            self.assertEqual(app.store.get_viewer("sam")["refresh_token"], "rt2")
        finally:
            server.shutdown()
            server.server_close()

    def test_device_flow(self):
        status, body = http("POST", f"{self.base}/connect/start", {"viewer": "sam"})
        self.assertEqual(status, 200)
        self.assertEqual(body["user_code"], "UC-123")
        status, body = http("GET", f"{self.base}/connect/status?viewer=sam")
        self.assertEqual(body["status"], "pending")
        self.fake.device_approved = True
        # The fake returns interval=0, which the server clamps to >= 1s, so
        # backdate the last poll to simulate the interval elapsing.
        self.app.store._write(
            "UPDATE pending_devices SET last_poll_at = 0 WHERE viewer = ?", ("sam",)
        )
        status, body = http("GET", f"{self.base}/connect/status?viewer=sam")
        self.assertEqual(body["status"], "connected")
        self.assertEqual(body["username"], "arno")
        row = self.app.store.get_viewer("sam")
        self.assertEqual(row["slug"], "arno")
        self.assertEqual(row["access_token"], "at1")


class PullTests(TrackerTestCase):
    def seed_pull_data(self):
        self.fake.watched_movies = [
            {
                "plays": 1,
                "last_watched_at": unix_to_iso(AT),
                "movie": {"title": "Shawshank", "ids": dict(MOVIE_IDS)},
            }
        ]
        self.fake.watched_shows = [
            {
                "plays": 2,
                "last_watched_at": unix_to_iso(AT),
                "show": {"title": "Breaking Bad", "ids": dict(SHOW_IDS)},
                "seasons": [
                    {
                        "number": 3,
                        "episodes": [
                            {"number": 7, "plays": 1, "last_watched_at": unix_to_iso(AT)},
                            {"number": 8, "plays": 1, "last_watched_at": unix_to_iso(AT - 100)},
                        ],
                    }
                ],
            }
        ]
        self.fake.watchlist_movies = [
            {
                "listed_at": unix_to_iso(AT - 1000),
                "type": "movie",
                "movie": {"ids": dict(MOVIE_IDS)},
            }
        ]
        self.fake.ratings["movies"] = [
            {"rating": 9, "rated_at": unix_to_iso(AT - 2000), "movie": {"ids": dict(MOVIE_IDS)}}
        ]
        self.fake.hidden = [{"type": "show", "show": {"ids": dict(SHOW_IDS)}}]
        self.fake.playback = [
            {
                "type": "episode",
                "progress": 42.5,
                "paused_at": unix_to_iso(AT),
                "show": {"ids": dict(SHOW_IDS)},
                "episode": {"season": 3, "number": 11},
            }
        ]

    def test_pull_full_and_since_match(self):
        self.connect_viewer("")
        self.seed_pull_data()
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        version = body["version"]
        self.assertTrue(version.startswith("trakt") is False)
        self.assertEqual(body["watched"]["movies"], ["tt0111161"])
        self.assertEqual(sorted(body["watched"]["episodes"]), ["tt0903747:3:7", "tt0903747:3:8"])
        self.assertEqual(body["watched"]["counts"]["tt0903747"], {"watched": 2, "total": 0})
        self.assertEqual(body["watched"]["counts"]["tmdb:1396"], {"watched": 2, "total": 0})
        self.assertEqual(body["watched"]["nextUp"][0]["videoId"], "tt0903747:3:7")
        self.assertEqual(body["watched"]["nextUp"][0]["at"], AT)
        self.assertIn("tt0903747", body["watched"]["dropped"])
        self.assertEqual(
            body["watchlist"], [{"type": "movie", "metaId": "tt0111161", "at": AT - 1000}]
        )
        self.assertEqual(
            body["ratings"],
            [{"type": "movie", "metaId": "tt0111161", "rating": 9, "at": AT - 2000}],
        )
        self.assertEqual(len(body["items"]), 1)
        self.assertEqual(body["items"][0]["videoId"], "tt0903747:3:11")
        self.assertEqual(body["items"][0]["progressPercent"], 42.5)

        status, body = http("GET", f"{self.base}/watch_state/pull.json?since={version}")
        self.assertEqual(status, 200)
        self.assertEqual(body["version"], version)
        # Since-matches-version returns a consistent shape with empty blocks.
        self.assertIsNone(body["watched"])
        self.assertEqual(body["watchlist"], [])
        self.assertEqual(body["ratings"], [])
        self.assertIn("items", body)

    def test_pull_upstream_failure_returns_empty_blocks(self):
        self.connect_viewer("")
        self.seed_pull_data()
        self.fake.fail_reads.update(
            {
                "/sync/watched/movies",
                "/sync/watched/shows",
                "/sync/watchlist/movies",
                "/sync/watchlist/shows",
                "/sync/ratings/movies",
                "/sync/ratings/shows",
                "/sync/ratings/seasons",
                "/sync/ratings/episodes",
            }
        )
        status, body = http("GET", f"{self.base}/watch_state/pull.json")
        self.assertEqual(status, 200)
        self.assertIsNone(body["watched"])
        self.assertEqual(body["watchlist"], [])
        self.assertEqual(body["ratings"], [])
        self.assertIn("items", body)

    def test_pull_without_connection_is_empty_and_safe(self):
        status, body = http("GET", f"{self.base}/watch_state/pull.json?viewer=ghost")
        self.assertEqual(status, 200)
        self.assertEqual(body["items"], [])
        self.assertIsNone(body["watched"])
        self.assertEqual(body["watchlist"], [])
        self.assertEqual(body["ratings"], [])


if __name__ == "__main__":
    unittest.main()
