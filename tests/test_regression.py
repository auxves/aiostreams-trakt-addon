"""Regression tests for bugs fixed during the cleanup."""

import os
import sys
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from aiostreams_trakt_addon.config import Config, ConfigError
from aiostreams_trakt_addon.sync import (
    base_id,
    iso_to_unix,
    parse_retry_after,
    path_id,
)
from aiostreams_trakt_addon.trakt import NeedsReconnect, TraktError
from tests.test_tracker import AT, MOVIE_IDS, SHOW_IDS, TrackerTestCase, http


class IdCollisionTests(unittest.TestCase):
    def test_tmdb_tvdb_same_number_do_not_collide(self):
        tmdb_ids = {"tmdb": "123"}
        tvdb_ids = {"tvdb": "123"}
        self.assertNotEqual(path_id(tmdb_ids), path_id(tvdb_ids))
        self.assertNotEqual(base_id(tmdb_ids), base_id(tvdb_ids))
        self.assertEqual(path_id(tmdb_ids), "tmdb:123")
        self.assertEqual(path_id(tvdb_ids), "tvdb:123")


class RetryAfterTests(unittest.TestCase):
    def test_parse_variants(self):
        self.assertEqual(parse_retry_after("30"), 30)
        self.assertEqual(parse_retry_after("30.0"), 30)
        self.assertEqual(parse_retry_after("30s"), 30)
        self.assertEqual(parse_retry_after(45), 45)
        self.assertEqual(parse_retry_after(12.9), 12)
        self.assertIsNone(parse_retry_after(None))
        self.assertIsNone(parse_retry_after("soon"))
        self.assertIsNone(parse_retry_after(""))

    def test_iso_to_unix_none_on_missing(self):
        self.assertIsNone(iso_to_unix(None))
        self.assertIsNone(iso_to_unix(""))
        self.assertIsNone(iso_to_unix("not-a-date"))
        self.assertIsInstance(iso_to_unix("2026-09-01T00:00:00.000Z"), int)


class RefreshTests(TrackerTestCase):
    def test_refresh_429_does_not_require_reconnect(self):
        self.connect_viewer("")
        self.fake.fail_reads.add("/oauth/token")
        orig_handle = self.fake.handle

        def handle(method, path, body):
            if method == "POST" and path == "/oauth/token":
                return 429, {"error": "rate limited"}
            return orig_handle(method, path, body)

        self.fake.handle = handle
        # Expire the token so a refresh is attempted.
        self.app.store.save_tokens("", "at1", "rt1", int(time.time()) - 10)
        with self.assertRaises(TraktError):
            self.app.client.refresh("")
        row = self.app.store.get_viewer("")
        self.assertEqual(row["needs_reconnect"], 0)

    def test_refresh_invalid_grant_requires_reconnect(self):
        self.connect_viewer("")
        self.fake.refresh_fails = True
        self.app.store.save_tokens("", "at1", "rt1", int(time.time()) - 10)
        with self.assertRaises(NeedsReconnect):
            self.app.client.refresh("")
        row = self.app.store.get_viewer("")
        self.assertEqual(row["needs_reconnect"], 1)


class TimestampMatchingTests(TrackerTestCase):
    def test_missing_timestamps_never_match(self):
        self.connect_viewer("")
        played = {
            "id": "m|tt0111161|played|1757441718000",
            "event": "played",
            "scope": "movie",
            "metaId": "tt0111161",
            "ids": dict(MOVIE_IDS),
        }
        self.push(played, type_="movie", path_id="tt0111161")
        self.process()
        rows = self.app.store.ledger_rows("", "movie:tt0111161")
        self.assertEqual(len(rows), 1)
        self.assertIsNone(rows[0]["watched_at"])
        # Upstream history entry also lacks watched_at: must not match.
        self.fake.history_movies = [
            {"id": 111, "type": "movie", "movie": {"ids": MOVIE_IDS}},
        ]
        unplayed = dict(played)
        unplayed["id"] = "m|tt0111161|unplayed|1757449999000"
        unplayed["event"] = "unplayed"
        self.push(unplayed, type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(self.fake.calls_to("POST", "/sync/history/remove"), [])
        # Ledger row survives since nothing matched.
        self.assertEqual(len(self.app.store.ledger_rows("", "movie:tt0111161")), 1)


class SeasonSortTests(TrackerTestCase):
    def test_mixed_none_and_int_seasons_do_not_crash(self):
        self.connect_viewer("")
        event = {
            "id": "b|mixed|played|1757441718000",
            "event": "played",
            "scope": "series",
            "at": AT,
            "metaId": "tt0903747",
            "videos": [
                {"videoId": "tt0903747:3:1", "season": 3, "episode": 1},
                {"videoId": "tt0903747:special", "season": None, "episode": 1},
            ],
            "ids": dict(SHOW_IDS),
        }
        status, _ = self.push(event, type_="series", path_id="tt0903747")
        self.assertEqual(status, 204)
        self.process()
        history = self.fake.calls_to("POST", "/sync/history")
        self.assertEqual(len(history), 1)
        self.assertEqual(self.job_statuses(), ["done"])


class CorruptPayloadTests(TrackerTestCase):
    def test_corrupt_job_payload_is_killed_not_retried(self):
        self.connect_viewer("")
        self.app.store._write(
            "INSERT INTO jobs (viewer, payload, next_run_at, created_at) VALUES (?, ?, ?, ?)",
            ("", "{not json", int(time.time()), int(time.time())),
        )
        self.app.store._write(
            "INSERT INTO jobs (viewer, payload, next_run_at, created_at) VALUES (?, ?, ?, ?)",
            ("", "[1,2,3]", int(time.time()), int(time.time())),
        )
        self.process()
        self.assertEqual(self.job_statuses(), ["dead", "dead"])


class PushValidationTests(TrackerTestCase):
    def test_invalid_json_returns_400(self):
        import urllib.request

        self.connect_viewer("")
        url = f"{self.base}/watch_state/push/series/tt0903747:3:7.json"
        req = urllib.request.Request(url, data=b"{nope", method="POST")
        try:
            with urllib.request.urlopen(req, timeout=10):
                self.fail("expected HTTPError")
        except Exception as err:
            self.assertEqual(err.code, 400)

    def test_non_object_json_returns_400(self):
        status, _body = self.push([1, 2, 3])
        self.assertEqual(status, 400)

    def test_unknown_push_type_returns_404(self):
        status, _ = self.push({"event": "played"}, type_="bogus", path_id="x")
        self.assertEqual(status, 404)

    def test_invalid_rating_is_ignored(self):
        self.connect_viewer("")
        event = {
            "id": "r|bad|1",
            "event": "rated",
            "scope": "movie",
            "at": AT,
            "metaId": "tt0111161",
            "rating": 99,
            "ids": dict(MOVIE_IDS),
        }
        status, _ = self.push(event, type_="movie", path_id="tt0111161")
        self.assertEqual(status, 204)
        self.process()
        self.assertEqual(self.fake.calls_to("POST", "/sync/ratings"), [])
        self.assertEqual(self.job_statuses(), ["done"])


class ConfigValidationTests(unittest.TestCase):
    def test_bad_port_raises(self):
        with self.assertRaises(ConfigError):
            Config({"PORT": "abc"})
        with self.assertRaises(ConfigError):
            Config({"PORT": "99999"})

    def test_negative_poll_raises(self):
        with self.assertRaises(ConfigError):
            Config({"WORKER_POLL_SECONDS": "-1"})

    def test_defaults(self):
        cfg = Config({})
        self.assertEqual(cfg.port, 8787)
        self.assertEqual(cfg.worker_poll_seconds, 1)
        self.assertFalse(cfg.trakt_configured)
        self.assertTrue(Config({"TRAKT_CLIENT_ID": "x"}).trakt_configured)


class DeviceIntervalTests(TrackerTestCase):
    def test_interval_zero_is_clamped(self):
        # Fake returns interval=0; begin_connect must clamp to >= 1.
        status, _body = http("POST", f"{self.base}/connect/start", {"viewer": "sam"})
        self.assertEqual(status, 200)
        pending = self.app.store.get_pending_device("sam")
        self.assertGreaterEqual(pending["interval_seconds"], 1)


class HiddenSlugTests(TrackerTestCase):
    def test_hidden_without_slug_refetches_identity(self):
        self.connect_viewer("")
        # Drop the slug: _hidden should re-fetch /users/me instead of deferring.
        self.app.store.save_identity("", "arno", None)
        event = {
            "id": "d|1",
            "event": "dropped",
            "scope": "series",
            "metaId": "tt0903747",
            "ids": dict(SHOW_IDS),
        }
        status, _ = self.push(event, type_="series", path_id="tt0903747")
        self.assertEqual(status, 204)
        self.process()
        hidden = self.fake.calls_to("POST", "/users/arno/hidden/progress_watched")
        self.assertEqual(len(hidden), 1)
        self.assertEqual(self.job_statuses(), ["done"])


if __name__ == "__main__":
    unittest.main()
