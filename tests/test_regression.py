"""Regression tests for bugs fixed during the cleanup."""

import os
import sys
import time
import unittest
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from aiostreams_trakt_addon.config import Config, ConfigError
from aiostreams_trakt_addon.mapping import (
    Ids,
    iso_to_unix,
    parse_retry_after,
)
from aiostreams_trakt_addon.trakt import NeedsReconnect, TraktError
from tests.test_tracker import AT, MOVIE_IDS, SHOW_IDS, TrackerTestCase, http


class IdCollisionTests(unittest.TestCase):
    def test_tmdb_tvdb_same_number_do_not_collide(self):
        tmdb_ids = {"tmdb": "123"}
        tvdb_ids = {"tvdb": "123"}
        self.assertNotEqual(Ids.from_raw(tmdb_ids).base, Ids.from_raw(tvdb_ids).base)
        self.assertEqual(Ids.from_raw(tmdb_ids).base, "tmdb:123")
        self.assertEqual(Ids.from_raw(tvdb_ids).base, "tvdb:123")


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

    def test_http_date_variants(self):
        future = format_datetime(datetime.now(UTC) + timedelta(seconds=90))
        parsed = parse_retry_after(future)
        self.assertIsNotNone(parsed)
        self.assertTrue(80 <= parsed <= 90)
        past = format_datetime(datetime.now(UTC) - timedelta(seconds=90))
        self.assertEqual(parse_retry_after(past), 0)

    def test_iso_to_unix_none_on_missing(self):
        self.assertIsNone(iso_to_unix(None))
        self.assertIsNone(iso_to_unix(""))
        self.assertIsNone(iso_to_unix("not-a-date"))
        self.assertIsInstance(iso_to_unix("2026-09-01T00:00:00.000Z"), int)


class RefreshTests(TrackerTestCase):
    def test_refresh_429_does_not_require_reconnect(self):
        self.connect_viewer("")
        orig_handle = self.fake.handle

        def handle(method, path, query, body):
            if method == "POST" and path == "/oauth/token":
                return 429, {"error": "rate limited"}, None
            return orig_handle(method, path, query, body)

        self.fake.handle = handle
        # Expire the token so a refresh is attempted.
        self.app.store.save_tokens("", "at1", "rt1", int(time.time()) - 10)
        with self.assertRaises(TraktError):
            self.app.client.refresh("")
        row = self.app.store.get_viewer("")
        assert not row.needs_reconnect

    def test_refresh_invalid_grant_requires_reconnect(self):
        self.connect_viewer("")
        self.fake.refresh_fails = True
        self.app.store.save_tokens("", "at1", "rt1", int(time.time()) - 10)
        with self.assertRaises(NeedsReconnect):
            self.app.client.refresh("")
        row = self.app.store.get_viewer("")
        assert row.needs_reconnect


class TimestampMatchingTests(TrackerTestCase):
    def test_played_without_at_records_current_time_and_unplays(self):
        self.connect_viewer("")
        played = {
            "id": "m|tt0111161|played|1757441718000",
            "event": "played",
            "scope": "movie",
            "metaId": "tt0111161",
            "ids": dict(MOVIE_IDS),
        }
        before = int(time.time())
        self.push(played, type_="movie", path_id="tt0111161")
        self.process()
        rows = self.app.store.ledger_rows("", "movie:tt0111161")
        self.assertEqual(len(rows), 1)
        self.assertIsNotNone(rows[0].watched_at)
        self.assertGreaterEqual(rows[0].watched_at, before)
        self.assertLessEqual(rows[0].watched_at, int(time.time()))
        self.assertEqual(len(self.fake.history), 1)
        unplayed = dict(played)
        unplayed["id"] = "m|tt0111161|unplayed|1757449999000"
        unplayed["event"] = "unplayed"
        self.push(unplayed, type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(self.fake.history, [])
        self.assertEqual(self.app.store.ledger_rows("", "movie:tt0111161"), [])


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
        self.assertEqual(len(self.fake.history), 1)
        self.assertEqual(self.fake.history[0]["episode"], 1)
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
            Config.from_env({"PORT": "abc"})
        with self.assertRaises(ConfigError):
            Config.from_env({"PORT": "99999"})

    def test_negative_poll_raises(self):
        with self.assertRaises(ConfigError):
            Config.from_env({"WORKER_POLL_SECONDS": "-1"})

    def test_defaults(self):
        cfg = Config.from_env({})
        self.assertEqual(cfg.port, 8787)
        self.assertEqual(cfg.worker_poll_seconds, 0.5)
        self.assertFalse(cfg.trakt_configured)
        self.assertTrue(Config.from_env({"TRAKT_CLIENT_ID": "x"}).trakt_configured)


class DeviceIntervalTests(TrackerTestCase):
    def test_interval_zero_is_clamped(self):
        # Fake returns interval=0; begin_connect must clamp to >= 1.
        status, _body = http("POST", f"{self.base}/connect/start", {"viewer": "sam"})
        self.assertEqual(status, 200)
        pending = self.app.store.get_pending_device("sam")
        self.assertGreaterEqual(pending.interval_seconds, 1)


if __name__ == "__main__":
    unittest.main()
