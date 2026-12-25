"""Regression tests for bugs fixed during the cleanup."""

import os
import sys
import time
from datetime import UTC, datetime, timedelta
from email.utils import format_datetime

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

from aiostreams_trakt_addon.config import DEFAULT_TRAKT_CLIENT_ID, Config, ConfigError
from aiostreams_trakt_addon.mapping import (
    Ids,
    as_float,
    iso_to_unix,
    parse_retry_after,
)
from aiostreams_trakt_addon.trakt import NeedsReconnect, TraktError
from tests.test_tracker import AT, MOVIE_IDS, SHOW_IDS, TrackerTestCase, http


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ({"tmdb": "123"}, "tmdb:123"),
        ({"tvdb": "123"}, "tvdb:123"),
    ],
)
def test_id_base_uses_the_id_space(raw, expected):
    assert Ids.from_raw(raw).base == expected


def test_tmdb_and_tvdb_with_the_same_number_do_not_collide():
    assert Ids.from_raw({"tmdb": "123"}).base != Ids.from_raw({"tvdb": "123"}).base


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("30", 30),
        ("30.0", 30),
        ("30s", 30),
        (45, 45),
        (12.9, 12),
        (None, None),
        ("soon", None),
        ("", None),
    ],
)
def test_parse_retry_after_variants(value, expected):
    assert parse_retry_after(value) == expected


def test_parse_retry_after_http_dates():
    future = format_datetime(datetime.now(UTC) + timedelta(seconds=90))
    parsed = parse_retry_after(future)
    assert parsed is not None
    assert 80 <= parsed <= 90
    past = format_datetime(datetime.now(UTC) - timedelta(seconds=90))
    assert parse_retry_after(past) == 0


@pytest.mark.parametrize("value", [None, "", "not-a-date"])
def test_iso_to_unix_none_on_missing(value):
    assert iso_to_unix(value) is None


def test_iso_to_unix_parses_timestamps():
    assert isinstance(iso_to_unix("2026-09-01T00:00:00.000Z"), int)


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


@pytest.mark.parametrize(
    "env",
    [
        {"PORT": "abc"},
        {"PORT": "99999"},
        {"WORKER_POLL_SECONDS": "-1"},
        {"WORKER_POLL_SECONDS": "nan"},
        {"WORKER_POLL_SECONDS": "inf"},
    ],
)
def test_config_rejects_bad_values(env):
    with pytest.raises(ConfigError):
        Config.from_env(env)


def test_config_defaults():
    cfg = Config.from_env({})
    assert cfg.port == 8787
    assert cfg.worker_poll_seconds == 0.5
    assert cfg.trakt_client_id == DEFAULT_TRAKT_CLIENT_ID
    assert cfg.trakt_configured
    assert Config.from_env({"TRAKT_CLIENT_ID": ""}).trakt_client_id == DEFAULT_TRAKT_CLIENT_ID
    assert Config.from_env({"TRAKT_CLIENT_ID": "x"}).trakt_client_id == "x"


class DeviceIntervalTests(TrackerTestCase):
    def test_interval_zero_is_clamped(self):
        # Fake returns interval=0; begin_connect must clamp to >= 1.
        status, _body = http("POST", f"{self.base}/connect/start", {"viewer": "sam"})
        self.assertEqual(status, 200)
        pending = self.app.store.get_pending_device("sam")
        self.assertGreaterEqual(pending.interval_seconds, 1)


@pytest.mark.parametrize("value", ["nan", "inf", "-inf", float("nan"), float("inf")])
def test_as_float_rejects_non_finite(value):
    assert as_float(value) is None


class ChunkedBodyTests(TrackerTestCase):
    def test_chunked_push_body_is_read(self):
        import json as json_module
        import socket

        self.connect_viewer("")
        body = json_module.dumps(
            {
                "id": "chunked|1",
                "event": "played",
                "scope": "movie",
                "at": AT,
                "metaId": "tt0111161",
                "ids": dict(MOVIE_IDS),
            }
        ).encode()
        request = (
            b"POST /testkey/watch_state/push/movie/tt0111161.json HTTP/1.1\r\n"
            b"Host: 127.0.0.1\r\n"
            b"Content-Type: application/json\r\n"
            b"Transfer-Encoding: chunked\r\n"
            b"Connection: close\r\n"
            b"\r\n"
        )
        request += b"%x\r\n%s\r\n0\r\n\r\n" % (len(body), body)
        with socket.create_connection(("127.0.0.1", self.port), timeout=10) as sock:
            sock.sendall(request)
            response = sock.recv(4096)
        assert response.startswith(b"HTTP/1.1 204")
        self.process()
        self.assertEqual(len(self.fake.history), 1)


class DoneJobPruneTests(TrackerTestCase):
    def test_old_done_jobs_are_pruned_on_startup(self):
        self.connect_viewer("")
        self.push(self.played_movie(), type_="movie", path_id="tt0111161")
        self.process()
        self.assertEqual(self.job_statuses(), ["done"])
        conn = self.app.store._conn()
        conn.execute("UPDATE jobs SET created_at = created_at - ?", (8 * 86400,))
        conn.commit()
        pruned = self.app.store.prune_done_jobs(int(time.time()) - 7 * 86400)
        self.assertEqual(pruned, 1)
        self.assertEqual(self.job_statuses(), [])


class PullCacheShapeTests(TrackerTestCase):
    def test_non_object_pull_cache_is_ignored(self):
        self.app.store.save_pull_cache("", "v1", ["not", "a", "dict"])
        self.assertIsNone(self.app.store.get_pull_cache(""))
