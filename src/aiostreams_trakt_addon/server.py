"""Typed HTTP server: manifest, configure page, device connect, watch-state push/pull."""

from __future__ import annotations

import hmac
import json
import logging
import signal
import sqlite3
import threading
import uuid
from contextlib import suppress
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, unquote, urlparse

from .config import Config
from .manifest import build_manifest
from .pull import PullService
from .push import PushService
from .store import Store, now_seconds
from .trakt import TraktClient, TraktError
from .writes import TraktWrites

log = logging.getLogger("aiostreams_trakt_addon")

_CONFIGURE_HTML_PATH = Path(__file__).with_name("configure.html")
MAX_BODY_BYTES = 1024 * 1024
MIN_DEVICE_POLL_INTERVAL = 1

JsonDict = dict[str, Any]


def load_configure_html() -> str:
    try:
        return _CONFIGURE_HTML_PATH.read_text(encoding="utf-8")
    except FileNotFoundError:
        log.error("configure page missing: %s", _CONFIGURE_HTML_PATH)
        return "<html><body><h1>Configure page unavailable</h1></body></html>"


class App:
    """Wires config, store, Trakt client, push/pull services, and worker thread."""

    def __init__(self, config: Config) -> None:
        self.config = config
        self.store = Store(config.data_dir)
        self.client = TraktClient(config, self.store)
        self.writes = TraktWrites(self.store, self.client)
        self.push = PushService(self.store, self.writes)
        self.pull = PullService(config, self.store, self.client)
        self._worker_stop = threading.Event()
        self._job_event = threading.Event()
        self.store.wake = self._job_event.set
        self._worker_thread: threading.Thread | None = None
        self._configure_html: str | None = None

    @property
    def configure_html(self) -> str:
        if self._configure_html is None:
            self._configure_html = load_configure_html()
        return self._configure_html

    def start_worker(self) -> None:
        self._worker_thread = threading.Thread(target=self._worker_loop, daemon=True)
        self._worker_thread.start()

    def _worker_loop(self) -> None:
        while not self._worker_stop.is_set():
            try:
                processed = self.push.process_due_jobs()
            except Exception:
                log.exception("worker pass failed")
                processed = 0
            if processed:
                continue
            self._job_event.wait(timeout=min(self.config.worker_poll_seconds, 0.5))
            self._job_event.clear()

    def stop_worker(self) -> None:
        self._worker_stop.set()
        self._job_event.set()
        if self._worker_thread is not None:
            self._worker_thread.join(timeout=5)
            self._worker_thread = None

    def close(self) -> None:
        self.stop_worker()
        self.client.close()
        self.store.close()

    def viewer_known(self, viewer: str) -> bool:
        if viewer == "":
            return True
        return self.store.get_viewer(viewer) is not None

    def viewers_list(self) -> list[JsonDict]:
        return [
            {
                "viewer": row.viewer,
                "connected": row.connected,
                "username": row.username,
                "lastSeen": row.last_seen,
            }
            for row in self.store.discovered_viewers()
        ]

    def begin_connect(self, viewer: str) -> tuple[JsonDict | None, str | None]:
        if not self.config.trakt_configured:
            return None, "Trakt API credentials are not configured on this addon"
        self.store.ensure_viewer(viewer)
        pending = self.store.get_pending_device(viewer)
        if pending and pending.expires_at > now_seconds():
            return {
                "user_code": pending.user_code,
                "verification_url": pending.verification_url,
                "expires_in": pending.expires_at - now_seconds(),
            }, None
        try:
            data = self.client.device_code()
        except TraktError as err:
            return None, f"Trakt rejected the device code request ({err.status})"
        try:
            device_code = str(data["device_code"])
            user_code = str(data["user_code"])
            verification_url = str(data["verification_url"])
            expires_in = int(data["expires_in"])
            interval = max(int(data.get("interval", 5)), MIN_DEVICE_POLL_INTERVAL)
        except (KeyError, TypeError, ValueError):
            return None, "Trakt returned an invalid device code response"
        self.store.save_pending_device(
            viewer,
            device_code,
            user_code,
            verification_url,
            now_seconds() + expires_in,
            interval,
        )
        return {
            "user_code": user_code,
            "verification_url": verification_url,
            "expires_in": expires_in,
        }, None

    def connect_status(self, viewer: str) -> JsonDict:
        row = self.store.get_viewer(viewer)
        if row and row.access_token and not row.needs_reconnect:
            return {"status": "connected", "username": row.username}
        pending = self.store.get_pending_device(viewer)
        if pending is None:
            return {"status": "expired"}
        if pending.expires_at <= now_seconds():
            self.store.clear_pending_device(viewer)
            return {"status": "expired"}
        interval = max(pending.interval_seconds, MIN_DEVICE_POLL_INTERVAL)
        if pending.last_poll_at + interval > now_seconds():
            return {"status": "pending"}
        self.store.touch_pending_poll(viewer)
        try:
            _status, data, _headers = self.client.device_token(pending.device_code)
        except TraktError as err:
            if err.status in (400, 429):
                return {"status": "pending"}
            self.store.clear_pending_device(viewer)
            return {"status": "expired"}
        if not isinstance(data, dict):
            return {"status": "pending"}
        try:
            self.client.save_device_tokens(viewer, data)
        except TraktError as err:
            log.warning("invalid device token response for viewer %s: %s", viewer, err)
            return {"status": "pending"}
        self.store.clear_pending_device(viewer)
        try:
            username, slug = self.client.identity(viewer)
            self.store.save_identity(viewer, username, slug)
        except Exception:
            log.exception("could not read Trakt identity for viewer %s", viewer)
        row = self.store.get_viewer(viewer)
        return {
            "status": "connected",
            "username": row.username if row else None,
        }


def _parse_path(path: str) -> tuple[list[str], dict[str, list[str]]]:
    parsed = urlparse(path)
    parts = [unquote(p) for p in parsed.path.split("/") if p != ""]
    return parts, parse_qs(parsed.query)


def make_handler(app: App) -> type[BaseHTTPRequestHandler]:
    config = app.config

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"
        server_version = "AIOStreamsTraktAddon/1.0"

        def log_message(self, format: str, *args: Any) -> None:
            try:
                message = format % args if args else format
            except (TypeError, ValueError):
                message = format
            if config.install_key:
                message = message.replace(config.install_key, "<key>")
            log.debug("%s", message)

        def _send(
            self,
            status: int,
            payload: Any = None,
            content_type: str = "application/json",
            headers: JsonDict | None = None,
        ) -> None:
            if payload is None:
                body = b""
            elif isinstance(payload, (bytes, str)):
                body = payload.encode("utf-8") if isinstance(payload, str) else payload
            else:
                body = json.dumps(payload).encode("utf-8")
            try:
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Content-Type-Options", "nosniff")
                if content_type.startswith("text/html"):
                    self.send_header(
                        "Content-Security-Policy",
                        "default-src 'none'; script-src 'unsafe-inline'; "
                        "style-src 'unsafe-inline'; connect-src 'self'; "
                        "base-uri 'none'; form-action 'none'",
                    )
                for key, value in (headers or {}).items():
                    self.send_header(key, str(value))
                self.end_headers()
                if body:
                    self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                log.debug("client disconnected during response")

        def _read_json(self) -> JsonDict:
            raw_length = self.headers.get("Content-Length") or "0"
            try:
                length = int(raw_length)
            except ValueError:
                raise ValueError("invalid Content-Length") from None
            if length < 0:
                raise ValueError("invalid Content-Length")
            if length > MAX_BODY_BYTES:
                raise ValueError("body too large")
            raw = self.rfile.read(length) if length else b""
            if not raw:
                return {}
            try:
                parsed = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as err:
                raise ValueError(f"invalid json: {err}") from None
            if not isinstance(parsed, dict):
                raise ValueError("json body must be an object")
            return parsed

        def _key_ok(self, segment: str) -> bool:
            return hmac.compare_digest(
                segment.encode("utf-8"), config.install_key.encode("utf-8")
            )

        def _not_found(self) -> None:
            self.close_connection = True
            self._send(404, {"error": "not found"}, headers={"Connection": "close"})

        def do_GET(self) -> None:
            parts, query = _parse_path(self.path)
            if self.path == "/healthz" or parts == ["healthz"]:
                self._send(
                    200,
                    {
                        "ok": True,
                        "trakt_configured": config.trakt_configured,
                        "viewers_connected": app.store.connected_viewer_count(),
                    },
                )
                return
            if not parts or not self._key_ok(parts[0]):
                self._not_found()
                return
            rest = parts[1:]
            if rest == ["manifest.json"]:
                self._send(200, build_manifest())
            elif rest == ["configure"]:
                self._send(200, app.configure_html, "text/html; charset=utf-8")
            elif rest == ["connect", "status"]:
                viewer = (query.get("viewer") or [""])[0]
                if viewer:
                    app.store.record_discovered_viewer(viewer)
                self._send(200, app.connect_status(viewer))
            elif rest == ["viewers"]:
                self._send(200, app.viewers_list())
            elif rest == ["watch_state", "pull.json"]:
                viewer = (query.get("viewer") or [""])[0]
                if viewer:
                    app.store.record_discovered_viewer(viewer)
                if not app.viewer_known(viewer):
                    self._not_found()
                    return
                since_values = query.get("since") or []
                since = since_values[0] if since_values else None
                self._send(200, app.pull.pull_answer(viewer, since))
            else:
                self._not_found()

        def do_POST(self) -> None:
            parts, query = _parse_path(self.path)
            if not parts or not self._key_ok(parts[0]):
                self._not_found()
                return
            rest = parts[1:]
            if rest == ["connect", "start"]:
                try:
                    body = self._read_json()
                except ValueError:
                    self._send(400, {"error": "invalid json"})
                    return
                viewer = str(body.get("viewer") or "")
                result, error = app.begin_connect(viewer)
                if error:
                    self._send(502, {"error": error})
                else:
                    self._send(200, result)
                return
            if (
                len(rest) == 4
                and rest[0] == "watch_state"
                and rest[1] == "push"
                and rest[2] in ("movie", "series")
                and rest[3].endswith(".json")
            ):
                viewer = (query.get("viewer") or [""])[0]
                if viewer:
                    app.store.record_discovered_viewer(viewer)
                self._handle_push(viewer)
                return
            self._not_found()

        def _handle_push(self, viewer: str) -> None:
            try:
                event = self._read_json()
            except ValueError:
                self._send(400, {"error": "invalid json"})
                return
            if not app.viewer_known(viewer):
                self._not_found()
                return
            if not config.trakt_configured or not app.store.viewer_connected(viewer):
                self._send(401, {"error": "viewer is not connected to Trakt"})
                return
            event_id = event.get("id")
            if event_id:
                app.store.record_event(viewer, str(event_id), event)
            else:
                app.store.enqueue_event(viewer, uuid.uuid4().hex, event)
            self._send(204)

    return Handler


def run(config: Config) -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    if not config.install_key:
        raise SystemExit("INSTALL_KEY is required")
    try:
        app = App(config)
    except (OSError, sqlite3.Error) as err:
        raise SystemExit(
            f"cannot open the addon database in DATA_DIR {config.data_dir!r}: {err}"
        ) from None
    app.start_worker()
    server = ThreadingHTTPServer(("0.0.0.0", config.port), make_handler(app))
    # Idle keep-alive connections would otherwise pin handler threads and block exit.
    server.daemon_threads = True
    log.info(
        "Trakt Addon for AIOStreams listening on port %s (trakt_configured=%s)",
        config.port,
        config.trakt_configured,
    )

    def _shutdown(signum: int, _frame: Any) -> None:
        # server.shutdown() here would deadlock: serve_forever runs on this thread.
        log.info("received signal %s, shutting down", signum)
        raise KeyboardInterrupt

    for sig in (signal.SIGTERM, signal.SIGINT):
        with suppress(OSError, ValueError):
            signal.signal(sig, _shutdown)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        app.close()
        server.server_close()
