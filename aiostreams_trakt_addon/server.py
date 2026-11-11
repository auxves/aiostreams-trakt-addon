import hmac
import json
import logging
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlparse

from .manifest import build_manifest
from .store import Store, now_seconds
from .sync import SyncService
from .trakt import TraktClient, TraktError

log = logging.getLogger("aiostreams_trakt_addon")

CONFIGURE_HTML = """<!DOCTYPE html>
<html lang="en">
<head><meta charset="utf-8"><title>Trakt Addon for AIOStreams - Connect</title></head>
<body>
<h1>Trakt Addon for AIOStreams</h1>
<p>This addon syncs AIOStreams watch state to Trakt. Connect each viewer once:
enter the viewer id AIOStreams shows for the user (leave blank for the configuration
owner), start the connect flow, then approve the code on Trakt.</p>
<label>Viewer id <input id="viewer" type="text" placeholder="(blank = owner)"></label>
<button id="start" type="button">Connect to Trakt</button>
<pre id="out"></pre>
<script>
const out = document.getElementById('out');
let viewer = '';
async function poll() {
  const res = await fetch('connect/status?viewer=' + encodeURIComponent(viewer));
  const data = await res.json();
  if (data.status === 'connected') {
    out.textContent = 'Connected as ' + (data.username || viewer || 'owner') + '.';
    return;
  }
  if (data.status === 'expired') {
    out.textContent = 'The code expired or was denied. Start again.';
    return;
  }
  setTimeout(poll, 3000);
}
document.getElementById('start').addEventListener('click', async () => {
  viewer = document.getElementById('viewer').value.trim();
  const res = await fetch('connect/start', {
    method: 'POST',
    headers: {'Content-Type': 'application/json'},
    body: JSON.stringify({viewer: viewer})
  });
  const data = await res.json();
  if (!res.ok) {
    out.textContent = 'Error: ' + (data.error || res.status);
    return;
  }
  out.textContent = 'Go to ' + data.verification_url + ' and enter code: ' + data.user_code;
  setTimeout(poll, 3000);
});
</script>
</body>
</html>
"""


class App:
    def __init__(self, config):
        self.config = config
        self.store = Store(config.data_dir)
        self.client = TraktClient(config, self.store)
        self.sync = SyncService(config, self.store, self.client)
        self._worker_stop = threading.Event()
        self._worker_thread = None

    def start_worker(self):
        self._worker_thread = threading.Thread(target=self._worker_loop, daemon=True)
        self._worker_thread.start()

    def _worker_loop(self):
        while not self._worker_stop.is_set():
            try:
                self.sync.process_due_jobs()
            except Exception:
                log.exception("worker pass failed")
            self._worker_stop.wait(self.config.worker_poll_seconds)

    def stop_worker(self):
        self._worker_stop.set()

    def begin_connect(self, viewer):
        if not self.config.trakt_configured:
            return None, "Trakt API credentials are not configured on this addon"
        self.store.ensure_viewer(viewer)
        pending = self.store.get_pending_device(viewer)
        if pending and pending["expires_at"] > now_seconds():
            return {
                "user_code": pending["user_code"],
                "verification_url": pending["verification_url"],
                "expires_in": pending["expires_at"] - now_seconds(),
            }, None
        try:
            data = self.client.device_code()
        except TraktError as err:
            return None, f"Trakt rejected the device code request ({err.status})"
        self.store.save_pending_device(
            viewer,
            data["device_code"],
            data["user_code"],
            data["verification_url"],
            now_seconds() + int(data["expires_in"]),
            int(data.get("interval", 5)),
        )
        return {
            "user_code": data["user_code"],
            "verification_url": data["verification_url"],
            "expires_in": int(data["expires_in"]),
        }, None

    def connect_status(self, viewer):
        row = self.store.get_viewer(viewer)
        if row and row["access_token"] and not row["needs_reconnect"]:
            return {"status": "connected", "username": row["username"]}
        pending = self.store.get_pending_device(viewer)
        if pending is None:
            return {"status": "expired"}
        if pending["expires_at"] <= now_seconds():
            self.store.clear_pending_device(viewer)
            return {"status": "expired"}
        if pending["last_poll_at"] + pending["interval_seconds"] > now_seconds():
            return {"status": "pending"}
        self.store.touch_pending_poll(viewer)
        try:
            status, data, _ = self.client.device_token(pending["device_code"])
        except TraktError as err:
            if err.status == 400:
                return {"status": "pending"}
            if err.status == 429:
                return {"status": "pending"}
            self.store.clear_pending_device(viewer)
            return {"status": "expired"}
        self.client.save_device_tokens(viewer, data)
        self.store.clear_pending_device(viewer)
        try:
            me = self.client.call(viewer, "GET", "/users/me")
            slug = ((me.get("ids") or {}).get("slug")) if me else None
            self.store.save_identity(viewer, me.get("username"), slug)
        except Exception:
            log.exception("could not read Trakt identity for viewer %s", viewer)
        return {"status": "connected", "username": (self.store.get_viewer(viewer) or {}).get("username")}


def make_handler(app):
    config = app.config

    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            log.debug(fmt, *args)

        def _send(self, status, payload=None, content_type="application/json"):
            if payload is None:
                body = b""
            elif isinstance(payload, (bytes, str)):
                body = payload.encode("utf-8") if isinstance(payload, str) else payload
            else:
                body = json.dumps(payload).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", content_type)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if body:
                self.wfile.write(body)

        def _read_json(self):
            length = int(self.headers.get("Content-Length") or 0)
            raw = self.rfile.read(length) if length else b""
            if not raw:
                return {}
            return json.loads(raw.decode("utf-8"))

        def _key_ok(self, segment):
            return hmac.compare_digest(segment, config.install_key)

        def do_GET(self):
            parsed = urlparse(self.path)
            parts = [unquote(p) for p in parsed.path.split("/") if p != ""]
            query = parse_qs(parsed.query)
            if parsed.path == "/healthz":
                self._send(200, {
                    "ok": True,
                    "trakt_configured": config.trakt_configured,
                    "viewers_connected": app.store.connected_viewer_count(),
                })
                return
            if not parts or not self._key_ok(parts[0]):
                self._send(404, {"error": "not found"})
                return
            rest = parts[1:]
            if rest == ["manifest.json"]:
                self._send(200, build_manifest())
            elif rest == ["configure"]:
                self._send(200, CONFIGURE_HTML, "text/html; charset=utf-8")
            elif rest == ["connect", "status"]:
                viewer = (query.get("viewer") or [""])[0]
                self._send(200, app.connect_status(viewer))
            elif rest == ["watch_state", "pull.json"]:
                viewer = (query.get("viewer") or [""])[0]
                since = (query.get("since") or [None])[0]
                self._send(200, app.sync.pull_answer(viewer, since))
            else:
                self._send(404, {"error": "not found"})

        def do_POST(self):
            parsed = urlparse(self.path)
            parts = [unquote(p) for p in parsed.path.split("/") if p != ""]
            query = parse_qs(parsed.query)
            if not parts or not self._key_ok(parts[0]):
                self._send(404, {"error": "not found"})
                return
            rest = parts[1:]
            if rest == ["connect", "start"]:
                try:
                    body = self._read_json()
                except (ValueError, UnicodeDecodeError):
                    self._send(400, {"error": "invalid json"})
                    return
                viewer = str(body.get("viewer") or "")
                result, error = app.begin_connect(viewer)
                if error:
                    self._send(502, {"error": error})
                else:
                    self._send(200, result)
                return
            if len(rest) == 4 and rest[0] == "watch_state" and rest[1] == "push" and rest[3].endswith(".json"):
                viewer = (query.get("viewer") or [""])[0]
                self._handle_push(viewer)
                return
            self._send(404, {"error": "not found"})

        def _handle_push(self, viewer):
            try:
                event = self._read_json()
            except (ValueError, UnicodeDecodeError):
                self._send(400, {"error": "invalid json"})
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


def run(config):
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")
    if not config.install_key:
        raise SystemExit("INSTALL_KEY is required")
    app = App(config)
    app.start_worker()
    server = ThreadingHTTPServer(("0.0.0.0", config.port), make_handler(app))
    log.info("trakt tracker listening on port %s (trakt_configured=%s)", config.port, config.trakt_configured)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        app.stop_worker()
        server.server_close()
