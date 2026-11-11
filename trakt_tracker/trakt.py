import json
import threading
import time
import urllib.error
import urllib.request


class TraktError(Exception):
    def __init__(self, status, message, retry_after=None):
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after


class NeedsReconnect(Exception):
    pass


class TraktClient:
    def __init__(self, config, store):
        self._config = config
        self._store = store
        self._refresh_locks = {}
        self._refresh_locks_guard = threading.Lock()

    def _raw(self, method, path, body=None, access_token=None):
        url = self._config.trakt_api_base + path
        data = None
        headers = {
            "Content-Type": "application/json",
            "trakt-api-version": "2",
            "trakt-api-key": self._config.trakt_client_id,
            "User-Agent": "aiostreams-trakt-tracker/1.0.0",
        }
        if access_token:
            headers["Authorization"] = f"Bearer {access_token}"
        if body is not None:
            data = json.dumps(body).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                raw = resp.read()
                return resp.status, (json.loads(raw) if raw else None), resp.headers
        except urllib.error.HTTPError as err:
            raw = err.read()
            try:
                parsed = json.loads(raw) if raw else None
            except ValueError:
                parsed = None
            retry_after = err.headers.get("Retry-After") if err.headers else None
            raise TraktError(err.code, f"Trakt {method} {path} -> {err.code}: {parsed}", retry_after=retry_after)
        except urllib.error.URLError as err:
            raise TraktError(0, f"Trakt {method} {path} network error: {err.reason}")

    def device_code(self):
        status, data, _ = self._raw(
            "POST", "/oauth/device/code", {"client_id": self._config.trakt_client_id}
        )
        return data

    def device_token(self, device_code):
        return self._raw(
            "POST",
            "/oauth/device/token",
            {
                "code": device_code,
                "client_id": self._config.trakt_client_id,
                "client_secret": self._config.trakt_client_secret,
            },
        )

    def _refresh_lock(self, viewer):
        with self._refresh_locks_guard:
            lock = self._refresh_locks.get(viewer)
            if lock is None:
                lock = threading.Lock()
                self._refresh_locks[viewer] = lock
            return lock

    def refresh(self, viewer):
        with self._refresh_lock(viewer):
            row = self._store.get_viewer(viewer)
            if row is None or not row["refresh_token"]:
                self._store.mark_needs_reconnect(viewer)
                raise NeedsReconnect(f"viewer {viewer!r} has no refresh token")
            try:
                status, data, _ = self._raw(
                    "POST",
                    "/oauth/token",
                    {
                        "refresh_token": row["refresh_token"],
                        "client_id": self._config.trakt_client_id,
                        "client_secret": self._config.trakt_client_secret,
                        "grant_type": "refresh_token",
                    },
                )
            except TraktError:
                self._store.mark_needs_reconnect(viewer)
                raise NeedsReconnect(f"viewer {viewer!r} token refresh failed")
            created = data.get("created_at") or int(time.time())
            self._store.save_tokens(
                viewer,
                data["access_token"],
                data["refresh_token"],
                created + int(data["expires_in"]),
            )
            return data["access_token"]

    def save_device_tokens(self, viewer, data):
        created = data.get("created_at") or int(time.time())
        self._store.save_tokens(
            viewer,
            data["access_token"],
            data["refresh_token"],
            created + int(data["expires_in"]),
        )

    def call(self, viewer, method, path, body=None):
        row = self._store.get_viewer(viewer)
        if row is None or not row["access_token"]:
            raise NeedsReconnect(f"viewer {viewer!r} is not connected")
        token = row["access_token"]
        if row["expires_at"] <= int(time.time()) + 60:
            token = self.refresh(viewer)
        try:
            status, data, _ = self._raw(method, path, body, access_token=token)
            return data
        except TraktError as err:
            if err.status != 401:
                raise
        token = self.refresh(viewer)
        status, data, _ = self._raw(method, path, body, access_token=token)
        return data
