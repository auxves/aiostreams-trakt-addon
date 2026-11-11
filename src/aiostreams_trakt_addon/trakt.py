"""Typed Trakt API client with token refresh."""

from __future__ import annotations

import json
import logging
import threading
import time
import urllib.error
import urllib.request
from typing import Any

from . import __version__
from .config import Config

log = logging.getLogger("aiostreams_trakt_addon")

REQUEST_TIMEOUT_SECONDS = 20
REFRESH_SKEW_SECONDS = 60

JsonDict = dict[str, Any]


class TraktError(Exception):
    """Raised for Trakt API failures (HTTP errors and network errors)."""

    def __init__(
        self,
        status: int,
        message: str,
        retry_after: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status = status
        self.retry_after = retry_after


class NeedsReconnect(Exception):
    """Raised when the viewer must reconnect (tokens missing or revoked)."""


class TraktClient:
    """Thin wrapper around the Trakt HTTP API with refresh handling."""

    def __init__(self, config: Config, store: Any) -> None:
        self._config = config
        self._store = store
        self._refresh_locks: dict[str, threading.Lock] = {}
        self._refresh_locks_guard = threading.Lock()

    def _raw(
        self,
        method: str,
        path: str,
        body: JsonDict | None = None,
        access_token: str | None = None,
    ) -> tuple[int, Any, Any]:
        url = self._config.trakt_api_base + path
        data: bytes | None = None
        headers = {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "trakt-api-version": "2",
            "trakt-api-key": self._config.trakt_client_id,
            "User-Agent": f"aiostreams-trakt-addon/{__version__}",
        }
        if access_token:
            headers["Authorization"] = f"Bearer {access_token}"
        if body is not None:
            data = json.dumps(body).encode("utf-8")
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=REQUEST_TIMEOUT_SECONDS) as resp:
                raw = resp.read()
                parsed: Any = None
                if raw:
                    try:
                        parsed = json.loads(raw)
                    except json.JSONDecodeError:
                        raise TraktError(
                            resp.status, f"Trakt {method} {path} returned non-JSON body"
                        ) from None
                return resp.status, parsed, resp.headers
        except urllib.error.HTTPError as err:
            raw = err.read()
            parsed_error: Any = None
            if raw:
                try:
                    parsed_error = json.loads(raw)
                except ValueError:
                    parsed_error = None
            retry_after = err.headers.get("Retry-After") if err.headers else None
            log.warning("Trakt %s %s -> %s (retry_after=%s)", method, path, err.code, retry_after)
            raise TraktError(
                err.code,
                f"Trakt {method} {path} -> {err.code}: {parsed_error}",
                retry_after=retry_after,
            ) from None
        except urllib.error.URLError as err:
            raise TraktError(0, f"Trakt {method} {path} network error: {err.reason}") from None

    def _client_auth(self) -> JsonDict:
        auth: JsonDict = {"client_id": self._config.trakt_client_id}
        if self._config.trakt_client_secret:
            auth["client_secret"] = self._config.trakt_client_secret
        return auth

    def device_code(self) -> JsonDict:
        _status, data, _headers = self._raw(
            "POST", "/oauth/device/code", {"client_id": self._config.trakt_client_id}
        )
        if not isinstance(data, dict):
            raise TraktError(0, "Trakt device code response was not JSON")
        return data

    def device_token(self, device_code: str) -> tuple[int, Any, Any]:
        return self._raw(
            "POST",
            "/oauth/device/token",
            {"code": device_code, **self._client_auth()},
        )

    def _refresh_lock(self, viewer: str) -> threading.Lock:
        with self._refresh_locks_guard:
            lock = self._refresh_locks.get(viewer)
            if lock is None:
                lock = threading.Lock()
                self._refresh_locks[viewer] = lock
            return lock

    def _is_invalid_grant(self, err: TraktError) -> bool:
        return err.status in (400, 401)

    def refresh(self, viewer: str, force: bool = False) -> str:
        with self._refresh_lock(viewer):
            row = self._store.get_viewer(viewer)
            if row is None or not row["refresh_token"]:
                self._store.mark_needs_reconnect(viewer)
                raise NeedsReconnect(f"viewer {viewer!r} has no refresh token")
            if not force and row["access_token"]:
                try:
                    expires_at = int(row["expires_at"])
                except (TypeError, ValueError):
                    expires_at = 0
                if expires_at > int(time.time()) + REFRESH_SKEW_SECONDS:
                    return str(row["access_token"])
            try:
                _status, data, _headers = self._raw(
                    "POST",
                    "/oauth/token",
                    {
                        "refresh_token": row["refresh_token"],
                        "grant_type": "refresh_token",
                        **self._client_auth(),
                    },
                )
            except TraktError as err:
                # Only revoked/expired grants require a manual reconnect.
                # Rate limits and server errors are transient: let the caller
                # back off and retry instead of bricking the viewer.
                if self._is_invalid_grant(err):
                    self._store.mark_needs_reconnect(viewer)
                    raise NeedsReconnect(f"viewer {viewer!r} token refresh failed") from err
                raise
            if not isinstance(data, dict):
                raise TraktError(0, "Trakt token refresh returned non-JSON body")
            try:
                access_token: str = data["access_token"]
                refresh_token: str = data["refresh_token"]
                expires_in = int(data["expires_in"])
            except (KeyError, TypeError, ValueError):
                raise TraktError(0, "Trakt token refresh response missing fields") from None
            created = data.get("created_at") or int(time.time())
            try:
                created_at = int(created)
            except (TypeError, ValueError):
                created_at = int(time.time())
            self._store.save_tokens(
                viewer,
                access_token,
                refresh_token,
                created_at + expires_in,
            )
            return access_token

    def save_device_tokens(self, viewer: str, data: JsonDict) -> None:
        try:
            access_token: str = data["access_token"]
            refresh_token: str = data["refresh_token"]
            expires_in = int(data["expires_in"])
        except (KeyError, TypeError, ValueError):
            raise TraktError(0, "Trakt device token response missing fields") from None
        created = data.get("created_at") or int(time.time())
        try:
            created_at = int(created)
        except (TypeError, ValueError):
            created_at = int(time.time())
        self._store.save_tokens(
            viewer,
            access_token,
            refresh_token,
            created_at + expires_in,
        )

    def call(self, viewer: str, method: str, path: str, body: JsonDict | None = None) -> Any:
        data, _headers = self.call_full(viewer, method, path, body)
        return data

    def call_full(
        self, viewer: str, method: str, path: str, body: JsonDict | None = None
    ) -> tuple[Any, Any]:
        row = self._store.get_viewer(viewer)
        if row is None or not row["access_token"]:
            raise NeedsReconnect(f"viewer {viewer!r} is not connected")
        token: str = row["access_token"]
        try:
            expires_at = int(row["expires_at"])
        except (TypeError, ValueError):
            expires_at = 0
        if expires_at <= int(time.time()) + REFRESH_SKEW_SECONDS:
            token = self.refresh(viewer)
        try:
            _status, data, headers = self._raw(method, path, body, access_token=token)
            return data, headers
        except TraktError as err:
            if err.status != 401:
                raise
        token = self.refresh(viewer, force=True)
        _status, data, headers = self._raw(method, path, body, access_token=token)
        return data, headers

    def identity(self, viewer: str) -> tuple[str | None, str | None]:
        data = self.call(viewer, "GET", "/users/settings")
        if not isinstance(data, dict):
            return None, None
        user = data.get("user")
        if not isinstance(user, dict):
            return None, None
        username = user.get("username")
        ids = user.get("ids")
        slug = ids.get("slug") if isinstance(ids, dict) else None
        return (
            username if isinstance(username, str) else None,
            slug if isinstance(slug, str) else None,
        )

    def get_all(self, viewer: str, path: str) -> list[Any]:
        items: list[Any] = []
        page = 1
        while True:
            sep = "&" if "?" in path else "?"
            data, headers = self.call_full(viewer, "GET", f"{path}{sep}limit=250&page={page}")
            if isinstance(data, list):
                items.extend(data)
            page_count = 1
            if headers is not None:
                try:
                    page_count = int(headers.get("X-Pagination-Page-Count") or 1)
                except (TypeError, ValueError):
                    page_count = 1
            if page >= page_count:
                return items
            page += 1
