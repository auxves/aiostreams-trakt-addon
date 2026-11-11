"""Typed Trakt API client with token refresh."""

from __future__ import annotations

import logging
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any

import httpx

from . import __version__
from .config import Config
from .store import Store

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

    def __init__(self, config: Config, store: Store) -> None:
        self._config = config
        self._store = store
        self._refresh_locks: dict[str, threading.Lock] = {}
        self._refresh_locks_guard = threading.Lock()
        self._http = httpx.Client(
            base_url=config.trakt_api_base,
            timeout=REQUEST_TIMEOUT_SECONDS,
            trust_env=False,
            headers={
                "Content-Type": "application/json",
                "Accept": "application/json",
                "trakt-api-version": "2",
                "trakt-api-key": config.trakt_client_id,
                "User-Agent": f"aiostreams-trakt-addon/{__version__}",
            },
        )

    def close(self) -> None:
        self._http.close()

    def _raw(
        self,
        method: str,
        path: str,
        body: JsonDict | None = None,
        access_token: str | None = None,
    ) -> tuple[int, Any, httpx.Headers]:
        headers = {"Authorization": f"Bearer {access_token}"} if access_token else None
        try:
            resp = self._http.request(method, path, json=body, headers=headers)
        except httpx.TransportError as err:
            raise TraktError(0, f"Trakt {method} {path} network error: {err}") from None
        if resp.status_code >= 400:
            parsed_error: Any = None
            if resp.content:
                try:
                    parsed_error = resp.json()
                except ValueError:
                    parsed_error = None
            retry_after = resp.headers.get("Retry-After")
            log.warning(
                "Trakt %s %s -> %s (retry_after=%s)", method, path, resp.status_code, retry_after
            )
            raise TraktError(
                resp.status_code,
                f"Trakt {method} {path} -> {resp.status_code}: {parsed_error}",
                retry_after=retry_after,
            ) from None
        parsed: Any = None
        if resp.content:
            try:
                parsed = resp.json()
            except ValueError:
                raise TraktError(
                    resp.status_code, f"Trakt {method} {path} returned non-JSON body"
                ) from None
        return resp.status_code, parsed, resp.headers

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

    def device_token(self, device_code: str) -> tuple[int, Any, httpx.Headers]:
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
            if row is None or not row.refresh_token:
                self._store.mark_needs_reconnect(viewer)
                raise NeedsReconnect(f"viewer {viewer!r} has no refresh token")
            fresh = row.expires_at > int(time.time()) + REFRESH_SKEW_SECONDS
            if not force and row.access_token and fresh:
                return row.access_token
            try:
                _status, data, _headers = self._raw(
                    "POST",
                    "/oauth/token",
                    {
                        "refresh_token": row.refresh_token,
                        "grant_type": "refresh_token",
                        **self._client_auth(),
                    },
                )
            except TraktError as err:
                # Only a rejected grant needs a reconnect; 429 and 5xx stay transient.
                if self._is_invalid_grant(err):
                    self._store.mark_needs_reconnect(viewer)
                    raise NeedsReconnect(f"viewer {viewer!r} token refresh failed") from err
                raise
            if not isinstance(data, dict):
                raise TraktError(0, "Trakt token refresh returned non-JSON body")
            return self._persist_tokens(viewer, data)

    def _persist_tokens(self, viewer: str, data: JsonDict) -> str:
        try:
            access_token: str = data["access_token"]
            refresh_token: str = data["refresh_token"]
            expires_in = int(data["expires_in"])
        except (KeyError, TypeError, ValueError):
            raise TraktError(0, "Trakt token response missing fields") from None
        created = data.get("created_at") or int(time.time())
        try:
            created_at = int(created)
        except (TypeError, ValueError):
            created_at = int(time.time())
        self._store.save_tokens(viewer, access_token, refresh_token, created_at + expires_in)
        return access_token

    def save_device_tokens(self, viewer: str, data: JsonDict) -> None:
        self._persist_tokens(viewer, data)

    def call(self, viewer: str, method: str, path: str, body: JsonDict | None = None) -> Any:
        data, _headers = self.call_full(viewer, method, path, body)
        return data

    def call_full(
        self, viewer: str, method: str, path: str, body: JsonDict | None = None
    ) -> tuple[Any, httpx.Headers]:
        row = self._store.get_viewer(viewer)
        if row is None or not row.access_token:
            raise NeedsReconnect(f"viewer {viewer!r} is not connected")
        token: str = row.access_token
        if row.expires_at <= int(time.time()) + REFRESH_SKEW_SECONDS:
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
        sep = "&" if "?" in path else "?"

        def fetch(page: int) -> tuple[Any, Any]:
            return self.call_full(viewer, "GET", f"{path}{sep}limit=250&page={page}")

        data, headers = fetch(1)
        items: list[Any] = []
        if isinstance(data, list):
            items.extend(data)
        page_count = 1
        if headers is not None:
            try:
                page_count = int(headers.get("X-Pagination-Page-Count") or 1)
            except (TypeError, ValueError):
                page_count = 1
        if page_count <= 1:
            return items
        with ThreadPoolExecutor(max_workers=8) as pool:
            futures = [pool.submit(fetch, page) for page in range(2, page_count + 1)]
            for future in futures:
                page_data, _page_headers = future.result()
                if isinstance(page_data, list):
                    items.extend(page_data)
        return items
