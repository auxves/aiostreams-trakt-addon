"""Typed configuration loaded from environment variables."""

from __future__ import annotations

import os
from collections.abc import Mapping


class ConfigError(ValueError):
    """Raised when an environment variable fails validation."""


def _parse_port(raw: str) -> int:
    try:
        port = int(raw)
    except ValueError:
        raise ConfigError(f"PORT must be an integer, got {raw!r}") from None
    if not 1 <= port <= 65535:
        raise ConfigError(f"PORT must be between 1 and 65535, got {port}")
    return port


def _parse_poll_seconds(raw: str) -> float:
    try:
        seconds = float(raw)
    except ValueError:
        raise ConfigError(f"WORKER_POLL_SECONDS must be a number, got {raw!r}") from None
    if seconds < 0:
        raise ConfigError(f"WORKER_POLL_SECONDS must be >= 0, got {seconds}")
    return seconds


class Config:
    """Runtime configuration for the addon."""

    def __init__(self, environ: Mapping[str, str] | None = None) -> None:
        env: Mapping[str, str] = os.environ if environ is None else environ
        self.install_key: str = env.get("INSTALL_KEY", "")
        self.trakt_client_id: str = env.get("TRAKT_CLIENT_ID", "")
        self.trakt_client_secret: str = env.get("TRAKT_CLIENT_SECRET", "")
        self.trakt_api_base: str = env.get("TRAKT_API_BASE", "https://api.trakt.tv").rstrip("/")
        self.data_dir: str = env.get("DATA_DIR", "./data")
        self.port: int = _parse_port(env.get("PORT", "8787"))
        self.worker_poll_seconds: float = _parse_poll_seconds(env.get("WORKER_POLL_SECONDS", "0.5"))

    @property
    def trakt_configured(self) -> bool:
        return bool(self.trakt_client_id)
