"""Typed configuration loaded from environment variables."""

from __future__ import annotations

import math
import os
from collections.abc import Mapping
from dataclasses import dataclass

DEFAULT_TRAKT_CLIENT_ID = "cZjxEWKOw-Tr9Us5AAj-e7AkJN8uysJ2ktBne0sVnb8"
PLACEHOLDER_INSTALL_KEY = "replace-with-a-long-random-string"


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
    if not math.isfinite(seconds) or not 0.05 <= seconds <= 60:
        raise ConfigError(
            f"WORKER_POLL_SECONDS must be between 0.05 and 60, got {seconds}"
        )
    return seconds


@dataclass(frozen=True)
class Config:
    """Runtime configuration for the addon."""

    install_key: str = ""
    trakt_client_id: str = ""
    trakt_client_secret: str = ""
    trakt_api_base: str = "https://api.trakt.tv"
    data_dir: str = "./data"
    port: int = 8787
    worker_poll_seconds: float = 0.5

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> Config:
        env: Mapping[str, str] = os.environ if environ is None else environ
        if env.get("INSTALL_KEY", "") == PLACEHOLDER_INSTALL_KEY:
            raise ConfigError(
                "INSTALL_KEY is still the docker-compose placeholder; "
                "set it to a long random string"
            )
        return cls(
            install_key=env.get("INSTALL_KEY", ""),
            trakt_client_id=env.get("TRAKT_CLIENT_ID") or DEFAULT_TRAKT_CLIENT_ID,
            trakt_client_secret=env.get("TRAKT_CLIENT_SECRET", ""),
            trakt_api_base=env.get("TRAKT_API_BASE", "https://api.trakt.tv").rstrip("/"),
            data_dir=env.get("DATA_DIR", "./data"),
            port=_parse_port(env.get("PORT", "8787")),
            worker_poll_seconds=_parse_poll_seconds(env.get("WORKER_POLL_SECONDS", "0.5")),
        )

