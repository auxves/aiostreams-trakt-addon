"""Parsing helpers: the Ids value type, scalar coercion, time conversion."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

JsonDict = dict[str, Any]

RETRY_AFTER_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*s?\s*$", re.IGNORECASE)
SCROBBLE_EVENTS = {"start", "pause"}


def _external_id(value: Any) -> int | None:
    if value is not None and str(value).isdigit():
        return int(str(value))
    return None


@dataclass(frozen=True)
class Ids:
    """One title's identity across id spaces, normalized once at the boundary."""

    imdb: str | None = None
    tmdb: int | None = None
    tvdb: int | None = None

    @classmethod
    def from_raw(cls, raw: Any) -> Ids:
        if not isinstance(raw, dict):
            return cls()
        imdb = raw.get("imdb")
        return cls(
            imdb=imdb if isinstance(imdb, str) and imdb else None,
            tmdb=_external_id(raw.get("tmdb")),
            tvdb=_external_id(raw.get("tvdb")),
        )

    @property
    def trakt(self) -> JsonDict:
        out: JsonDict = {}
        if self.imdb:
            out["imdb"] = self.imdb
        if self.tmdb is not None:
            out["tmdb"] = self.tmdb
        if self.tvdb is not None:
            out["tvdb"] = self.tvdb
        return out

    @property
    def base(self) -> str | None:
        if self.imdb:
            return self.imdb
        if self.tmdb is not None:
            return f"tmdb:{self.tmdb}"
        if self.tvdb is not None:
            return f"tvdb:{self.tvdb}"
        return None

    @property
    def forms(self) -> list[str]:
        out: list[str] = []
        if self.imdb:
            out.append(self.imdb)
        if self.tmdb is not None:
            out.append(f"tmdb:{self.tmdb}")
        if self.tvdb is not None:
            out.append(f"tvdb:{self.tvdb}")
        return out

    @property
    def usable(self) -> bool:
        return self.base is not None


def unix_to_iso(ts: int) -> str:
    return datetime.fromtimestamp(int(ts), tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def iso_to_unix(value: Any) -> int | None:
    if not value or not isinstance(value, str):
        return None
    text = value.strip().replace("Z", "+00:00")
    try:
        return int(datetime.fromisoformat(text).timestamp())
    except ValueError:
        return None


def parse_retry_after(value: Any) -> int | None:
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return max(0, int(value))
    if isinstance(value, str):
        match = RETRY_AFTER_RE.match(value)
        if match:
            try:
                return max(0, int(float(match.group(1))))
            except ValueError:
                return None
        try:
            when = parsedate_to_datetime(value)
        except (TypeError, ValueError):
            return None
        if when is None:
            return None
        if when.tzinfo is None:
            when = when.replace(tzinfo=UTC)
        return max(0, int(when.timestamp() - datetime.now(UTC).timestamp()))
    return None


def as_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, str) and value.strip().lstrip("-").isdigit():
        try:
            return int(value.strip())
        except ValueError:
            return None
    return None


def as_float(value: Any) -> float | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        number = float(value)
    elif isinstance(value, str):
        try:
            number = float(value.strip())
        except ValueError:
            return None
    else:
        return None
    return number if math.isfinite(number) else None
