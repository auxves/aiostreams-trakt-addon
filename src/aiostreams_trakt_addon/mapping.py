"""Pure helpers: id shaping, scalar coercion, time conversion, event targets."""

from __future__ import annotations

import re
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import Any

JsonDict = dict[str, Any]

RETRY_AFTER_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*s?\s*$", re.IGNORECASE)
SCROBBLE_EVENTS = {"start", "pause"}


def trakt_ids(ids: JsonDict | None) -> JsonDict:
    out: JsonDict = {}
    if not ids:
        return out
    imdb = ids.get("imdb")
    if isinstance(imdb, str) and imdb:
        out["imdb"] = imdb
    for key in ("tmdb", "tvdb"):
        value = ids.get(key)
        if value is not None and str(value).isdigit():
            out[key] = int(str(value))
    return out


def usable_ids(ids: JsonDict | None) -> bool:
    return bool(trakt_ids(ids))


def base_id(ids: JsonDict | None) -> str | None:
    if not ids:
        return None
    imdb = ids.get("imdb")
    if isinstance(imdb, str) and imdb:
        return imdb
    tmdb = ids.get("tmdb")
    if tmdb is not None and str(tmdb).isdigit():
        return f"tmdb:{tmdb}"
    tvdb = ids.get("tvdb")
    if tvdb is not None and str(tvdb).isdigit():
        return f"tvdb:{tvdb}"
    return None


def all_id_forms(ids: JsonDict | None) -> list[str]:
    forms: list[str] = []
    if not ids:
        return forms
    imdb = ids.get("imdb")
    if isinstance(imdb, str) and imdb:
        forms.append(imdb)
    tmdb = ids.get("tmdb")
    if tmdb is not None and str(tmdb).isdigit():
        forms.append(f"tmdb:{tmdb}")
    tvdb = ids.get("tvdb")
    if tvdb is not None and str(tvdb).isdigit():
        forms.append(f"tvdb:{tvdb}")
    return forms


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


def is_scrobble_job(event: JsonDict) -> bool:
    name = event.get("event")
    if name in SCROBBLE_EVENTS:
        return True
    return bool(name == "stop" and not event.get("played"))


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
        return float(value)
    if isinstance(value, str):
        try:
            return float(value.strip())
        except ValueError:
            return None
    return None


def event_time(event: JsonDict) -> int | None:
    ts = as_int(event.get("at"))
    if ts is not None and ts > 0:
        return ts
    return None


def media_ids(entry: JsonDict, key: str) -> JsonDict:
    media = entry.get(key)
    if not isinstance(media, dict):
        return {}
    ids = media.get("ids")
    return ids if isinstance(ids, dict) else {}


def single_target(event: JsonDict) -> JsonDict:
    return {
        "videoId": event.get("videoId"),
        "season": as_int(event.get("season")),
        "episode": as_int(event.get("episode")),
    }


def event_targets(event: JsonDict) -> list[JsonDict]:
    scope = event.get("scope") or "movie"
    videos = event.get("videos")
    if scope in ("season", "series") and isinstance(videos, list):
        out: list[JsonDict] = []
        for video in videos:
            if isinstance(video, dict):
                out.append(
                    {
                        "videoId": video.get("videoId"),
                        "season": as_int(video.get("season")),
                        "episode": as_int(video.get("episode")),
                    }
                )
        if out:
            return out
    return [single_target(event)]
