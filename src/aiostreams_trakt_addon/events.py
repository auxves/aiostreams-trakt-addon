"""Typed watch-state events, parsed once from the raw push payload."""

from __future__ import annotations

from dataclasses import dataclass

from .mapping import SCROBBLE_EVENTS, Ids, JsonDict, as_float, as_int


@dataclass(frozen=True)
class Target:
    video_id: str | None
    season: int | None
    episode: int | None

    @classmethod
    def from_raw(cls, raw: JsonDict) -> Target:
        video_id = raw.get("videoId")
        return cls(
            video_id=video_id if isinstance(video_id, str) else None,
            season=as_int(raw.get("season")),
            episode=as_int(raw.get("episode")),
        )


@dataclass(frozen=True)
class Event:
    name: str | None
    scope: str
    ids: Ids
    season: int | None
    episode: int | None
    at: int | None
    rating: float | None
    position_ms: float | None
    duration_ms: float | None
    played: bool
    target: Target
    targets: tuple[Target, ...]

    @classmethod
    def from_payload(cls, payload: JsonDict) -> Event:
        name = payload.get("event")
        at = as_int(payload.get("at"))
        target = Target.from_raw(payload)
        return cls(
            name=name if isinstance(name, str) else None,
            scope=str(payload.get("scope") or "movie"),
            ids=Ids.from_raw(payload.get("ids")),
            season=target.season,
            episode=target.episode,
            at=at if at is not None and at > 0 else None,
            rating=as_float(payload.get("rating")),
            position_ms=as_float(payload.get("positionMs")),
            duration_ms=as_float(payload.get("durationMs")),
            played=bool(payload.get("played")),
            target=target,
            targets=_resolve_targets(payload, target),
        )


def _resolve_targets(payload: JsonDict, single: Target) -> tuple[Target, ...]:
    scope = payload.get("scope") or "movie"
    videos = payload.get("videos")
    if scope in ("season", "series") and isinstance(videos, list):
        targets = tuple(Target.from_raw(video) for video in videos if isinstance(video, dict))
        if targets:
            return targets
    return (single,)


def is_scrobble(payload: JsonDict) -> bool:
    name = payload.get("event")
    if name in SCROBBLE_EVENTS:
        return True
    return bool(name == "stop" and not payload.get("played"))
