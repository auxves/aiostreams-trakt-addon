from typing import Any

from . import __version__

PUSH_EVENTS: list[str] = [
    "start",
    "pause",
    "stop",
    "played",
    "unplayed",
    "watchlisted",
    "unwatchlisted",
    "dropped",
    "undropped",
    "rated",
    "unrated",
]


def build_manifest() -> dict[str, Any]:
    return {
        "id": "community.aiostreams-trakt-addon",
        "version": __version__,
        "name": "Trakt Addon for AIOStreams",
        "description": (
            "Syncs AIOStreams watch state to Trakt: scrobbles, history, watchlist, drops, ratings."
        ),
        "types": ["movie", "series"],
        "resources": [
            {
                "name": "watch_state",
                "types": ["movie", "series"],
                "idPrefixes": ["tt", "tmdb:", "tvdb:"],
            }
        ],
        "watchState": {
            "version": 2,
            "viewers": True,
            "push": {"events": list(PUSH_EVENTS), "bulk": True},
            "pull": {
                "items": True,
                "watched": True,
                "watchlist": True,
                "ratings": True,
                "ttlSeconds": 300,
            },
        },
        "behaviorHints": {"configurable": True},
    }
