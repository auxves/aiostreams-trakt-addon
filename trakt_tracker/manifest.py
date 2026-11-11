PUSH_EVENTS = [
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


def build_manifest():
    return {
        "id": "community.aiostreams.trakt-tracker",
        "version": "1.0.0",
        "name": "Trakt Tracker",
        "description": "Syncs AIOStreams watch state to Trakt: scrobbles, history, watchlist, drops and ratings.",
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
