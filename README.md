# Trakt Addon for AIOStreams

A [Trakt](https://trakt.tv) addon for [AIOStreams](https://github.com/Viren070/AIOStreams). It scrobbles what you play and syncs watched history, watchlist and ratings in both directions, so AIOStreams and Trakt agree on what you've seen.

> [!NOTE]
> AIOStreams Trakt Addon uses Trakt but is not endorsed or certified by Trakt

## What syncs

- Playback (start, pause, stop and position), with resume points coming back from Trakt
- Watched history, including whole seasons and shows
- Favourites, which map to your Trakt watchlist
- Ratings for movies, shows, seasons and episodes
- Shows you've marked as dropped

Titles identified only by anime databases (Kitsu, MyAnimeList, AniList) are skipped, because Trakt doesn't recognise those IDs. Everything else still syncs.

Unmarking a title as watched only removes plays that this addon recorded. If Trakt can't be read, the addon reports no changes. If your Trakt connection expires, AIOStreams holds your events and delivers them after you reconnect.

## Requirements

- AIOStreams with watch state enabled (the default)
- A Trakt account
- Docker, or Python 3.11+ with [uv](https://docs.astral.sh/uv/)

## Installation

### 1. Create a Trakt API app

Go to [developer.trakt.tv/apps](https://developer.trakt.tv/apps) and create an app. When the form asks for a Redirect URI, enter `urn:ietf:wg:oauth:2.0:oob`.

Copy the client ID, and the client secret if Trakt issued one.

### 2. Start the addon

First you need to generate an install key. It alone authenticates requests to the addon, so treat it like a password. To generate one:

```
openssl rand -hex 32
```

**With Docker:** in `docker-compose.yml`, replace the `INSTALL_KEY` and `TRAKT_CLIENT_ID` placeholders. If you have a client secret, set `TRAKT_CLIENT_SECRET` too. Then run:

```
docker compose up -d
```

**Without Docker:**

```
export INSTALL_KEY="your-install-key"
export TRAKT_CLIENT_ID="your-client-id"
uv sync --no-dev
uv run aiostreams-trakt-addon
```

### 3. Add it to AIOStreams

Use this manifest URL:

```
http://your-host:8787/<INSTALL_KEY>/manifest.json
```

The addon serves plain HTTP. If AIOStreams reaches it over a network, put it behind an HTTPS reverse proxy and use the proxy's address instead.

### 4. Connect Trakt

A _viewer_ corresponds to a user in your AIOStreams configuration. Each viewer connects their own Trakt account.

1. Open `http://your-host:8787/<INSTALL_KEY>/configure` (or the same path on your proxy).
2. Pick a viewer. Viewers appear once AIOStreams has sent an event for them, so if the list is empty, play something first. You can also enter a viewer ID by hand.
3. Start the connect flow, then enter the code on Trakt and approve. Codes expire after 10 minutes.

## Configuration

| Variable              | Required | Default                | Description                             |
| --------------------- | -------- | ---------------------- | --------------------------------------- |
| `INSTALL_KEY`         | Yes      |                        | Secret included in every addon URL      |
| `TRAKT_CLIENT_ID`     | Yes      |                        | Client ID of your Trakt API app         |
| `TRAKT_CLIENT_SECRET` | No       |                        | Client secret, if Trakt issued one      |
| `TRAKT_API_BASE`      | No       | `https://api.trakt.tv` | Override for the Trakt API URL          |
| `DATA_DIR`            | No       | `./data`               | Data directory. Use persistent storage. |
| `PORT`                | No       | `8787`                 | Listen port                             |

## Troubleshooting

**Nothing syncs.** Check the health endpoint:

```
curl http://your-host:8787/healthz
```

`trakt_configured` should be `true` and `viewers_connected` at least `1`. With Docker, `docker compose logs -f` shows the logs.

**A viewer needs to reconnect.** Trakt tokens can expire or be revoked. Open the configure page and connect again. Temporary outages and rate limits don't require this, as the addon retries on its own.

**The device code expired.** Start the connect flow again.

## Development

```
uv sync
uv run pytest
uv run ruff check .
uv run mypy src
```

Tests run without network access or a Trakt account.
