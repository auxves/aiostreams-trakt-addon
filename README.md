# Trakt Addon for AIOStreams

Keeps AIOStreams and Trakt in sync. Plays scrobble as you watch, finished titles enter your watched history, favourites become your Trakt watchlist, and ratings carry over. Trakt sends your history, resume points, watchlist, and ratings back, so AIOStreams and Jellyfin agree on what you have seen.

## What syncs

- Playback: start, pause, and stop, with position.
- Watched history, including marking a whole season or show watched.
- Favourites, to and from your Trakt watchlist.
- Ratings on movies, shows, seasons, and episodes.
- Dropped shows.

Trakt does not know titles identified only by anime databases (Kitsu, MyAnimeList, AniList), so the addon skips them and keeps syncing the rest.

Unmarking a title as watched removes only the plays this addon recorded. A Trakt outage cannot erase synced state. If Trakt cannot be read, the addon reports nothing new. If your Trakt connection lapses, AIOStreams holds your events and delivers them once you reconnect.

## Requirements

- AIOStreams with watch state enabled (on by default).
- A Trakt account and your own Trakt API app. Create one at trakt.tv under Settings → Your API Apps and keep the client id. The addon works with or without a client secret. Sign-in uses a device code; the form asks for a Redirect URI, enter `urn:ietf:wg:oauth:2.0:oob`.
- Docker, or Python 3.11+.

## Install

Clone this repository first. The addon serves plain HTTP on its port. If AIOStreams reaches it over a network, put it behind your usual HTTPS reverse proxy and use that address in the URLs below.

1. Edit `docker-compose.yml`: replace the `INSTALL_KEY` and `TRAKT_CLIENT_ID` placeholder values with your own. Then start the addon:

   ```
   docker compose up -d
   ```

   Without Docker, set the environment variables below, then run:

   ```
   uv sync --no-dev
   uv run aiostreams-trakt-addon
   ```

2. Add the addon to AIOStreams with this manifest URL:

   ```
   https://your-host/<INSTALL_KEY>/manifest.json
   ```

3. Connect Trakt for each viewer at:

   ```
   https://your-host/<INSTALL_KEY>/configure
   ```

   Pick a viewer and start the connect flow. The page shows a code; enter it on Trakt and approve. A viewer appears in the list after AIOStreams sends any event for them, or type the id by hand. Repeat for each viewer; each person connects their own Trakt account.

## Environment

| Variable              | Required | Default                | Meaning                                                            |
| --------------------- | -------- | ---------------------- | ------------------------------------------------------------------ |
| `INSTALL_KEY`         | yes      |                        | Secret word in every addon URL. Use a long random string.          |
| `TRAKT_CLIENT_ID`     | yes      |                        | Your Trakt API app's client id.                                    |
| `TRAKT_CLIENT_SECRET` | no       |                        | Your Trakt API app's client secret, if Trakt issued one.           |
| `TRAKT_API_BASE`      | no       | `https://api.trakt.tv` | Trakt API base URL override.                                       |
| `DATA_DIR`            | no       | `./data`               | Where the addon keeps its data. Point it at a persistent volume.   |
| `PORT`                | no       | `8787`                 | Listen port.                                                       |
| `WORKER_POLL_SECONDS` | no       | `0.5`                  | Seconds between background worker passes, capped at 0.5.           |

## Backup

All state lives in one file, `$DATA_DIR/tracker.sqlite3`. Stop the addon, copy the file, start it again. The file holds each viewer's Trakt tokens, so keep the copy private.

## Troubleshooting

- **Needs a reconnect:** open the configure page and connect again. Trakt tokens get revoked or expire. Transient outages and rate limits do not trigger this; the addon backs off and retries.
- **Nothing syncs:** check `GET /healthz`. `trakt_configured` must be true and `viewers_connected` at least 1.
- **Code expired:** device codes last 10 minutes. Start the flow again.

## Development

Managed with [uv](https://docs.astral.sh/uv/). Python 3.11+.

```
uv sync
uv run pytest
uv run ruff check .
uv run mypy src
```

The suite needs no network and no Trakt account.
