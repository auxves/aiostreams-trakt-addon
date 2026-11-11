# Trakt Addon for AIOStreams

A tracker addon that keeps AIOStreams and Trakt in sync, in both
directions.

Watch something through AIOStreams and it lands on Trakt: plays are
scrobbled as you watch, finished titles enter your watched history,
favourites become your Trakt watchlist, and your ratings carry over.
Trakt flows back the other way too: your watched history, in-progress
titles with their resume points, watchlist, and ratings appear in
AIOStreams and its Jellyfin clients, so every screen agrees on what
you have seen and where you left off.

## What syncs

**AIOStreams to Trakt**

- Playback, as it happens: start, pause, and stop, with your position.
- Watched history, when you finish a movie or episode, or mark it
  watched. Marking a whole season or show watched works too.
- Favourites, to and from your Trakt watchlist.
- Ratings, on movies, shows, seasons, and episodes.
- Dropped shows, which Trakt hides from your progress.

**Trakt to AIOStreams**

- Your watched movies and episodes, with per-show progress and the
  next episode up.
- In-progress titles with resume points, so a title paused on one
  device resumes on another.
- Your watchlist and your ratings.
- Shows you dropped on Trakt.

Good to know:

- Unmarking a title as watched removes only the plays this addon
  recorded. Plays you made anywhere else (another app, the Trakt
  website) are never touched.
- A Trakt outage cannot erase your synced state. If Trakt cannot be
  read, the addon reports nothing new rather than reporting an empty
  history.
- If your Trakt connection lapses, AIOStreams holds your playback
  events and delivers them once you reconnect. Nothing is lost.

## Requirements

- AIOStreams with watch state enabled (on by default).
- A Trakt account.
- Your own Trakt API app: create one at trakt.tv under Settings →
  Your API Apps, and keep the client id for the install step. Trakt
  issues a client secret only on request, and the addon works with
  or without one. Sign-in uses a device code and never redirects,
  but the form requires a Redirect URI: enter exactly
  `urn:ietf:wg:oauth:2.0:oob`. Every other field can stay at its
  default.
- Docker, or Python 3.11 or newer.

## Install

1. Set the environment (see below) and start the addon:

   ```
   docker compose up -d
   ```

   Without Docker: set the same variables, install the project with
   uv (see Development), and run `uv run aiostreams-trakt-addon`.

2. Add the addon to AIOStreams using this manifest URL:

   ```
   https://your-host/<INSTALL_KEY>/manifest.json
   ```

3. Connect Trakt for each viewer. Open:

   ```
   https://your-host/<INSTALL_KEY>/configure
   ```

   Pick the viewer from the list the page shows and start the connect
   flow. The list holds the configuration owner plus every viewer id
   AIOStreams has sent the addon so far; a viewer appears after
   AIOStreams sends any event for them, and you can still type an id
   by hand. The page shows a code and a verification link; enter the
   code on Trakt and approve. The page reports `connected` once
   sign-in completes.

4. Repeat step 3 for every other viewer on the configuration. Each
   person connects their own Trakt account and keeps their own
   history.

## Environment

| Variable              | Required | Default                | Meaning                                                                                                                 |
| --------------------- | -------- | ---------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| `INSTALL_KEY`         | yes      |                        | A secret word in every addon URL. It guards the addon and acts as its credential, so use a long random string.          |
| `TRAKT_CLIENT_ID`     | yes      |                        | Your Trakt API app's client id.                                                                                         |
| `TRAKT_CLIENT_SECRET` | no       |                        | Your Trakt API app's client secret, for apps Trakt issued one. Standard apps have no secret; leave this unset for them. |
| `TRAKT_API_BASE`      | no       | `https://api.trakt.tv` | Override the Trakt API base URL (tests, proxies).                                                                       |
| `DATA_DIR`            | no       | `./data`               | Where the addon keeps its data between restarts. Point it at a persistent volume.                                       |
| `PORT`                | no       | `8787`                 | Listen port (1–65535). Invalid values fail fast at startup.                                                             |
| `WORKER_POLL_SECONDS` | no       | `0.5`                  | Seconds between background worker passes. Must be >= 0.                                                                 |

Data survives restarts: watch events that arrive while Trakt is
unreachable stay queued on disk and sync once Trakt answers again.

## Backup and restore

All state lives in one SQLite file: `$DATA_DIR/tracker.sqlite3`
(`/data/tracker.sqlite3` in Docker, backed by the
`aiostreams-trakt-addon-data` volume). Back it up with:

```
docker compose stop aiostreams-trakt-addon
docker run --rm -v aiostreams-trakt-addon-data:/data -v "$PWD":/backup \
  alpine tar czf /backup/trakt-addon-backup.tar.gz -C /data .
docker compose start aiostreams-trakt-addon
```

Restore by stopping the addon, extracting the archive into the
volume, and starting again. The file also carries `-wal`/`-shm`
companions while running; back up with the addon stopped so the
checkpoint is complete.

## Troubleshooting

- **Addon needs a reconnect:** open the configure page and connect
  again. This happens when Trakt tokens are revoked or expire
  without a usable refresh token. Transient Trakt outages and rate
  limits do _not_ trigger this; the addon backs off and retries.
- **Code expired:** device codes last 10 minutes. Start the connect
  flow again and approve promptly.
- **Nothing syncs:** check `GET /healthz` — `trakt_configured` must
  be true and `viewers_connected` must be at least 1. Then check the
  container logs for `Trakt ... -> 4xx/5xx` warnings.
- **Events failed permanently:** a job that Trakt rejects outright or
  that exhausts its retries is dead. The configure page shows a
  banner with the count and the most recent failure, `/healthz`
  reports the total as `deadJobs`, and every death lands in the
  container log as one line starting `dead job` (with the viewer,
  event, and error), ready to alert on. Dropped scrobbles do not
  count: a scrobble that Trakt rejects logs
  `dropped scrobble viewer=<id> event=<name> error=<error>` at
  warning level instead, and never raises `deadJobs`, the banner, or
  a failed pill. The banner carries a Dismiss button that deletes
  the dead rows through a keyed `POST /<key>/dead-jobs/dismiss`;
  the addon also clears dead jobs on startup. The container log
  lines remain the permanent record either way.
- **A viewer was cut off:** when a viewer's Trakt login dies, the log
  gains `viewer needs reconnect viewer=<id>` once, the configure
  page flags the viewer, and `/healthz` counts it under
  `needsReconnect`. Reconnecting logs `viewer reconnected`.
- **A viewer has no Trakt account:** pulls for that viewer answer
  `{"version": "trakt:none", "items": []}` and pushes answer 204 with
  nothing enqueued, never a 404. A 404 would make AIOStreams count
  the read as a failure and disable the sink after 20 consecutive
  failures, so the empty answer is the designed nothing-to-import
  signal.
- **Trakt changed a response shape:** a periodic read-only check
  (at startup, then every 6 hours) validates the Trakt answers the
  pull depends on. A shape change logs
  `trakt shape drift viewer=<id> endpoint=<path> problem=<what>`,
  sets `shapeDrift` in `/healthz`, and shows a banner on the
  configure page until a later check passes again.
- **Bad `PORT`/`WORKER_POLL_SECONDS`:** the addon exits at startup
  with a clear error naming the variable. Fix the value and restart.

## Checking it works

- `GET /healthz` on the addon host reports whether the addon is up,
  whether Trakt credentials are configured, and the failure counts
  (`deadJobs`, `needsReconnect`, `pendingJobs`, `shapeDrift`).
- Play a title for a few seconds in a Jellyfin client, pause, and
  stop. Trakt shows the title under your account's watching history
  once you finish it, and the paused title appears in AIOStreams'
  Continue Watching with its resume point.
- If AIOStreams reports that the addon needs a reconnect, open the
  configure page and connect again.

## Notes

- Titles identified only by anime databases (Kitsu, MyAnimeList,
  AniList) cannot be written to Trakt, because Trakt does not know
  those ids. The addon accepts and skips them; everything else keeps
  syncing.
- Scrobbling is live by nature: a scrobble that misses its moment is
  dropped rather than delivered late. History, watchlist, and rating
  changes always deliver, retrying until they land. Scrobble progress
  is clamped to at least 1, because Trakt rejects anything lower as
  `progress_too_low`.

## Development

This repo is managed with [uv](https://docs.astral.sh/uv/). Python 3.11+
is required (see `.python-version`). The addon's only runtime dependency
is [httpx](https://www.python-httpx.org/); everything else is the Python
standard library.

```
uv sync               # install the project and its dev tools
uv run pytest         # run the test suite (no network, no Trakt account)
uv run ruff check .   # lint
uv run mypy src  # type check
```

The suite needs no network access and no Trakt account.
