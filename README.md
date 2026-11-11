# AIOStreams Trakt Tracker

A small tracker addon for AIOStreams. It implements the watch_state v2
addon protocol: AIOStreams pushes playback events, watchlist changes,
drops and ratings; the addon writes them to Trakt and serves the user's
Trakt history back on pull.

Pure Python 3 standard library. No dependencies. State lives in one
SQLite database (WAL mode) that doubles as the durable job queue, so
restarts lose nothing.

## Safety properties

- **Ledger-only history removal.** Every history write the addon makes
  records a ledger row. An `unplayed` event removes only Trakt history
  entries whose `watched_at` matches a ledger row. Plays made in other
  apps (Plex, Jellyfin's own plugin, the Trakt website) are never
  touched, and an `unplayed` for an item the addon never wrote is a
  no-op.
- **Pull omits on failure.** `watched`, `watchlist` and `ratings` are
  complete sets in the protocol: an empty block would wipe the state
  AIOStreams imported. If any Trakt read behind a block fails, the
  block is left out of the answer entirely.
- **401 holds the backlog.** When a viewer has no Trakt connection, or
  a token refresh has failed, pushes answer 401. AIOStreams marks the
  addon as needing a reconnect and holds its events instead of dropping
  them. Accepted events answer 204 at once and process in the
  background.
- **Dedupe on event id.** AIOStreams event ids are recorded per viewer;
  a redelivery produces no second Trakt write.
- **Bulk marks write the videos.** A season or series mark becomes one
  `/sync/history` call enumerating every video in the event, never a
  bare show entry.
- **Anime id spaces pass through.** Events whose ids carry none of
  imdb/tmdb/tvdb are accepted, logged, and skipped. They never error.

## Setup

1. Create a Trakt API application (trakt.tv → Settings → Your API Apps).
   Note: Trakt currently requires a VIP subscription to create API apps,
   and the app counts against your account's authorized-app limits.
   The device-code flow needs no redirect URI; enter any URL the form
   accepts.
2. Set the environment (see below) and start the addon:
   `docker compose up -d`, or `INSTALL_KEY=... TRAKT_CLIENT_ID=...
   TRAKT_CLIENT_SECRET=... python3 -m trakt_tracker`.
3. Add the manifest URL to AIOStreams:
   `https://your-host/<INSTALL_KEY>/manifest.json`
4. Open `https://your-host/<INSTALL_KEY>/configure`, enter the viewer
   id AIOStreams shows for the user (blank for the configuration
   owner), and start the connect flow.
5. Go to the verification URL the page shows, enter the code, and
   approve. The page reports `connected` once Trakt issues tokens.
   Repeat per viewer for a multi-user configuration.

## Environment

| Variable | Required | Default | Meaning |
| --- | --- | --- | --- |
| `INSTALL_KEY` | yes | | URL path segment that guards every route; also the addon's credential. Use a long random string. |
| `TRAKT_CLIENT_ID` | for Trakt writes | | Your Trakt API app's client id. |
| `TRAKT_CLIENT_SECRET` | for Trakt writes | | Your Trakt API app's client secret. |
| `DATA_DIR` | no | `./data` | Where the SQLite database lives. |
| `PORT` | no | `8787` | Listen port. |
| `BASE_URL` | no | | Public base URL, used in configure page text. |
| `TRAKT_API_BASE` | no | `https://api.trakt.tv` | Override for testing. |

Without Trakt credentials the addon still serves its manifest and an
empty, non-destructive pull answer, answers pushes 401, and reports
`trakt_configured: false` on `/healthz`.

## Event mapping

| AIOStreams event | Trakt call |
| --- | --- |
| `start` | `POST /scrobble/start` |
| `pause` | `POST /scrobble/pause` |
| `stop`, `played=false` | `POST /scrobble/stop` |
| `stop`, `played=true` | `POST /sync/history` (+ ledger row) |
| `played` | `POST /sync/history` (+ ledger row) |
| `played`, bulk | one `POST /sync/history` enumerating every video (+ ledger rows) |
| `unplayed` | `POST /sync/history/remove` with ledger-matched history ids only |
| `watchlisted` | `POST /sync/watchlist` |
| `unwatchlisted` | `POST /sync/watchlist/remove` |
| `dropped` | `POST /users/{slug}/hidden/progress_watched` |
| `undropped` | `POST /users/{slug}/hidden/progress_watched/remove` |
| `rated` | `POST /sync/ratings` |
| `unrated` | `POST /sync/ratings/remove` |

Scrobbles carry `progress = positionMs / durationMs * 100`. A scrobble
with no `durationMs` is skipped rather than sent at 0. Scrobble
failures are logged and dropped: a late scrobble is worthless. Other
writes retry with backoff, honour `Retry-After` on 429, and survive
restarts in the job queue.

## Pull sources

| Pull field | Trakt source |
| --- | --- |
| `items` | `GET /sync/playback` |
| `watched.movies`, `watched.episodes`, `watched.counts`, `watched.nextUp` | `GET /sync/watched/movies`, `GET /sync/watched/shows` |
| `watched.dropped` | `GET /users/{slug}/hidden/progress_watched` |
| `watchlist` | `GET /sync/watchlist/movies`, `GET /sync/watchlist/shows` |
| `ratings` | `GET /sync/ratings/{movies,shows,seasons,episodes}` |

The pull `version` is a hash of the watched-side timestamps from
`GET /sync/last_activities` plus a provider tag. When AIOStreams sends
that version back as `since`, the answer carries only `version` and
`items`. Assembled answers are cached per viewer under their version.

## Tests

```
python3 -m unittest discover
```

The suite runs a scripted fake Trakt server and posts the protocol
doc's sample events through the real HTTP surface. No network access
is needed.
