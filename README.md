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

   Without Docker: set the same variables and run
   `python3 -m aiostreams_trakt_addon`.

2. Add the addon to AIOStreams using this manifest URL:

   ```
   https://your-host/<INSTALL_KEY>/manifest.json
   ```

3. Connect Trakt for each viewer. Open:

   ```
   https://your-host/<INSTALL_KEY>/configure
   ```

   Enter the viewer id AIOStreams shows for the person connecting
   (leave it blank for the configuration owner) and start the connect
   flow. The page shows a code and a verification link; enter the code
   on Trakt and approve. The page reports `connected` once sign-in
   completes.

4. Repeat step 3 for every other viewer on the configuration. Each
   person connects their own Trakt account and keeps their own
   history.

## Environment

| Variable | Required | Default | Meaning |
| --- | --- | --- | --- |
| `INSTALL_KEY` | yes | | A secret word in every addon URL. It guards the addon and acts as its credential, so use a long random string. |
| `TRAKT_CLIENT_ID` | yes | | Your Trakt API app's client id. |
| `TRAKT_CLIENT_SECRET` | no | | Your Trakt API app's client secret, for apps Trakt issued one. Standard apps have no secret; leave this unset for them. |
| `DATA_DIR` | no | `./data` | Where the addon keeps its data between restarts. Point it at a persistent volume. |
| `PORT` | no | `8787` | Listen port. |
| `BASE_URL` | no | | The addon's public base URL, shown on the configure page. |

Data survives restarts: watch events that arrive while Trakt is
unreachable stay queued on disk and sync once Trakt answers again.

## Checking it works

- `GET /healthz` on the addon host reports whether the addon is up
  and whether Trakt credentials are configured.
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
  changes always deliver, retrying until they land.

## Development

Run the test suite with:

```
python3 -m unittest discover
```

The suite needs no network access and no Trakt account.
