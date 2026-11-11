# QA: Trakt Addon for AIOStreams

How to check the addon yourself: what it should do, the automated suite, and a
live-account script using a throwaway title. Everything in the live script is
reversible; use a film or show you do not care about and clean up afterwards.

## 1. What the addon does

The addon sits between AIOStreams and Trakt. AIOStreams pushes watch-state
events to it; the addon writes them to Trakt in the background. AIOStreams also
pulls state from it to seed watched flags, watchlist, ratings, and resume
points. Each AIOStreams viewer connects their own Trakt account.

### Connect flow

- Open `https://your-host/<INSTALL_KEY>/configure`, enter your viewer name,
  and the page shows a Trakt device code and link.
- Approve the code on trakt.tv. The addon polls Trakt, stores the returned
  tokens against your viewer, and reads your identity from Trakt
  (`/users/settings`), so it knows your username for ratings reads.
- Until a viewer is connected, pushes for that viewer answer 401 and nothing
  is written to Trakt; AIOStreams holds those events and delivers them after
  the connect. A named viewer the addon has never seen (no connect was ever
  started for them) gets a 404 on push and pull instead, as the protocol
  prescribes, so one mistyped viewer cannot flag the whole addon.

### Push events

Every push is stored first and answered 204 immediately; no Trakt call happens
in the request. A background worker picks the job up right away. Duplicate
deliveries of the same protocol event id are processed once per viewer.

- **start / pause**: sends a Trakt scrobble with
  progress = position / duration × 100, clamped at 100. Skipped when the
  event carries no usable duration or position, because progress would
  be a guess.
- **stop with played = true**: writes the item to Trakt history. It never
  also sends a scrobble/stop, so a finished play counts once.
- **stop with played = false**: sends a scrobble/stop with the final
  progress, so Trakt keeps the resume point.
- **played**: writes the item to Trakt history. A bulk played event (a whole
  season or series) writes every episode in a single history call. Each play
  the addon writes is recorded in its local ledger with the exact timestamp
  sent to Trakt.
- **unplayed**: removes exactly the plays the addon itself wrote, by sending
  Trakt the item plus the ledger timestamps. Plays made anywhere else (the
  Trakt website, another app) are never touched. If the ledger has no play
  for the item, the addon makes no Trakt call at all.
- **watchlisted / unwatchlisted**: adds or removes the movie or show on your
  Trakt watchlist.
- **dropped / undropped**: adds or removes the show in Trakt's hidden
  "dropped" section (Settings → Hidden Items → Dropped on trakt.tv). The
  progress_watched section is not used for drops.
- **rated**: sends your rating to Trakt. The protocol allows decimals
  (e.g. 8.5); Trakt stores whole numbers, so the addon rounds to the nearest
  whole number (8.5 becomes 9). Ratings at movie, show, season, and episode
  level all work.
- **unrated**: removes that rating from Trakt.
- Events whose ids carry no imdb/tmdb/tvdb value (anime-only id spaces) are
  accepted with 204 and skipped; Trakt cannot address them.

### Pull

AIOStreams pulls on its own schedule (manifest TTL 300 seconds). The answer
carries a version derived from Trakt's last-activity timestamps, which move
on every change, including drops.

- **items**: your in-progress playback from Trakt, with progress percent and
  pause time, so resume points survive across devices.
- **watched**: movies and episodes you have watched, a watched-episode count
  keyed by every id form of the show (imdb, tmdb:, tvdb:), the next-up
  episode per show, and your dropped show ids.
- **watchlist**: your Trakt watchlist.
- **ratings**: your Trakt ratings at movie, show, season, and episode level.
- If a Trakt read behind a block fails, that block is left out of the answer
  entirely. Watched, watchlist, and ratings are complete sets in the
  protocol, so an empty block would read as "delete everything"; omitting
  the block tells AIOStreams to keep what it has. When nothing changed since
  the version AIOStreams already holds, the answer is just the version and
  the playback items.

### Failure behavior

- Scrobble jobs are dropped if Trakt rejects them; a stale progress ping is
  worthless by the time a retry would land.
- Other jobs retry with backoff (30s, then 2m, 10m, 1h, 6h, up to 10
  attempts). A 4xx response other than 429 is never retried. A 429 waits for
  Trakt's Retry-After value.
- Jobs wait in a local SQLite queue and survive restarts.
- If your Trakt token is revoked or expires for good, the viewer is marked
  needs-reconnect, pushes answer 401, and queued jobs wait. Reconnect on the
  configure page and the backlog drains on its own. A rate-limited or
  erroring refresh does not force a reconnect; only a rejected grant does.
- Changing `INSTALL_KEY` keeps all state; only the addon URLs move to the
  new key, and the old key stops working.
- An unusable `DATA_DIR` or a corrupt database file stops startup with a
  clear error naming the directory. The addon never deletes or replaces a
  database it cannot read.

## 2. Automated verification

From the repo root:

```sh
uv sync
uv run ruff check .
uv run mypy src
uv run pytest
python3 -m unittest discover   # same suite through the stdlib runner
```

Expected results (verified 2026-11-11):

- `uv run ruff check .` — All checks passed!
- `uv run mypy src` — Success: no issues found in 11 source files
- `uv run pytest` — 114 passed (plus 16 subtests)
- `python3 -m unittest discover` — Ran 114 tests, OK

The suite runs against a strict fake Trakt (`tests/fake_trakt.py`): any
verb+path combination that does not exist in Trakt's API returns 404, and
every test fails if a 404 was hit. Request bodies are validated against
the API's schemas, and a test fails if any body the addon sent was off
schema. The fake keeps real state (history with timestamps, watchlist,
ratings, hidden sections, playback), applies Trakt's default page limit
of 10 when no limit is passed, moves its last-activity timestamps on
every change, and can inject failures (500s, 429s with and without
Retry-After, connection resets, garbage and empty bodies) plus artificial
latency. Coverage includes the protocol conformance rules (404 for
unknown viewers, newest-first pull items), event edge cases (clamped
scrobble progress, rating boundaries, out-of-order events, a 600-video
bulk play), queue concurrency (atomic dedupe, one refresh under an
8-thread stampede, restart recovery), the retry policy under injected
failures, pull correctness under tricky data, the device-flow lifecycle,
startup failures, and the security surface (constant-time key handling,
log redaction, keep-alive safety after rejections).

## 3. Live-account QA script

### Setup

1. Deploy the addon (docker compose up -d, or your tide service) with
   `INSTALL_KEY` and `TRAKT_CLIENT_ID` set. `TRAKT_CLIENT_SECRET` stays
   empty for a PKCE app.
2. Add `https://your-host/<INSTALL_KEY>/manifest.json` to AIOStreams.
3. Open `https://your-host/<INSTALL_KEY>/configure`, connect your viewer
   with the device code flow, and confirm the page shows your Trakt
   username.
4. Pick a throwaway movie and a throwaway show episode you have never
   watched. Note their names; every check below uses them.

### Checks

1. **Play a few minutes, then pause.**
   AIOStreams: nothing visible yet, that is expected.
   Trakt: within a few seconds, the title shows as currently watching /
   in playback progress on your Trakt dashboard.
2. **Stop before the end.**
   AIOStreams: the title keeps a resume point.
   Trakt: playback progress holds the position you stopped at.
3. **Play the movie to the end (or mark it watched).**
   AIOStreams: the movie shows as watched.
   Trakt: the movie appears once in your history
   (trakt.tv → your profile → History) with today's timestamp.
4. **Mark the movie unwatched in AIOStreams.** This is the removal check.
   AIOStreams: the watched flag clears.
   Trakt: refresh your history page. The play from check 3 is gone. If it
   is still there, removal is broken.
5. **Foreign-play safety.** On the Trakt website, mark the same movie
   watched manually. Then mark it unwatched in AIOStreams again.
   Trakt: the play you made on the website is still in your history. The
   addon only removes plays it wrote itself; the second unmark has nothing
   of its own to remove and must leave yours alone.
6. **Watchlist round trip.** Add the throwaway show to your watchlist in
   AIOStreams, wait a few seconds, then remove it.
   Trakt: the show appears on your watchlist after the add and is gone
   after the remove.
7. **Ratings round trip.** Rate the movie 8.5 in AIOStreams, then rate an
   episode of the throwaway show, then remove both ratings.
   Trakt: your ratings page shows 9 for the movie (8.5 rounds to Trakt's
   whole-number scale) and the episode rating; both disappear after the
   removals.
8. **Drop round trip.** Drop the throwaway show in AIOStreams, then undrop
   it.
   Trakt: the show appears under Settings → Hidden Items → Dropped after
   the drop, and is gone after the undrop. It must not appear under
   Progress Watched.
9. **Pull freshness.** With the show dropped again, restart AIOStreams (or
   wait out the 300-second pull TTL).
   AIOStreams: the show reads as dropped without you touching it there;
   the drop changed the pull version, so AIOStreams picks it up.
10. **Trakt-outage safety.** Stop the addon from reaching Trakt (block the
    host or stop the container's network), then trigger a pull by
    restarting AIOStreams.
    AIOStreams: your watched flags, watchlist, and ratings stay as they
    were. Nothing is wiped, because a failed pull omits the blocks instead
    of sending empty ones. Restore connectivity afterwards.
11. **Reconnect and backlog.** On trakt.tv, revoke the addon's access
    (Settings → Connected Apps). Watch something in AIOStreams.
    AIOStreams: the addon answers pushes with 401 while revoked; the
    configure page shows the viewer needs a reconnect. Reconnect through
    the configure page.
    Trakt: after reconnecting, the plays you made while revoked appear in
    history on their own; the queued backlog drains without re-doing
    anything in AIOStreams.

### Cleanup

Remove the throwaway titles from your Trakt history, watchlist, and ratings
if any test entries remain, and undrop the show.

## 4. Known limits

- **Anime-only id spaces.** Titles whose ids carry no imdb/tmdb/tvdb value
  cannot be addressed on Trakt. The addon accepts those events and skips
  them; nothing reaches Trakt.
- **Season ratings read path.** Trakt has no per-user season-ratings list,
  so pull recovers season ratings by reading the by-rating season lists
  (ratings 1 through 10) and merging them. Correct, but it is ten reads,
  issued in parallel, when the pull cache is cold.
- **Drops made on Trakt's own surface.** Dropping or undropping a show
  directly on trakt.tv does propagate: the hidden timestamps feed the pull
  version, so the next pull picks the change up. Removing a history play
  directly on trakt.tv does not remove the addon's ledger row; a later
  unplayed for that item sends a remove for a play that is already gone,
  which Trakt answers as a no-op.
- **Scrobble episode body.** For episode scrobbles the addon sends the
  show's ids plus the season and episode numbers, because watch-state
  events never carry episode-level ids. Trakt resolves the episode from
  the numbers. This is deliberate: the alternative is a search lookup on
  every play/pause, which would slow the hot path down.
