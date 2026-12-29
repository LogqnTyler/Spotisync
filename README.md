# SpotiSync

SpotiSync downloads and syncs your Spotify playlists to your computer. It uses [Googolplexed0](https://github.com/Googolplexed0)'s fork of [Zotify](https://github.com/Googolplexed0/zotify) to download the Spotify tracks and a simple web UI with FastAPI to connect to your account and queue up playlists to sync.

## Safety

**Important:** SpotiSync saves your Spotify credentials in the download destination folder (defaults to `${HOME}/Music`). These aren't encrypted. Be careful with them because they give full access to your Spotify account!

**Spotify account safety:** This project is unofficial and uses Zotify/librespot.
Spotify may rate-limit requests, invalidate sessions, change APIs, or suspend
accounts. Use only content you have permission to download and comply with applicable 
law and Spotify's terms.

## Docker Setup

Requires Docker Engine and Docker Compose on a Linux host. Run commands from this
repository. Create the music folder as your normal host user before starting:

```sh
mkdir -p "$HOME/Music"
export PUID="$(id -u)"
export PGID="$(id -g)"
docker compose up --build -d
```

Open <http://127.0.0.1:8000> and use the UI to connect Spotify and manage tracked
items. OAuth callbacks use host-local port `4381`; use a browser on the same
computer. Both published ports bind to `127.0.0.1`, not the LAN. Do not expose this
personal UI or OAuth listener through public port forwarding or a reverse proxy.

The exports match the container's UID/GID to your host user so downloaded files
are yours. Both build arguments default to `1000`. For persistent overrides,
optionally copy `.env.example` to `.env`, then set `PUID` and `PGID` to the outputs
of `id -u` and `id -g`. No `.env` is required, and it needs no Spotify secrets.
Exported shell variables take precedence over `.env` values.

To use another music directory, set `MUSIC_DIR` in `.env` to an **absolute** host
path, for example `MUSIC_DIR=/home/logan/Audio`, and create that directory with
`mkdir -p "/home/YourUsername/Audio"` first. Unset or empty `MUSIC_DIR` defaults to
`${HOME}/Music`, using the host's `HOME`, not the container's. Avoid `~` in `.env`
paths. The existing folder must be writable by the chosen UID/GID. If it does not
exist, Docker's bind mount can create a root-owned folder and the non-root app
will fail to write. Fix that folder's ownership rather than running the app as
root or making it world-writable.

### Storage and Runtime

| Setting | Container location | Host storage |
| --- | --- | --- |
| `SPOTISYNC_STATE_DIR` | `/data` | Compose named volume `app-state` |
| `SPOTISYNC_MUSIC_DIR` | `/music` | Read-write music folder bind mount |
| Local timezone | `/etc/localtime` | Read-only host `/etc/localtime` |

SQLite state, settings, and sync records live under `/data`. Saved Spotify login
credentials live in `/music/.spotisync-credentials.json`, directly in the host's
music folder, not the named volume or container image. Local runs use the same
hidden filename under `SPOTISYNC_MUSIC_DIR` (default `~/Music`).

This file contains reusable librespot/Login5 login credentials, not your password.
Zotify also supports separate OAuth credentials for optional custom-client Web API
access at `.spotisync-api_credentials.json`; SpotiSync disables that mode and does
not normally create this second file. Existing credentials from `/data` migrate
automatically on startup, including the optional API file if present. An existing
hidden destination takes precedence; legacy files are removed only after successful
migration. Disconnecting Spotify removes both hidden files and any legacy copies.

Credential files use owner-only permissions (`0600`) but are **not encrypted**.
Hidden filenames do not provide access control. Exclude these files from shared
music folders, published archives, and public backups; never commit or share them.

A new named volume inherits the image directory's selected UID/GID ownership.
Rebuilding with different IDs does **not** change ownership of an existing volume
or host music folder. Stop the service and migrate their ownership if IDs change.
Keep the state volume private and back it up along with your music. If backing up
credentials, use private, protected storage.

Mounting `/etc/localtime` makes scheduling follow the host computer's local time
and daylight-saving rules. `/etc/timezone` is deliberately not required because
hosts such as Arch Linux may not provide it. No `TZ` override is needed.

The app runs non-root with all Linux capabilities dropped and
`no-new-privileges` enabled. Compose supplies an init process, restarts the service
unless stopped, and allows 30 seconds for graceful shutdown before forced stop.
The healthcheck requests `/api/health`; it checks web availability, not Spotify
authentication or download success. Docker does not automatically restart a
container merely because its healthcheck fails.

```sh
docker compose ps
docker compose logs -f spotisync
curl --fail http://127.0.0.1:8000/api/health
docker compose stop
```

`docker compose down` removes the container and network but preserves the named
state volume and music bind folder. **Do not use `docker compose down -v` unless
you intend to delete saved state.** It deletes the state volume, but does not delete
the host music folder or migrated credentials. Disconnect Spotify in the UI to
remove saved login files. Before the first successful migration, legacy credentials
still reside in the state volume and would be deleted with it.

## Sync Behavior

- **Pause downloads** beside **Sync all** stops the active Spotify/Zotify worker
  and pauses manual and scheduled downloads, including after restart. Completed
  songs and job progress are kept; an interrupted song is retried from the start.
  Click **Resume downloads** to continue. Pausing downloads does not disconnect
  Spotify or pause separate offline conversions and Google Drive transfers.
- Adding a track, album, or playlist tracks it for later sync; adding is
  not an immediate download. Use manual sync when you want a pass now.
- **Track Liked Songs** adds your Spotify Liked Songs as a source, saved under
  `Playlists/Liked Songs`. Set a date to include only songs liked on or after that
  day (host-local midnight); leave it empty for all of them. Songs you like later
  are picked up on each sync. **Update date** changes the start day: an earlier date
  adds older likes, a later one stops pending older downloads. Unliking a song or
  moving the date never deletes downloaded files. Saved albums are not included.
- Scheduled sync begins at **03:00 host-local time**. Its first pass attempts the
  whole tracked list, even if completing that pass takes it past **08:00**.
- Initial playlist metadata is prepared before downloading. The progress banner
  counts successfully completed **unique new songs**, excluding already-downloaded
  music, cached-original folder copies, quality upgrades, and known local/unavailable
  entries. Failures do not increase completion. Total can grow if incomplete
  metadata later reveals additional missing songs; it never decreases as work finishes.
- Progress survives restarts. Jobs predating progress tracking start an accurate
  remaining-work counter when resumed, rather than inventing earlier completion.
- Failed items get retry rounds before 08:00, with a **60-second wait between
  rounds**. Spotify's `Retry-After` is honored when it requires a longer wait.
  No new retry round begins at or after 08:00; 08:00 is not a hard cancellation
  deadline for the initial full pass.
- On startup between 03:00 inclusive and 08:00 exclusive, the scheduler catches
  up on a missed run. Outside that window it waits for the next 03:00 run.
- Manual sync outside the scheduled window performs one pass, without overnight
  retry rounds. Authentication failures or rate limits can still prevent success.
- Inside the nightly window, a manual request also starts the full nightly first
  pass if it has not run yet. One failing source cannot prevent other sources
  from receiving their nightly pass. Jobs never overlap.
- Confirmed unavailable or local-only tracks are not retried as failed downloads.
  Their availability is checked again during the next nightly metadata refresh.
  Authentication failures pause work until reconnect; HTTP 429 cooldowns apply
  across subsequent Spotify requests, including manual requests.
- Removing a tracked item stops future sync; it keeps downloaded files.
- Playlist mirroring removes only SpotiSync-managed files that are no longer in
  the playlist, and only after a complete playlist snapshot is available.
  Unmanaged originals are protected. Failed or incomplete snapshots must not
  trigger deletion. Large playlists may be incomplete upstream; treat completeness
  warnings as advisory and inspect them before expecting an exact mirror.
- Files modified outside SpotiSync are preserved rather than deleted. Interrupted
  or mismatched deletion captures may remain under `.spotisync-quarantine` with
  an `intent.json` record inside the music folder for conservative recovery.

## Google Drive Sync

The **Google Drive sync** panel under **Daily schedule** uploads verified
downloaded music into its own `SpotiSync` folder in My Drive. **Connect Google account**
opens Google's account chooser in your browser. **Sync now** uploads
manually; **Open music folder in Drive** opens the destination.

The red **Stop syncing** link below the three account buttons stops the active
upload and disables all queued, automatic, scheduled, and manual uploads until
you explicitly click **Resume syncing** or connect an account. This choice
survives restarts. An in-flight Google request may finish; no further upload
chunks are sent. Once stopping finishes, **Disconnect** removes the saved account,
and **Change Google account** opens Google's chooser using the saved app
credentials. Switching clears the previous account before authorization, so
canceling the chooser cannot restart uploads to that account. Uploaded files stay
in Drive. Spotify downloads and local conversions can continue while Drive sync
is stopped.

### Reuse an existing rclone account

If this computer already has a Google Drive rclone remote with its own Google
client ID and secret, import that one account into the running SpotiSync server:

```sh
uv run python -m spotisync.import_drive gdrive-logan
```

Replace `gdrive-logan` with your remote's name from `rclone listremotes`. The helper
copies only that remote's OAuth credentials through the local API, verifies the
Google account, and enables automatic sync. It does not change rclone's config,
mount it in Docker, or print credentials. Rclone is needed only for this import,
not for uploads or token refresh. Its retired shared Google client is unsupported;
the remote must have its own client ID and secret.

### Connect a new account

Use **Change Google account** in the Drive panel to choose a new
account using the saved app credentials. Account changes need no rclone commands
or repeated credential imports. New installations need a Google OAuth
app first: enable the Drive API in a Google Cloud project, configure its consent
screen, and create a **Desktop app** OAuth client. Import its downloaded JSON in
Connection settings, then click **Connect Google account**. For a **Web application**
client, register the exact redirect URI
`http://127.0.0.1:8000/api/drive/callback`. Use a browser on the SpotiSync computer.
For apps in Google's Testing mode, add the Google account as a test user; refresh
tokens may expire after seven days. Google Workspace policy can restrict access.

New browser authorizations request `drive.file` scope, giving access to files
created by this app. Imported rclone credentials retain their original scopes;
SpotiSync operates only on its dedicated destination folder. Tokens refresh
automatically. **Disconnect** removes SpotiSync's saved account tokens without
revoking the shared Google grant used by rclone, and keeps uploaded music.

### Automatic uploads

Automatic sync defaults to enabled: an initial upload is queued after connecting,
then after Spotify sync jobs and offline conversions finish. Drive also runs on
the daily 03:00 schedule independently of the Spotify connection, with startup
catch-up during 03:00–08:00. Spotify work runs first when both are due; uploads
and local music jobs are serialized. Uncheck automatic sync in Connection
settings and save to use manual uploads only.

- Only successfully downloaded playback files recorded in SpotiSync's database
  are uploaded, preserving `Playlists/`, `Albums/`, and `Songs/` paths. Hidden
  originals, credentials, state, unmanaged files, symlinks, and externally modified
  files are excluded.
- Remote MD5 checksums skip identical audio. Previously uploaded files can be
  updated from new verified local content. Different same-name files, detected
  remote edits, and duplicate destination names are reported as conflicts.
  Local removals never delete cloud copies; format changes may leave both formats
  in Drive.
- Resumable uploads send bounded 1 MiB chunks without loading entire songs into memory.
  Progress and errors appear in the panel. Automatic sync retries failed passes
  after at least five minutes, honoring longer Google rate-limit cooldowns.
  Completed files are skipped on retries and after restart. Google account
  storage, upload limits, and permissions still apply.
- Google client secrets and OAuth tokens live in
  `SPOTISYNC_STATE_DIR/drive-credentials.json` (`/data/drive-credentials.json` in
  Docker), with owner-only permissions outside the music folder. They are never
  returned through the state/settings API. Include this file only in private
  state backups.

Automated Drive tests use mocked Google responses; live connectivity requires
your account.

## Audio Output

Every download saves a verified native Ogg original in
`~/Music/.spotisync-originals/` (or `.spotisync-originals` under your configured
music bind folder). Originals are deduplicated by Spotify track URI and retained
even when a song leaves a playlist or you remove tracking. Back up this hidden
folder with the database and music. Originals and visible Ogg outputs are separate
copies, so editing playback tags cannot change the original.

Choose native Ogg, MP3, AAC (stored in an `.m4a` container), WAV, or FLAC for visible
files in the playlist/album/song folders. MP3, AAC, WAV, and FLAC are produced with
FFmpeg from the saved original, never from another lossy output. WAV uses
uncompressed 16-bit PCM; FLAC compresses 16-bit audio losslessly. Both preserve
the original sample rate and channel count, without restoring audio detail absent
from the Spotify source. FLAC preserves Vorbis comments and embedded artwork;
WAV metadata and artwork are embedded as ID3 tags; display support varies between
playback apps. Selecting Ogg restores a byte-identical copy of the original,
not an MP3/AAC-to-Ogg transcode. Metadata and embedded cover
art are preserved and verified along with codec, duration, and full audio decode.
Duration verification allows a difference of up to 1.5% of Spotify's reported
duration, with a 1.5-second minimum allowance for short tracks.
The best Spotify source quality available to the account is requested.

The dropdown applies to **future outputs**. Click **Convert existing songs** beside
it to update successfully downloaded songs from verified local Ogg originals only.
Conversion is strictly offline: no Spotify downloads, retries, source backfills,
or authentication requests. Missing originals or requested quality are skipped
with a "Sync required" explanation, separately from conversion failures.
Verified replacements publish before the previous managed output is removed;
modified or unknown files are preserved. Progress and errors appear below the
selector. Conversion jobs are serialized with sync jobs and resume after restart.
Conversion works without a Spotify connection and preserves prior playback on failure.

**Parallel conversion:** existing-song conversion uses up to eight independent
workers by default. Each worker runs
FFmpeg with one encoding thread. Original adoption and database publication stay
serialized, while encoding and verification of separate songs run concurrently.
Progress shows active workers and processed songs. Out-of-order completions are
saved individually, so restarts do not re-encode already completed entries.
Shutdown cancels and joins every conversion worker before closing local state.

Set `SPOTISYNC_CONVERSION_WORKERS` from **1 to 32** to tune parallelism. For Docker,
set it in `.env` and recreate the service with `docker compose up -d`; for a local
run, export it before launching. Conversion still runs as one job: Spotify sync
and Drive uploads wait until that job finishes.

### Source Quality

The quality dropdown below Download format selects Spotify's original audio,
not an arbitrary MP3/AAC encoding bitrate:

| Selection | Native source |
| --- | --- |
| Auto | Best available quality allowed by the account |
| Normal | 96 kbps Vorbis |
| High | 160 kbps Vorbis |
| Very high | 320 kbps Vorbis, Spotify Premium required |

Changing quality updates existing songs on the next sync. Cached originals are
matched by verified **actual native bitrate**, not dropdown label: an Auto original
that is already 320 kbps also satisfies Very High without another download or copy.
Quality versions remain in `.spotisync-originals`; Auto conversion chooses the
highest verified quality already cached locally. If the required original is
missing, **Sync** retrieves it before playback is regenerated. Existing playback format stays unchanged unless
you explicitly convert it. Failed upgrades keep the previous playable output.
Explicit quality selections are never silently downgraded.

Sync and conversion jobs snapshot their quality selection, so changing the
dropdown mid-job affects the next job rather than producing a mixed-quality pass.

Existing native Ogg downloads are adopted into the original store after validation.
Older MP3/AAC downloads created before this feature require a **one-time native
Ogg download during Sync**. Conversion skips them until that original is available.
If backfill fails, the current output remains playable. Later format changes need
no Spotify downloads.

No extra cover images, lyric sidecars, playlist exports, or Zotify archive files
are produced. Playlist-managed deletions remain subject to complete-snapshot
safeguards and never delete canonical originals.

Playlist cards and failed-song details display Spotify cover thumbnails. Public
oEmbed artwork URLs are cached locally; thumbnails do not trigger audio downloads.
Unavailable artwork falls back to a label, including local-only songs that have
no Spotify cover. Failed-song thumbnails load as their details become visible.

## Local Development

Install Python 3.13, uv, Git, FFmpeg, and native Vorbis libraries (Debian's
`libvorbisfile3`, or Arch's `libvorbis`):

```sh
uv sync --frozen
uv run python main.py
```

`main.py` is the local server launcher. Local defaults are
`SPOTISYNC_STATE_DIR=./.spotisync` and `SPOTISYNC_MUSIC_DIR=~/Music`. Override them
with exported environment variables when needed. Compose's `.env` is for Compose
interpolation; do not assume it is loaded by the local Python launcher. Local
scheduling uses your computer's timezone too. Do not run local development and
the container against the same SQLite state or managed music tree concurrently.

Run offline tests with `uv run pytest -q`. Tests include scheduling, retries,
restart recovery, filesystem ownership, API protections, and generated audio
verification. They do not log into Spotify or download Spotify content.
Run browser-logic regressions with `node --test tests/test_ui.js` (Node required).

Live validation on 2026-10-11 synced all 17 tracks from the House playlist
(`1CWJA6g7rJfJTbxREGxcwd`) as Ogg, verified file hashes, full audio decoding,
metadata and embedded covers, and confirmed a repeat sync left files unchanged.
MP3 and AAC conversion/tagging are covered by generated-audio offline tests.

The container launches directly from the copied source package:

```sh
uvicorn spotisync.web:create_app --factory --host 0.0.0.0 --port 8000
```

Its internal wildcard binding is needed for Docker port forwarding; Compose's
host bindings remain loopback-only. Do not use this wildcard command directly on
the host if you want local-only access.

## Build Constraints

The dependency stage installs Git and CA certificates, then runs exactly
`uv sync --frozen --no-dev --no-install-project`. It installs the lockfile's
dependencies, including pinned Zotify and librespot Git revisions, without
installing SpotiSync itself. Application source and static UI assets are copied
into `/app`; the project virtual environment is copied into the runtime image.
No dependency resolution or installation occurs on container startup.

FFmpeg is required at runtime for audio validation and conversion. The image also
provides `libvorbisfile3` for PyOgg's native Vorbis loading. The inspected Zotify
and librespot dependency manifests do not require `soundfile` or `libsndfile1`,
so no explicit `libsndfile1` package is added; Debian's FFmpeg pulls it in
transitively. Git and uv stay in build stages.

Builds need network access to the image registries, Debian package repositories,
Python package index, and GitHub. Frozen installation does not repair stale or
missing lockfile entries: the maintainer must update `pyproject.toml` and `uv.lock`
together. Git revisions and Python dependencies come from the lockfile; this is
not a promise of byte-identical images because Python image tags and Debian
package repositories can change. uv is version-pinned in the Dockerfile.

No test, image-build, upstream-login, or live-download success is implied by
these deployment instructions.
