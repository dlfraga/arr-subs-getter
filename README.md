# arr-subs-getter

A lightweight, production-ready Python webhook service for Unraid that validates subtitles on newly imported Radarr and Sonarr media. By default it requires both English and PT-BR coverage, replaces incomplete releases up to a configurable retry cap, then either falls back to local Whisper processing or keeps an English-covered release so Bazarr can translate PT-BR.

## Features

- **Webhook receiver** for Radarr v7 and Sonarr v4 (`On Import` / `On Upgrade` events)
- **Embedded subtitle detection** via `ffprobe` (English and Portuguese, including `pt-PT`, non-forced)
- **Per-language coverage** for English and PT-BR, evaluated independently
- **Bazarr+ v2.8.2 provider integration** only for languages not already covered by embedded tracks
- **Safe reject path** that replaces a file only when subtitle evidence predicts better coverage, and otherwise keeps the current file
- **Whisper fallback queue** when English is still missing after retries
- **PT-BR translation keep** when English is covered, PT-BR is not, and retries are exhausted
- **Skip rules** for anime, excluded tags, Portuguese audio, and unmonitored items
- **Dry-run mode** for testing without modifications
- **Multi-episode Sonarr webhook support**
- **Optional webhook token authentication**

## Quick Start

### Docker Run

```bash
docker run -d \
  --name arr-subs-getter \
  -p 8787:8787 \
  -v /mnt/user/appdata/subtitle-check:/config \
  -v /mnt/user/data:/data:ro \
  -e PUID=99 \
  -e PGID=100 \
  -e TZ=America/Sao_Paulo \
  -e RADARR_URL=http://192.168.60.4:7878 \
  -e RADARR_API_KEY=your-radarr-api-key \
  -e SONARR_URL=http://192.168.60.4:8989 \
  -e SONARR_API_KEY=your-sonarr-api-key \
  -e BAZARR_URL=http://192.168.60.4:6767 \
  -e BAZARR_API_KEY=your-bazarr-api-key \
  ghcr.io/dlfraga/arr-subs-getter:latest
```

### Docker Compose

```yaml
version: '3.8'

services:
  arr-subs-getter:
    image: ghcr.io/dlfraga/arr-subs-getter:latest
    container_name: arr-subs-getter
    ports:
      - "8787:8787"
    volumes:
      - /mnt/user/appdata/subtitle-check:/config
      - /mnt/user/data:/data:ro
    environment:
      - PUID=99
      - PGID=100
      - UMASK=022
      - TZ=America/Sao_Paulo
      - RADARR_URL=http://192.168.60.4:7878
      - RADARR_API_KEY=${RADARR_API_KEY}
      - SONARR_URL=http://192.168.60.4:8989
      - SONARR_API_KEY=${SONARR_API_KEY}
      - BAZARR_URL=http://192.168.60.4:6767
      - BAZARR_API_KEY=${BAZARR_API_KEY}
      # Optional settings
      # - DRY_RUN=true
      # - WEBHOOK_TOKEN=your-secret-token
      # - MAX_RETRIES=2
      # - MIN_SCORE_MOVIE=80
      # - MIN_SCORE_EPISODE=90
      # - EXCLUDED_TAGS=anime,foreign
      # - REQUIRED_LANGUAGES=en,pt-BR
      # - REQUIRE_ALL_LANGUAGES=true
    restart: unless-stopped
```

## Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `HOST` | `0.0.0.0` | Server bind address |
| `PORT` | `8787` | Server port |
| `DRY_RUN` | `false` | Log-only mode (no modifications to Radarr/Sonarr) |
| `RADARR_URL` | `http://192.168.60.4:7878` | Radarr server URL |
| `RADARR_API_KEY` | *(required)* | Radarr API key |
| `SONARR_URL` | `http://192.168.60.4:8989` | Sonarr server URL |
| `SONARR_API_KEY` | *(required)* | Sonarr API key |
| `BAZARR_URL` | `http://192.168.60.4:6767` | Bazarr+ server URL |
| `BAZARR_API_KEY` | *(required)* | Bazarr+ API key |
| `WEBHOOK_TOKEN` | *(optional)* | Token for webhook authentication |
| `MAX_RETRIES` | `2` | Max reject attempts before Whisper fallback |
| `MIN_SCORE_MOVIE` | `80` | Minimum Bazarr provider score for movies |
| `MIN_SCORE_EPISODE` | `90` | Minimum Bazarr provider score for episodes |
| `BAZARR_SYNC_WAIT_SECONDS` | `10` | Seconds to wait for Bazarr to index new media |
| `BAZARR_SEARCH_INTERVAL_SECONDS` | `1` | Pause between Bazarr provider searches while a season pack is evaluated |
| `PACK_QUIET_SECONDS` | `45` | Seconds to wait after the last season-pack import before evaluating the pack |
| `PACK_MAX_WAIT_SECONDS` | `600` | Longest quiet-period wait after a season pack's grabbed episodes have imported |
| `PACK_DOWNLOAD_WAIT_SECONDS` | `21600` | Longest wait for a replacement season pack to finish downloading |
| `PACK_COMPLETE_WAIT_SECONDS` | `1800` | Longest wait for a season pack's grabbed episodes to finish importing |
| `PACK_IMPORT_WAIT_SECONDS` | `1800` | Longest wait for a replacement pack import |
| `PACK_LISTING_WAIT_SECONDS` | `600` | Longest wait for a downloaded season pack listing to become available |
| `EXCLUDED_TAGS` | `anime` | Comma-separated tags to skip (case-insensitive) |
| `REQUIRED_LANGUAGES` | `en,pt-BR` | Comma-separated languages that must be covered |
| `REQUIRE_ALL_LANGUAGES` | `true` | Require every language in `REQUIRED_LANGUAGES`. Set `false` to keep a release when any required language is present |
| `PUID` | `99` | User ID for file permissions |
| `PGID` | `100` | Group ID for file permissions |
| `UMASK` | `022` | File permission mask |
| `TZ` | `America/Sao_Paulo` | Timezone |

## Radarr/Sonarr Webhook Configuration

### Radarr

1. Go to **Settings** → **Connect** → **+** → **Webhook**
2. Configure:
   - **Name**: `Subtitle Check`
   - **On Import**: ✅
   - **On Upgrade**: ✅
   - **URL**: `http://<unraid-ip>:8787/webhook/radarr`
   - **Method**: `POST`
   - If using token auth: add `?token=your-secret-token` to URL or set header `X-Webhook-Token`

### Sonarr

1. Go to **Settings** → **Connect** → **+** → **Webhook**
2. Configure:
   - **Name**: `Subtitle Check`
   - **On Import**: ✅
   - **On Upgrade**: ✅
   - **URL**: `http://<unraid-ip>:8787/webhook/sonarr`
   - **Method**: `POST`
   - If using token auth: add `?token=your-secret-token` to URL or set header `X-Webhook-Token`

## HTTP Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/health` | GET | Health check (status, dry_run, queue_depth) |
| `/status` | GET | Detailed status (retry states, recent decisions, Whisper queue) |
| `/webhook` | POST | Generic webhook receiver |
| `/` | POST | Alternative webhook endpoint |
| `/webhook/radarr` | POST | Radarr-specific webhook |
| `/webhook/sonarr` | POST | Sonarr-specific webhook |

## Decision Flow

For each imported movie or episode:

1. **Skip immediately** if:
   - Event is not `Download`/`Grab`
   - Series type is `anime` (Sonarr)
   - Item has an excluded tag (default: `anime`)
   - Item is unmonitored
   - Audio track is Portuguese

2. **Step A - Embedded subtitles**:
   - Run `ffprobe` on the media file
   - English is covered by a full-dialogue English track (text or image-based)
   - PT-BR is covered by a full-dialogue Portuguese track (`por`, `pt`, `pob`, `pt-BR`, Brazilian, or Iberian `pt-PT`)
   - Forced tracks and commentary tracks (`commentary` / `comentário`, or the comment disposition) are ignored
   - Hearing-impaired / SDH tracks still count
   - If every required language is already embedded → **KEEP** (Bazarr is not queried)

3. **Step B - Bazarr+ providers**:
   - Query Bazarr only for languages still missing after Step A
   - Wait for Bazarr to sync the new item
   - Query provider results (excluding `whisperai` and forced subs)
   - A language is covered when a candidate for that language meets the minimum score threshold
   - If every required language is covered → **KEEP**

4. **Step C - Reject with retry cap**:
   - Retry state is stored per movie id or episode id
   - After `attempts >= MAX_RETRIES`, **KEEP** the current file (Whisper if English is missing, otherwise `keep_pt_br_via_translation`)
   - Before rejecting, search Radarr/Sonarr for a usable alternative release that is not the current grab, not already blocklisted, and not a title already rejected for that item
   - A release is usable when `approved` is true, or when every rejection is only about the file already on disk. Radarr v7.1 and Sonarr v4 emit those existing-file reasons from `UpgradeDiskSpecification`, including `Existing file meets cutoff`, equal or higher quality/revision, custom format score, and upgrades not allowed. After the current file is deleted, those cutoff rejections no longer apply, and `POST /api/v3/release` still grabs the cached search result by `guid` and `indexerId` without requiring `approved`.
   - Any other rejection still disqualifies the release: blocklisted, quality not wanted in the profile, custom format score below the profile minimum (including an AV1 ban), unable to parse, unknown movie or series, size limits, already in queue, no seeders, and anything unrecognized. Rejections may be strings or objects with a `reason` or `message` field.
   - Titles are compared after normalization, so the same release name from another indexer is excluded. Rejected titles are stored per movie id or episode id in `state.json`.
   - Search Bazarr first. A usable release is chosen only when there is evidence that it improves subtitle coverage. Evidence is either a Bazarr provider result whose `release_info` matches the alternative's release group and source, or an alternative title that explicitly names the needed subtitle language. Bare `MULTi`, `multisub`, and `multi-subs` are not language evidence, and a language word that describes audio (`dubbed`, `dual audio`) is not subtitle evidence. The release group must match as a whole token after stripping media or subtitle extensions. Bazarr+ scores and `matches` are computed against the current file, so a matching subtitle is not required to meet `MIN_SCORE_MOVIE` or `MIN_SCORE_EPISODE`; a subtitle made for the alternative can score low against the current file. A streaming WEB-DL custom format is not evidence.
   - Replace only when that evidence covers every language the current file already covers and at least one missing language. Rank qualifying releases by languages covered, then custom format score, quality, and seeders.
   - This evidence is a prediction, not a guarantee. The import check still runs after the replacement is imported.
   - If Bazarr is unreachable or its search errors, **KEEP** the current file. A search error is never treated as "no subtitles".
   - If no usable alternative exists:
     - **KEEP** the current file with reason `keep_no_alternative`
     - Do not delete or blocklist
     - If English is covered and only PT-BR is missing, note PT-BR via translation
     - If English is missing, add the item to the Whisper fallback queue
   - If usable alternatives exist but none has evidence of better coverage, **KEEP** the current file with reason `keep_no_better_alternative` and log why each alternative was passed over. Missing English still goes to the Whisper queue, and missing PT-BR with English covered is noted for translation.
   - If a qualifying alternative exists and `attempts < MAX_RETRIES`:
     - For Sonarr, list every episode linked to the current `episodeFileId`. If the file covers more than one episode, or that list cannot be read, keep the file with `keep_multi_episode_file`. A season pack that imported one file per episode is still handled one file at a time. The same check runs again just before delete.
     - Snapshot the current grab-history ids for that movie or episode
     - Grab the best qualifying alternative directly (`POST /api/v3/release`) while the current file is still in place. Radarr and Sonarr cache the interactive search for 30 minutes and `POST /release` does not re-check `approved` or the cutoff rejection.
     - Confirm the grab from the queue, or from a grab-history id that was not in the snapshot. A later `downloadFailed` event for that download id is not success.
     - Re-check the queue and new history before every retry, so a timeout after a successful grab does not grab twice
     - If the `POST` succeeded, wait about 30 seconds for the queue or history before retrying that same release. The wait stops on SIGTERM. A successful `POST` that is still unconfirmed does not move on to a different release. The current file is kept.
     - If the grab cannot be confirmed, keep the current file and finish as a keep. Do not delete it.
     - Only after the grab is confirmed, delete the original file and set the movie or episode monitored again. If a fast download already imported a different file, do not delete that new file. If import is blocked because the old file is still present, delete the old file so the import can proceed.
     - Do not call `POST /history/failed/{id}`. That endpoint marks the release failed and, when automatic redownload is enabled, starts an unrestricted movie or episode search.
     - If that grab fails, retry it, then grab another release that already passed the same evidence rules
     - Do not run an unrestricted `MoviesSearch` / `EpisodeSearch`, which could grab a release that never passed the evidence check
     - After the file is deleted, keep the pending job until the replacement imports. If that download fails, grab another evidence-qualified release or record the job as unresolved. A watching job that is neither queued nor imported is given a bounded wait, then the same recovery runs. The wait does not expire while the replacement is still queued.
     - An item with an active pending job is not skipped for being unmonitored. The service monitors it again so the replacement import can be checked.

5. **Season packs**:
   - A Sonarr import is a season pack when several episodes share a `downloadId`, or the release title parses as a full season (`S01` with no episode number). The first episode is held as soon as grab history for that download id covers more than one episode, so the pack is not swapped one episode at a time.
   - The grouping is stored in `pending_jobs.json` under `season_pack:<seriesId>:<season>:<downloadId>`. Separate downloads stay in separate jobs. A job that has already grabbed a replacement is never reset to collecting. A late file from the original download is recorded without changing the step. Evaluation waits until grab history for that download id matches the imported episodes, or until `PACK_COMPLETE_WAIT_SECONDS`. Quiet time alone does not start evaluation while that download is still in the queue importing. A restart resumes the same job.
   - Anime and excluded tags are still skipped. Unmonitored episodes from the pack are recorded and left unmonitored. They are not counted in the coverage trigger. A single-episode swap still never touches a file linked to more than one episode.
   - Each monitored episode is checked for English and PT-BR. Bazarr provider searches are spaced by `BAZARR_SEARCH_INTERVAL_SECONDS`. A Bazarr error keeps the pack.
   - If more than half of the evaluated monitored episodes lack coverage, the service searches `GET /api/v3/release?seriesId=&seasonNumber=` and keeps only full-season releases. Both query parameters are required: on Sonarr v4.0.20.3014, `seriesId` alone falls through to the RSS feed. If the season search result lists mapped episode numbers, those numbers must include every episode the original pack still owns.
   - The same evidence rules apply. The pack title must match Bazarr subtitle release names by release group and source. The pack must improve coverage for more than half of the lacking episodes. An episode that already has coverage must still be evidenced for every language it has, because the replacement file is not assumed to keep the old tracks. Otherwise there is no pack swap.
   - A chosen pack swap replaces every episode the original pack still owns, including episodes that already have subtitles and unmonitored episodes. The monitored flag is left as it was. A file whose latest import history belongs to a different download is left alone.
   - The getter does not ignore the replacement download. On v4.0.20.3014, ignore calls `StopTracking`, and `QueueService` builds `GET /queue` only from trackable downloads. `DownloadIsTrackable` returns false for `Ignored`, so the ignored item disappears from the default queue both while it is downloading and after it finishes. `CompletedDownloadService.Check` and `FailedDownloadService.Check` also run only for `Downloading` and `ImportBlocked`, so an ignored download is not marked failed by Sonarr. The getter would then have to guess completion from files that may still be unpacking, or wait for the download timeout. `GET /manualimport?downloadId=` also returns an empty list when `TrackedDownloadService.Find` has no cached item, which is the case after ignore until the next refresh and after a Sonarr restart until that refresh. Manual import history gets its `downloadId` from the tracked download client item. Without that item, the success check cannot rely on the download id.
   - Instead, the replacement stays tracked. The getter reads every queue page, because the default page size is 10 and a live queue can put an `importPending` row on a later page. Episode history is read newest first, across every page. The download counts as finished only when `trackedDownloadState` is `importPending`, `importBlocked`, `importing`, or `imported`. Client status `completed` alone is not enough. A failed download leaves every old file in place.
   - Sonarr can still auto-import a completed download before the getter checks it. `UpgradeSpecification` rejects a file only when the new file ranks worse. Episodes whose import history already has the replacement download id count as done. The getter then imports the rest. The pack is grabbed only after the season search result covers the original pack. If Sonarr imports only part of the pack and the listing cannot supply the missing episodes, the job is marked unresolved and lists those episodes. An empty listing after that partial import does the same, and `/status` keeps the leftover download id and path.
   - The pack is grabbed once while the current files stay in place. The grab intent and the queue and history ids seen before the grab are saved first. A restart reconciles a grab that already succeeded and does not post it again.
   - A late file from the original pack is added to the replacement list before the completeness check and again before `ManualImport`. A job saved with only the lacking episodes has that list recomputed for the whole pack. If a late episode arrives after import started and cannot be imported, the job is marked unresolved with that episode listed.
   - After the download, and before `ManualImport`, the usable listing plus episodes already imported from the replacement download must cover every episode the original pack still owns. Usable means the right series and season, not a sample, and only existing-file rejections. A multi-episode file is replaced only when the new files cover every episode of that file. If any episode is missing and none of the replacement has been imported, the getter imports nothing, keeps the whole old pack, logs `keep_incomplete_pack`, excludes that alternative, and counts the attempt. If that replacement is still in the queue, it is removed with `blocklist=true&skipRedownload=true`. A torrent is left in the download client so seeding is not stopped. A usenet item can be removed from the client. The decision and `/status` record the leftover download id and path. On v4.0.20.3014 that queue removal calls `FailedDownloadService.MarkAsFailed(trackedDownload, skipRedownload)`. `RedownloadFailedDownloadService.Handle` returns immediately when `SkipRedownload` is true, so no `EpisodeSearch` or `SeasonSearch` is queued. `POST /history/failed/{id}` does not pass `skipRedownload` and is not used. Queue removal is limited to the getter's replacement download id.
   - `ManualImport` skips the import decision engine. `ImportApprovedEpisodes` then replaces an existing file through `UpgradeMediaFileService.UpgradeEpisodeFile`, which deletes the old file with reason `Upgrade`, so the episode stays monitored. An empty listing keeps the old files. `listing_next_check_at` is checked before the listing is fetched, and the empty listing is retried with backoff for up to `PACK_LISTING_WAIT_SECONDS`. A different file id alone is not success.
   - The `ManualImport` command id is saved and polled. No second command is posted while that command is queued or started. If the command lookup fails with something other than 404, the getter waits for the next pass. After the command finishes, only episodes that do not yet have an import-history row for the replacement download id are submitted again. At most 3 submissions are made, with delays of 1, 5, and 15 minutes, within `PACK_IMPORT_WAIT_SECONDS`. A missing command id after a restart checks that import history, and a running `ManualImport`, before posting again. The replacement counts as successful only when every original-pack episode has an import-history row for the replacement download id. If it ends partly done, the job is marked unresolved and the log lists episodes that are still from the old pack or have no file. Episodes with no file use the evidence-restricted single-episode path.
   - The replacement pack's own import is recognised by download id, evaluated once, and the job is cleared. Retry counts are stored per season, so two packs cannot swap forever past `MAX_RETRIES`.
   - If half or fewer monitored episodes lack coverage, or no better pack exists, each lacking episode uses the normal single-episode path.
   - Sonarr v4.0.20.3014 cannot blocklist an already imported pack without a redownload. `POST /api/v3/history/failed/{id}` calls `MarkAsFailed` and does not pass `skipRedownload`. `RedownloadFailedDownloadService` then starts an unrestricted season search when automatic redownload is enabled. The blocklist API can only list or delete entries. The old pack title stays excluded in the getter's own state, and the decision log records `getter_exclusion_only`. Global Sonarr settings are not changed.
   - `/status` lists the pack job with the other pending replacements. Pack decisions include per-episode coverage.

Each decision records per-language detail in `decisions.log` and `/status` `recent_decisions`: for `en` and `pt-BR`, the source is an embedded track (`index`/`codec`), a Bazarr provider (`provider`/`score`), or `missing`.

## Persistent Files

All stored in `/config`:

- `state.json` - Retry counts and rejected release titles per item. Older files without `rejected_releases` still load.
- `decisions.log` - Structured log of all decisions (JSONL)
- `whisper_queue.jsonl` - Items marked for local Whisper processing
- `webhook_queue.json` - Download webhooks that were accepted and not yet finished. They are restored after a restart.
- `pending_jobs.json` - Replacement jobs keyed by `movie:<id>`, `episode:<id>`, or `season_pack:<seriesId>:<season>:<downloadId>`. An older single `pending_job.json` is migrated into this file. Each job stores the grab-history ids seen before the grab. Only a new history id or download id counts as this attempt. `/status` lists every pending job. If the file is gone and the replacement download failed, the service tries another evidence-qualified release or records the job as unresolved.

## Shutdown

`docker stop` sends SIGTERM to the Python process. The service stops accepting webhooks, starts no new jobs, and exits within a few seconds when it is idle or waiting. An unfinished webhook stays in `webhook_queue.json`. A stop during grab, delete, or download resumes that item's job without grabbing twice and without dropping another item's job.

## Unraid Template

For Unraid Community Applications, use these container settings:

- **Repository**: `ghcr.io/dlfraga/arr-subs-getter:latest`
- **Network Type**: Bridge
- **Port**: `8787` → `8787`
- **Volume**: `/mnt/user/appdata/subtitle-check` → `/config`
- **Volume**: `/mnt/user/data` → `/data` (Read Only)
- **Environment Variables**: See table above

## Development

### Running Tests

```bash
pip install -r requirements-dev.txt
pytest tests/ -v
```

### Running Locally

```bash
export RADARR_API_KEY=your-key
export SONARR_API_KEY=your-key
export BAZARR_API_KEY=your-key
export DRY_RUN=true
python -m src
```

### Building Docker Image

```bash
docker build -t arr-subs-getter .
```

## License

MIT
