# arr-subs-getter

A lightweight, production-ready Python webhook service for Unraid that validates subtitles on newly imported Radarr and Sonarr media. It automatically rejects and blocklists releases without acceptable subtitles (up to a configurable retry cap), then falls back to local Whisper processing.

## Features

- **Webhook receiver** for Radarr v7 and Sonarr v4 (`On Import` / `On Upgrade` events)
- **Embedded subtitle detection** via `ffprobe` (English and Portuguese, non-forced)
- **Bazarr+ v2.8.2 provider integration** to check available subtitles before rejecting
- **Automatic reject/blocklist/re-search** workflow with configurable retry cap
- **Whisper fallback queue** for items that exhaust retries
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
| `EXCLUDED_TAGS` | `anime` | Comma-separated tags to skip (case-insensitive) |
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
   - If non-forced English or Portuguese subtitles exist → **KEEP**

3. **Step B - Bazarr+ providers**:
   - Wait for Bazarr to sync the new item
   - Query provider results (excluding `whisperai` and forced subs)
   - If a subtitle meets the minimum score threshold → **KEEP**

4. **Step C - Reject with retry cap**:
   - If `attempts < MAX_RETRIES`:
     - Mark release as failed/blocklist
     - Delete imported file
     - Trigger new search
   - If `attempts >= MAX_RETRIES`:
     - **KEEP** file, mark for Whisper fallback

## Persistent Files

All stored in `/config`:

- `state.json` - Retry counts and rejected releases per item
- `decisions.log` - Structured log of all decisions (JSONL)
- `whisper_queue.jsonl` - Items marked for local Whisper processing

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
