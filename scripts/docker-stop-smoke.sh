#!/bin/bash
# Build is expected to have produced IMAGE. Start it, wait until healthy, then
# require docker stop to exit 0 well under Docker's grace period.
set -euo pipefail

IMAGE="${1:-arr-subs-getter:smoke}"
NAME="arr-subs-getter-stop-smoke"
CONFIG_DIR="$(mktemp -d)"

cleanup() {
  docker rm -f "$NAME" >/dev/null 2>&1 || true
  # The container writes /config as PUID 99, so the runner user may not own those files.
  rm -rf "$CONFIG_DIR" 2>/dev/null || sudo rm -rf "$CONFIG_DIR" || true
}
trap cleanup EXIT

docker rm -f "$NAME" >/dev/null 2>&1 || true
docker run -d --name "$NAME" \
  -e DRY_RUN=true \
  -e RADARR_API_KEY=smoke \
  -e SONARR_API_KEY=smoke \
  -e BAZARR_API_KEY=smoke \
  -v "$CONFIG_DIR:/config" \
  "$IMAGE" >/dev/null

for _ in $(seq 1 40); do
  if docker exec "$NAME" python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8787/health')" >/dev/null 2>&1; then
    break
  fi
  sleep 0.25
done

docker exec "$NAME" python -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8787/health')" >/dev/null

START="$(date +%s%N)"
docker stop -t 30 "$NAME" >/dev/null
END="$(date +%s%N)"
ELAPSED_MS=$(( (END - START) / 1000000 ))
CODE="$(docker inspect -f '{{.State.ExitCode}}' "$NAME")"

echo "docker stop elapsed_ms=${ELAPSED_MS} exit_code=${CODE}"
if [ "$CODE" != "0" ]; then
  echo "container did not exit cleanly" >&2
  docker logs "$NAME" >&2 || true
  exit 1
fi
if [ "$ELAPSED_MS" -ge 10000 ]; then
  echo "docker stop took ${ELAPSED_MS}ms, expected well under 30s and about 10s" >&2
  exit 1
fi
