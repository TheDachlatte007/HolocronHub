#!/usr/bin/env bash
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BRANCH="${GIT_BRANCH:-feat/morning-briefing}"
HEALTH_URL="${HEALTH_URL:-http://127.0.0.1:8787/api/health}"
LOCK_FILE="${REPO_DIR}/.git-auto-update.lock"

exec 9>"$LOCK_FILE"
flock -n 9 || exit 0

cd "$REPO_DIR"
git fetch --prune origin "$BRANCH"

LOCAL_SHA="$(git rev-parse HEAD)"
REMOTE_SHA="$(git rev-parse "origin/$BRANCH")"

if [ "$LOCAL_SHA" = "$REMOTE_SHA" ]; then
  exit 0
fi

if [ -n "${DOCKER_CMD:-}" ]; then
  read -r -a DOCKER <<< "$DOCKER_CMD"
elif docker info >/dev/null 2>&1; then
  DOCKER=(docker)
else
  DOCKER=(sudo -n /usr/bin/docker)
fi

echo "[$(date -Is)] Updating $REPO_DIR ($LOCAL_SHA -> $REMOTE_SHA)"
git pull --ff-only origin "$BRANCH"
"${DOCKER[@]}" compose build
"${DOCKER[@]}" compose up -d --remove-orphans

for _ in $(seq 1 30); do
  if curl -fsS "$HEALTH_URL" >/dev/null 2>&1; then
    echo "[$(date -Is)] Update healthy at $HEALTH_URL"
    exit 0
  fi
  sleep 2
done

echo "[$(date -Is)] Healthcheck failed at $HEALTH_URL" >&2
exit 1
