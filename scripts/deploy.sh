#!/usr/bin/env sh
# Update KP Gap Finder on the VPS and clean up after the build.
# Usage (in the project folder):  sh scripts/deploy.sh
set -eu

cd "$(dirname "$0")/.."

echo "==> Pulling the latest code"
git pull --ff-only

echo "==> Building and restarting"
docker compose up -d --build

# Every rebuild leaves the previous image behind as <none>. Remove those (only images
# not used by any container) and build cache older than a week, so disk usage stays flat.
# This touches only unused images: Traefik and other running containers are not affected.
echo "==> Removing old images and build cache"
docker image prune -f
docker builder prune -f --filter "until=168h"

echo "==> Status"
docker compose ps
echo
echo "Disk used by Docker:"
docker system df
