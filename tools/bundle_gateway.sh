#!/usr/bin/env bash
# Build the dashboard and bundle hazardmesh-gateway for the Condense upload (DEPLOY-RECIPE step 3: upload a tarball,
# Dockerfile at the app root, Condense builds it on Publish; there is no repo around it, so web/ cannot be built there).
#   tools/bundle_gateway.sh [out.tgz]       default: gateway.tgz in the current directory
# Steps: npm ci + npm run build in web/ -> copy web/dist into services/gateway/static/ -> tar the app folder.
set -euo pipefail
REPO="$(cd "$(dirname "$0")/.." && pwd)"
OUT="${1:-$PWD/gateway.tgz}"
GW="$REPO/services/gateway"

cd "$REPO/web"
[ -d node_modules ] || npm ci --no-audit --no-fund
npm run build

# Fresh copy: remove the old build but keep the two tracked placeholder files.
find "$GW/static" -mindepth 1 ! -name .gitignore ! -name .gitkeep -exec rm -rf {} +
cp -R "$REPO/web/dist/." "$GW/static/"
if grep -rqiE 'x-demo-token|demo/inject' "$GW/static"; then
  echo "refusing: the UI build mentions the demo inject" >&2; exit 1
fi

chmod -R a+rX "$GW/static" "$GW/hazardmesh_gateway"   # uploaded files keep Mac modes; the image runs as non-root
COPYFILE_DISABLE=1 tar -C "$GW" --exclude __pycache__ --exclude .pytest_cache --exclude static/.gitignore \
  --exclude static/.gitkeep -czf "$OUT" Dockerfile .dockerignore requirements.txt README.md hazardmesh_gateway static
echo "bundle: $OUT ($(du -h "$OUT" | cut -f1)); static files: $(find "$GW/static" -type f ! -name '.git*' | wc -l | tr -d ' ')"
echo "Condense IDE: upload, then: tar xzf $(basename "$OUT") && rm $(basename "$OUT") && chmod -R a+rX ."
