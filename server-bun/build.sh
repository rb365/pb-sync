#!/usr/bin/env bash
# Builds the server as one executable (it contains Bun): ./build.sh [out]
set -euo pipefail
cd "$(dirname "$0")"
out="${1:-pbsync-server-bun}"
bun build --compile --minify-syntax --sourcemap=inline --define "BUILD_ID=\"$(date +%s%N | sha256sum | cut -c1-12)\"" src/main.ts src/pbsync/worker.ts src/thread.ts --outfile "$out"
