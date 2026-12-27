#!/usr/bin/env bash
# Runs the full benchmark matrix sequentially: every system x scenario x N, REPS
# times, one run at a time. Each run seeds a fresh database and starts a fresh
# server (pbsyncbench does that itself) and writes one raw JSON file to
# ../results. At the end the summary table is printed.
#
#   ./run_all.sh                     # defaults below
#   REPS=5 NS="100 500" SYSTEMS="meteor" SCENARIOS="s1" ./run_all.sh
#   ./run_all.sh --build-only        # build everything, run nothing
#
# Extra flags for pbsyncbench can be given in EXTRA, e.g. EXTRA="-duration 30".
set -euo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
REPS="${REPS:-5}"
NS="${NS:-100 500}"
SCENARIOS="${SCENARIOS:-s1 s2 s3 s4}"
SYSTEMS="${SYSTEMS:-pbsync-incremental pbsync-rerun pocketbase-join pocketbase-simple meteor-flat}"
RESULTS="${RESULTS:-$ROOT/results}"
WORK="${WORK:-/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/bench-work}"
EXTRA="${EXTRA:-}"
METEOR_VERSION=3.6.1
DEV_BUNDLE="$HOME/.meteor/packages/meteor-tool/$METEOR_VERSION/mt-os.linux.x86_64/dev_bundle"
BUNDLE="$ROOT/baselines/meteor-build/bundle"
export PATH="$HOME/.meteor:$PATH" METEOR_ALLOW_SUPERUSER=1

# 500+ sockets per side: raise the open-file limit and check it took effect.
ulimit -n 65536 2>/dev/null || ulimit -n "$(ulimit -Hn)"
if [ "$(ulimit -n)" -lt 4096 ]; then echo "open-file limit too low: $(ulimit -n)" >&2; exit 1; fi
echo "open-file limit: $(ulimit -n)"

build() {
  echo "== build pbsync server (into bench/bin; PocketBase enables dev mode for binaries under /tmp)"
  (cd "$ROOT/server" && go build -o "$HERE/bin/pbsync-server" .)
  echo "== build load generator"
  (cd "$HERE" && go build -o "$HERE/bin/pbsyncbench" .)
  if [ ! -f "$BUNDLE/main.js" ] || [ -n "${REBUILD_METEOR:-}" ]; then
    echo "== build Meteor production bundle"
    rm -rf "$ROOT/baselines/meteor-build"
    (cd "$ROOT/baselines/meteor" && meteor build "$ROOT/baselines/meteor-build" --directory --server-only)
    # The bundle's own `npm install` fetches source-map-support from a github
    # tarball (blocked here); the dev bundle ships the identical server-lib
    # node_modules that `meteor run` uses, so use those.
    cp -a "$DEV_BUNDLE/server-lib/node_modules" "$BUNDLE/programs/server/node_modules"
  fi
  if [ ! -d "$ROOT/baselines/meteor-seed/node_modules" ]; then
    (cd "$ROOT/baselines/meteor-seed" && npm install)
  fi
}

build
[ "${1:-}" = "--build-only" ] && exit 0

mkdir -p "$RESULTS" "$WORK"
leftovers() { pgrep -f "pbsync-server serve|main.js|mongod --replSet" >/dev/null 2>&1; }
for rep in $(seq 1 "$REPS"); do
  for n in $NS; do
    for sc in $SCENARIOS; do
      for sys in $SYSTEMS; do
        if leftovers; then echo "server processes left over from a previous run; stop them first" >&2; exit 1; fi
        echo "== rep $rep N=$n $sc $sys"
        "$HERE/bin/pbsyncbench" run -system "$sys" -scenario "$sc" -n "$n" -rep "$rep" \
          -out "$RESULTS" -work "$WORK" -server-bin "$HERE/bin/pbsync-server" \
          -meteor-bundle "$BUNDLE" -meteor-seed "$ROOT/baselines/meteor-seed/seed.mjs" \
          $EXTRA || echo "!! run failed: rep $rep N=$n $sc $sys (JSON still written if the run got far enough)"
      done
    done
  done
done
"$HERE/bin/pbsyncbench" summarize "$RESULTS"
