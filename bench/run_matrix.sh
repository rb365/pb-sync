#!/usr/bin/env bash
# Full benchmark matrix as actually run for the report.
#
# Differences from run_all.sh:
#   - S1 and S4 connect clients one at a time (-connect-parallel 1) for every system, so the
#     steady-state numbers do not include the cost of a simultaneous connect. Meteor 3.6.1
#     does not share observers between identical subscriptions that arrive at the same
#     moment, which would otherwise inflate its steady-state CPU and memory.
#   - S2 and S3 connect all clients at once (the default): that is what they measure.
#
#   REPS="1 2 3 4 5" NS="100 500" SYSTEMS="..." SCENARIOS="..." RESULTS=dir ./run_matrix.sh
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
REPS="${REPS:-1 2 3 4 5}"
NS="${NS:-100 500}"
SCENARIOS="${SCENARIOS:-s1 s2 s3 s4}"
SYSTEMS="${SYSTEMS:-pbsync-incremental pbsync-rerun pocketbase-join pocketbase-simple meteor}"
RESULTS="${RESULTS:-$ROOT/results}"
WORK="${WORK:-/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/bench-work}"
BUNDLE="$ROOT/baselines/meteor-build/bundle"
export PATH="$HOME/.meteor:$PATH" METEOR_ALLOW_SUPERUSER=1

ulimit -n 20000 || exit 1
mkdir -p "$RESULTS" "$WORK"
leftovers() { pgrep -f "pbsync-server serve|main.js|mongod --replSet" >/dev/null 2>&1; }

for rep in $REPS; do
  for n in $NS; do
    for sc in $SCENARIOS; do
      for sys in $SYSTEMS; do
        if leftovers; then
          echo "!! leftover server processes; killing" >&2
          pkill -f "pbsync-server serve|main.js|mongod --replSet"; sleep 3
        fi
        extra=""
        case "$sc" in s1|s4) extra="-connect-parallel 1" ;; esac
        start=$(date +%s)
        timeout 1500 "$HERE/bin/pbsyncbench" run -system "$sys" -scenario "$sc" -n "$n" -rep "$rep" \
          -out "$RESULTS" -work "$WORK" -server-bin "$HERE/bin/pbsync-server" \
          -meteor-bundle "$BUNDLE" -meteor-seed "$ROOT/baselines/meteor-seed/seed.mjs" \
          -phase-timeout 1200 $extra > "$WORK/last-run.log" 2>&1
        code=$?
        echo "rep $rep N=$n $sc $sys exit=$code $(( $(date +%s) - start ))s | $(grep -E 'latency ms|headline' "$WORK/last-run.log" | tr '\n' ' ' | cut -c1-230)"
        [ $code -ne 0 ] && tail -5 "$WORK/last-run.log" | sed 's/^/    /'
      done
    done
  done
done
