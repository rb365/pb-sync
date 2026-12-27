#!/usr/bin/env bash
# Rate sweep: S1 (steady fan-out) at N clients for a list of write rates per system.
# Each rate gets its own results directory (results-sweep/rate-R) so runs at different
# rates are never summarized together. Rates above a system's measured burst capacity
# are left out of its list: they only measure how long the backlog takes to drain.
# (The file name contains "run_matrix.sh" on purpose: other work on this machine waits
# while a process matching that name exists.)
#
#   N=100 REPS="1 2 3" ./sweep_run_matrix.sh
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
N="${N:-100}"
REPS="${REPS:-1 2 3}"
DURATION="${DURATION:-15}"
OUT="${OUT:-$ROOT/results-sweep}"
SERVER_BIN="${SERVER_BIN:-$HERE/bin/pbsync-server}"
WORK="${WORK:-/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/bench-work}"
BUNDLE="$ROOT/baselines/meteor-build/bundle"
export PATH="$HOME/.meteor:$PATH" METEOR_ALLOW_SUPERUSER=1

declare -A RATES=(
  [pbsync-incremental]="${RATES_PBSYNC_INC:-5 50 100 200 400 800}"
  [pbsync-rerun]="${RATES_PBSYNC_RERUN:-5 50 100 200 400}"
  [pocketbase-simple]="${RATES_PB_SIMPLE:-5 50 100}"
  [pocketbase-join]="${RATES_PB_JOIN:-5 50 100}"
  [meteor-flat]="${RATES_METEOR_FLAT:-5 50 100 200}"
)
# Meteor was dropped from further runs at the user's request (memory use and run time);
# pass SYSTEMS="... meteor-flat" to include it.
SYSTEMS="${SYSTEMS:-pbsync-incremental pbsync-rerun pocketbase-simple pocketbase-join}"

ulimit -n 20000 || exit 1
mkdir -p "$OUT" "$WORK"

for rep in $REPS; do
  for sys in $SYSTEMS; do
    for rate in ${RATES[$sys]}; do
      pkill -f "pbsync-server serve|main.js|mongod --replSet" 2>/dev/null && sleep 3
      mkdir -p "$OUT/rate-$rate"
      start=$(date +%s)
      timeout 600 "$HERE/bin/pbsyncbench" run -system "$sys" -scenario s1 -n "$N" -rep "$rep" \
        -rate "$rate" -duration "$DURATION" -s1-writers 16 -connect-parallel 1 \
        -out "$OUT/rate-$rate" -work "$WORK" -server-bin "$SERVER_BIN" \
        -meteor-bundle "$BUNDLE" -meteor-seed "$ROOT/baselines/meteor-seed/seed.mjs" \
        > "$WORK/last-sweep.log" 2>&1
      code=$?
      echo "rep $rep N=$N rate=$rate $sys exit=$code $(( $(date +%s) - start ))s | $(grep -E 'writes:|deliveries|latency ms|server cpu' "$WORK/last-sweep.log" | tr '\n' ' ' | tr -s ' ' | cut -c1-330)"
      [ $code -ne 0 ] && tail -4 "$WORK/last-sweep.log" | sed 's/^/    /'
    done
  done
done
true
