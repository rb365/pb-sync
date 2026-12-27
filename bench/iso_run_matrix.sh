#!/usr/bin/env bash
# "One workspace per user" layout: W = N, so no two clients share a subscription and every
# write reaches exactly one reader. Per workspace: 20 open conversations (+5 closed), 20
# messages each.
#
# Part 1: scenarios S1..S4 for each system at each N (results-iso/).
# Part 2: write-rate sweep on S1 for the prototype (results-iso-sweep/rate-R/). With a
#         fan-out of one, this finds the write path's ceiling rather than the fan-out's.
#
# (The file name contains "run_matrix.sh" on purpose: other work on this machine waits
# while a process matching that name exists.)
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
REPS="${REPS:-1 2 3}"
NS="${NS:-100 500}"
SCENARIOS="${SCENARIOS:-s1 s2 s3 s4}"
SYSTEMS="${SYSTEMS:-pbsync-incremental pbsync-rerun pocketbase-simple}"
SWEEP_SYSTEMS="${SWEEP_SYSTEMS:-pbsync-incremental pbsync-rerun}"
SWEEP_N="${SWEEP_N:-500}"
SWEEP_RATES="${SWEEP_RATES:-200 800 1600 3200}"
WORK="${WORK:-/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/bench-work}"

ulimit -n 20000 || exit 1
mkdir -p "$WORK"

run() { # out_dir system scenario n rep extra...
  local out="$1" sys="$2" sc="$3" n="$4" rep="$5"; shift 5
  pkill -f "pbsync-server serve" 2>/dev/null && sleep 3
  mkdir -p "$out"
  local start; start=$(date +%s)
  timeout 900 "$HERE/bin/pbsyncbench" run -system "$sys" -scenario "$sc" -n "$n" -rep "$rep" \
    -workspaces "$n" -agents "$n" -conversations 20 -messages 20 -fast-login \
    -out "$out" -work "$WORK" -server-bin "$HERE/bin/pbsync-server" "$@" > "$WORK/last-iso.log" 2>&1
  local code=$?
  echo "rep $rep N=$n $sc $sys $* exit=$code $(( $(date +%s) - start ))s | $(grep -E 'writes:|deliveries|latency ms|headline|server cpu' "$WORK/last-iso.log" | tr '\n' ' ' | tr -s ' ' | cut -c1-330)"
  [ $code -ne 0 ] && tail -4 "$WORK/last-iso.log" | sed 's/^/    /'
}

for rep in $REPS; do
  for n in $NS; do
    for sc in $SCENARIOS; do
      for sys in $SYSTEMS; do
        extra=""
        case "$sc" in s1|s4) extra="-connect-parallel 1" ;; esac
        run "$ROOT/results-iso" "$sys" "$sc" "$n" "$rep" $extra
      done
    done
  done
done

for rep in $REPS; do
  for sys in $SWEEP_SYSTEMS; do
    for rate in $SWEEP_RATES; do
      run "$ROOT/results-iso-sweep/rate-$rate" "$sys" s1 "$SWEEP_N" "$rep" \
        -rate "$rate" -duration 15 -s1-writers 32 -connect-parallel 1
    done
  done
done
true
