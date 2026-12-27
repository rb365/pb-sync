#!/usr/bin/env bash
# Many-users test: N clients spread over W workspaces (N/W users each), prototype only.
# Variants of the same server binary:
#   pbsync-incremental          default flags
#   pbsync-incremental-noindex  --index=off (every log entry tested against every subscription)
#   pbsync-incremental-gc       --group-commit 32 --prepare
# Results: results-big/ (S1 at RATE, S2, S3, S4) and results-big/rate-R for other S1 rates.
#
# (The file name contains "run_matrix.sh" on purpose: other work on this machine waits
# while a process matching that name exists.)
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
N="${N:-10000}"
W="${W:-2000}"
REPS="${REPS:-1 2}"
WORK="${WORK:-/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/bench-work}"
SERVE="serve --dev=false --http=127.0.0.1:{port} --dir={dir} --sync={sync} --mode={mode} --rules={rules}"

ulimit -n 20000 || exit 1
mkdir -p "$WORK"

run() { # out label flags scenario rep extra...
  local out="$1" label="$2" flags="$3" sc="$4" rep="$5"; shift 5
  pkill -f "pbsync-server serve" 2>/dev/null && sleep 3
  mkdir -p "$out"
  local start; start=$(date +%s)
  timeout 1800 "$HERE/bin/pbsyncbench" run -system pbsync-incremental -label "$label" -scenario "$sc" \
    -n "$N" -rep "$rep" -workspaces "$W" -agents "$N" -conversations 10 -messages 10 -fast-login \
    -login-parallel 32 -phase-timeout 1200 -pb-serve-args "$SERVE $flags" \
    -out "$out" -work "$WORK" -server-bin "$HERE/bin/pbsync-server" "$@" > "$WORK/last-big.log" 2>&1
  local code=$?
  echo "rep $rep N=$N W=$W $sc $label $* exit=$code $(( $(date +%s) - start ))s | $(grep -E 'writes:|deliveries|latency ms|headline|server cpu|rss' "$WORK/last-big.log" | tr '\n' ' ' | tr -s ' ' | cut -c1-420)"
  [ $code -ne 0 ] && tail -4 "$WORK/last-big.log" | sed 's/^/    /'
}

for rep in $REPS; do
  for v in "pbsync-incremental|" "pbsync-incremental-noindex|--index=off" "pbsync-incremental-gc|--group-commit 32 --prepare"; do
    label="${v%%|*}"; flags="${v#*|}"
    run "$ROOT/results-big/rate-200" "$label" "$flags" s1 "$rep" -rate 200 -duration 15 -s1-writers 32 -connect-parallel 16
    run "$ROOT/results-big/rate-800" "$label" "$flags" s1 "$rep" -rate 800 -duration 15 -s1-writers 32 -connect-parallel 16
  done
  for v in "pbsync-incremental|" "pbsync-incremental-gc|--group-commit 32 --prepare"; do
    label="${v%%|*}"; flags="${v#*|}"
    run "$ROOT/results-big" "$label" "$flags" s2 "$rep"
    run "$ROOT/results-big" "$label" "$flags" s3 "$rep"
    run "$ROOT/results-big" "$label" "$flags" s4 "$rep" -k 32 -x 20000 -connect-parallel 16
  done
done
true
