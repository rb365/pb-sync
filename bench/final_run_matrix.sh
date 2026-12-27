#!/usr/bin/env bash
# Final pass: every prototype number in RESULTS.md from one server build.
#   shared layout   (one workspace, PLAN.md sizes)        N=100, 500   -> results-final/shared
#   isolated layout (one workspace per user, C=20, M=20)  N=100, 500   -> results-final/iso
#   many users      (10,000 users in 2,000 workspaces)                 -> results-final/big[-rate-R]
# Variants of the same binary:
#   pbsync-incremental     default flags
#   pbsync-rerun           --mode=rerun (shared layout only)
#   pbsync-incremental-gc  --group-commit 32 --prepare
#   pbsync-incremental-noindex  --index=off (many users, S1 only)
#
# (The file name contains "run_matrix.sh" on purpose: other work on this machine waits
# while a process matching that name exists.)
set -uo pipefail

HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
OUT="${OUT:-$ROOT/results-final}"
WORK="${WORK:-/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/bench-work}"
SERVE="serve --dev=false --http=127.0.0.1:{port} --dir={dir} --sync={sync} --mode={mode} --rules={rules}"
PARTS="${PARTS:-shared iso big}"

ulimit -n 20000 || exit 1
mkdir -p "$WORK"

run() { # out system label flags scenario n rep extra...
  local out="$1" sys="$2" label="$3" flags="$4" sc="$5" n="$6" rep="$7"; shift 7
  pkill -f "pbsync-server serve" 2>/dev/null && sleep 3
  mkdir -p "$out"
  local start; start=$(date +%s)
  timeout 1800 "$HERE/bin/pbsyncbench" run -system "$sys" -label "$label" -scenario "$sc" -n "$n" -rep "$rep" \
    -phase-timeout 1200 -pb-serve-args "$SERVE $flags" \
    -out "$out" -work "$WORK" -server-bin "$HERE/bin/pbsync-server" "$@" > "$WORK/last-final.log" 2>&1
  local code=$?
  echo "$(basename "$out") rep $rep N=$n $sc $label exit=$code $(( $(date +%s) - start ))s | $(grep -E 'latency ms|headline' "$WORK/last-final.log" | tr '\n' ' ' | tr -s ' ' | cut -c1-200)"
  [ $code -ne 0 ] && tail -4 "$WORK/last-final.log" | sed 's/^/    /'
}

GC="--group-commit 32 --prepare"

for part in $PARTS; do
case "$part" in
shared)
  for rep in 1 2 3; do for n in 100 500; do for sc in s1 s2 s3 s4; do
    extra=""; case "$sc" in s1|s4) extra="-connect-parallel 1" ;; esac
    run "$OUT/shared" pbsync-incremental pbsync-incremental "" "$sc" "$n" "$rep" $extra
    run "$OUT/shared" pbsync-rerun pbsync-rerun "" "$sc" "$n" "$rep" $extra
    run "$OUT/shared" pbsync-incremental pbsync-incremental-gc "$GC" "$sc" "$n" "$rep" $extra
  done; done; done ;;
iso)
  for rep in 1 2 3; do for n in 100 500; do for sc in s1 s2 s3 s4; do
    extra=""; case "$sc" in s1) extra="-connect-parallel 1" ;; s4) extra="-connect-parallel 1 -k 32 -x 20000" ;; esac
    L="-workspaces $n -agents $n -conversations 20 -messages 20 -fast-login"
    run "$OUT/iso" pbsync-incremental pbsync-incremental "" "$sc" "$n" "$rep" $L $extra
    run "$OUT/iso" pbsync-incremental pbsync-incremental-gc "$GC" "$sc" "$n" "$rep" $L $extra
  done; done; done ;;
big)
  L="-workspaces 2000 -agents 10000 -conversations 10 -messages 10 -fast-login -login-parallel 32"
  for rep in 1 2; do
    for v in "pbsync-incremental|" "pbsync-incremental-gc|$GC"; do
      label="${v%%|*}"; flags="${v#*|}"
      for rate in 200 800; do
        run "$OUT/big-rate-$rate" pbsync-incremental "$label" "$flags" s1 10000 "$rep" $L -rate $rate -duration 15 -s1-writers 32 -connect-parallel 16
      done
      run "$OUT/big" pbsync-incremental "$label" "$flags" s2 10000 "$rep" $L
      run "$OUT/big" pbsync-incremental "$label" "$flags" s3 10000 "$rep" $L
      run "$OUT/big" pbsync-incremental "$label" "$flags" s4 10000 "$rep" $L -k 32 -x 20000 -connect-parallel 16
    done
    for rate in 200 800; do
      run "$OUT/big-rate-$rate" pbsync-incremental pbsync-incremental-noindex "--index=off" s1 10000 "$rep" $L -rate $rate -duration 15 -s1-writers 32 -connect-parallel 16
    done
  done ;;
esac
done
true
