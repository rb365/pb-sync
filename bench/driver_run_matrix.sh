#!/usr/bin/env bash
# SQLite driver comparison: the same server built on modernc.org/sqlite (pure Go, the
# default) and on github.com/mattn/go-sqlite3 (C; server/build.sh c). One workspace per user,
# 500 users. Results: results-driver/
# (The file name contains "run_matrix.sh" on purpose: other work on this machine waits
# while a process matching that name exists.)
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
OUT="$ROOT/results-driver"
WORK="${WORK:-/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/bench-work}"
SERVE="serve --dev=false --http=127.0.0.1:{port} --dir={dir} --sync={sync} --mode={mode} --rules={rules}"
GC="--group-commit 32 --prepare"
L="-workspaces 500 -agents 500 -conversations 20 -messages 20 -fast-login"
ulimit -n 20000 || exit 1
mkdir -p "$WORK" "$OUT"
run() { # bin label flags scenario rep extra...
  local bin="$1" label="$2" flags="$3" sc="$4" rep="$5"; shift 5
  pkill -f "pbsync-server[-a-z]* serve" 2>/dev/null && sleep 3
  timeout 900 "$HERE/bin/pbsyncbench" run -system pbsync-incremental -label "$label" -scenario "$sc" -n 500 -rep "$rep" \
    -pb-serve-args "$SERVE $flags" -out "$OUT" -work "$WORK" -server-bin "$HERE/bin/$bin" $L "$@" > "$WORK/last-driver.log" 2>&1
  echo "rep $rep $sc $label exit=$? | $(grep -E 'latency ms|headline|server cpu' "$WORK/last-driver.log" | tr '\n' ' ' | tr -s ' ' | cut -c1-260)"
}
for rep in 1 2 3; do
  for d in "pbsync-server|modernc" "pbsync-server-mattn|mattn"; do
    bin="${d%%|*}"; name="${d#*|}"
    run "$bin" "$name" "" s4 "$rep" -connect-parallel 1 -k 32 -x 20000
    run "$bin" "$name-gc" "$GC" s4 "$rep" -connect-parallel 1 -k 32 -x 20000
    run "$bin" "$name" "" s1 "$rep" -connect-parallel 1 -rate 800 -duration 15 -s1-writers 32
    run "$bin" "$name-gc" "$GC" s1 "$rep" -connect-parallel 1 -rate 800 -duration 15 -s1-writers 32
    run "$bin" "$name" "" s2 "$rep"
  done
done
true
