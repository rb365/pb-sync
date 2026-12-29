#!/usr/bin/env bash
# Build comparison: the binaries measured in RESULTS.md (plain go build, dynamically
# linked) against the ones server/build.sh makes now (static; C build with defensive mode;
# with presence and the heartbeat). One workspace per user, 500 users. Results: results-build/
# PART=go runs a follow-up for the pure-Go build only (rounds 4-8), which adds a third
# binary: today's code built the old way (plain go build), to tell the effect of the code
# changes from the effect of building without cgo.
# PART=big compares old and new at 10,000 connections (10,000 users in 2,000 workspaces,
# 200 writes/s for 15 s), because the heartbeat touches every connection.
#
# PART=fixes compares the build before the review fixes of 28 December (REST lock, crash
# recovery, session checks, tracked lookups) with the build after them: one workspace per
# user, the shared workspace (where every client also subscribes to a conversation, whose
# query uses a tracked lookup), and 10,000 connections. Results: results-fixes/
# The same comparison serves any later before/after pair: set BEFORE_C, AFTER_C, BEFORE_GO,
# AFTER_GO (binaries in bench/bin) and OUTDIR (a folder under the repository root).
# ONLY=gcburst runs just the group-commit burst of the C builds, for more rounds of the
# cell with the widest spread (for example REPS="4 5 6 7 8 9 10 11").
#
# The binaries in bench/bin:
#   pbsync-server, pbsync-server-mattn       commit 3295867: go build / go build -tags mattn
#   pbsync-server-gostatic, -cstatic         commit 8a59a03: server/build.sh go / c
#   pbsync-server-godyn                      commit 8a59a03: go build
#   pbsync-server-gofix, -cfix               the commit that adds PART=fixes: server/build.sh go / c
# (The file name contains "run_matrix.sh" on purpose: other work on this machine waits
# while a process matching that name exists.)
set -uo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
OUT="$ROOT/results-build"
WORK="${WORK:-/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/bench-work}"
SERVE="serve --dev=false --http=127.0.0.1:{port} --dir={dir} --sync={sync} --mode={mode} --rules={rules}"
GC="--group-commit 32 --prepare"
L="-workspaces 500 -agents 500 -conversations 20 -messages 20 -fast-login"
N=500
if [ "${PART:-all}" = big ]; then
  L="-workspaces 2000 -agents 10000 -conversations 10 -messages 10 -fast-login -login-parallel 32 -phase-timeout 1200"
  N=10000
fi
ulimit -n 20000 || exit 1
mkdir -p "$WORK" "$OUT"
run() { # bin label flags scenario rep extra...
  local bin="$1" label="$2" flags="$3" sc="$4" rep="$5"; shift 5
  pkill -f "pbsync-server[-a-z]* serve" 2>/dev/null && sleep 3
  timeout 1800 "$HERE/bin/pbsyncbench" run -system pbsync-incremental -label "$label" -scenario "$sc" -n "$N" -rep "$rep" \
    -pb-serve-args "$SERVE $flags" -out "$OUT" -work "$WORK" -server-bin "$HERE/bin/$bin" $L "$@" > "$WORK/last-build.log" 2>&1
  echo "rep $rep $sc $label exit=$? | $(grep -E 'latency ms|headline|server cpu' "$WORK/last-build.log" | tr '\n' ' ' | tr -s ' ' | cut -c1-260)"
}
if [ "${PART:-all}" = fixes ]; then
  OUT="$ROOT/${OUTDIR:-results-fixes}"; mkdir -p "$OUT"
  BC="${BEFORE_C:-pbsync-server-cstatic}"; AC="${AFTER_C:-pbsync-server-cfix}"
  BG="${BEFORE_GO:-pbsync-server-gostatic}"; AG="${AFTER_GO:-pbsync-server-gofix}"
  ISO="$L"; BIG="-workspaces 2000 -agents 10000 -conversations 10 -messages 10 -fast-login -login-parallel 32 -phase-timeout 1200"
  for rep in ${REPS:-1 2 3}; do
    for d in "$BC|c-before" "$AC|c-after"; do
      bin="${d%%|*}"; name="${d#*|}"
      L="$ISO"; N=500
      if [ "${ONLY:-}" = gcburst ]; then
        run "$bin" "$name-gc" "$GC" s4 "$rep" -connect-parallel 1 -k 32 -x 20000
        continue
      fi
      run "$bin" "$name" "" s4 "$rep" -connect-parallel 1 -k 32 -x 20000
      run "$bin" "$name-gc" "$GC" s4 "$rep" -connect-parallel 1 -k 32 -x 20000
      run "$bin" "$name-gc" "$GC" s1 "$rep" -connect-parallel 1 -rate 800 -duration 15 -s1-writers 32
      L=""; N=500
      run "$bin" "$name" "" s1 "$rep" -connect-parallel 1
      run "$bin" "$name" "" s4 "$rep" -connect-parallel 1
      run "$bin" "$name" "" s2 "$rep"
    done
    [ "${ONLY:-}" = gcburst ] && continue
    for d in "$BG|go-before" "$AG|go-after"; do
      bin="${d%%|*}"; name="${d#*|}"
      L="$ISO"; N=500
      run "$bin" "$name-gc" "$GC" s4 "$rep" -connect-parallel 1 -k 32 -x 20000
    done
  done
  [ "${ONLY:-}" = gcburst ] && exit 0
  for rep in ${BIGREPS:-1 2}; do
    for d in "$BC|c-before" "$AC|c-after"; do
      bin="${d%%|*}"; name="${d#*|}"
      L="$BIG"; N=10000
      run "$bin" "$name" "" s1 "$rep" -rate 200 -duration 15 -s1-writers 32 -connect-parallel 16
    done
  done
  exit 0
fi
if [ "${PART:-all}" = go ]; then
  for rep in 4 5 6 7 8; do
    for d in "pbsync-server|go-old" "pbsync-server-godyn|go-cur-dyn" "pbsync-server-gostatic|go-new"; do
      bin="${d%%|*}"; name="${d#*|}"
      run "$bin" "$name-gc" "$GC" s4 "$rep" -connect-parallel 1 -k 32 -x 20000
    done
  done
  exit 0
fi
if [ "${PART:-all}" = big ]; then
  for rep in ${REPS:-1 2}; do
    for d in "pbsync-server|go-old" "pbsync-server-gostatic|go-new" "pbsync-server-cstatic|c-new"; do
      bin="${d%%|*}"; name="${d#*|}"
      run "$bin" "$name" "" s1 "$rep" -rate 200 -duration 15 -s1-writers 32 -connect-parallel 16
    done
  done
  exit 0
fi
for rep in 1 2 3; do
  for d in "pbsync-server-mattn|c-old" "pbsync-server-cstatic|c-new"; do
    bin="${d%%|*}"; name="${d#*|}"
    run "$bin" "$name" "" s4 "$rep" -connect-parallel 1 -k 32 -x 20000
    run "$bin" "$name-gc" "$GC" s4 "$rep" -connect-parallel 1 -k 32 -x 20000
    run "$bin" "$name-gc" "$GC" s1 "$rep" -connect-parallel 1 -rate 800 -duration 15 -s1-writers 32
    run "$bin" "$name" "" s2 "$rep"
  done
  for d in "pbsync-server|go-old" "pbsync-server-gostatic|go-new"; do
    bin="${d%%|*}"; name="${d#*|}"
    run "$bin" "$name-gc" "$GC" s4 "$rep" -connect-parallel 1 -k 32 -x 20000
  done
done
true
