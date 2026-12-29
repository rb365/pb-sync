#!/usr/bin/env bash
# Bun against Go: the cells and parameters of PART=fixes in build_run_matrix.sh, the systems
# taking turns within every round. Results: results-bun/<OUT>, printed by results-bun/table.py.
# one-thread: Go against Bun on one thread; threads: with --workers and --checkpoint-thread.
#
# The binaries in bench/bin:
#   pbsync-server-ctyped, -gotyped   ../server/build.sh c / go
#   pbsync-server-bun                ../server-bun/build.sh ../bench/bin/pbsync-server-bun
#   pbsyncbench                      go build -o bin/pbsyncbench .
#
# SYSTEMS: which to run, of c go bun; bun-w<N>: N workers for the sockets;
#          bun-cp, bun-w<N>cp: WAL checkpoints on a thread of their own; and c-raw: c with
#          --raw-send --prepare, which writes messages without PocketBase's record layer,
#          to tell what that layer costs from what the language costs
# CELLS:   iso-s4 iso-s4-gc iso-s1-gc shared-s1 shared-s4 shared-s2 big-s1
# FLAGS:   more flags for the servers, for example FLAGS=--timing (their logs stay in WORK with KEEP=1)
# REPS:    the rounds, for example REPS="4 5 6" to add some
# (The file name contains "run_matrix.sh" on purpose: other work on this machine waits
# while a process matching that name exists.)
set -uo pipefail
unset BUN_OPTIONS # --smol, where set, trades Bun's speed for memory
HERE="$(cd "$(dirname "$0")" && pwd)"
case "${OUT:=threads}" in /*) ;; *) OUT="$(cd "$HERE/.." && pwd)/results-bun/$OUT";; esac
WORK="${WORK:?a folder for the servers data and logs}"
SERVE="serve --dev=false --http=127.0.0.1:{port} --dir={dir} --sync={sync} --mode={mode} --rules={rules}"
GC="--group-commit 32 --prepare"
ISO="-workspaces 500 -agents 500 -conversations 20 -messages 20 -fast-login"
BIG="-workspaces 2000 -agents 10000 -conversations 10 -messages 10 -fast-login -login-parallel 32 -phase-timeout 1200"
ulimit -n 20000 || exit 1
mkdir -p "$WORK" "$OUT"

run() { # system cell rep scenario clients flags harness-args...
  local sys2 sys="$1" cell="$2" rep="$3" sc="$4" n="$5" flags="$6" bin log; shift 6
  if pgrep -f "pbsync-server[-a-z]* serve" > /dev/null; then echo "another pbsync server is running"; exit 1; fi
  case "$sys" in
    c) bin=pbsync-server-ctyped;;
    c-raw) bin=pbsync-server-ctyped; flags="${flags/--prepare/} --raw-send --prepare";;
    go) bin=pbsync-server-gotyped;;
    bun) bin=pbsync-server-bun;;
    bun-cp) bin=pbsync-server-bun; flags="$flags --checkpoint-thread";;
    bun-w*cp) bin=pbsync-server-bun; sys2="${sys#bun-w}"; flags="$flags --workers ${sys2%cp} --checkpoint-thread";;
    bun-w*) bin=pbsync-server-bun; flags="$flags --workers ${sys#bun-w}";;
    *) echo "unknown system $sys"; exit 2;;
  esac
  log="$WORK/$cell-$sys-$rep.log"
  timeout 1800 "$HERE/bin/pbsyncbench" run -system pbsync-incremental -label "$sys-$cell" -scenario "$sc" -n "$n" -rep "$rep" \
    -pb-serve-args "$SERVE $flags ${FLAGS:-}" ${KEEP:+-keep} -out "$OUT" -work "$WORK" -server-bin "$HERE/bin/$bin" "$@" > "$log" 2>&1
  echo "$(date +%T) rep $rep $cell $sys exit=$? | $(grep -E 'latency ms|headline|server cpu' "$log" | tr '\n' ' ' | tr -s ' ' | cut -c1-260)"
}

for rep in ${REPS:-1 2 3}; do
  for cell in ${CELLS:-iso-s4 iso-s4-gc iso-s1-gc shared-s1 shared-s4 shared-s2}; do
    for sys in ${SYSTEMS:-c go bun}; do
      r() { run "$sys" "$cell" "$rep" "$@"; }
      case "$cell" in
        iso-s4)    r s4 500 "" $ISO -connect-parallel 1 -k 32 -x 20000;;
        iso-s4-gc) r s4 500 "$GC" $ISO -connect-parallel 1 -k 32 -x 20000;;
        iso-s1-gc) r s1 500 "$GC" $ISO -connect-parallel 1 -rate 800 -duration 15 -s1-writers 32;;
        shared-s1) r s1 500 "" -connect-parallel 1;;
        shared-s4) r s4 500 "" -connect-parallel 1;;
        shared-s2) r s2 500 "";;
        big-s1)    r s1 10000 "" $BIG -rate 200 -duration 15 -s1-writers 32 -connect-parallel 16;;
        *) echo "unknown cell $cell"; exit 2;;
      esac
    done
  done
done
