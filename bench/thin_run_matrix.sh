#!/usr/bin/env bash
# The thin write path of the Go server against the Go server before it and Bun: the cells of
# bun_run_matrix.sh, the systems taking turns within every round.
# Results: results-thin/<OUT>, printed by results-thin/table.py.
#
# The binaries in bench/bin:
#   pbsync-server-base   ../server/build.sh c, at commit 8675266
#   pbsync-server-thin   ../server/build.sh c, now
#   pbsync-server-bun    env -u BUN_OPTIONS ../server-bun/build.sh ../bench/bin/pbsync-server-bun
#   pbsyncbench          go build -o bin/pbsyncbench .
#
# SYSTEMS: go        before                       go-pb   now, with every new option off
#          one step, added to go-pb:              go-stmts go-direct go-thin go-cp go-queue
#          steps added up: go-new (now, with its default flags: stmts and direct), go-new-thin,
#          go-all (thin, checkpoint thread and queued calls too), go-all-ld (--loop-delay 1ms as well)
#          bun bun-cp   Bun, without and with --checkpoint-thread
# CELLS:   iso-s4 iso-s4-gc iso-s1-gc shared-s4 shared-s4-gc big-s1
#          The -gc cells add group commit to every system.
# FLAGS:   more flags for the servers
# REPS:    the rounds, for example REPS="4 5 6" to add some
# LOCK:    a lock file: each run holds it, so that other work on this machine can take turns
set -uo pipefail
unset BUN_OPTIONS # --smol, where set, trades Bun's speed for memory
HERE="$(cd "$(dirname "$0")" && pwd)"
case "${OUT:=final}" in /*) ;; *) OUT="$(cd "$HERE/.." && pwd)/results-thin/$OUT";; esac
WORK="${WORK:?a folder for the servers data and logs}"
SERVE="serve --dev=false --http=127.0.0.1:{port} --dir={dir} --sync={sync} --mode={mode} --rules={rules}"
ISO="-workspaces 500 -agents 500 -conversations 20 -messages 20 -fast-login"
BIG="-workspaces 2000 -agents 10000 -conversations 10 -messages 10 -fast-login -login-parallel 32 -phase-timeout 1200"
OFF="--group-commit 0 --queue-calls 0 --direct=false --thin=false --checkpoint-thread=false --db-stmts 0"
ALL="--direct --thin --checkpoint-thread --db-stmts 100"
ulimit -n 20000 || exit 1
mkdir -p "$WORK" "$OUT"

locked() { if [ -n "${LOCK:-}" ]; then flock "$LOCK" "$@"; else "$@"; fi; }

run() { # system cell rep scenario clients gc harness-args...
  local sys="$1" cell="$2" rep="$3" sc="$4" n="$5" gc="$6" bin=pbsync-server-thin flags log; shift 6
  case "$sys" in
    go)        bin=pbsync-server-base; flags="${gc:+--group-commit 32 --prepare}";;
    go-pb)     flags="$OFF ${gc:+--group-commit 32 --prepare}";;
    go-stmts)  flags="$OFF --db-stmts 100 ${gc:+--group-commit 32 --prepare}";;
    go-direct) flags="$OFF --direct ${gc:+--group-commit 32}";;
    go-thin)   flags="$OFF --thin ${gc:+--group-commit 32 --prepare}";;
    go-cp)     flags="$OFF --checkpoint-thread ${gc:+--group-commit 32 --prepare}";;
    go-queue)  flags="$OFF ${gc:+--group-commit 32 --prepare --queue-calls 16}";;
    go-all)    flags="$OFF $ALL ${gc:+--group-commit 32 --queue-calls 16}";;
    go-all-ld) flags="$OFF $ALL --loop-delay 1ms ${gc:+--group-commit 32 --queue-calls 16}";;
    go-new)    flags="${gc:+--group-commit 32}";;
    go-new-thin) flags="--thin ${gc:+--group-commit 32}";;
    bun)       bin=pbsync-server-bun; flags="${gc:+--group-commit 32}";;
    bun-cp)    bin=pbsync-server-bun; flags="--checkpoint-thread ${gc:+--group-commit 32}";;
    *) echo "unknown system $sys"; exit 2;;
  esac
  log="$WORK/$cell-$sys-$rep.log"
  locked timeout 1800 "$HERE/bin/pbsyncbench" run -system pbsync-incremental -label "$sys-$cell" -scenario "$sc" -n "$n" -rep "$rep" \
    -pb-serve-args "$SERVE $flags ${FLAGS:-}" ${KEEP:+-keep} -out "$OUT" -work "$WORK" -server-bin "$HERE/bin/$bin" "$@" > "$log" 2>&1
  echo "$(date +%T) rep $rep $cell $sys exit=$? | $(grep -E 'latency ms|headline|server cpu' "$log" | tr '\n' ' ' | tr -s ' ' | cut -c1-260)"
}

for rep in ${REPS:-1 2 3}; do
  for cell in ${CELLS:-iso-s4 iso-s4-gc iso-s1-gc shared-s4 big-s1}; do
    set -- ${SYSTEMS:-go go-all bun bun-cp}
    for ((i = 0; i < (rep - 1) * $# / 3 % $#; i++)); do set -- "${@:2}" "$1"; done # start with another one in every round
    for sys in "$@"; do
      r() { run "$sys" "$cell" "$rep" "$@"; }
      case "$cell" in
        iso-s4)       r s4 500 "" $ISO -connect-parallel 1 -k 32 -x 20000;;
        iso-s4-gc)    r s4 500 gc $ISO -connect-parallel 1 -k 32 -x 20000;;
        iso-s1-gc)    r s1 500 gc $ISO -connect-parallel 1 -rate 800 -duration 15 -s1-writers 32;;
        shared-s4)    r s4 500 "" -connect-parallel 1;;
        shared-s4-gc) r s4 500 gc -connect-parallel 1;;
        big-s1)       r s1 10000 "" $BIG -rate 200 -duration 15 -s1-writers 32 -connect-parallel 16;;
        *) echo "unknown cell $cell"; exit 2;;
      esac
    done
  done
done
