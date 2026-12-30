#!/usr/bin/env bash
# The Bun server's threads for the app's code (--readers, --writer-thread) against one thread:
# what is slow, what a normal write costs, and memory. The configurations take turns within
# every round. Results: results-threads/<PART>/..., printed by results-threads/table.py.
#
#   WORK=/a/scratch/folder LOCK=/a/lock/file PARTS="stall memory cost" REPS="1 2 3" ./threads_run_matrix.sh
#
# Binaries in bench/bin: pbsync-server-bun (../server-bun/build.sh), pbsyncbench (go build). SERVER: another server.
# PARTS     stall: `pbsyncbench real -exp slow` with EVENTS; memory: -exp idle; cost: CELLS of bun_run_matrix.sh;
#           rate: -exp rate, what the server can take on the CPUs of PROFILES
# CONFIGS   of: one readers readers2 writer both both2 (two readers and the writer), and any with -cp or -gc
# PROFILES  memory in MB:CPUs, as in real_run_matrix.sh
# LOCK      a file: every run takes this lock; or put one lock around a call for one round
set -uo pipefail
unset BUN_OPTIONS
HERE="$(cd "$(dirname "$0")" && pwd)"
OUT="${OUT:-$HERE/../results-threads}"
mkdir -p "$OUT"; OUT="$(cd "$OUT" && pwd)"
WORK="${WORK:?a folder for the data and logs}"
SERVER="${SERVER:-$HERE/bin/pbsync-server-bun}"
EVENTS="${EVENTS:-burn:200,burn:1000,sleep:2000,sleepAction:2000,slowlist:200,slowlists:50,bigload,bigloads}"
ulimit -n 20000 || exit 1
mkdir -p "$WORK"

flags() {
  local f=""
  case "$1" in *-cp*) f="$f --checkpoint-thread";; esac
  case "$1" in *-gc*) f="$f --group-commit 32";; esac
  case "${1%%-*}" in
    one) ;;
    readers) f="$f --readers 1";;
    readers2) f="$f --readers 2";;
    writer) f="$f --writer-thread";;
    both) f="$f --readers 1 --writer-thread";;
    both2) f="$f --readers 2 --writer-thread";;
    *) echo "unknown configuration $1" >&2; exit 2;;
  esac
  echo "$f ${SERVE:-}"
}

real() { # part config rep profile args...
  local part="$1" cfg="$2" rep="$3" profile="$4" mem cpus load tag; shift 4
  mem="${profile%%:*}"; cpus="${profile#*:}"
  case "$cpus" in 0) load=1-3; tag="${mem}m-1cpu";; 0,1) load=2,3; tag="${mem}m-2cpu";; all) load=0-3; cpus=""; tag="nolimit-4cpu";; *) echo "unknown profile"; exit 2;; esac
  ${LOCK:+flock "$LOCK"} timeout -k 30 900 taskset -c "$load" "$HERE/bin/pbsyncbench" real -kind bun -server-bin "$SERVER" \
    -label "$cfg-$tag" -rep "$rep" -cpus "$cpus" -mem "$mem" -serve "$(flags "$cfg")" -out "$OUT/$part" -work "$WORK" "$@" > "$WORK/$part-$cfg-$tag-$rep.log" 2>&1
  echo "$(date +%T) $part $cfg $tag rep $rep exit=$? $(grep -E '^real:' "$WORK/$part-$cfg-$tag-$rep.log" | cut -c1-200)"
}

for rep in ${REPS:-1 2 3}; do
  for part in ${PARTS:-stall memory cost}; do
    case "$part" in
      stall) for profile in ${PROFILES:-512:0 512:0,1 0:all}; do for cfg in ${CONFIGS:-one readers writer both}; do
          real e1 "$cfg" "$rep" "$profile" -exp slow -users 50 -events "$EVENTS" -times "${TIMES:-2}"
        done; done;;
      memory) for profile in ${PROFILES:-512:0}; do for cfg in ${CONFIGS:-one readers readers2 writer both}; do
          real e2 "$cfg" "$rep" "$profile" -exp idle -steps "${STEPS:-0,100,1000}"
        done; done;;
      rate) for profile in ${PROFILES:-512:0}; do for cfg in ${CONFIGS:-one readers writer both}; do
          real e3 "$cfg" "$rep" "$profile" -exp rate -users 500 -steps "${STEPS:-500,1000,2000,3000,4000,5000}"
        done; done;;
      cost) for cell in ${CELLS:-iso-s4 iso-s4-gc iso-s1-gc shared-s4}; do for cfg in ${CONFIGS:-one readers writer both}; do
          echo "$cfg $(${LOCK:+flock "$LOCK"} env WORK="$WORK" OUT="$OUT/cost/$cfg" CELLS="$cell" REPS="$rep" SYSTEMS=bun FLAGS="$(flags "$cfg")" "$HERE/bun_run_matrix.sh")"
          sed -i "s#$WORK#WORK#g" "$OUT/cost/$cfg"/*.json # no paths of this machine
        done; done;;
      *) echo "unknown part $part"; exit 2;;
    esac
  done
done
