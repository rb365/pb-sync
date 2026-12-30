#!/usr/bin/env bash
# The real-life scenarios (pbsyncbench real, README.md here): Go against Bun on a small machine.
# Results: results-real/<PART>/*.json, printed by results-real/table.py.
#
#   WORK=/a/scratch/folder CELLS="slow big" SYSTEMS="c bun" ./real_run_matrix.sh
#
# Binaries in bench/bin, or in BIN:
#   pbsync-server-c     ../server/build.sh c ../bench/bin/pbsync-server-c
#   pbsync-server-bun   ../server-bun/build.sh ../bench/bin/pbsync-server-bun
#   pbsyncbench         go build -o bin/pbsyncbench .
#
# SYSTEMS  c, bun          default flags
#          c-gc, bun-gc    --group-commit 32 (Go: and --prepare)
#          bun-cp          --checkpoint-thread;  bun-w1: --workers 1
#          bun-smol        BUN_OPTIONS=--smol
#          c-lim           GOMEMLIMIT at 80% of the memory limit
#          c-gogc          GOGC=50
#          any-name=path   another binary: bun-threads=/path/to/server (kind and flags from the name up to "-": SERVE="..." adds flags)
# CELLS    slow big logins      E1; all: the three in one run (PROFILES="512:0", or "0:all" for no limit)
#          foot                 E2
#          subs0 subs1 subs2 sparse0 sparse2  E2: what a connection, a query and a workspace cost
#          idle active rate     E3, once per profile in PROFILES
#          restart1000 restart3000 day soak   E4, E5, E6
# PROFILES memory in MB : CPUs, for example "256:0 256:0,1 512:0"; 0 MB: no limit
# REPS     rounds; the systems take turns within each
# SKIP     1: leave out the runs whose results are there already
# QUICK    1: a shorter look at what happens at the limit (idle, active)
# LOCK     a file: every run takes this lock, so that others can use the machine in between
# Needs root (memory cgroups v1, dropping the page cache) and 4 CPUs.
# (The file name contains "run_matrix.sh" on purpose: other work on this machine waits
# while a process matching that name exists.)
set -uo pipefail
unset BUN_OPTIONS
HERE="$(cd "$(dirname "$0")" && pwd)"
BIN="${BIN:-$HERE/bin}"
OUT="${OUT:-$HERE/../results-real}"
WORK="${WORK:?a folder for the data and logs}"
ulimit -n 20000 || exit 1
mkdir -p "$WORK"

run() { # system rep part profile label-suffix harness-args...
  local sys="$1" rep="$2" part="$3" profile="$4" suffix="$5" kind bin flags="" env="" mem cpus load name; shift 5
  name="${sys%%=*}"; mem="${profile%%:*}"; cpus="${profile#*:}"
  case "$name" in c*) kind=go; bin="$BIN/pbsync-server-c";; bun*) kind=bun; bin="$BIN/pbsync-server-bun";; *) echo "unknown system $sys"; exit 2;; esac
  case "$sys" in *=*) bin="${sys#*=}";; esac
  case "$name" in
    c-gc) flags="--group-commit 32 --prepare";;
    bun-gc) flags="--group-commit 32";;
    bun-cp) flags="--checkpoint-thread";;
    bun-w1) flags="--workers 1";;
    bun-smol) env="BUN_OPTIONS=--smol";;
    c-gogc) env="GOGC=50";;
    c-lim) env="GOMEMLIMIT=$((mem * 8 / 10))MiB";;
  esac
  case "$cpus" in 0) load=1-3;; 0,1) load=2,3;; all) load=0-3; cpus="";; *) load=1-3;; esac
  if [ -n "${SKIP:-}" ] && [ -e "$OUT/$part/$2-$name$suffix-rep$rep.json" ]; then return; fi
  ${LOCK:+flock "$LOCK"} timeout -k 30 "${LIMIT:-900}" taskset -c "$load" "$BIN/pbsyncbench" real ${QUICK:+-quick} -kind "$kind" -server-bin "$bin" \
    -label "$name$suffix" -rep "$rep" -cpus "$cpus" -mem "$mem" -serve "$flags ${SERVE:-}" -env "$env" -out "$OUT/$part" -work "$WORK" "$@" \
    > "$WORK/$part-$name$suffix-$rep.log" 2>&1
  local code=$? # before anything else runs: $(date) below would reset it
  echo "$(date +%T) $part $name$suffix rep $rep exit=$code | $(grep -E '^[0-9:.]+ deliver|^real:' "$WORK/$part-$name$suffix-$rep.log" | cut -c14-400)"
}

SLOW="burn:50,burn:200,burn:1000,sleep:300,sleep:2000,slowlist:200,slowlists:50"
BIG="bigload,bulk,arg1m,toolarge,stalled,doc,bigloads"
MIB_USERS=250,500,1000,2000,3000,4000,5000,6000,7000,8000,10000,12000,14000,16000,19000
for rep in ${REPS:-1 2 3}; do
  for cell in ${CELLS:-slow big logins}; do
    for profile in ${PROFILES:-512:0}; do
      for sys in ${SYSTEMS:-c c-gc bun bun-gc}; do
        r() { run "$sys" "$rep" "$@"; }
        p="-$(echo "${profile}cpu" | sed 's/:0,1cpu/m-2cpu/; s/:0cpu/m-1cpu/; s/0:allcpu/nolimit-4cpu/')"
        case "$cell" in
          slow)    r e1 "$profile" "$p-slow" -exp slow -users 50 -events "$SLOW" -times 4;;
          big)     r e1 "$profile" "$p-big" -exp slow -users 50 -events "$BIG" -times 2;;
          logins)  r e1 "$profile" "$p-logins" -exp slow -users 50 -events logins -times 2;;
          all)     LIMIT=1500 r e1 "$profile" "$p-all" -exp slow -users 50 -events "$SLOW,logins,$BIG" -times 4;;
          foot)    r e2 "$profile" "$p" -exp idle -steps 0,100,1000,5000;;
          subs0|subs1) r e2 "$profile" "$p-$cell" -exp idle -steps 1000,3000 -subs "${cell#subs}";;
          subs2)   r e2 "$profile" "$p-$cell" -exp idle -steps 1000,3000;;
          sparse*) r e2 "$profile" "$p-$cell" -exp idle -steps 1000,1900 -subs "${cell#sparse}" -sparse;;
          idle)    r e3 "$profile" "$p" -exp idle -steps "${STEPS:-$MIB_USERS}";;
          active)  r e3 "$profile" "$p" -exp capacity -steps "${STEPS:-$MIB_USERS}";;
          rate)    r e3 "$profile" "$p" -exp rate -users 500 -steps "${STEPS:-100,200,400,600,800,1000,1300,1600,2000,2500,3000,3500,4000,5000}";;
          restart*) r e4 "$profile" "$p-${cell#restart}" -exp restart -users "${cell#restart}";;
          day)     r e5 "$profile" "$p" -exp day -users 300 -minutes "${MINUTES:-10}";;
          soak)    LIMIT=1500 r e6 "$profile" "$p" -exp day -users "${SOAK_USERS:?}" -minutes "${MINUTES:-20}";;
          *) echo "unknown cell $cell"; exit 2;;
        esac
      done
    done
  done
done
