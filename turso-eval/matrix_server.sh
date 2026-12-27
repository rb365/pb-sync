#!/usr/bin/env bash
# Step 4 performance: S2, S4, S1@800, S1@3200 for
#   a = /home/user/pbsync/bench/bin/pbsync-server        (our normal build, upstream PocketBase, modernc)
#   b = bin/pbsrv-fork-sqlite                            (user's fork, no tag: modernc SQLite)
#   c = bin/pbsrv-fork-turso      + patched library      (fork -tags turso, WAL)
#   d = bin/pbsrv-fork-turso-mvcc + patched library      (fork -tags turso, PB_TURSO_JOURNAL=mvcc for serve)
# x flags: default, --group-commit 32, --group-commit 32 --prepare. Repetitions interleaved
# (rep loop outermost). Output: results/server.txt
cd "$(dirname "$0")"
E=$PWD
OUT=${OUT:-results/server.txt}
run() { # label bin turso pname scen flags
  local label=$1 bin=$2 tu=$3 pn=$4 sc=$5 fl=$6
  PNAME=$pn TURSO=$tu REPS=$rep ./iso.sh $label-$sc $bin $sc "$fl" | tee -a $OUT
}
for rep in ${REPS:-1 2 3}; do
  for sc in ${SCENS:-s4 s1-800 s1-3200}; do
    for fl in "" "--group-commit 32" "--group-commit 32 --prepare"; do
      tag=def; [ "$fl" = "--group-commit 32" ] && tag=gc32; [ "$fl" = "--group-commit 32 --prepare" ] && tag=gc32p
      run a-$tag /home/user/pbsync/bench/bin/pbsync-server 0 "" $sc "$fl"
      run b-$tag $E/bin/pbsrv-fork-sqlite 0 "" $sc "$fl"
      run c-$tag $E/bin/pbsrv-fork-turso 1 "" $sc "$fl"
      run d-$tag $E/bin/pbsrv-fork-turso-mvcc 1 pbsrv-fork-turso-mvccenv $sc "$fl"
    done
  done
done
