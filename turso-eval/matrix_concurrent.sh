#!/usr/bin/env bash
# Step 5: several concurrent method transactions (BEGIN CONCURRENT, one connection each,
# the full messages.send body, log seq assigned as today by the trigger / marker insert)
# with a sync-loop-like reader on its own connection (-reader): reads _changes after its
# position in seq order, advances to the highest seq read. "skipped" = log entries that
# became visible only after the reader had moved past their seq, i.e. entries pbsync's
# loop would never deliver. Control: the same with WAL and one shared connection.
# 3 repetitions. Output: results/concurrent.txt
cd "$(dirname "$0")"
S=/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/te/eng
export TURSO_GO_USE_SYSTEM_LIBRARY=1 TURSO_GO_LIBRARY_DIR=${LIBDIR:-$PWD/repo/artifacts/lib} TURSO_GO_CACHE_DIR=$S/cache
OUT=results/concurrent.txt
: > $OUT
r() {
  for rep in 1 2 3; do
    o=$(timeout 300 bin/wpturso -dir $S/d -writes 5000 -reader "$@" 2>$S/err) || o="FAILED ($*): $(tail -2 $S/err | tr '\n' ' ')"
    grep -h 'reader error' $S/err | head -1 >> $OUT
    echo "r$rep $o" | tee -a $OUT
  done
}
for sync in NORMAL FULL; do
  for log in trigger rowid; do
    r -driver sqlite -mode wal -conc 8 -sync $sync -log $log -lean=false
    r -driver turso -mode wal -conc 8 -sync $sync -log $log -lean=false
    for c in 2 4 8; do r -driver turso -mode mvcc -conc $c -sync $sync -log $log -lean=false; done
  done
done
