#!/usr/bin/env bash
# Step 3, before/after: the exact configuration list of /home/user/pbsync/writepath/matrix_turso.sh
# (lean shape, 2000 writes, no explicit prepare) run with bin/wpturso = patched driver and,
# with TURSO_GO_USE_SYSTEM_LIBRARY=1, the patched library. Compare with
# /home/user/pbsync/writepath/results/turso.txt (upstream tursogo v0.8.4 + its embedded library).
# Differences from the old run: MVCC databases are seeded in WAL mode and then switched
# (-seedwal, default), and a writes count of 2000 as before. Output: results/engine-oldshape.txt
cd "$(dirname "$0")"
S=/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/te/eng
export TURSO_GO_USE_SYSTEM_LIBRARY=1 TURSO_GO_LIBRARY_DIR=${LIBDIR:-$PWD/repo/artifacts/lib} TURSO_GO_CACHE_DIR=$S/cache
OUT=results/engine-oldshape.txt
: > $OUT
r() {
  for rep in 1 2 3; do
    o=$(timeout 300 bin/wpturso -dir $S/d -writes 2000 -lean -prepare=false "$@" 2>$S/err) || o="FAILED ($*): $(tail -1 $S/err)"
    echo "$o" | tee -a $OUT
  done
}
for sync in NORMAL FULL; do
  for log in trigger rowid; do
    r -driver sqlite -mode wal -conc 1 -sync $sync -log $log
    r -driver sqlite -mode wal -conc 8 -sync $sync -log $log
    r -driver turso -mode wal -conc 1 -sync $sync -log $log
    for c in 1 4 8; do r -driver turso -mode mvcc -conc $c -sync $sync -log $log; done
  done
done
