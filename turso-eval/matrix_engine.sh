#!/usr/bin/env bash
# Step 3: pbsync's write shape at engine level (bin/wpturso, built from wpturso/ against the
# patched driver), patched library via TURSO_GO_USE_SYSTEM_LIBRARY/TURSO_GO_LIBRARY_DIR.
# 3 repetitions per configuration, interleaved. Output: results/engine.txt (one line per run,
# prefixed with the repetition) and results/engine-prov.txt (provenance lines).
cd "$(dirname "$0")"
S=/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/te/eng
mkdir -p $S
export TURSO_GO_USE_SYSTEM_LIBRARY=1 TURSO_GO_LIBRARY_DIR=${LIBDIR:-$PWD/repo/artifacts/lib} TURSO_GO_CACHE_DIR=$S/cache
W=${WRITES:-5000}
OUT=${OUT:-results/engine.txt}
: > $OUT; : > ${OUT%.txt}-prov.txt
r() {
  local o; o=$(timeout 300 bin/wpturso -dir $S/d -writes $W "$@" 2>$S/err); local c=$?
  grep provenance $S/err | sed "s|^|$* : |" >> ${OUT%.txt}-prov.txt
  if [ $c -ne 0 ]; then o="FAILED exit $c ($*): $(grep -v '^seed\|^journal\|^provenance' $S/err | tail -2 | tr '\n' ' ')"; fi
  echo "r$rep $o" | tee -a $OUT
}
for rep in 1 2 3; do
  for sync in NORMAL FULL; do
    for shape in -lean=true -lean=false; do
      for log in trigger rowid; do
        for c in 1 4 8; do
          r -driver sqlite -mode wal -conc $c -sync $sync -log $log $shape
          r -driver turso -mode wal -conc $c -sync $sync -log $log $shape
          r -driver turso -mode mvcc -conc $c -sync $sync -log $log $shape
        done
      done
    done
  done
done
