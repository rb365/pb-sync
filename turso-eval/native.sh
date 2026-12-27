#!/usr/bin/env bash
# target-cpu=native library (lib-native/) vs the portable one (lib-portable/), alternating,
# 3 repetitions each: writebench, wpturso, and server S4 (c). Output: results/native.txt
cd "$(dirname "$0")"
export TMPDIR=$PWD/tmp
S=/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/te/eng
OUT=results/native.txt
: > $OUT
for rep in 1 2 3; do
  for lib in portable native; do
    L=$PWD/lib-$lib
    for a in "-engine turso -journal wal -synchronous NORMAL -writers 1" "-engine turso -journal wal -synchronous NORMAL -writers 10" "-engine turso -journal mvcc -synchronous NORMAL -writers 10"; do
      r=$(TURSO_GO_LIBRARY_DIR=$L timeout 180 ./repo/experiments/with-turso.sh repo/artifacts/bin/writebench $a -transactions 48000 2>&1 | python3 -c "import json,sys; print('%.0f tx/s'%json.loads(sys.stdin.read())['transactions_per_second'])" 2>&1 | tail -1)
      echo "r$rep lib=$lib writebench $a : $r" | tee -a $OUT
    done
    for a in "-driver turso -mode wal -conc 1 -log trigger -lean=false" "-driver turso -mode mvcc -conc 8 -log rowid -lean=false"; do
      r=$(TURSO_GO_USE_SYSTEM_LIBRARY=1 TURSO_GO_LIBRARY_DIR=$L timeout 300 bin/wpturso -dir $S/d -writes 5000 $a 2>$S/err | cut -d'|' -f1-2)
      echo "r$rep lib=$lib wpturso $r [$(grep -o 'sha256\[:16\]=[0-9a-f]*' $S/err)]" | tee -a $OUT
    done
    for fl in "" "--group-commit 32"; do
      LIBDIR=$L TURSO=1 REPS=$rep ./iso.sh c-$lib-$( [ -z "$fl" ] && echo def || echo gc32 ) $PWD/bin/pbsrv-fork-turso s4 "$fl" | sed "s/^/lib=$lib /" | tee -a $OUT
    done
  done
done
