#!/usr/bin/env bash
# KV stores, BEGIN CONCURRENT (bcw2) and Turso; 3 repetitions each. Output: results/alt.txt
cd "$(dirname "$0")"
S=/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/wp
{
echo "# KV: one messages.send = 2 point reads + batch(message, index key, log entry)"
for e in pebble rocks; do
  for c in 1 8; do
    for s in false true; do
      ./rep.sh 3 bin/kvbench-$e -dir $S/kv -writes 20000 -conc $c -sync=$s
    done
  done
  ./rep.sh 3 bin/kvbench-$e -dir $S/kv -writes 20000 -conc 8 -sync=true -order free
  ./rep.sh 3 bin/kvbench-$e -dir $S/kv -reads
done
echo "# SQLite, same logical write (conv + role reads, insert message, Go-rendered log row), prepared"
K="-dup=false -validate=false -call=false -capture go -prepared"
for s in NORMAL FULL; do
  ./rep.sh 3 bin/sqlbench-modernc -dir $S/run -writes 20000 -q $K -sync $s
  ./rep.sh 3 bin/sqlbench-modernc -dir $S/run -writes 20000 -q $K -sync $s -conc 8
  ./rep.sh 3 bin/sqlbench-modernc -dir $S/run -writes 20000 -q $K -sync $s -conc 8 -mode group -batch 64 -savepoint=false
done
./rep.sh 3 bin/sqlbench-modernc -dir $S/run -readbench -q
./rep.sh 3 bin/sqlbench-mattn -dir $S/run -readbench -q
echo "# BEGIN CONCURRENT (SQLite bedrock branch via ncruces bcw2, wazero)"
for l in trigger rowid none; do
  ./rep.sh 3 bin/bcw2 -dir $S/bc -txlock deferred -conc 8 -log $l
  ./rep.sh 3 bin/bcw2 -dir $S/bc -txlock concurrent -conc 1 -log $l
  ./rep.sh 3 bin/bcw2 -dir $S/bc -txlock concurrent -conc 8 -log $l
done
./rep.sh 3 bin/bcw2 -dir $S/bc -txlock deferred -conc 8 -log trigger -work 1ms
./rep.sh 3 bin/bcw2 -dir $S/bc -txlock concurrent -conc 8 -log trigger -work 1ms
./rep.sh 3 bin/bcw2 -dir $S/bc -txlock concurrent -conc 8 -log none -work 1ms
echo "# Turso (tursogo v0.8.4)"
for l in trigger rowid none; do
  ./rep.sh 3 bin/turso -dir $S/tu -writes 2000 -mode wal -conc 8 -log $l
  ./rep.sh 3 bin/turso -dir $S/tu -writes 2000 -mode mvcc -conc 1 -log $l
  ./rep.sh 3 bin/turso -dir $S/tu -writes 2000 -mode mvcc -conc 8 -log $l
done
} | tee results/alt.txt
