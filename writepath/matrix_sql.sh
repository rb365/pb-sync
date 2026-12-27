#!/usr/bin/env bash
# Standalone SQLite write-path matrix; 3 repetitions each. Output: results/sql.txt
cd "$(dirname "$0")"
S=/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/wp
W=${W:-10000}
r() { ./rep.sh 3 "$@" -dir $S/run -writes $W -q; }
{
for d in modernc mattn ncruces; do
  r bin/sqlbench-$d; r bin/sqlbench-$d -prepared
done
B=bin/sqlbench-modernc
for s in OFF FULL; do r $B -sync $s; done
r $B -capture none -call=false
r $B -capture go
r $B -call=false
r $B -validate=false
r $B -reads=false -validate=false
r $B -reads=false -validate=false -capture none -call=false
r $B -autocheckpoint 100000
r $B -mmap 268435456
for c in 8 32; do
  r $B -conc $c
  r $B -conc $c -mode group -batch 64
  r $B -conc $c -mode group -batch 64 -savepoint=false
  r $B -conc $c -mode group -batch 64 -prepared
done
r $B -conc 8 -mode group -batch 64 -sync FULL
r $B -conc 8 -sync FULL
for sh in 2 4; do
  r $B -conc 8 -shards $sh
  r $B -conc 8 -shards $sh -mode group -batch 64
done
} | tee results/sql.txt
