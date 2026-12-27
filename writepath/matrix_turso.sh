#!/usr/bin/env bash
# Turso vs SQLite on the lean write shape (conversation + role reads, message insert with its
# change-log trigger, _calls row); 3 repetitions each. Output: results/turso.txt
cd "$(dirname "$0")"
S=/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/wp
r() { ./rep.sh 3 bin/turso -dir $S/tu -writes 2000 -lean "$@"; }
{
for sync in NORMAL FULL; do
  for log in trigger rowid; do
    r -driver sqlite -mode wal -conc 1 -sync $sync -log $log
    r -driver sqlite -mode wal -conc 8 -sync $sync -log $log
    r -driver turso -mode wal -conc 1 -sync $sync -log $log
    for c in 1 4 8; do r -driver turso -mode mvcc -conc $c -sync $sync -log $log; done
  done
done
} | tee results/turso.txt
