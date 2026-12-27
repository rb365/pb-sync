#!/usr/bin/env bash
# iso_s4.sh NAME SYSTEM "SERVE FLAGS": S4 in the one-workspace-per-user layout (500 users,
# 500 readers), K=32 closed-loop writers, X=20000; 3 repetitions. Prints writes/s and timing.
cd "$(dirname "$0")"
name=$1 sys=$2 flags=$3
ISO="-workspaces 500 -agents 500 -conversations 20 -messages 20 -fast-login -connect-parallel 1 -x 20000 -k 32"
for rep in 1 2 3; do
  ./wpbench.sh $name-r$rep $sys s4 500 "$flags" $ISO > /dev/null
  f=results/runs/$name-r$rep
  wps=$(grep -o 'writes/s=[0-9.]*' $f.log); lat=$(grep -o 'ack p50 [0-9.]*ms p99 [0-9.]*ms' $f.log); cpu=$(grep -o 'server cpu [0-9.]*s, loadgen cpu [0-9.]*s' $f.log | head -2 | tail -1)
  t=$(python3 -c "import json;d=json.load(open('$f.timing.json'));print('run %.0f commit %.0f hooks %.0f wait %.0f us/call, calls/tx %.2f, loop %.0f us/entry, entries/iter %.1f'%(d['RunUs'],d['CommitUs'],d.get('HooksUs',0),d['WaitUs'],d['CallsPerTx'],d['LoopUs'],d['EntriesPerIteration']))" 2>/dev/null)
  echo "$name r$rep | $wps | $lat | $cpu | $t"
done
