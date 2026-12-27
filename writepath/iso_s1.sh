#!/usr/bin/env bash
# iso_s1.sh NAME SYSTEM RATE "SERVE FLAGS": S1 open loop over 32 writer connections in the
# one-workspace-per-user layout (500 users); 3 repetitions. Prints the completed write rate
# while saturated (from the engine's call counter) and the timing counters.
cd "$(dirname "$0")"
name=$1 sys=$2 rate=$3 flags=$4
ISO="-workspaces 500 -agents 500 -conversations 20 -messages 20 -fast-login -duration 15 -s1-writers 32 -connect-parallel 1"
for rep in 1 2 3; do
  ./wpbench.sh $name-r$rep $sys s1 500 "$flags" $ISO -rate $rate > /dev/null
  f=results/runs/$name-r$rep
  done_rate=$(python3 s1rate.py $f.calls 2>/dev/null)
  lat=$(grep -o 'latency ms: p50 [0-9.]* p95 [0-9.]*' $f.log); cpu=$(grep -o 'server cpu [0-9.]*s, loadgen cpu [0-9.]*s' $f.log | tail -1)
  t=$(python3 -c "import json;d=json.load(open('$f.timing.json'));print('run %.0f commit %.0f us/call, calls/tx %.2f, loop %.0f us/entry, entries/iter %.1f, frames/call %.2f'%(d['RunUs'],d['CommitUs'],d['CallsPerTx'],d['LoopUs'],d['EntriesPerIteration'],d['Frames']/max(d['Calls'],1)))" 2>/dev/null)
  echo "$name r$rep | completed $done_rate/s | $lat | $cpu | $t"
done
