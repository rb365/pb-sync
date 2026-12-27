#!/usr/bin/env bash
# single.sh NAME READERS WRITERS WINDOW "SERVE FLAGS" [MODE]: single layout (PLAN.md defaults:
# 500 agents, 200 open conversations, 100 messages each, every reader subscribed to the
# inbox and one conversation); wsload drives the writes. 3 repetitions.
cd "$(dirname "$0")"
name=$1 readers=$2 writers=$3 window=$4 flags=$5 mode=${6:-incremental}
S=/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/wp
T=$S/single-template
if [ ! -e $T/.done ]; then rm -rf $T; bin/pbsrv-wp seed --dev=false --dir=$T >/dev/null && touch $T/.done; fi
for rep in 1 2 3; do
  while pgrep -f "pbsyncbench run|run_matrix[.]sh|go test" >/dev/null; do sleep 10; done
  rm -rf $S/single-run; cp -a $T $S/single-run
  bin/pbsrv-wp serve --dev=false --http=127.0.0.1:18190 --dir=$S/single-run --mode=$mode --pprof 127.0.0.1:6061 --timing $flags > $S/single-server.log 2>&1 &
  pid=$!
  until curl -s -o /dev/null http://127.0.0.1:18190/api/health; do sleep 0.2; done
  line=$(bin/wsload -url http://127.0.0.1:18190 -readers $readers -writers $writers -window $window -writes 6000 -warm 300 -pid $pid -label $name 2>&1 | tail -1)
  t=$(curl -s http://127.0.0.1:6061/debug/pbsync/timing | python3 -c "import json,sys;d=json.load(sys.stdin);print('run %.0f commit %.0f us/call, calls/tx %.2f, loop %.0f us/entry (read %.0f apply %.0f send %.0f), entries/iter %.1f'%(d['RunUs'],d['CommitUs'],d['CallsPerTx'],d['LoopUs'],d['ReadUs'],d['ApplyUs'],d['SendUs'],d['EntriesPerIteration']))")
  kill $pid; wait $pid 2>/dev/null
  echo "$line | $t"
done
