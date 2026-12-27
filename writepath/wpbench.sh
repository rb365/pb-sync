#!/usr/bin/env bash
# wpbench.sh LABEL SYSTEM SCENARIO N "SERVE FLAGS" [bench args...]
# Runs the benchmark harness (built from ../bench into bin/pbsyncbench-wp) against
# this directory's server build (bin/pbsrv-wp) with --pprof/--timing, records the
# engine's timing counters during the run and, with PROFILE=secs, a CPU profile
# taken once writes have started. Output: results/runs/LABEL.{log,timing.json,cpu.prof}
cd "$(dirname "$0")"
label=$1 sys=$2 sc=$3 n=$4 flags=$5; shift 5
S=/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/wp
mkdir -p results/runs $S/bw
out=results/runs/$label
busy() { pgrep -f "go test|pbsync.test|pbsyncbench run|run_matrix[.]sh" | grep -v "^$$\$" >/dev/null; }
while pgrep -f "pbsyncbench run|run_matrix[.]sh|go test" >/dev/null; do sleep 10; done
rm -f $out.timing.json $out.cpu.prof $out.trace $out.strace $out.calls
(
  # poll the timing counters; keep the last answer before the server goes away
  while true; do
    t=$(curl -s --max-time 1 http://127.0.0.1:6061/debug/pbsync/timing) && [ -n "$t" ] && echo "$t" > $out.timing.json.tmp && mv $out.timing.json.tmp $out.timing.json && echo "$(date +%s.%N) $(echo "$t" | grep -o '"Calls":[0-9]*' | cut -d: -f2)" >> $out.calls
    if [ -n "${PROFILE:-}" ] && [ ! -e $out.cpu.prof ] && echo "$t" | grep -q '"Calls":[1-9]'; then
      curl -s -o $out.cpu.prof "http://127.0.0.1:6061/debug/pprof/profile?seconds=$PROFILE"
      [ -n "${STRACE:-}" ] && { c0=$(curl -s http://127.0.0.1:6061/debug/pbsync/timing | grep -o '"Calls":[0-9]*'); timeout -s INT $STRACE strace -f -c -e trace=fsync,fdatasync,pwrite64,pread64,write,read,fcntl,futex,epoll_pwait,nanosleep -p $(pgrep -f "pbsrv-wp serve") -o $out.strace 2>/dev/null; c1=$(curl -s http://127.0.0.1:6061/debug/pbsync/timing | grep -o '"Calls":[0-9]*'); echo "calls $c0 -> $c1" >> $out.strace; }
      [ -n "${TRACE:-}" ] && curl -s -o $out.trace "http://127.0.0.1:6061/debug/pprof/trace?seconds=$TRACE"
      [ -n "${BLOCK:-}" ] && curl -s -o $out.block.prof "http://127.0.0.1:6061/debug/pprof/block" && curl -s -o $out.mutex.prof "http://127.0.0.1:6061/debug/pprof/mutex"
    fi
    sleep 0.5
  done
) &
poller=$!
timeout 900 bin/pbsyncbench-wp run -system $sys -scenario $sc -n $n -rep 1 -port 18190 \
  -out $S/bw/out -work $S/bw -server-bin $PWD/bin/pbsrv-wp \
  -pb-serve-args "serve --dev=false --http=127.0.0.1:{port} --dir={dir} --sync={sync} --mode={mode} --rules={rules} --pprof 127.0.0.1:6061 --timing $flags" \
  "$@" > $out.log 2>&1
code=$?
kill $poller 2>/dev/null; wait $poller 2>/dev/null
pkill -f "pbsrv-wp serve" 2>/dev/null
echo "$label exit=$code | $(grep -E 'writes:|latency ms|headline|server cpu' $out.log | tr '\n' ' ' | tr -s ' ' | cut -c1-400)"
echo "   timing: $(cat $out.timing.json 2>/dev/null)"
