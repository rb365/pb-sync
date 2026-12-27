#!/usr/bin/env bash
# wpbench.sh LABEL SERVERBIN SCENARIO N "SERVE FLAGS" [bench args...]
# Copy of /home/user/pbsync/writepath/wpbench.sh for the Turso evaluation. Differences:
#  - the server binary is a parameter (SERVERBIN, path under /home/user/pbsync);
#  - with TURSO=1 the patched library is selected (TURSO_GO_USE_SYSTEM_LIBRARY=1,
#    TURSO_GO_LIBRARY_DIR=$LIBDIR) for the seed and serve processes;
#  - while the server runs, its /proc/PID/maps entry for libturso, the file's sha256 and
#    its "turso-eval provenance" log line are written to results/runs/LABEL.prov;
#  - server peak RSS (VmHWM) is sampled from /proc.
# Output: results/runs/LABEL.{log,timing.json,calls,prov}
cd "$(dirname "$0")"
label=$1 bin=$2 sc=$3 n=$4 flags=$5; shift 5
S=/tmp/claude-0/-home-user/c9c68186-41e9-5057-9e18-c76a6d5f9a63/scratchpad/te
LIBDIR=${LIBDIR:-$PWD/repo/artifacts/lib}
mkdir -p results/runs
out=results/runs/$label
ulimit -n 20000
if [ "${TURSO:-0}" = 1 ]; then
  export TURSO_GO_USE_SYSTEM_LIBRARY=1 TURSO_GO_LIBRARY_DIR=$LIBDIR TURSO_GO_CACHE_DIR=$S/turso-cache
else
  unset TURSO_GO_USE_SYSTEM_LIBRARY TURSO_GO_LIBRARY_DIR
fi
pkill -f "pbsrv-.* serve|pbsync-server serve" 2>/dev/null && sleep 2
rm -f $out.timing.json $out.calls $out.prov
bname=${PNAME:-$(basename $bin)}
W=$S/bw-$bname; mkdir -p $W
(
  provdone=""
  hwm=0
  while true; do
    pid=$(pgrep -f "$bname serve" | head -1)
    if [ -n "$pid" ]; then
      h=$(awk '/VmHWM/{print $2}' /proc/$pid/status 2>/dev/null); [ -n "$h" ] && [ "$h" -gt "$hwm" ] && hwm=$h && echo "$hwm" > $out.hwm
      if [ -z "$provdone" ]; then
        lib=$(grep -o '/[^ ]*libturso[^ ]*' /proc/$pid/maps 2>/dev/null | sort -u | head -1)
        { echo "pid $pid bin $bin sha256 $(sha256sum $bin | cut -c1-16)"; echo "env TURSO_GO_USE_SYSTEM_LIBRARY=${TURSO_GO_USE_SYSTEM_LIBRARY:-} TURSO_GO_LIBRARY_DIR=${TURSO_GO_LIBRARY_DIR:-}";
          if [ -n "$lib" ]; then echo "mapped $lib sha256 $(sha256sum $lib | cut -c1-16)"; else echo "mapped: no libturso in /proc/$pid/maps"; fi;
          echo "pb_data: $(ls /proc/$pid/cwd/pb_data 2>/dev/null | tr '\n' ' ')"; } > $out.prov
        provdone=1
      fi
    fi
    t=$(curl -s --max-time 1 http://127.0.0.1:6061/debug/pbsync/timing) && [ -n "$t" ] && echo "$t" > $out.timing.json.tmp && mv $out.timing.json.tmp $out.timing.json && echo "$(date +%s.%N) $(echo "$t" | grep -o '"Calls":[0-9]*' | cut -d: -f2)" >> $out.calls
    sleep 0.5
  done
) &
poller=$!
timeout 900 bin/pbsyncbench run -system pbsync-incremental -scenario $sc -n $n -rep 1 -port 18190 \
  -out $W/out -work $W -server-bin $bin \
  -pb-serve-args "serve --dev=false --http=127.0.0.1:{port} --dir={dir} --sync={sync} --mode={mode} --rules={rules} --pprof 127.0.0.1:6061 --timing $flags" \
  "$@" > $out.log 2>&1
code=$?
kill $poller 2>/dev/null; wait $poller 2>/dev/null
pkill -f "$bname serve" 2>/dev/null
# the server's own provenance line (turso builds), from the run directory's server log
sl=$(ls -t $W/*/server.log 2>/dev/null | head -1)
[ -n "$sl" ] && grep -h 'turso-eval provenance' $sl >> $out.prov 2>/dev/null
echo "peak rss kB $(cat $out.hwm 2>/dev/null)" >> $out.prov
echo "$label exit=$code | $(grep -E 'writes:|latency ms|headline|server cpu' $out.log | tr '\n' ' ' | tr -s ' ' | cut -c1-400)"
