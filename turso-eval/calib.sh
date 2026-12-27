#!/usr/bin/env bash
# Step 2: the user's own writebench on this machine, through their launcher
# (experiments/with-turso.sh -> patched library in repo/artifacts/lib).
# Each line: config, then the JSON writebench prints (or TIMEOUT/ERROR). 3 repetitions,
# interleaved (rep loop outermost). Output: results/calib.jsonl, results/calib.txt
cd "$(dirname "$0")"
export TMPDIR=$PWD/tmp; mkdir -p tmp
WB="./repo/experiments/with-turso.sh repo/artifacts/bin/writebench"
out=results/calib.jsonl
: > $out
one() { # tx timeout args...
  local tx=$1 to=$2; shift 2
  local t0=$(date +%s.%N)
  local res; res=$(timeout $to $WB "$@" -transactions $tx 2>&1); local code=$?
  local el=$(python3 -c "print(round($(date +%s.%N)-$t0,1))")
  if [ $code -eq 124 ]; then res="\"TIMEOUT after ${to}s\""; elif [ $code -ne 0 ]; then res="\"ERROR exit $code: $(echo "$res" | tail -1 | tr -d '"' | cut -c1-200)\""; fi
  echo "{\"rep\":$rep,\"args\":\"$* -transactions $tx\",\"wall_s\":$el,\"result\":$res}" | tee -a $out | cut -c1-200
}
for rep in 1 2 3; do
  for s in NORMAL FULL; do
    for w in 1 10; do one 48000 180 -engine sqlite -journal wal -synchronous $s -writers $w; done
    for w in 1 10; do one 48000 180 -engine turso -journal wal -synchronous $s -writers $w; done
    for w in 1 4 8 10; do one 48000 120 -engine turso -journal mvcc -synchronous $s -writers $w; done
  done
  # same-row contention (README: 4 writers, 4,800 transactions, NORMAL)
  one 4800 180 -engine sqlite -journal wal -synchronous NORMAL -writers 4 -shared
  one 4800 180 -engine turso -journal mvcc -synchronous NORMAL -writers 4 -shared
done
python3 - <<'PY' > results/calib.txt
import json,collections
g=collections.OrderedDict()
for l in open('results/calib.jsonl'):
    d=json.loads(l); r=d['result']
    v=r['transactions_per_second'] if isinstance(r,dict) else None
    extra=''
    if isinstance(r,dict) and r.get('retries_by_stage'): extra=' retries=%s'%r['retries_by_stage']
    g.setdefault(d['args'],[]).append((v,r if v is None else '',extra))
for k,vs in g.items():
    ok=[v for v,_,_ in vs if v]
    rng='%7.0f-%7.0f tx/s'%(min(ok),max(ok)) if ok else '      n/a'
    print('%-80s %s  (n=%d ok)  %s'%(k,rng,len(ok),' '.join(str(e)+x for _,e,x in vs if e or x)))
PY
cat results/calib.txt
