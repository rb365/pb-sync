#!/usr/bin/env bash
# iso.sh NAME SERVERBIN SCEN "SERVE FLAGS"   (env TURSO=1 selects the patched Turso library)
# SCEN: s4 | s1-800 | s1-3200 | s2. One-workspace-per-user layout, 500 users, as
# /home/user/pbsync/writepath/iso_s4.sh and iso_s1.sh (S4: K=32 closed-loop writers,
# X=20000; S1: open loop over 32 writer connections for 15 s). 3 repetitions.
# Prints one summary line per repetition; raw files in results/runs/NAME-rN.*
cd "$(dirname "$0")"
name=$1 bin=$2 sc=$3 flags=$4
ISO="-workspaces 500 -agents 500 -conversations 20 -messages 20 -fast-login"
for rep in ${REPS:-1 2 3}; do
  case $sc in
    s4) ./wpbench.sh $name-r$rep $bin s4 500 "$flags" $ISO -connect-parallel 1 -x 20000 -k 32 > /dev/null ;;
    s1-*) ./wpbench.sh $name-r$rep $bin s1 500 "$flags" $ISO -connect-parallel 1 -duration 15 -s1-writers 32 -rate ${sc#s1-} > /dev/null ;;
    s2) ./wpbench.sh $name-r$rep $bin s2 500 "$flags" $ISO > /dev/null ;;
  esac
  f=results/runs/$name-r$rep
  python3 - "$f" "$sc" "$name r$rep" <<'PY'
import json,re,sys,os
f,sc,label=sys.argv[1:4]
log=open(f+'.log').read()
def g(p,default='?'):
    m=re.search(p,log); return m.group(1) if m else default
t={}
try: t=json.load(open(f+'.timing.json'))
except Exception: pass
calls=t.get('Calls',0)
_c=re.findall(r'server cpu ([0-9.]+)s, loadgen cpu [0-9.]+s \(total',log)
cpu=float(_c[-1]) if _c else float('nan')
prov=open(f+'.prov').read() if os.path.exists(f+'.prov') else ''
lib='sqlite(modernc)'
m=re.search(r'mapped (\S+) sha256 (\w+)',prov)
if m: lib='turso '+m.group(1).replace('/home/user/pbsync/turso-eval/','')+' '+m.group(2)
pb=re.search(r'bridge=(\w+) optional-symbols=(\d+/\d+)',prov)
if pb: lib+=' bridge=%s opt=%s'%pb.groups()
hwm=re.search(r'peak rss kB (\d+)',prov)
err=' ERR: '+'; '.join(re.findall(r'error: (.*)',log))[:200] if 'error:' in log else ''
ex=re.search(r'exit=(\d+)',log)
parts=[label]
if sc=='s4':
    parts.append('writes/s=%s'%g(r'writes/s=([0-9.]+)'))
    parts.append('ack p50 %s p99 %s ms'%(g(r'ack p50 ([0-9.]+)ms'),g(r'p99 ([0-9.]+)ms')))
elif sc.startswith('s1'):
    try:
        import subprocess
        r=subprocess.run(['python3','s1rate.py',f+'.calls'],capture_output=True,text=True).stdout.strip()
    except Exception: r='?'
    parts.append('completed %s/s'%r)
    parts.append('latency p50 %s p95 %s ms'%(g(r'latency ms: p50 ([0-9.]+)'),g(r'latency ms: p50 [0-9.]+ p95 ([0-9.]+)')))
    parts.append('deliveries %s'%g(r'deliveries: (\S+)'))
else:
    parts.append('ready=%ss current=%ss'%(g(r'ready=([0-9.]+)s'),g(r'current=([0-9.]+)s')))
    parts.append('load %s'%g(r'(load: [^,]+)'))
if calls:
    parts.append('server cpu %.2fs = %.0f us/write'%(cpu,cpu/calls*1e6))
    parts.append('run %.0f commit %.0f hooks %.0f wait %.0f us/call, calls/tx %.2f, loop %.0f us/entry, entries/iter %.1f'%(t.get('RunUs',0),t.get('CommitUs',0),t.get('HooksUs',0),t.get('WaitUs',0),t.get('CallsPerTx',0),t.get('LoopUs',0),t.get('EntriesPerIteration',0)))
else:
    parts.append('server cpu %.2fs'%cpu)
parts.append('peak rss %s MB'%(round(int(hwm.group(1))/1024) if hwm else '?'))
parts.append(lib)
print(' | '.join(parts)+err)
PY
done
