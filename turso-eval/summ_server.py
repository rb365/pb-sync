#!/usr/bin/env python3
# summ_server.py FILE: min-max over repetitions of results/server.txt lines.
import re,sys,collections
g=collections.OrderedDict()
for l in open(sys.argv[1]):
    m=re.match(r'(\S+) r(\d) \| (.*)',l.strip())
    if not m: continue
    k,rest=m.group(1),m.group(3)
    def f(p):
        x=re.search(p,rest); return float(x.group(1)) if x and x.group(1)!='?' else None
    d=dict(rate=f(r'(?:writes/s=|completed )([0-9.?]+)'),p50=f(r'(?:ack p50|latency p50) ([0-9.]+)'),tail=f(r'(?:p99|p95) ([0-9.]+) ms'),
      cpu=f(r'= (\d+) us/write'),run=f(r'run (\d+)'),commit=f(r'commit (\d+)'),hooks=f(r'hooks (\d+)'),wait=f(r'wait (\d+)'),
      ctx=f(r'calls/tx ([0-9.]+)'),loop=f(r'loop (\d+) us/entry'),rss=f(r'peak rss (\d+) MB'),ready=f(r'ready=([0-9.]+)s'))
    d['deliv']=re.search(r'deliveries (\S+)',rest).group(1) if 'deliveries' in rest else ''
    d['lib']='turso-patched' if 'turso repo' in rest else 'modernc'
    d['err']='ERR' in rest
    g.setdefault(k,[]).append(d)
def r(v,key,fmt='%.0f'):
    xs=[x[key] for x in v if x[key] is not None]
    if not xs: return '-'
    a,b=min(xs),max(xs)
    return fmt%a if fmt%a==fmt%b else fmt%a+'-'+fmt%b
print('%-16s %11s %13s %11s %9s %9s %7s %6s %11s %8s %7s %9s %s'%('config','rate/s','p50 ms','tail ms','cpu us/w','run us','commit','hooks','wait us','calls/tx','loop us','rss MB','engine'))
for k,v in g.items():
    print('%-16s %11s %13s %11s %9s %9s %7s %6s %11s %8s %7s %9s %s%s%s'%(k,r(v,'rate'),r(v,'p50','%.1f'),r(v,'tail','%.0f'),r(v,'cpu'),r(v,'run'),r(v,'commit'),r(v,'hooks'),r(v,'wait'),r(v,'ctx','%.1f'),r(v,'loop'),r(v,'rss'),v[0]['lib'],
      '' if len(v)==3 else ' (n=%d)'%len(v),' ERR' if any(x['err'] for x in v) else ''))
