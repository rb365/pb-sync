#!/usr/bin/env python3
# summ_engine.py FILE: group wpturso output lines by configuration; min-max over repetitions.
import re, sys, collections
g = collections.OrderedDict()
fails = []
for l in open(sys.argv[1]):
    l = l.strip()
    l = re.sub(r'^r\d ', '', l)
    if l.startswith('FAILED') or 'writes/s' not in l:
        if l: fails.append(l)
        continue
    cfg, rest = l.split(' | ', 1)
    cfg = cfg.replace(' prepare=true', '').replace(' prepare=false', ' noprep')
    m = lambda p: re.search(p, rest)
    w = float(m(r'(\d+) writes/s').group(1))
    cpw = float(m(r'\(([0-9.]+) per write\)').group(1))
    inv = int(m(r'inversions of seq (-?\d+)').group(1))
    gaps = int(m(r'seq gaps (-?\d+)').group(1))
    p99 = float(m(r'p99 ([0-9.]+)').group(1))
    sk = m(r'skipped (\d+)')
    g.setdefault(cfg, []).append((w, cpw, inv, gaps, p99, int(sk.group(1)) if sk else None))
def rng(xs, f='%.0f'):
    xs = [x for x in xs if x is not None]
    if not xs: return '-'
    a, b = min(xs), max(xs)
    return (f % a) if a == b else (f % a) + '-' + (f % b)
print('%-62s %13s %11s %11s %9s %11s %s' % ('config', 'writes/s', 'confl/write', 'inversions', 'gaps', 'p99 ms', 'reader skipped'))
for k, v in g.items():
    print('%-62s %13s %11s %11s %9s %11s %s %s' % (k, rng([x[0] for x in v]), rng([x[1] for x in v], '%.2f'), rng([x[2] for x in v]),
          rng([x[3] for x in v]), rng([x[4] for x in v], '%.1f'), rng([x[5] for x in v]), '' if len(v) == 3 else '(n=%d)' % len(v)))
for f in fails: print('  ', f[:300])
