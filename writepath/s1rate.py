# s1rate.py FILE.calls: completed calls/s while the server was saturated
# (slope between the first and last sample with calls between 10% and 90% of the final count)
import sys
pts=[tuple(map(float,l.split())) for l in open(sys.argv[1]) if len(l.split())==2]
final=pts[-1][1]
mid=[p for p in pts if 0.1*final<=p[1]<=0.9*final]
print("%.0f" % ((mid[-1][1]-mid[0][1])/(mid[-1][0]-mid[0][0])))
