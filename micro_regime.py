"""Causal trailing depth midpoint regime, fixed exploratory thresholds."""
from collections import deque
import math
VERSION="micro-regime-v1"
REGIMES=("up","down","range","high_volatility","unknown")
NS=1_000_000_000
class Regime:
    def __init__(self):self.reset()
    def reset(self):self.rows=deque(maxlen=61)
    def observe(self,ns,mid):
        if not math.isfinite(mid) or mid<=0:
            self.reset();return
        sec=ns//NS
        if self.rows and sec<self.rows[-1][0]:self.reset()
        if self.rows and sec==self.rows[-1][0]:self.rows[-1]=(sec,mid)
        else:self.rows.append((sec,mid))
    def classify(self,ns):
        end=ns//NS
        rows=[r for r in self.rows if end-60<=r[0]<end]
        if len(rows)!=60 or any(r[0]!=end-60+i for i,r in enumerate(rows)):
            return "unknown"
        p=[r[1] for r in rows]
        change=(p[-1]-p[0])/p[0]*10000
        span=(max(p)-min(p))/p[0]*10000
        if span>=20:return "high_volatility"
        if span and abs(change)>=5 and abs(change)/span>=.5:return "up" if change>0 else "down"
        return "range"
