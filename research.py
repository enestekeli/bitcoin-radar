"""Bounded user-triggered historical research."""
import time,threading
from engine import INTERVALS
from historical import historical,SUPPORTED
from backtest import replay,walk_forward,Config
LOCK=threading.Lock()
def run_research(get,interval='15m',days=14,now_ms=None):
    if interval not in SUPPORTED or not 7<=days<=30:raise ValueError('invalid interval/days')
    if not LOCK.acquire(blocking=False):raise RuntimeError('replay busy')
    try:
        step=INTERVALS[interval]*1000;now=int(time.time()*1000) if now_ms is None else now_ms
        end=now//step*step;start=end-days*86400000
        rows=historical(get,interval,start-200*step,end,now_ms=now)
        base=replay(rows,interval)
        n=len(rows)-200
        grid=[Config(),Config(fast=9,slow=21),Config(fast=12,slow=50)]
        train=max(50,n//2);test=max(20,n//6)
        wf=walk_forward(rows,interval,grid,train,test)
        # Limit graph payload, retain last and first points.
        for r in (base,wf):
            points=r['equity'];stride=max(1,len(points)//500)
            r['equity']=points[::stride]
            if points and r['equity'][-1]!=points[-1]:r['equity'].append(points[-1])
        base['trades']=base['trades'][-100:]
        return dict(baseline=base,walk_forward=wf,source='Binance spot closed candles',days=days)
    finally:LOCK.release()
