"""Bounded in-memory observation of accepted Binance aggregate trades; no execution."""
import math
import threading
import time
from collections import deque, defaultdict
from bitcoin_radar.analysis.micro_patterns import evaluate

class MicroTape:
    def __init__(self,capacity=12000,wall=time.time,mono=time.monotonic):
        if capacity<1:raise ValueError("capacity")
        self.rows=deque(maxlen=capacity);self.lock=threading.Lock();self.wall=wall;self.mono=mono
        self.reset("not_started")

    def reset(self,status="reset"):
        with self.lock:
            self.rows.clear();self.status=status;self.last_received=None;self.first_ms=None

    def record(self,event,received_mono=None):
        # Called only after sequence validation by TradeFlow.
        t=round(event["T"]);price=float(event["p"]);qty=float(event["q"]);quote=price*qty
        if not all(math.isfinite(x) and x>0 for x in (price,qty,quote)):
            self.reset("invalid_numeric");return
        with self.lock:
            if self.first_ms is None:self.first_ms=t
            self.rows.append((t,price,qty,quote,"sell" if event["m"] else "buy"))
            self.last_received=self.mono() if received_mono is None else received_mono;self.status="observed"

    def patterns(self,now_ms=None,received_mono=None):
        now=round(self.wall()*1000) if now_ms is None else now_ms
        mono=self.mono() if received_mono is None else received_mono
        with self.lock:
            age=(mono-self.last_received)*1000 if self.last_received is not None else None
            rows=[]
            if self.status=='observed' and age is not None and 0<=age<=2000:
                cutoff=now//1000*1000-20000
                # Accepted aggregate trades have nondecreasing exchange time.
                # Retain one predecessor for the original coverage check.
                for row in reversed(self.rows):
                    rows.append(row)
                    if row[0]<cutoff:break
                rows.reverse()
        return evaluate(rows,now)

    def report(self,period="250"):
        if period not in ("tick","100","250","500","1000"):raise ValueError("period")
        now=round(self.wall()*1000)
        with self.lock:
            age=(self.mono()-self.last_received)*1000 if self.last_received is not None else None
            if self.status!="observed" or age is None or not 0<=age<=5000 or not self.rows:
                return dict(status="stale" if self.status=="observed" else self.status,period=period,bars=[],trades=[],footprint=[])
            rows=list(self.rows);first=self.first_ms
        rows=[z for z in rows if now-120000<z[0]<=now]
        if not rows or now-rows[-1][0]>5000:
            return dict(status="stale",period=period,bars=[],trades=[],footprint=[])
        def bar(t,z):
            return dict(t=t,o=z[1],h=z[1],l=z[1],c=z[1],count=1)
        if period=="tick":
            bars=[bar(z[0],z) for z in rows[-120:]];start=bars[0]["t"];end=now+1
        else:
            step=int(period);end=(now//step+1)*step;start=end-120*step;group={}
            for z in rows:
                if z[0]<start:continue
                t=z[0]//step*step
                if t not in group:group[t]=bar(t,z)
                else:
                    b=group[t];b["h"]=max(b["h"],z[1]);b["l"]=min(b["l"],z[1]);b["c"]=z[1];b["count"]+=1
            bars=list(group.values())
        recent=[z for z in rows if z[0]>now-10000]
        buy=sum(z[3] for z in recent if z[4]=="buy");sell=sum(z[3] for z in recent if z[4]=="sell")
        bins=defaultdict(lambda:[0.,0.])
        for z in recent:bins[math.floor(z[1]/10)*10][z[4]=="sell"]+=z[3]
        top=sorted(sorted(bins,key=lambda k:sum(bins[k]),reverse=True)[:30],reverse=True)
        # A ring overflow can remove part of the requested window.
        complete=first<=now-10000 and rows[0][0]<=now-10000
        return dict(status="observed",period=period,start_ms=start,end_ms=end,receive_age_ms=age,
                    last_price=rows[-1][1],bars=bars,full_10s=complete,buy_quote=buy,sell_quote=sell,
                    patterns=evaluate(rows if age<=2000 else [],now),
                    footprint=[dict(low=k,buy_quote=bins[k][0],sell_quote=bins[k][1]) for k in top],
                    footprint_truncated=len(bins)>30,
                    trades=[dict(t=z[0],price=z[1],qty=z[2],side=z[4]) for z in reversed(rows[-40:])],
                    scope="Binance spot aggregate trades, local bounded memory. No synthetic candles, full exchange tape, historical archive or execution.")
