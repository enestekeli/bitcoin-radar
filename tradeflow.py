"""Bounded aggregate trade replay. Volumes are quote notional, not contracts."""
from collections import deque
from decimal import Decimal, InvalidOperation
from time import time
from flow_context import divergence

class FlowGap(ValueError):
    pass

class TradeFlow:
    def __init__(self, window=300, max_trades=100000, clock=time):
        if window<=0 or max_trades<1:raise ValueError('invalid window')
        self.window=window; self.max_trades=max_trades; self.clock=clock
        self.reset()

    def reset(self):
        self.events=deque(); self.last_id=None; self.last_ts=None; self.started=None
        self.cvd_quote=Decimal(0);self.cvd_base=Decimal(0);self.session_count=0

    def apply(self,event):
        try:
            if event.get('e')!='aggTrade' or event.get('s')!='BTCUSDT':raise ValueError('wrong stream')
            uid=event['a']; ts=event['T']/1000; now=self.clock()
            if type(uid) is not int or uid<0 or type(event['m']) is not bool:raise ValueError('invalid trade fields')
            if not now-30<=ts<=now+5:raise ValueError('trade timestamp out of range')
            p,q=Decimal(event['p']),Decimal(event['q'])
            if not p.is_finite() or not q.is_finite() or p<=0 or q<=0:raise ValueError('invalid trade')
            if self.last_id is not None:
                if uid<=self.last_id:return False
                if uid!=self.last_id+1 or ts<self.last_ts:raise ValueError('aggregate trade gap/order')
            self.prune(now)
            if len(self.events)>=self.max_trades:raise ValueError('trade capacity exceeded')
            if self.started is None:self.started=ts
            self.events.append((ts,p,p*q,event['m']))
            self.cvd_quote+=(-p*q if event['m'] else p*q)
            self.cvd_base+=(-q if event['m'] else q);self.session_count+=1
            self.last_id=uid; self.last_ts=ts
            return True
        except (ValueError,KeyError,TypeError,InvalidOperation,OverflowError) as exc:
            self.reset(); raise FlowGap('trade flow interrupted; warming up again') from exc

    def prune(self,now):
        while self.events and self.events[0][0]<=now-self.window:self.events.popleft()

    def metrics(self):
        now=self.clock(); self.prune(now)
        if self.started is None or self.last_ts is None or not 0<=now-self.last_ts<=5:return None
        windows={}
        for seconds in (15,60,300):
            if seconds>self.window:continue
            rows=[e for e in self.events if e[0]>now-seconds and e[0]<=now]
            buy=sum((e[2] for e in rows if not e[3]),Decimal(0))
            sell=sum((e[2] for e in rows if e[3]),Decimal(0))
            complete=now-self.started>=seconds
            windows[str(seconds)]=dict(buy_quote=float(buy),sell_quote=float(sell),delta_quote=float(buy-sell),
                taker_buy_share=float(buy/(buy+sell)) if buy+sell else None,count=len(rows),complete=complete,divergence=divergence(rows,complete))
        return dict(windows=windows,age_seconds=now-self.last_ts,cumulative=dict(quote=float(self.cvd_quote),base=float(self.cvd_base),started_epoch=self.started,count=self.session_count,scope='continuous session; resets after gap or reconnect'),scope='Binance BTCUSDT spot aggregate trades; rolling quote delta')
