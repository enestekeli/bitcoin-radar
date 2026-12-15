"""Bounded aggregate trade replay. Volumes are quote notional, not contracts."""
from collections import deque
from decimal import Decimal, InvalidOperation
from time import time
from functools import lru_cache
from bitcoin_radar.analysis.flow_context import divergence_totals
from bitcoin_radar.analysis.volume_profile import profile_bins

PROFILE_TICK=Decimal('10')

@lru_cache(maxsize=4096)
def profile_key(price):
    return int(price//PROFILE_TICK)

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

    def apply(self,event,now=None):
        try:
            if event.get('e')!='aggTrade' or event.get('s')!='BTCUSDT':raise ValueError('wrong stream')
            uid=event['a']; ts=event['T']/1000; now=self.clock() if now is None else now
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
            quote=p*q
            self.events.append((ts,p,quote,event['m']))
            self.cvd_quote+=(-quote if event['m'] else quote)
            self.cvd_base+=(-q if event['m'] else q);self.session_count+=1
            self.last_id=uid; self.last_ts=ts
            return True
        except (ValueError,KeyError,TypeError,InvalidOperation,OverflowError) as exc:
            self.reset(); raise FlowGap('trade flow interrupted; warming up again') from exc

    def prune(self,now):
        while self.events and self.events[0][0]<=now-self.window:self.events.popleft()

    def metrics(self,include_profile=False):
        now=self.clock(); self.prune(now)
        if self.started is None or self.last_ts is None or not 0<=now-self.last_ts<=5:return None
        windows={};bins={};sizes=[s for s in (15,60,300) if s<=self.window]
        buy=sell=Decimal(0);count=0;first=last=None;idx=0
        def emit(seconds):
            complete=now-self.started>=seconds
            windows[str(seconds)]=dict(buy_quote=float(buy),sell_quote=float(sell),delta_quote=float(buy-sell),
                taker_buy_share=float(buy/(buy+sell)) if buy+sell else None,count=count,complete=complete,
                divergence=divergence_totals(first,last,count,buy,sell,complete))
        # Newest to oldest; emit each nested window at its cutoff. No list copies.
        for e in reversed(self.events):
            if e[0]>now:continue
            while idx<len(sizes) and e[0]<=now-sizes[idx]:
                emit(sizes[idx]);idx+=1
            if idx==len(sizes) and not include_profile:break
            if idx<len(sizes):
                if last is None:last=e
                first=e;count+=1
                if e[3]:sell+=e[2]
                else:buy+=e[2]
            if include_profile:
                k=profile_key(e[1]);bins[k]=bins.get(k,Decimal(0))+e[2]
        while idx<len(sizes):
            emit(sizes[idx]);idx+=1
        result=dict(windows=windows,age_seconds=now-self.last_ts,cumulative=dict(quote=float(self.cvd_quote),base=float(self.cvd_base),started_epoch=self.started,count=self.session_count,scope='continuous session; resets after gap or reconnect'),scope='Binance BTCUSDT spot aggregate trades; rolling quote delta')
        if include_profile:
            try:result['profile']=profile_bins(bins)
            except ValueError:result['profile']=None
            result['profile_complete']=windows.get('300',{}).get('complete',False)
        return result
