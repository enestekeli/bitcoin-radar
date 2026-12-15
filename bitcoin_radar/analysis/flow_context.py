"""Aligned observed trade-flow/price comparisons and futures context."""
from math import isfinite
from decimal import Decimal
def finite(x):return isinstance(x,(int,float)) and not isinstance(x,bool) and isfinite(x)

def divergence(rows,complete):
    if not complete or len(rows)<20:return dict(status='insufficient',kind=None)
    buy=sum((x[2] for x in rows if not x[3]),Decimal(0))
    sell=sum((x[2] for x in rows if x[3]),Decimal(0))
    return divergence_totals(rows[0],rows[-1],len(rows),buy,sell,complete)

def divergence_totals(first,last,count,buy,sell,complete):
    if not complete or count<20 or first is None or last is None:return dict(status='insufficient',kind=None)
    span=last[0]-first[0]
    if span<=0:return dict(status='insufficient',kind=None)
    if buy+sell<=0:return dict(status='insufficient',kind=None)
    change=float(last[1]/first[1]-1)*10000
    balance=float((buy-sell)/(buy+sell))
    kind='price_up_sell_pressure' if change>=5 and balance<=-.2 else 'price_down_buy_pressure' if change<=-5 and balance>=.2 else 'none'
    return dict(status='observed',kind=kind,price_change_bps=change,delta_share=balance,count=count,span_seconds=span,
                scope='Same spot trade window; disagreement heuristic, not a reversal forecast.')

def futures_context(oi,futures,now_ms):
    if not oi or not futures:return dict(status='insufficient')
    ts=oi.get('as_of_ms',0);ft=futures.get('as_of_ms',0)
    if not 0<=now_ms-ts<=900000 or not 0<=now_ms-ft<=120000:return dict(status='stale')
    points=oi.get('points',[])
    if len(points)<4:return dict(status='insufficient')
    a,b=points[-4],points[-1]
    if b['t']!=ts or b['t']-a['t']!=900000:return dict(status='insufficient')
    if not all(finite(p.get(k)) and p[k]>0 for p in (a,b) for k in ('qty','notional')):return dict(status='insufficient')
    # OI notional / quantity is an implied valuation proxy, not actual spot price.
    price=(b['notional']/b['qty'])/(a['notional']/a['qty'])
    price_pct=(price-1)*100;oi_pct=(b['qty']/a['qty']-1)*100
    funding=futures.get('last_funding_rate')
    if not finite(funding):return dict(status='insufficient')
    price_side='up' if price_pct>=.1 else 'down' if price_pct<=-.1 else 'flat'
    oi_side='expanding' if oi_pct>=.2 else 'contracting' if oi_pct<=-.2 else 'flat'
    label=price_side+'_'+oi_side
    return dict(status='observed',regime=label,price_proxy_change_pct=price_pct,oi_change_pct=oi_pct,funding_rate=funding,
                funding_context='positive' if funding>.0001 else 'negative' if funding<-.0001 else 'near_zero',
                start_ms=a['t'],end_ms=b['t'],funding_as_of_ms=ft,
                scope='15m matched OI quantity and implied futures valuation; funding is current snapshot, not aligned historical value. No inference of long/short counts.')
