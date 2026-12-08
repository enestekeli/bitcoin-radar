"""Volume-at-price from observed trades, not OHLCV approximation."""
from decimal import Decimal

def profile(events, tick='10', value_fraction=0.7):
    tick=Decimal(tick)
    if tick<=0 or not 0<value_fraction<=1:raise ValueError('invalid profile configuration')
    bins={}
    for _,price,notional,_ in events:
        if price<=0 or notional<=0:raise ValueError('invalid trade')
        key=int(price//tick)
        bins[key]=bins.get(key,Decimal(0))+notional
    return profile_bins(bins,tick,value_fraction)

def profile_bins(bins,tick=Decimal('10'),value_fraction=.7):
    if tick<=0 or not 0<value_fraction<=1:raise ValueError('invalid profile configuration')
    if not bins:return None
    total=sum(bins.values())
    peak=min(bins,key=lambda k:(-bins[k],k))
    low=high=peak; captured=bins[peak]
    minimum,maximum=min(bins),max(bins)
    # Include empty price bins, making value area contiguous.
    if maximum-minimum>10000:raise ValueError('profile price span too large')
    goal=total*Decimal(str(value_fraction))
    while captured<goal and (low>minimum or high<maximum):
        left=bins.get(low-1,Decimal(0)) if low>minimum else Decimal(-1)
        right=bins.get(high+1,Decimal(0)) if high<maximum else Decimal(-1)
        if left>=right:low-=1;captured+=left
        else:high+=1;captured+=right
    return dict(poc=float((Decimal(peak)+Decimal('.5'))*tick),val=float(low*tick),
                vah=float((high+1)*tick),tick=float(tick),total_quote=float(total),
                value_share=float(captured/total),bins=[dict(low=float(k*tick),quote=float(v)) for k,v in sorted(bins.items())],
                scope='observed spot trade quote volume, not full-session volume profile')
