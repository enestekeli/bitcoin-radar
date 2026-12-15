"""Causal closed-bar policies for long/flat research; not validated trade signals."""
from statistics import mean,pstdev
from math import isfinite
from bitcoin_radar.analysis.structure import regime

STRATEGIES=('trend','mean_reversion','breakout','adaptive')
def policy(rows,j,fast,slow,atr,rs,kind):
    """Inputs at j and earlier only. Existing positions retain their entry policy."""
    if kind not in STRATEGIES:raise ValueError('unknown strategy')
    if j<40 or fast[j] is None or slow[j] is None or atr[j] is None:
        return dict(strategy='flat',entry=False,exit=False,regime='unknown')
    price=rows[j]['c'];a=atr[j]
    context=regime(rows[max(0,j-40):j+1],a,abs(fast[j]-slow[j])/max(a,1e-12))['name']
    close=[r['c'] for r in rows[j-19:j+1]]
    mid=mean(close);sd=pstdev(close)
    high=max(r['h'] for r in rows[j-20:j])
    low10=min(r['l'] for r in rows[j-10:j])
    # Breakout excludes the signal candle from the channel.
    breakout=price>high and price>fast[j]
    selected=kind
    if kind=='adaptive':
        selected='flat' if context in ('volatile','unknown') else 'breakout' if breakout and context in ('trending','transition') else 'trend' if context=='trending' else 'mean_reversion' if context=='ranging' else 'flat'
    if selected=='trend':
        entry=fast[j]>slow[j] and price>fast[j];exit=fast[j]<slow[j] or price<slow[j]
    elif selected=='mean_reversion':
        entry=sd>0 and rs[j] is not None and rs[j]<35 and price<mid-1.5*sd
        exit=price>=mid or (rs[j] is not None and rs[j]>=60)
    elif selected=='breakout':
        entry=breakout;exit=price<low10 or price<fast[j]
    else:entry=exit=False
    return dict(strategy=selected,entry=entry,exit=exit,regime=context)
def position_budget(cash,equity,price,distance,fee,slip,max_allocation,risk_fraction):
    """Budget capped by cash/exposure and modeled stop loss including costs."""
    if not all(isfinite(x) for x in (cash,equity,price,distance,fee,slip,max_allocation)) or cash<=0 or equity<=0 or not 0<distance<price:return 0.
    cap=min(cash,equity*max_allocation)
    if risk_fraction is None:return cap
    exit_price=(price-distance)*(1-slip)
    unit_cost=price*(1+fee)
    loss_per_unit=unit_cost-exit_price*(1-fee)
    if loss_per_unit<=0:return 0.
    return min(cap,equity*risk_fraction/loss_per_unit*unit_cost)
