"""Hypothetical geometry around closed price. No execution or position recommendations."""
from math import isfinite

def scenario_geometry(frame,round_trip_cost_bps=10):
    price=frame['price'];atr=frame['atr']
    if not all(isfinite(x) for x in (price,atr,round_trip_cost_bps)) or price<=0 or atr<=0 or round_trip_cost_bps<0:
        return []
    supports=sorted((p for p in frame['support'] if 0<p<price),reverse=True)
    resistances=sorted(p for p in frame['resistance'] if p>price)
    if not supports or not resistances:return []
    low=supports[0];high=resistances[0];cost=price*round_trip_cost_bps/10000
    out=[]
    for side,invalid,target in [('up',low-atr*.25,high),('down',high+atr*.25,low)]:
        if invalid<=0:continue
        loss=abs(price-invalid)+cost;reward=abs(target-price)-cost
        out.append(dict(side=side,reference_price=price,invalidation=invalid,reference_target=target,
                        distance_to_invalidation_pct=abs(price-invalid)/price*100,
                        distance_to_target_pct=abs(target-price)/price*100,
                        assumed_round_trip_cost_bps=round_trip_cost_bps,
                        net_reward_risk=max(0,reward)/loss,net_reward_positive=reward>0,
                        caveat='Hypothetical closed-candle geometry; not a forecast, stop instruction or order. Cost assumption excludes exceptional slippage.'))
    return out
