"""Descriptive, fixed-rule trade-flow pattern candidates, not entry signals."""
VERSION="micro-patterns-v1"
SCOPE="Trade-only hypotheses; no proof of resting liquidity, hidden orders, stop orders or reversal."

def evaluate(rows,now_ms):
    # Rows are previously sequence-validated (timestamp,price,qty,quote,side).
    # Closed second boundary, only already received rows; never use future timestamps.
    end=now_ms//1000*1000
    prior=[];current=[]
    for r in rows:
        if end-20000<=r[0]<end:
            (current if r[0]>=end-10000 else prior).append(r)
    result=dict(version=VERSION,as_of_ms=end,absorption_status="insufficient",sweep_status="insufficient",candidates=[],scope=SCOPE)
    if not rows or not current or end-current[-1][0]>2000:return result
    def covered(seconds,window):
        return bool(rows[0][0]<=end-seconds*1000 and len(window)>=20 and
                    window[-1][0]-window[0][0]>=6000)
    def totals(window):
        buy=sum(x[3] for x in window if x[4]=="buy")
        sell=sum(x[3] for x in window if x[4]=="sell")
        return buy,sell
    if not covered(10,current):return result
    buy,sell=totals(current);total=buy+sell
    start,last=current[0][1],current[-1][1]
    low,high=min(x[1] for x in current),max(x[1] for x in current)
    move=(last/start-1)*10000
    result.update(absorption_status="evaluated",window_trade_count=len(current),buy_quote=buy,sell_quote=sell,price_change_bps=move)
    for side,dominant,adverse in (("sell",sell,(start-low)/start*10000),("buy",buy,(high-start)/start*10000)):
        # One-sided high notional, limited directional excursion AND a flat/slightly opposing close.
        directional=move if side=="buy" else -move
        if total>=50000 and dominant/total>=.70 and adverse<=3 and -2<=directional<=1:
            result["candidates"].append(dict(kind="sell_absorption" if side=="sell" else "buy_absorption",
                count=len(current),quote=total,dominant_share=dominant/total,price_change_bps=move,
                directional_excursion_bps=adverse))
    if not covered(20,prior):return result
    result["sweep_status"]="evaluated"
    ref_low,ref_high=min(x[1] for x in prior),max(x[1] for x in prior)
    # A close outside the prior range cannot be a reclaim in either direction.
    if not ref_low<=last<=ref_high:return result
    # Require actual prints beyond an observed prior extreme, followed by reclaim.
    for side,level in (("down",ref_low),("up",ref_high)):
        sign=-1 if side=="down" else 1
        if sign*(last/level-1)*10000> -1:continue
        extreme=low if side=="down" else high
        if sign*(extreme/level-1)*10000<2:continue
        first=final=None
        for i,x in enumerate(current):
            if sign*(x[1]/level-1)*10000>=2:
                if first is None:first=i
                final=i
        if first is None:continue
        excursion=current[first:final+1]
        outside=[x for x in excursion if sign*(x[1]-level)>0]
        if len(outside)<5 or final>=len(current)-1:continue
        b,s=totals(outside);quote=b+s
        if quote<10000:continue
        share=(s if side=="down" else b)/quote
        if share<.65:continue
        result["candidates"].append(dict(kind="down_sweep_reclaim" if side=="down" else "up_sweep_reclaim",
            reference_price=level,extreme_price=min(x[1] for x in excursion) if side=="down" else max(x[1] for x in excursion),
            reclaim_price=last,count=len(outside),quote=quote,dominant_share=share))
    return result
