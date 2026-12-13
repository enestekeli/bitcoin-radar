import unittest,random
from micro_patterns import evaluate
# Frozen pre-optimization detector for differential testing.
"""Descriptive, fixed-rule trade-flow pattern candidates, not entry signals."""
VERSION="micro-patterns-v1"
SCOPE="Trade-only hypotheses; no proof of resting liquidity, hidden orders, stop orders or reversal."

def reference(rows,now_ms):
    # Rows are previously sequence-validated (timestamp,price,qty,quote,side).
    # Closed second boundary, only already received rows; never use future timestamps.
    end=now_ms//1000*1000
    recent=[r for r in rows if end-20000<=r[0]<end]
    result=dict(version=VERSION,as_of_ms=end,absorption_status="insufficient",sweep_status="insufficient",candidates=[],scope=SCOPE)
    if not rows or not recent or end-recent[-1][0]>2000:return result
    current=[r for r in recent if r[0]>=end-10000]
    prior=[r for r in recent if r[0]<end-10000]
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
    # Require actual prints beyond an observed prior extreme, followed by reclaim.
    for side,level in (("down",ref_low),("up",ref_high)):
        sign=-1 if side=="down" else 1
        beyond=[(i,x) for i,x in enumerate(current) if sign*(x[1]/level-1)*10000>=2]
        if not beyond:continue
        first,final=beyond[0][0],beyond[-1][0]
        excursion=current[first:final+1]
        outside=[x for x in excursion if sign*(x[1]-level)>0]
        if len(outside)<5 or final>=len(current)-1:continue
        b,s=totals(outside);quote=b+s
        if quote<10000:continue
        share=(s if side=="down" else b)/quote
        if share<.65 or sign*(last/level-1)*10000> -1:continue
        # Close must be inside the prior range, not across its opposite extreme.
        if not ref_low<=last<=ref_high:continue
        result["candidates"].append(dict(kind="down_sweep_reclaim" if side=="down" else "up_sweep_reclaim",
            reference_price=level,extreme_price=min(x[1] for x in excursion) if side=="down" else max(x[1] for x in excursion),
            reclaim_price=last,count=len(outside),quote=quote,dominant_share=share))
    return result

class PatternOptimizationTests(unittest.TestCase):
    def test_randomized_exact_output(self):
        rng=random.Random(812)
        for i in range(300):
            rows=[]
            base=50000
            for j in range(rng.randrange(10,250)):
                t=970000+j*150
                price=base+rng.randrange(-40,41)
                qty=rng.choice((.01,.1,.5))
                rows.append((t,price,qty,price*qty,rng.choice(("buy","sell"))))
            now=rng.randrange(985000,1015000)
            self.assertEqual(evaluate(rows,now),reference(rows,now))
    def test_directional_reclaim_equivalence(self):
        for direction in (-1,1):
            rows=[(979000,50000,.2,10000,"sell")]
            for j in range(80):
                p=50000+(-10 if j%2 else 10)
                rows.append((980000+j*120,p,.2,p*.2,"sell"))
            for j in range(80):
                p=50000+direction*30 if 15<=j<45 else 50000
                rows.append((990000+j*120,p,.2,p*.2,"sell" if direction<0 else "buy"))
            self.assertEqual(evaluate(rows,1000000),reference(rows,1000000))
