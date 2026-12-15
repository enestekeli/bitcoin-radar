"""Displayed-depth sweep estimate, not a prediction of real execution."""
from decimal import Decimal,InvalidOperation
from bitcoin_radar.data.orderbook import best_prices

def walk(book,side,qty):
    if side not in ("buy","sell"):raise ValueError("side")
    try:q=Decimal(str(qty))
    except InvalidOperation as e:raise ValueError("quantity") from e
    if not q.is_finite() or q<=0:raise ValueError("quantity")
    if not book.synchronized or not book.bids or not book.asks:return None
    bid,ask=best_prices(book)
    if book.bid_boundary is None or book.ask_boundary is None or bid<book.bid_boundary or ask>book.ask_boundary or bid>=ask:return None
    levels=book.asks if side=="buy" else book.bids
    boundary=book.ask_boundary if side=="buy" else book.bid_boundary
    touch=ask if side=="buy" else bid
    remaining=q;notional=Decimal(0);used=0
    for price in sorted(levels,reverse=side=="sell"):
        if (side=="buy" and price>boundary) or (side=="sell" and price<boundary):break
        size=min(remaining,levels[price])
        if size<=0:continue
        notional+=size*price;remaining-=size;used+=1
        if not remaining:
            avg=notional/q
            return dict(vwap=float(avg),notional=float(notional),levels=used,
                        impact_bps=float((avg/touch-1)*(1 if side=="buy" else -1)*10000))
    return None

def economics(entry,exit,side,cost):
    # Quote tuples: bid, ask, size bid, size ask, simulated entry/exit VWAP.
    em=(entry[0]+entry[1])/2;xm=(exit[0]+exit[1])/2
    e=entry[1] if side==1 else entry[0];x=exit[0] if side==1 else exit[1]
    gross=side*(xm-em)/em*10000;touch=side*(x-e)/em*10000
    walked=side*(exit[4]-entry[4])/em*10000
    # Residual adverse slippage is distinct from visible depth impact.
    slip=cost.slippage_bps/10000
    ep=entry[4]*(1+side*slip);xp=exit[4]*(1-side*slip)
    after=side*(xp-ep)/em*10000;fee=(ep+xp)/em*cost.fee_bps
    return dict(gross_bps=gross,spread_cost_bps=gross-touch,depth_impact_bps=touch-walked,
                slippage_cost_bps=walked-after,fee_cost_bps=fee,net_bps=after-fee)
