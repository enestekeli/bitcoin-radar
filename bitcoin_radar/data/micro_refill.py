"""Conservative arrival-order best-level refill observations, not hidden order identification."""
from collections import deque
from decimal import Decimal
from threading import Lock
from time import monotonic
from bitcoin_radar.data.orderbook import best_prices

VERSION="best-level-refill-v1"
SCOPE="Aggregated depth and trades; cancellations, different traders and batching can explain refills. No order IDs or hidden size."

class RefillTracker:
    def __init__(self,clock=monotonic):
        self.clock=clock;self.lock=Lock()
        self.reset()

    def _clear(self):
        self.levels={};self.last_depth=None;self.last_trade=None;self.started=None

    def reset(self):
        with self.lock:self._clear()

    @staticmethod
    def _level(price,qty):
        return dict(price=price,qty=qty,pending=Decimal(0),pending_at=None,drop=None,cycles=deque())

    def observe(self,book,now=None):
        """Call only after an accepted, non-bootstrap depth update."""
        now=self.clock() if now is None else now
        with self.lock:
            if not book.synchronized or not book.bids or not book.asks:
                self._clear();return
            if self.last_depth is None or not 0<=now-self.last_depth<=1:
                self._clear()
            if self.started is None:self.started=now
            self.last_depth=now
            bid,ask=best_prices(book)
            for side,price,levels,boundary in (
                ("bid",bid,book.bids,book.bid_boundary),
                ("ask",ask,book.asks,book.ask_boundary)):
                # Never interpret a level outside the initial snapshot coverage.
                if boundary is None or (side=="bid" and price<boundary) or (side=="ask" and price>boundary):
                    self.levels.pop(side,None);continue
                qty=levels[price];s=self.levels.get(side)
                if s is None or s["price"]!=price:
                    self.levels[side]=self._level(price,qty);continue
                old=s["qty"];s["qty"]=qty
                if s["pending_at"] is not None and not 0<=now-s["pending_at"]<=.5:
                    s["pending"]=Decimal(0);s["pending_at"]=None
                d=s["drop"]
                if d and not 0<=now-d["at"]<=1:s["drop"]=d=None
                if qty<old:
                    loss=old-qty
                    # A second decline invalidates the previous unconfirmed cycle.
                    s["drop"]=None
                    if loss>=old*Decimal(".2") and s["pending"]>=loss*Decimal(".5"):
                        s["drop"]=dict(at=now,baseline=old,low=qty,matched=min(loss,s["pending"]))
                    s["pending"]=Decimal(0);s["pending_at"]=None
                elif qty>old and d:
                    if qty>=d["baseline"]*Decimal(".8") and qty-d["low"]>=(d["baseline"]-d["low"])*Decimal(".5"):
                        s["cycles"].append((now,d["matched"]*price,qty-d["low"]))
                        s["drop"]=None
                        s["pending"]=Decimal(0);s["pending_at"]=None
                while s["cycles"] and now-s["cycles"][0][0]>10:s["cycles"].popleft()

    def trade(self,event,now=None):
        """Call only for sequence-accepted trades; matching is local arrival order."""
        now=self.clock() if now is None else now;side="bid" if event["m"] else "ask"
        price=Decimal(event["p"]);qty=Decimal(event["q"])
        with self.lock:
            if self.last_depth is None or not 0<=now-self.last_depth<=1:
                self._clear();return
            self.last_trade=now
            s=self.levels.get(side)
            if s is None or s["price"]!=price:return
            if s["pending_at"] is None or not 0<=now-s["pending_at"]<=.5:
                s["pending_at"]=now;s["pending"]=Decimal(0)
            s["pending"]+=qty

    def report(self,now=None):
        now=self.clock() if now is None else now
        result=dict(version=VERSION,status="insufficient",candidates=[],scope=SCOPE)
        with self.lock:
            if (self.started is None or now-self.started<10 or self.last_depth is None
                or not 0<=now-self.last_depth<=1 or self.last_trade is None
                or not 0<=now-self.last_trade<=2 or not self.levels):return result
            result["status"]="evaluated"
            for side,s in self.levels.items():
                cycles=[c for c in s["cycles"] if 0<=now-c[0]<=10]
                total=sum((c[1] for c in cycles),Decimal(0))
                if len(cycles)>=3 and total>=25000:
                    result["candidates"].append(dict(side=side,price=float(s["price"]),
                        cycles=len(cycles),matched_quote=float(total),
                        observed_refill_qty=float(sum((c[2] for c in cycles),Decimal(0))),
                        last_cycle_age_ms=round((now-cycles[-1][0])*1000)))
        return result
