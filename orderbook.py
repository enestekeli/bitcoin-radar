"""Transport-independent Binance Spot depth synchronizer. Not a live client."""
from decimal import Decimal, InvalidOperation
from time import monotonic

class ResyncRequired(ValueError):
    pass

class OrderBook:
    def __init__(self, symbol='BTCUSDT', max_levels=20000, clock=monotonic):
        self.symbol=symbol
        self.max_levels=max_levels
        self.clock=clock
        self.reset()

    def reset(self):
        self.bids={}; self.asks={}
        self.last_id=None; self.last_received=None
        self.bid_boundary=None; self.ask_boundary=None
        self.synchronized=False
        self.best_bid=None;self.best_ask=None

    @staticmethod
    def _id(value):
        if type(value) is not int or value<0:
            raise ValueError('invalid update ID')
        return value

    @staticmethod
    def _levels(rows, allow_zero):
        result={}
        for row in rows:
            if len(row)!=2:raise ValueError('invalid level')
            p,q=map(Decimal,row)
            if not p.is_finite() or not q.is_finite() or p<=0 or q<0 or (not allow_zero and q==0):
                raise ValueError('invalid price/quantity')
            if p in result:raise ValueError('duplicate price level')
            result[p]=q
        return result

    def _validate(self,bids,asks,best_bid,best_ask):
        if not bids or not asks or best_bid is None or best_ask is None or best_bid>=best_ask:
            raise ValueError('empty or crossed book')
        if len(bids)+len(asks)>self.max_levels:
            raise ValueError('book capacity exceeded')

    def load_snapshot(self,snapshot):
        self.reset()
        try:
            uid=self._id(snapshot['lastUpdateId'])
            bids=self._levels(snapshot['bids'],False)
            asks=self._levels(snapshot['asks'],False)
            best_bid=max(bids,default=None);best_ask=min(asks,default=None)
            self._validate(bids,asks,best_bid,best_ask)
            self.bids,self.asks,self.last_id=bids,asks,uid
            self.best_bid,self.best_ask=best_bid,best_ask
            self.bid_boundary=min(bids); self.ask_boundary=max(asks)
        except (ValueError,KeyError,TypeError,InvalidOperation) as exc:
            self.reset()
            raise ResyncRequired('invalid snapshot') from exc

    def apply(self,event):
        """Call in WebSocket arrival order after loading snapshot; replay buffered events first."""
        try:
            if self.last_id is None:raise ValueError('snapshot required')
            if event.get('s')!=self.symbol or event.get('e')!='depthUpdate':
                raise ValueError('wrong symbol or stream')
            first,last=self._id(event['U']),self._id(event['u'])
            if first>last:raise ValueError('invalid sequence')
            if last<=self.last_id:return False
            if first>self.last_id+1:raise ValueError('sequence gap')
            bid_updates=self._levels(event['b'],True)
            ask_updates=self._levels(event['a'],True)
            # One stream producer owns these dicts. Any invalid mutation resets both books.
            bids,asks=self.bids,self.asks
            best_bid=self._update_side(bids,bid_updates,self.best_bid,True)
            best_ask=self._update_side(asks,ask_updates,self.best_ask,False)
            self._validate(bids,asks,best_bid,best_ask)
            self.bids,self.asks,self.last_id=bids,asks,last
            self.best_bid,self.best_ask=best_bid,best_ask
            self.last_received=self.clock()
            self.synchronized=True
            return True
        except (ValueError,KeyError,TypeError,InvalidOperation) as exc:
            self.reset()
            raise ResyncRequired('depth stream invalid; reconnect and reload snapshot') from exc

    @staticmethod
    def _update_side(levels,updates,best,is_bid):
        # Only the stream producer mutates the books. Quantity updates at the
        # existing best do not invalidate the price; deleting it does.
        for price,quantity in updates.items():
            if quantity==0:levels.pop(price,None)
            else:
                levels[price]=quantity
                if best is not None and (price>best if is_bid else price<best):best=price
        if best is None or best not in levels:
            best=(max if is_bid else min)(levels,default=None)
        return best

    def metrics(self,max_age_seconds=2,band_bps=20):
        if not self.synchronized or self.last_received is None:
            raise ResyncRequired('waiting for snapshot/stream bridge')
        age=self.clock()-self.last_received
        if not 0<=age<=max_age_seconds:
            raise ResyncRequired('stale stream')
        best_bid,best_ask=self.best_bid,self.best_ask
        mid=(best_bid+best_ask)/2
        band=Decimal(str(band_bps))/10000
        low,high=mid*(1-band),mid*(1+band)
        # Snapshot is finite: do not infer completeness outside initial boundaries.
        covered=self.bid_boundary<=low and self.ask_boundary>=high
        b=sum(p*q for p,q in self.bids.items() if p>=low)
        a=sum(p*q for p,q in self.asks.items() if p<=high)
        return dict(last_update_id=self.last_id,age_seconds=age,mid=float(mid),
                    spread_bps=float((best_ask-best_bid)/mid*10000),
                    band_bps=band_bps,band_covered=covered,
                    imbalance=float((b-a)/(b+a)) if covered and b+a else None,
                    bid_notional=float(b),ask_notional=float(a))


def best_prices(book):
    """Read cached prices for the owned OrderBook; allow plain book fixtures."""
    if isinstance(book,OrderBook):return book.best_bid,book.best_ask
    return max(book.bids),min(book.asks)
