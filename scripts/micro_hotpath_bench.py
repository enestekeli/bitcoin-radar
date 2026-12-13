"""Deterministic comparison of hot-path variants, with exact output checks."""
import json,time
from statistics import median
from orderbook import OrderBook
from microstructure import MicroTape
from micro_patterns import evaluate

class FullScanBook(OrderBook):
    @staticmethod
    def _update_side(levels,updates,best,is_bid):
        for price,qty in updates.items():
            if qty==0:levels.pop(price,None)
            else:levels[price]=qty
        return (max if is_bid else min)(levels,default=None)

def run():
    snapshot=dict(lastUpdateId=1,bids=[[str(50000-i),"1"] for i in range(1,1001)],
                  asks=[[str(50000+i),"1"] for i in range(1,1001)])
    events=[dict(e="depthUpdate",s="BTCUSDT",U=i+2,u=i+2,
                 b=[[str(49900-i%500),str(1+i%5)]],a=[]) for i in range(10000)]
    def depth(cls):
        book=cls();book.load_snapshot(snapshot);t=time.perf_counter()
        for e in events:book.apply(e)
        elapsed=time.perf_counter()-t
        return elapsed,(book.bids,book.asks,book.best_bid,book.best_ask,book.last_id)
    old=[];new=[]
    for _ in range(3):
        a,x=depth(FullScanBook);b,y=depth(OrderBook)
        if x!=y:raise AssertionError("depth mismatch")
        old.append(a);new.append(b)
    tape=MicroTape(wall=lambda:1000.,mono=lambda:1000.)
    for i in range(12000):
        tape.record(dict(T=880000+i*10,p=str(50000+i%5),q=".1",m=bool(i%2)))
    def full():return evaluate(list(tape.rows),1000000)
    expected=full()
    if tape.patterns()!=expected:raise AssertionError("detector mismatch")
    def timed(fn):
        samples=[]
        for _ in range(3):
            t=time.perf_counter()
            for _ in range(300):fn()
            samples.append(time.perf_counter()-t)
        return median(samples)
    o,n=median(old),median(new);a,b=timed(full),timed(tape.patterns)
    return dict(depth_updates=len(events),levels_per_side=1000,depth_full_scan_seconds=o,
        depth_incremental_seconds=n,depth_speedup=o/n,pattern_calls=300,pattern_full_ring_seconds=a,
        pattern_recent_seconds=b,pattern_speedup=a/b,
        scope="Synthetic isolated operations; same outputs checked, median of three runs, no speed threshold. Not end-to-end throughput or local PC performance.")
if __name__=="__main__":print(json.dumps(run(),indent=2))
