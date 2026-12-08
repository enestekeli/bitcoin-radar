"""Deterministic accelerated fault/load replay; no upstream network calls."""
import argparse,json,time,tracemalloc
from decimal import Decimal
from orderbook import OrderBook,ResyncRequired
from tradeflow import TradeFlow,FlowGap
from depth_history import buckets

def run(events=30000):
    if not 1000<=events<=1000000:raise ValueError('events 1000–1000000')
    now=[1800000000.];book=OrderBook(clock=lambda:now[0]);flow=TradeFlow(clock=lambda:now[0])
    uid=0;tradeid=0;resets=0;max_events=0;publications=0
    def bootstrap():
        nonlocal uid
        book.load_snapshot(dict(lastUpdateId=uid,bids=[[str(60000-i), '1'] for i in range(1,151)],asks=[[str(60000+i),'1'] for i in range(1,151)]))
        uid+=1
        book.apply(dict(e='depthUpdate',s='BTCUSDT',U=uid,u=uid,b=[],a=[]))
    bootstrap();start=time.perf_counter();tracemalloc.start()
    try:
        for i in range(events):
            now[0]+=.1
            tradeid+=1
            flow.apply(dict(e='aggTrade',s='BTCUSDT',a=tradeid,T=int(now[0]*1000),p=str(60000+i%17),q='.01',m=bool(i%2)))
            if i%10==0:
                uid+=1
                book.apply(dict(e='depthUpdate',s='BTCUSDT',U=uid,u=uid,b=[[str(59900-i%20),'2']],a=[]))
            if i%100==0:
                f=flow.metrics(include_profile=True);m=book.metrics()
                assert f and f['windows']['15']['count']<=151 and m['band_covered']
                assert buckets(book.bids,book.asks,m['mid'],True) is not None
                publications+=1
            if i and i%5000==0:
                # Invalid sequence must clear stale state, then warm up after recovery.
                try:book.apply(dict(e='depthUpdate',s='BTCUSDT',U=uid+2,u=uid+2,b=[],a=[]))
                except ResyncRequired:pass
                else:raise AssertionError('gap accepted')
                assert not book.synchronized and book.last_id is None
                try:flow.apply(dict(e='aggTrade',s='BTCUSDT',a=tradeid+2,T=int(now[0]*1000),p='60000',q='.01',m=False))
                except FlowGap:pass
                else:raise AssertionError('flow gap accepted')
                assert flow.metrics() is None
                tradeid+=2;uid+=2;bootstrap();resets+=1
            max_events=max(max_events,len(flow.events))
            assert len(flow.events)<=3100 and len(book.bids)+len(book.asks)<=320
        current,peak=tracemalloc.get_traced_memory()
    finally:tracemalloc.stop()
    return dict(events=events,simulated_seconds=events*.1,publications=publications,resyncs=resets,max_retained_trades=max_events,
                elapsed_seconds=round(time.perf_counter()-start,3),traced_current_bytes=current,traced_peak_bytes=peak,
                scope='Accelerated synthetic stream; tracemalloc Python allocation bytes, not process RSS or real-time provider stability.')
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--events',type=int,default=30000)
    print(json.dumps(run(p.parse_args().events),indent=2))
