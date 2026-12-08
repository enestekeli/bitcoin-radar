"""Sampled Binance USD-M liquidation notifications; not complete liquidation totals."""
from collections import deque
from decimal import Decimal,InvalidOperation
import time,json,threading
URL='wss://fstream.binance.com/market/stream?streams=btcusdt@forceOrder/btcusdt@markPrice@1s'
class LiquidationWindow:
    def __init__(self,clock=time.time):
        self.clock=clock;self.reset()
    def reset(self):
        self.events=deque();self.keys=set();self.started=self.clock();self.heartbeat=None
    def prune(self,now):
        while self.events and self.events[0][0]<now-300:
            _,key,_,_=self.events.popleft();self.keys.discard(key)
    def apply(self,event):
        now=self.clock();kind=event.get('e')
        if kind=='markPriceUpdate' and event.get('s')=='BTCUSDT':
            if not -1<=now-int(event['E'])/1000<=5:raise ValueError('stale heartbeat')
            self.heartbeat=now;return
        if kind!='forceOrder':raise ValueError('unexpected stream')
        o=event['o']
        if o['s']!='BTCUSDT' or o['S'] not in ('BUY','SELL'):raise ValueError('unexpected liquidation instrument')
        ts=int(o['T'])/1000
        if not -1<=now-ts<=10:raise ValueError('stale liquidation')
        qty,price=Decimal(o['z']),Decimal(o['ap'])
        if not qty.is_finite() or not price.is_finite() or min(qty,price)<0:raise ValueError('invalid liquidation')
        if qty==0 or price==0:return
        key=(o['T'],o['S'],o['z'],o['ap'],o.get('q'),o.get('p'))
        self.prune(now)
        if key in self.keys:return
        if len(self.events)>=10000:raise ValueError('liquidation buffer exceeded')
        self.keys.add(key);self.events.append((now,key,o['S'],qty*price))
    def report(self):
        now=self.clock();self.prune(now)
        if self.heartbeat is None or not 0<=now-self.heartbeat<=5:return dict(status='unavailable',windows={})
        windows={}
        for seconds in (60,300):
            rows=[e for e in self.events if e[0]>now-seconds]
            windows[str(seconds)]=dict(observed_sell_quote=float(sum(e[3] for e in rows if e[2]=='SELL')),
                observed_buy_quote=float(sum(e[3] for e in rows if e[2]=='BUY')),notifications=len(rows),
                continuous_connection_seconds=now-self.started,window_elapsed=now-self.started>=seconds)
        return dict(status='sampled',windows=windows,scope='Latest liquidation order snapshot per symbol per 1000ms; cumulative filled quantities in notifications may overlap. Not total liquidation volume. SELL is long-liquidation proxy, BUY short-liquidation proxy.')

class LiquidationStream:
    def __init__(self,connector=None):
        self.connector=connector;self.window=LiquidationWindow();self.lock=threading.Lock();self.stop_event=threading.Event();self.thread=None;self.error=None;self.connections=0
    def start(self):
        if self.thread and self.thread.is_alive():return
        self.stop_event.clear();self.thread=threading.Thread(target=self.run,daemon=True,name='liquidations');self.thread.start()
    def report(self):
        with self.lock:
            return dict(self.window.report(),error=self.error,connections=self.connections)
    def stop(self):
        self.stop_event.set()
        if self.thread:self.thread.join(timeout=6)
    def run(self):
        try:
            from websocket import create_connection
            connect=self.connector or create_connection
        except ImportError:
            with self.lock:self.error='dependency_missing'
            return
        delay=1
        while not self.stop_event.is_set():
            ws=None;start=time.monotonic()
            try:
                ws=connect(URL,timeout=5)
                with self.lock:self.window.reset();self.connections+=1;self.error=None
                while not self.stop_event.is_set():
                    raw=ws.recv()
                    if not raw:raise ConnectionError('disconnected')
                    event=json.loads(raw)['data']
                    with self.lock:self.window.apply(event)
            except Exception as e:
                with self.lock:self.window.reset();self.error=type(e).__name__
            finally:
                if ws:
                    try:ws.close()
                    except Exception:pass
            if time.monotonic()-start>60:delay=1
            if self.stop_event.wait(delay):break
            delay=min(delay*2,30)
        with self.lock:self.window.reset()
