"""Read-only single-producer market stream with bounded bootstrap and reconnect."""
import json, threading, time
from concurrent.futures import ThreadPoolExecutor
from bitcoin_radar.data.orderbook import OrderBook, ResyncRequired
from bitcoin_radar.data.tradeflow import TradeFlow, FlowGap
from bitcoin_radar.analysis.walls import WallTracker
from bitcoin_radar.analysis.microstructure import MicroTape
from bitcoin_radar.data.micro_refill import RefillTracker
from bitcoin_radar.storage.depth_history import buckets as heatmap_buckets
from bitcoin_radar.infra.system_log import event as log_event

URL='wss://data-stream.binance.vision/stream?streams=btcusdt@depth@100ms/btcusdt@aggTrade'

class LiveMarket:
    def __init__(self, snapshot, connector=None):
        self.snapshot=snapshot; self.connector=connector; self.archive=None; self.shadow=None; self.archive_error=None
        self.book=OrderBook(); self.flow=TradeFlow(); self.walls=WallTracker(); self.micro=MicroTape(); self.refill=RefillTracker()
        self.lock=threading.Lock(); self.stop_event=threading.Event()
        self.thread=None; self.status='not_started'; self.error=None
        self.cached_book=None; self.cached_flow=None; self.published_at=None

    def start(self):
        if self.thread and self.thread.is_alive():return
        self.stop_event.clear()
        self.thread=threading.Thread(target=self.run,daemon=True,name='market-stream'); self.thread.start()

    def stop(self):
        self.stop_event.set()
        if self.thread:self.thread.join(timeout=15)

    def reset_research(self,reason):
        self.micro.reset(reason);self.refill.reset()
        if self.shadow is not None:self.shadow.reset(reason)

    def invalidate(self,status,error=None,reset_research=True):
        if reset_research:self.reset_research(status)
        log_event('spot_stream',status,error)
        with self.lock:
            self.status=status; self.error=error
            self.cached_book=None; self.cached_flow=None; self.published_at=None

    def publish(self):
        started=time.monotonic()
        try:
            published_wall=int(time.time()*1000)
            book=self.book.metrics()
            book.update(bids=[[float(p),float(self.book.bids[p])] for p in sorted(self.book.bids,reverse=True)[:20]],
                        asks=[[float(p),float(self.book.asks[p])] for p in sorted(self.book.asks)[:20]],
                        type='WebSocket synchronized spot book',received_ms=published_wall)
            book['heatmap']=heatmap_buckets(self.book.bids,self.book.asks,book['mid'],book['band_covered'])
            book['liquidity_walls']=self.walls.update(self.book.bids,self.book.asks,book['band_covered'])
        except ResyncRequired:
            self.walls.reset();book=None
        flow=self.flow.metrics(include_profile=True)
        with self.lock:
            self.cached_book=book; self.cached_flow=flow; self.published_at=started
            self.status='live' if book else 'warming_up'; self.error=None

    def report(self):
        with self.lock:
            age=time.monotonic()-self.published_at if self.published_at is not None else float('inf')
            book=self.cached_book if age<=2 else None
            flow=self.cached_flow if age<=2 else None
            if book and age+book['age_seconds']>2:book=None
            if flow and age+flow['age_seconds']>5:flow=None
            return dict(status='stale' if self.status=='live' and not book else self.status,
                        book=book,flow=flow,error=self.error)

    def archive_event(self,kind,payload,wall_ms=None,mono_ns=None):
        if self.archive is None or self.archive_error:return False
        try:return self.archive.submit(kind,payload,wall_ms,mono_ns)
        except Exception as e:
            self.archive_error=type(e).__name__
            try:self.archive.fail(self.archive_error)
            except Exception:pass
            return False

    def archive_report(self):
        if self.archive is None:return dict(state="failed",error=self.archive_error) if self.archive_error else dict(state="disabled")
        try:result=self.archive.report()
        except Exception as e:result=dict(state="failed",error=type(e).__name__)
        if self.archive_error:result.update(state="failed",error=self.archive_error)
        return result

    def close_archive(self):
        if self.archive is None:return
        try:
            if self.thread and self.thread.is_alive():
                self.archive.fail("live_stop_timeout")
            self.archive.close()
        except Exception as e:
            self.archive_error=type(e).__name__

    def session(self,connect):
        self.book.reset(); self.flow.reset(); self.walls.reset(); self.invalidate('connecting',reset_research=False)
        ws=connect(URL,timeout=5)
        try:
            self.invalidate('warming_up',reset_research=False)
            with ThreadPoolExecutor(max_workers=1) as ex:
                future=ex.submit(self.snapshot); buffer=[]; loaded=False
                started=time.monotonic(); last_publish=0; previous_wall=None
                while not self.stop_event.is_set():
                    if time.monotonic()-started>1800:raise ResyncRequired('scheduled snapshot refresh')
                    if not loaded and future.done():
                        snapshot=future.result()
                        self.archive_event('snapshot',snapshot)
                        try:
                            self.book.load_snapshot(snapshot)
                            for e in buffer:self.book.apply(e)
                        except ResyncRequired:
                            self.reset_research('book_gap');raise
                        loaded=True; buffer.clear()
                    if not loaded and time.monotonic()-started>15:raise ResyncRequired('snapshot timeout')
                    raw=ws.recv()
                    if not raw:raise ConnectionError('stream disconnected')
                    received_wall=time.time_ns()//1_000_000;received_mono=time.monotonic_ns()
                    packet=json.loads(raw); event=packet['data']
                    if self.archive is not None and event.get('e') in ('depthUpdate','aggTrade'):
                        self.archive_event('event',event,received_wall,received_mono)
                    if previous_wall is not None and received_wall<previous_wall:
                        self.reset_research('wall_backstep')
                    previous_wall=received_wall
                    if event.get('e')=='depthUpdate':
                        if loaded:
                            try:accepted=self.book.apply(event)
                            except ResyncRequired:
                                self.reset_research('book_gap');raise
                            if accepted:
                                self.refill.observe(self.book,now=received_mono/1e9)
                                if self.shadow is not None:self.shadow.depth(received_mono,self.book)
                        else:
                            buffer.append(event)
                            if len(buffer)>2000:
                                self.reset_research('book_gap');raise ResyncRequired('bootstrap buffer overflow')
                    elif event.get('e')=='aggTrade':
                        try:
                            if self.flow.apply(event,now=received_wall/1000):
                                self.micro.record(event,received_mono=received_mono/1e9);self.refill.trade(event,now=received_mono/1e9)
                                if self.shadow is not None:self.shadow.trade(received_mono,received_wall,self.micro,self.refill)
                        except FlowGap:
                            self.reset_research('trade_gap')
                    now=time.monotonic()
                    if now-last_publish>=.5:
                        self.publish(); last_publish=now
        finally:
            ws.close()

    def run(self):
        try:
            if self.connector:connect=self.connector
            else:
                from websocket import create_connection
                connect=create_connection
        except ImportError:
            self.invalidate('dependency_missing','pip install -r requirements.txt');return
        delay=1
        while not self.stop_event.is_set():
            start=time.monotonic()
            self.archive_event('session_begin',{})
            self.reset_research('session_begin')
            reason='normal_stop'
            try:self.session(connect)
            except Exception as e:
                reason=type(e).__name__;self.invalidate('reconnecting',reason,reset_research=False)
            finally:
                self.archive_event('session_end',{'reason':reason})
                self.reset_research('session_end')
            if self.stop_event.is_set():break
            if time.monotonic()-start>60:delay=1
            if self.stop_event.wait(delay):break
            delay=min(30,delay*2)
        self.invalidate('stopped',reset_research=False)
