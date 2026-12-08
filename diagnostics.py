"""Explicit operator-triggered read-only connectivity probes. No credentials."""
import json,time
from concurrent.futures import ThreadPoolExecutor,as_completed
from sources import get,BINANCE
from venues import okx,bybit
from oi_history import fetch as oi
from derivatives import fetch as futures
from engine import parse_klines
from live import URL
def probe():
    from websocket import create_connection
    from liquidations import URL as LIQ
    clock=lambda:int(time.time()*1000)
    def candles():
        rows=parse_klines(get(BINANCE+'klines',{'symbol':'BTCUSDT','interval':'5m','limit':3}))
        if not rows:raise ValueError('no closed candles')
    def socket(url,kind):
        ws=create_connection(url,timeout=5)
        try:
            deadline=time.monotonic()+8
            while time.monotonic()<deadline:
                p=json.loads(ws.recv());e=p.get('data',{})
                if e.get('e')==kind and e.get('s')=='BTCUSDT':return
            raise ValueError('expected event not received')
        finally:ws.close()
    jobs={'Binance candles':candles,'OKX quote':lambda:okx(get,clock),'Bybit quote':lambda:bybit(get,clock),
          'Binance futures':lambda:futures(get),'Binance OI':lambda:oi(get),
          'Spot WebSocket':lambda:socket(URL,'depthUpdate'),'Futures WebSocket heartbeat':lambda:socket(LIQ,'markPriceUpdate')}
    out={}
    def check(fn):
        start=time.monotonic()
        try:fn();return dict(ok=True,ms=round((time.monotonic()-start)*1000))
        except Exception as e:return dict(ok=False,error=type(e).__name__,ms=round((time.monotonic()-start)*1000))
    with ThreadPoolExecutor(max_workers=4) as ex:
        fs={ex.submit(check,fn):name for name,fn in jobs.items()}
        for f in as_completed(fs):out[fs[f]]=f.result()
    return out
if __name__=='__main__':
    r=probe();print(json.dumps(r,indent=2));raise SystemExit(0 if all(v['ok'] for v in r.values()) else 1)
