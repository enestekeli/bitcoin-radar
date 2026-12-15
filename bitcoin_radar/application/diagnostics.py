"""Explicit operator-triggered read-only connectivity probes. No credentials."""
import json,time
from concurrent.futures import ThreadPoolExecutor,as_completed
from bitcoin_radar.orchestration.sources import get,BINANCE
from bitcoin_radar.providers.venues import okx,bybit
from bitcoin_radar.providers.oi_history import fetch as oi
from bitcoin_radar.data.derivatives import fetch as futures
from bitcoin_radar.orchestration.engine import parse_klines
from bitcoin_radar.providers.live import URL
from urllib.error import HTTPError
from bitcoin_radar.providers.economic import URL as BLS_URL,parse_calendar
from bitcoin_radar.providers.etf import URL as ETF_URL,parse as parse_etf
from bitcoin_radar.providers.news import FEEDS,parse_feed
from bitcoin_radar.providers.launch_research import profile_ids,BASE as DEX_BASE
from bitcoin_radar.providers.memes import GECKO,pool_candidates
from bitcoin_radar.providers.macro_context import GLOBAL,global_snapshot,FRED,parse_series
from datetime import datetime,timezone,timedelta
def probe():
    from websocket import create_connection
    from bitcoin_radar.providers.liquidations import URL as LIQ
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
    jobs['BLS calendar']=lambda:parse_calendar(get(BLS_URL,raw=True),time.time())
    jobs['ETF daily flows']=lambda:parse_etf(get(ETF_URL,raw=True),time.time())
    for name,(url,tier) in FEEDS.items():
        jobs['News: '+name]=lambda name=name,url=url,tier=tier:parse_feed(get(url,raw=True),name,tier,time.time())
    jobs['DEX Screener profiles']=lambda:profile_ids(get(DEX_BASE+'token-profiles/latest/v1'))
    jobs['GeckoTerminal new pools']=lambda:pool_candidates(get(GECKO+'solana/new_pools',{'include':'base_token','page':1}),'solana',time.time())
    jobs['CoinGecko global']=lambda:global_snapshot(get(GLOBAL),time.time())
    today=datetime.now(timezone.utc).date()
    jobs['FRED Nasdaq']=lambda:parse_series(get(FRED,{'id':'NASDAQCOM','cosd':(today-timedelta(days=120)).isoformat()},raw=True),'NASDAQCOM',today)
    jobs['FRED broad dollar']=lambda:parse_series(get(FRED,{'id':'DTWEXBGS','cosd':(today-timedelta(days=120)).isoformat()},raw=True),'DTWEXBGS',today)
    out={}
    def check(fn):
        start=time.monotonic()
        try:fn();return dict(ok=True,ms=round((time.monotonic()-start)*1000))
        except Exception as e:
            r=dict(ok=False,error=type(e).__name__,ms=round((time.monotonic()-start)*1000))
            if isinstance(e,HTTPError):r['http_status']=e.code
            return r
    with ThreadPoolExecutor(max_workers=4) as ex:
        fs={ex.submit(check,fn):name for name,fn in jobs.items()}
        for f in as_completed(fs):out[fs[f]]=f.result()
    return out
def main():
    import argparse
    argparse.ArgumentParser(description=__doc__).parse_args()
    r=probe();print(json.dumps(r,indent=2));raise SystemExit(0 if all(v['ok'] for v in r.values()) else 1)

if __name__=="__main__":
    main()
