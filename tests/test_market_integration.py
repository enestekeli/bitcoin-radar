"""Exercise real producer/parser contracts through the market orchestrator."""
import json,time,unittest
from unittest.mock import patch
from collections import Counter
from urllib.error import HTTPError
from engine import INTERVALS
from data_cache import DataCache
from live import LiveMarket
from sources import market
from venues import quote,revalidate
class MarketIntegration(unittest.TestCase):
    def test_final_venue_expiry(self):
        q=quote('Test',99,101,None,1000)
        x=revalidate(dict(as_of_ms=1000,quotes=[q],errors={}),6001)
        self.assertEqual(x['quotes'],[]);self.assertEqual(x['as_of_ms'],1000)
    def test_real_market_contract_and_cache(self):
        now=time.time();calls=Counter();m=LiveMarket(lambda:None)
        m.book.load_snapshot(dict(lastUpdateId=1,bids=[['59999','3'],['59800','1']],asks=[['60001','3'],['60200','1']]))
        m.book.apply(dict(e='depthUpdate',s='BTCUSDT',U=2,u=2,b=[],a=[]))
        clock=[now-61];m.flow.clock=lambda:clock[0]
        for i in range(62):
            clock[0]=now-61+i
            m.flow.apply(dict(e='aggTrade',s='BTCUSDT',a=i,T=int(clock[0]*1000),p='60000',q='.01',m=bool(i%2)))
        class Live:
            def report(self):
                # Real book and trade metrics; refresh receipt on fixture publications only.
                m.book.last_received=m.book.clock();clock[0]=time.time();m.flow.last_ts=clock[0]
                m.publish();return m.report()
        class News:
            def report(self):return dict(news=[],missing=[],source_status={},as_of=time.time())
        class Cal:
            def report(self):return dict(available=True,checked=time.time(),imminent=[])
        def get(url,params=None,raw=False):
            calls[url]+=1;ts=int(time.time()*1000)
            if url.endswith('/klines'):
                step=INTERVALS[params['interval']]*1000;end=ts//step*step
                return [[end-(250-i)*step,str(59000+i),str(59002+i),str(58999+i),str(59001+i),'1',end-(249-i)*step-1,'60000',1,'0.5','30000',0] for i in range(250)]
            if url.endswith('bookTicker'):return dict(symbol='BTCUSDT',bidPrice='59999',askPrice='60001')
            if 'okx.com' in url:return dict(code='0',data=[dict(instId='BTC-USDT',instType='SPOT',bidPx='59999',askPx='60001',ts=str(ts))])
            if 'bybit.com' in url:raise HTTPError(url,403,'restricted',None,None)
            if url.endswith('premiumIndex'):return dict(symbol='BTCUSDT',markPrice='60000',indexPrice='60000',lastFundingRate='0.0001',nextFundingTime=ts+10000,time=ts)
            if url.endswith('openInterest'):return dict(symbol='BTCUSDT',openInterest='10000',time=ts)
            if url.endswith('openInterestHist'):return [dict(symbol='BTCUSDT',timestamp=ts-(48-i)*300000,sumOpenInterest='10000',sumOpenInterestValue='600000000') for i in range(49)]
            raise AssertionError(url)
        with patch('sources.get',get),patch('sources.MARKET_CACHE',DataCache()):
            a=market('scalp',Live(),News(),Cal());b=market('scalp',Live(),News(),Cal())
        for x in (a,b):
            self.assertIn('analysis',x);self.assertIn('strategy_signals',x['selected'])
            self.assertEqual(x['live_status'],'live');self.assertEqual(x['futures_regime']['status'],'observed')
            self.assertEqual(x['source_status']['venue_quotes'],'partial')
            json.dumps(x,allow_nan=False)
        self.assertEqual(calls['https://data-api.binance.vision/api/v3/klines'],6)
        self.assertEqual(calls['https://data-api.binance.vision/api/v3/depth'],0)
        self.assertEqual(calls['https://fapi.binance.com/fapi/v1/premiumIndex'],1)
