"""Bounded historical spot candle retrieval; no incomplete bars or silent gap filling."""
from bitcoin_radar.orchestration.engine import INTERVALS,parse_klines
from time import time
from bitcoin_radar.orchestration.sources import BINANCE

SUPPORTED=('5m','15m','30m','1h','4h')
def historical(get,interval,start_ms,end_ms,max_bars=15000,now_ms=None):
    if interval not in SUPPORTED:raise ValueError('unsupported replay interval')
    step=INTERVALS[interval]*1000
    now_ms=int(time()*1000) if now_ms is None else now_ms
    if type(start_ms) is not int or type(end_ms) is not int or start_ms%step or end_ms%step or not 0<=start_ms<end_ms<=now_ms:
        raise ValueError('invalid historical bounds')
    expected=(end_ms-start_ms)//step
    if expected>max_bars:raise ValueError('historical request exceeds bar budget')
    cursor=start_ms;out=[]
    while cursor<end_ms:
        raw=get(BINANCE+'klines',{'symbol':'BTCUSDT','interval':interval,'startTime':cursor,'endTime':end_ms-1,'limit':min(1000,(end_ms-cursor)//step)})
        rows=parse_klines(raw,now=end_ms)
        if not rows:raise ValueError('historical feed incomplete')
        for row in rows:
            if row['t']!=cursor or row['end']!=cursor+step-1 or cursor>=end_ms:raise ValueError('historical gap or duplicate')
            out.append(row);cursor+=step
    if len(out)!=expected:raise ValueError('historical coverage mismatch')
    return out
