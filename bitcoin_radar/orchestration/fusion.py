"""Evidence-first research synthesis. No calibrated probability or execution authority."""
from datetime import datetime,timezone
from math import isfinite
from bitcoin_radar.orchestration.engine import INTERVALS

VERSION='0.16.0'
def finite(x):return isinstance(x,(int,float)) and not isinstance(x,bool) and isfinite(x)
def direction(x,threshold):
    return 'bullish' if x>threshold else 'bearish' if x<-threshold else 'neutral'
def synthesize(m,now_ms=None):
    now_ms=int(datetime.now(timezone.utc).timestamp()*1000) if now_ms is None else now_ms
    f=m['selected'];interval=f['interval'];step=INTERVALS[interval]*1000
    evidence=[];missing=set(m.get('missing',[]));blocks=[];conflicts=[]
    def add(id,source,side,text,**values):
        evidence.append(dict(id=id,source=source,direction=side,description=text,values=values))
    age=now_ms-f['last_close_ms']
    candle_ok=0<age<=step*1.5
    if not candle_ok:missing.add('selected candle stale')
    technical=f['direction'] if candle_ok else 'unknown'
    add('T1','closed candles',technical,'EMA eğilimi ve kapanış konumu',interval=interval,price=f['price'],rsi=f['rsi'],atr_pct=f['atr_pct'],age_ms=age)
    higher=[x for x in m.get('frames',[]) if INTERVALS[x['interval']]>INTERVALS[interval] and 0<now_ms-x.get('last_close_ms',0)<=INTERVALS[x['interval']]*1500]
    if not higher:missing.add('higher timeframe context')
    up=sum(x['direction']=='bullish' for x in higher);down=sum(x['direction']=='bearish' for x in higher)
    add('T2','higher closed candles',direction(up-down,0) if higher else 'unknown','Üst periyot trend dağılımı',bullish=up,bearish=down,mixed=len(higher)-up-down,intervals=[x['interval'] for x in higher])
    structure=f.get('structure',{});regime=f.get('regime',{}).get('name','unknown')
    add('T3','market structure',structure.get('state','unknown'),'Doğrulanmış pivot kırılımlarına dayalı piyasa yapısı',regime=regime,recent_events=structure.get('events',[])[-3:])
    book=m.get('depth') or {}
    book_age=now_ms-book.get('received_ms',0)
    book_ok=(m.get('live_status')=='live' and book.get('type')=='WebSocket synchronized spot book'
             and 0<=book_age<=2000 and finite(book.get('age_seconds')) and 0<=book['age_seconds']+book_age/1000<=2
             and book.get('band_covered') is True and finite(book.get('imbalance')))
    if not book_ok:missing.add('fresh covered live book')
    add('L1','live spot order book',direction(book['imbalance'],.2) if book_ok else 'unknown','Görünen emir baskısı; gerçekleşmiş işlem değildir',imbalance=book.get('imbalance') if book_ok else None,spread_bps=book.get('spread_bps') if book_ok else None)
    flow=m.get('flow') or {};window=flow.get('windows',{}).get('60',{})
    flow_ok=(m.get('live_status')=='live' and finite(flow.get('age_seconds')) and 0<=flow['age_seconds']<=5 and window.get('complete') is True and window.get('count',0)>=20 and finite(window.get('taker_buy_share')) and 0<=window['taker_buy_share']<=1)
    if not flow_ok:missing.add('complete 60s trade flow')
    add('L2','spot executed trades',direction(window['taker_buy_share']-.5,.1) if flow_ok else 'unknown','Gerçekleşen agresif işlem baskısı',buy_share=window.get('taker_buy_share') if flow_ok else None,delta_quote=window.get('delta_quote') if flow_ok else None)
    futures=m.get('derivatives') or {}
    futures_ok=bool(futures and 0<=now_ms-futures.get('as_of_ms',0)<=120000 and finite(futures.get('last_funding_rate')) and finite(futures.get('basis_bps')))
    if not futures_ok:missing.add('futures context')
    add('D1','USD-M perpetual','neutral' if futures_ok else 'unknown','Funding, açık pozisyon ve basis yönü tek başına belirlemez',funding=futures.get('last_funding_rate') if futures_ok else None,basis_bps=futures.get('basis_bps') if futures_ok else None,open_interest_btc=futures.get('open_interest_btc') if futures_ok else None)
    news=m.get('news_context')
    news_ok=bool(news and 0<=now_ms/1000-news.get('as_of',0)<=180 and not news.get('missing'))
    if not news_ok:missing.add('news coverage incomplete')
    urgent=[n for n in m.get('news',[]) if n.get('priority')=='high' and 0<=n.get('age_hours',999)<=6][:5]
    add('N1','news feeds','neutral' if news_ok else 'unknown','Haber etkisinin yönü doğrulanmadı; yayın zamanı olay zamanı değildir',high_priority_count=len(urgent),headlines=[dict(title=n['title'],source=n.get('source'),verification=n.get('verification'),published=n.get('published'),link=n.get('link')) for n in urgent])
    cal=m.get('calendar') or {}
    cal_ok=cal.get('available') is True and 0<=now_ms/1000-cal.get('checked',0)<=900
    if not cal_ok:missing.add('economic calendar unavailable')
    imminent=[x for x in cal.get('imminent',[]) if -900<=x['epoch']-now_ms/1000<=1800] if cal_ok else [x for x in cal.get('imminent',[]) if x.get('source')=='Federal Reserve' and -900<=x['epoch']-now_ms/1000<=1800]
    add('N2','BLS/FOMC calendar','neutral' if cal_ok else 'unknown','Yaklaşan ekonomik veri açıklamaları',imminent=imminent)
    macro=m.get('macro_context')
    if macro is not None:
        valid=macro.get('status') in ('ok','partial') and 0<=now_ms/1000-macro.get('checked',0)<=1800
        g=macro.get('global') or {};global_ok=valid and g.get('status')=='observed' and 0<=now_ms/1000-g.get('as_of',0)<=900
        add('M1','daily macro context','neutral' if valid else 'unknown','Günlük eşleşen getiriler; kısa vadeli yön çıkarılmaz.',correlations=[dict(label=r['label'],windows=r['windows'],last_date=r['last_date']) for r in macro.get('correlations',[]) if valid and r.get('status')=='observed'],btc_dominance_pct=g.get('btc_dominance_pct') if global_ok else None,scope=macro.get('scope'))
    for e in evidence:
        if e['id'] in ('T2','T3','L1','L2') and technical in ('bullish','bearish') and e['direction'] in ('bullish','bearish') and e['direction']!=technical:
            conflicts.append(dict(a='T1',b=e['id'],reason='Teknik eğilim ile '+e['source']+' ters yönde'))
    if missing:blocks.append('Eksik veya güncel olmayan veri')
    if m['risk']['level'] in ('high','incomplete'):blocks.append('Risk motoru yüksek veya eksik')
    if imminent:blocks.append('Yakın ekonomik veri açıklaması')
    if urgent:blocks.append('Son altı saatte yüksek öncelikli haber; olay etkisi doğrulanmalı')
    if conflicts:blocks.append('Yönlü kanıtlar çelişiyor')
    if technical not in ('bullish','bearish') or regime in ('ranging','volatile','unknown'):blocks.append('Belirgin ve istikrarlı trend bağlamı yok')
    if book_ok and book.get('spread_bps',0)>5:blocks.append('Geniş spread')
    rank=next((x for x in m.get('selection',[]) if x['interval']==interval),{})
    horizon='fast' if step<=900 else 'intraday' if step<=3600 else 'swing'
    return dict(version=VERSION,as_of_ms=now_ms,interval=interval,horizon=horizon,technical_bias=technical,
        assessment='insufficient_data' if missing or m['risk']['level']=='incomplete' else 'caution' if blocks else 'reviewable',
        blockers=blocks,missing=sorted(missing),conflicts=conflicts,evidence=evidence,
        timeframe_reason=dict(score=rank.get('score'),higher_agreement=rank.get('higher_agreement'),context_count=rank.get('context_count'),method='existing heuristic selection; no proven optimal timeframe'),
        risk=m['risk'],scenarios=m.get('scenarios',[]),summary='Seçilen '+interval+' grafikte teknik eğilim '+technical+'. '+('İhtiyat gerektiren koşullar: '+'; '.join(blocks) if blocks else 'Gözlenen koşullar incelemeye elverişli; performans doğrulanmadı.'),
        caveat='Araştırma desteği; olasılık, işlem sinyali veya yatırım tavsiyesi değildir. Kanıtlar bağımsız değildir; haber neden-sonuç ilişkisi kurulmadı.')
