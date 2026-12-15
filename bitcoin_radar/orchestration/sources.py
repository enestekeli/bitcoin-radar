from concurrent.futures import ThreadPoolExecutor, as_completed
from urllib.request import Request,urlopen
from urllib.parse import urlencode,quote
from email.utils import parsedate_to_datetime
from datetime import datetime,timezone
import json,xml.etree.ElementTree as ET,time,re
from bitcoin_radar.orchestration.engine import MODES, INTERVALS, parse_klines, analyze, choose_frame, frame_rank, depth_metrics, risk_report
from bitcoin_radar.data.cache import DataCache
MARKET_CACHE=DataCache()
BINANCE='https://data-api.binance.vision/api/v3/'
DEX='https://api.dexscreener.com/'
FEEDS={'Federal Reserve':'https://www.federalreserve.gov/feeds/press_all.xml','Cointelegraph':'https://cointelegraph.com/rss'}

def get(url,params=None,raw=False):
    if params:url+='?'+urlencode(params)
    with urlopen(Request(url,headers={'User-Agent':'BitcoinRadar/0.2 (read-only research)','Accept':'*/*'}),timeout=12) as r:
        data=r.read(5_000_001)
        if len(data)>5_000_000:raise ValueError('response too large')
    return data if raw else json.loads(data)

def classify(title):
    s=title.lower()
    rules=[(r'\b(fomc|inflation|cpi|interest rate|rate cut|rate hike|payroll)\b','macro','Faiz, dolar ve risk iştahı kanalı; yön sürprize bağlı.'),(r'\b(hack|exploit|breach|bankruptcy|liquidation)\b','security','Riskten kaçış ve likidite baskısı ihtimali; kapsam doğrulanmalı.'),(r'\b(etf|sec|regulation|tariff|ban)\b','policy','Fon akışı veya düzenleyici beklentiler etkilenebilir; yön belirsiz.')]
    for pattern,tag,impact in rules:
        if re.search(pattern,s):return 'high',tag,impact
    return 'normal','general','Başlık tek başına fiyat yönünü belirlemek için yeterli değil.'

def rss(name,url):
    root=ET.fromstring(get(url,raw=True)); out=[]; now=datetime.now(timezone.utc)
    items=root.findall('.//item')
    if not items:raise ValueError('empty or unsupported RSS')
    for item in items[:30]:
        title=item.findtext('title') or ''; link=item.findtext('link') or ''; stamp=item.findtext('pubDate')
        try:
            dt=parsedate_to_datetime(stamp)
            if dt.tzinfo is None:continue
            age=(now-dt).total_seconds()/3600
        except (TypeError,ValueError,OverflowError):continue
        if not title or not 0<=age<=24*30:continue
        priority,tag,impact=classify(title)
        out.append(dict(source=name,title=title,link=link,published=dt.isoformat(),age_hours=age,priority=priority,category=tag,possible_impact=impact,horizon='short' if age<=24 else 'long_context',event_time=None,verification='headline_only'))
    return out

def market(mode,live=None,collector=None,calendar=None,macro=None):
    if mode not in MODES:raise ValueError('invalid mode')
    frames=[]; news=[]; missing=[]; book=None; futures_context=None; source_status={}
    from bitcoin_radar.data.derivatives import fetch as fetch_futures
    from bitcoin_radar.providers.venues import collect as collect_venues,revalidate as validate_venues
    from bitcoin_radar.providers.oi_history import fetch as fetch_oi
    venue_context=None;oi_context=None
    def frame(i):
        # Closed-bar analysis reused briefly, never across the expected candle boundary.
        step=INTERVALS[i];now=time.time();boundary=int(now)//step
        key=('frame',i,boundary)
        value=MARKET_CACHE.get(key,min(30,max(1,(boundary+1)*step-now)),lambda:analyze(parse_klines(get(BINANCE+'klines',{'symbol':'BTCUSDT','interval':i,'limit':251})),i))
        if not 0<int(time.time()*1000)-value['last_close_ms']<=step*1500:raise ValueError('cached candle stale')
        return value
    def depth():
        d=depth_metrics(get(BINANCE+'depth',{'symbol':'BTCUSDT','limit':500}))
        d['received_ms']=int(time.time()*1000)
        return d
    with ThreadPoolExecutor(max_workers=8) as ex:
        futures={ex.submit(frame,i):('frame',i) for i in MODES[mode]}
        if not live or not live.report().get('book'):futures[ex.submit(depth)]=('book','depth')
        futures[ex.submit(MARKET_CACHE.get,('derivatives',),10,lambda:fetch_futures(get))]=('futures','derivatives')
        futures[ex.submit(collect_venues,get)]=('venues','venue_quotes')
        futures[ex.submit(MARKET_CACHE.get,('oi',),30,lambda:fetch_oi(get))]=('oi','oi_history')
        if collector is None:
            for name,url in FEEDS.items():futures[ex.submit(rss,name,url)]=('news',name)
        for f in as_completed(futures):
            kind,name=futures[f]
            try:
                value=f.result();source_status[name]='ok'
                if kind=='frame':frames.append(value)
                elif kind=='book':book=value
                elif kind=='futures':futures_context=value
                elif kind=='venues':venue_context=value
                elif kind=='oi':oi_context=value
                else:news.extend(value)
            except Exception as e:missing.append(name+': '+(str(e) if type(e).__name__=='CachedFailure' else type(e).__name__));source_status[name]='unavailable'
    if not frames:return dict(error='Mum verisine ulaşılamadı',missing=missing)
    try:chosen=choose_frame(frames,mode)
    except ValueError as e:return dict(error=str(e),missing=missing)
    news_context=collector.report() if collector else None
    if news_context:
        news=news_context['news']
        missing.extend('news '+s for s in news_context['missing'])
        source_status.update({s:'unavailable' if s in news_context['missing'] else 'ok' for s in news_context['source_status']})
    calendar_context=calendar.report() if calendar else None
    if calendar_context and not calendar_context['available']:missing.append('economic calendar unavailable')
    if book and not 0<=int(time.time()*1000)-book['received_ms']<=10000:
        missing.append('stale depth snapshot');book=None
    final_ms=int(time.time()*1000)
    if venue_context:
        venue_context=validate_venues(venue_context,final_ms)
        source_status['venue_quotes']='partial' if venue_context['quotes'] and venue_context['errors'] else 'ok' if venue_context['quotes'] else 'unavailable'
    if futures_context and not 0<=final_ms-futures_context['as_of_ms']<=120000:
        futures_context=None;missing.append('stale derivatives');source_status['derivatives']='unavailable'
    if oi_context and not 0<=final_ms-oi_context['as_of_ms']<=900000:
        oi_context=None;missing.append('stale OI');source_status['oi_history']='unavailable'
    # Acquire live state after slower news/calendar work, not before it.
    live_data=live.report() if live else {'status':'disabled','book':None,'flow':None}
    if live_data['book']:
        book=live_data['book'];source_status['live_depth']='ok'
    else:
        missing.append('live depth '+live_data['status']);source_status['live_depth']='unavailable'
    flow=live_data['flow']
    if not flow or not flow['windows'].get('60',{}).get('complete'):missing.append('60s trade flow incomplete')
    news.sort(key=lambda n:n['age_hours'])
    unique={}
    for n in news:unique.setdefault(n['title'].casefold().strip(),n)
    from bitcoin_radar.risk.market import enrich_risk
    from bitcoin_radar.research.scenarios import scenario_geometry
    news=list(unique.values()); risk=enrich_risk(risk_report(chosen,frames,book,news,missing),chosen,flow,futures_context)
    if calendar_context and calendar_context['imminent']:
        risk['score']=min(100,risk['score']+20);risk['reasons'].append(dict(points=20,reason='Yakın ekonomik veri açıklaması'))
        if risk['level']!='incomplete':risk['level']='high' if risk['score']>=60 else 'medium' if risk['score']>=30 else 'low'
    result=dict(news_context=news_context,calendar=calendar_context,as_of=datetime.now(timezone.utc).isoformat(),mode=mode,selected=chosen,selection=frame_rank(frames,mode),frames=[{k:v for k,v in f.items() if k not in ('candles','ema')} for f in sorted(frames,key=lambda f:MODES[mode].index(f['interval']))],depth=book,news=news,risk=risk,missing=missing,source_status=source_status,live_status=live_data['status'],flow=flow,derivatives=futures_context,scenarios=scenario_geometry(chosen))
    from bitcoin_radar.orchestration.fusion import synthesize
    result['venues']=venue_context;result['oi_history']=oi_context
    from bitcoin_radar.analysis.flow_context import futures_context as combined_futures
    result['futures_regime']=combined_futures(oi_context,futures_context,int(time.time()*1000))
    if macro is not None:result['macro_context']=macro.peek()
    result['analysis']=synthesize(result)
    return result

def meme_scan():
    profiles=get(DEX+'token-profiles/latest/v1')
    candidates=[]; failures=[]; seen=set()
    for p in profiles[:12]:
        chain=p.get('chainId'); token=p.get('tokenAddress')
        if chain not in ('solana','base','ethereum','bsc') or not token or (chain,token) in seen:continue
        seen.add((chain,token))
        try:
            pairs=get(DEX+'token-pairs/v1/'+quote(chain,safe='')+'/'+quote(token,safe=''))
            def same(a,b):return a==b if chain=='solana' else a.lower()==b.lower()
            pairs=[x for x in pairs if same(x.get('baseToken',{}).get('address',''),token)]
            if not pairs:continue
            pair=max(pairs,key=lambda x:(x.get('liquidity') or {}).get('usd') or 0)
            liq=(pair.get('liquidity') or {}).get('usd'); vol=(pair.get('volume') or {}).get('h24'); fdv=pair.get('fdv'); created=pair.get('pairCreatedAt'); age=(time.time()*1000-created)/3600000 if created else None
            flags=['Token sözleşmesi, holder dağılımı, mint/freeze yetkisi ve satış yapılabilirliği doğrulanmadı','Memecoin sınıflandırması doğrulanmadı']
            if liq is None or liq<50000:flags.append('Düşük/bilinmeyen likidite')
            if liq and fdv and fdv/liq>30:flags.append('FDV/likidite yüksek')
            if age is None or age<24:flags.append('Yeni/bilinmeyen havuz yaşı')
            if liq and vol and vol/liq>20:flags.append('Anormal hacim/likidite; wash trading olasılığı')
            candidates.append(dict(chain=chain,address=token,symbol=pair['baseToken'].get('symbol'),liquidity=liq,volume24h=vol,fdv=fdv,age_hours=age,url=pair.get('url'),flags=flags,status='unverified_research_only'))
        except Exception as e:failures.append(chain+': '+type(e).__name__)
    return dict(as_of=datetime.now(timezone.utc).isoformat(),candidates=candidates,failures=failures,coverage='Up to 12 recent DEX Screener profiles; not all new launches or pre-launch tokens.')
