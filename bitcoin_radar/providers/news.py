"""Read-only news collector with persistent first-seen timestamps and source health."""
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from html.parser import HTMLParser
from urllib.parse import urlsplit
import re, hashlib, sqlite3, threading, time, xml.etree.ElementTree as ET
from contextlib import closing
from pathlib import Path

FEEDS={
 'Federal Reserve':('https://www.federalreserve.gov/feeds/press_all.xml','official'),
 'BLS CPI':('https://www.bls.gov/feed/cpi.rss','official'),
 'BLS PPI':('https://www.bls.gov/feed/ppi.rss','official'),
 'BLS Employment':('https://www.bls.gov/feed/empsit.rss','official'),
 'SEC':('https://www.sec.gov/news/pressreleases.rss','official'),
 'Cointelegraph':('https://cointelegraph.com/rss','media'),
}
class Text(HTMLParser):
    def __init__(self):super().__init__(convert_charrefs=True);self.parts=[]
    def handle_data(self,s):self.parts.append(s)
def clean(s):
    p=Text();p.feed(s or '');return ' '.join(' '.join(p.parts).split())
def stamp(s):
    try:d=parsedate_to_datetime(s)
    except (TypeError,ValueError,OverflowError):
        try:d=datetime.fromisoformat(s.replace('Z','+00:00'))
        except (AttributeError,ValueError):return None
    return d.timestamp() if d and d.tzinfo is not None else None

def classify(title,source=''):
    s=title.lower()
    if source.startswith('BLS') or re.search(r'\b(fomc|federal funds rate|interest rate|rate cut|rate hike|consumer price index|producer price index|inflation|payroll|employment situation)\b',s):
        return 'high','macro','Faiz beklentileri, dolar ve risk iştahı etkilenebilir; açıklanan veri ile beklenti farkı bilinmeden yön çıkarılamaz.'
    relevant=bool(re.search(r'\b(bitcoin|btc|crypto|cryptocurrency|digital assets?|stablecoins?|blockchain|ethereum)\b',s))
    if relevant and re.search(r'\b(hack|exploit|breach|bankruptcy|liquidation|outage)\b',s):
        return 'high','security','Likidite ve güven kanalı; olayın kapsamı ve kaynağı doğrulanmalı.'
    if relevant and re.search(r'\b(etf|sec|regulation|ban|custody|approval|inflows?|outflows?)\b',s):
        return 'high','policy','Fon akışı veya düzenleyici beklentiler değişebilir; başlık yön tahmini için yeterli değil.'
    if relevant:return 'normal','crypto','Kripto piyasasıyla ilişkili; etki yönü belirsiz.'
    return 'normal','general','BTC ile doğrudan bağ henüz belirlenmedi.'

def parse_feed(raw,source,tier,now):
    root=ET.fromstring(raw);rows=[]
    nodes=root.findall('.//item'); atom=False
    if not nodes:
        nodes=root.findall('.//{http://www.w3.org/2005/Atom}entry');atom=True
    if not nodes:raise ValueError('empty or unsupported feed')
    ns='{http://www.w3.org/2005/Atom}' if atom else ''
    for item in nodes[:60]:
        title=clean(item.findtext(ns+'title'))[:500]
        dt=stamp(item.findtext(ns+'published') or item.findtext(ns+'updated') if atom else item.findtext('pubDate') or item.findtext('{http://purl.org/dc/elements/1.1/}date'))
        link=item.find(ns+'link')
        url=(link.get('href','') if atom else link.text or '') if link is not None else ''
        if not title or dt is None or not now-90*86400<=dt<=now+60 or urlsplit(url).scheme not in ('http','https'):continue
        # Store only bounded feed excerpt, not the full article.
        desc=clean(item.findtext(ns+'summary') if atom else item.findtext('description'))[:280]
        priority,tag,impact=classify(title,source)
        key=hashlib.sha256((source+'\0'+url).encode()).hexdigest()
        rows.append((key,source,tier,title,url,dt,now,desc,priority,tag,impact))
    if not rows:raise ValueError('no valid recent entries')
    return rows

def normalized(title):
    return ' '.join(re.findall(r'[a-z0-9]+',title.lower()))

def group_news(rows,now):
    groups=[]
    for r in sorted(rows,key=lambda x:(-x['published_epoch'],x['source'])):
        key=normalized(r['title'])
        # Exact normalized headline only; avoid merging different numerical claims.
        g=next((x for x in groups if x['_key']==key and abs(x['published_epoch']-r['published_epoch'])<=86400),None)
        evidence=dict(source=r['source'],tier=r['tier'],link=r['link'],published=r['published_epoch'])
        if g:
            if not any(e['source']==r['source'] for e in g['evidence']):g['evidence'].append(evidence)
            g['first_seen']=min(g['first_seen'],r['first_seen'])
            if r['priority']=='high':g['priority']='high'
            continue
        age=max(0,(now-r['published_epoch'])/3600)
        groups.append(dict(r,_key=key,evidence=[evidence],age_hours=age,
          horizon='breaking' if age<=1 else 'short' if age<=24 else 'medium' if age<=168 else 'long_context',
          published=datetime.fromtimestamp(r['published_epoch'],timezone.utc).isoformat(),event_time=None,
          verification='official_release' if r['tier']=='official' else 'media_report',
          possible_impact=r['impact']))
    for g in groups:
        g.pop('_key')
        if any(e['tier']=='official' for e in g['evidence']):g['verification']='official_release_present'
        elif len(g['evidence'])>1:g['verification']='multiple_publishers_not_independent_confirmation'
    return groups

class NewsCollector:
    def __init__(self,get,path='news.sqlite3',interval=60,clock=time.time,feeds=None):
        self.get=get;self.path=str(path);self.interval=interval;self.clock=clock;self.feeds=FEEDS if feeds is None else feeds
        self.lock=threading.Lock();self.status={};self.stop_event=threading.Event();self.thread=None
        with closing(self.db()) as db,db:
            db.execute('CREATE TABLE IF NOT EXISTS news (id TEXT PRIMARY KEY, source TEXT, tier TEXT, title TEXT, link TEXT, published_epoch REAL, first_seen REAL, excerpt TEXT, priority TEXT, category TEXT, impact TEXT)')
    def db(self):
        return sqlite3.connect(self.path,timeout=10)
    def poll(self):
        def fetch(source,pair):return parse_feed(self.get(pair[0],raw=True),source,pair[1],self.clock())
        with ThreadPoolExecutor(max_workers=4) as pool:
            work={pool.submit(fetch,s,p):s for s,p in self.feeds.items()}
            for fut in as_completed(work):
                source=work[fut]
                try:
                    rows=fut.result()
                    with closing(self.db()) as db,db:
                        db.executemany('INSERT INTO news VALUES (?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET title=excluded.title, published_epoch=excluded.published_epoch, excerpt=excluded.excerpt, priority=excluded.priority, category=excluded.category, impact=excluded.impact',rows)
                    with self.lock:self.status[source]=dict(ok=True,checked=self.clock(),count=len(rows))
                except Exception as e:
                    with self.lock:self.status[source]=dict(ok=False,checked=self.clock(),error=type(e).__name__)
        with closing(self.db()) as db,db:db.execute('DELETE FROM news WHERE published_epoch<?',(self.clock()-90*86400,))
    def report(self):
        now=self.clock()
        with closing(self.db()) as db,db:
            db.row_factory=sqlite3.Row
            rows=[dict(r) for r in db.execute('SELECT * FROM news WHERE published_epoch BETWEEN ? AND ? ORDER BY published_epoch DESC LIMIT 2000',(now-90*86400,now))]
        with self.lock:status={s:dict(self.status.get(s,{})) for s in self.feeds}
        missing=[s for s,v in status.items() if not v.get('ok') or now-v.get('checked',0)>180]
        groups=group_news(rows,now)
        relevant=[g for g in groups if g['category']!='general']
        return dict(as_of=now,source_status=status,missing=missing,news=relevant[:200],
                    breaking=[g for g in relevant if g['horizon']=='breaking'][:20],
                    short=[g for g in relevant if g['age_hours']<=24][:30],
                    long=[g for g in relevant if g['category'] in ('macro','policy','security')][:50])
    def start(self):
        if self.thread and self.thread.is_alive():return
        self.stop_event.clear()
        self.thread=threading.Thread(target=self.run,daemon=True,name='news-collector');self.thread.start()
    def run(self):
        while not self.stop_event.is_set():
            try:self.poll()
            except Exception:
                with self.lock:self.status={}
            if self.stop_event.wait(self.interval):break
    def stop(self):
        self.stop_event.set()
        if self.thread:self.thread.join(timeout=15)
