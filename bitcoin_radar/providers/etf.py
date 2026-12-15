"""Daily US spot BTC ETF flow table; missing values are never coerced to zero."""
from html.parser import HTMLParser
from datetime import datetime,timezone
from zoneinfo import ZoneInfo
from decimal import Decimal,InvalidOperation
import re,time,threading
URL='https://farside.co.uk/btc/'
class TableParser(HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True);self.tables=[];self.depth=0;self.rows=None;self.row=None;self.cell=None
    def handle_starttag(self,tag,attrs):
        if tag=='table':
            self.depth+=1
            if self.depth==1:self.rows=[]
        elif self.depth==1:
            if tag=='tr':self.row=[]
            elif tag in ('td','th') and self.row is not None:self.cell=[]
    def handle_data(self,data):
        if self.depth==1 and self.cell is not None:self.cell.append(data)
    def handle_endtag(self,tag):
        if self.depth==1:
            if tag in ('td','th') and self.cell is not None:
                self.row.append(' '.join(''.join(self.cell).split()));self.cell=None
            elif tag=='tr' and self.row is not None:
                self.rows.append(self.row);self.row=None;self.cell=None
        if tag=='table' and self.depth:
            self.depth-=1
            if self.depth==0:self.tables.append(self.rows);self.rows=None;self.row=None;self.cell=None
def amount(s):
    s=s.strip().replace(',','').replace('−','-')
    if s in ('','-','—','–','N/A'):return None
    if s.startswith('(') and s.endswith(')'):s='-'+s[1:-1]
    if not re.fullmatch(r'-?\d+(\.\d+)?',s):raise ValueError('invalid flow cell')
    x=Decimal(s)
    if not x.is_finite() or abs(x)>1000000:raise ValueError('invalid flow amount')
    return x
def parse(raw,now):
    parser=TableParser();parser.feed(raw.decode('utf-8-sig'))
    today=datetime.fromtimestamp(now,ZoneInfo('America/New_York')).date()
    matches=[]
    for table in parser.tables:
        headers=[r for r in table if 'IBIT' in r and 'FBTC' in r and 'GBTC' in r]
        if not headers:continue
        if len(headers)!=1:raise ValueError('ambiguous ETF headers')
        h=headers[0];tickers=h[1:-1]
        if len(tickers)<3 or len(set(tickers))!=len(tickers) or not all(re.fullmatch(r'[A-Z]{2,8}',t) for t in tickers):raise ValueError('unsupported ETF header')
        rows=[]
        for row in table:
            try:day=datetime.strptime(row[0],'%d %b %Y').date()
            except (ValueError,IndexError):continue
            if day>today:raise ValueError('future ETF date')
            if len(row)!=len(h):raise ValueError('ETF row width changed')
            amounts=[amount(x) for x in row[1:-1]];total=amount(row[-1])
            complete=all(x is not None for x in amounts) and total is not None
            if complete and abs(sum(amounts)-total)>Decimal('0.1')*(len(tickers)+1):raise ValueError('ETF total inconsistent')
            rows.append(dict(date=day.isoformat(),funds=dict(zip(tickers,[float(x) if x is not None else None for x in amounts])),
                             reported_total_usdm=float(total) if total is not None and any(x is not None for x in amounts) else None,
                             complete=complete,missing=[t for t,x in zip(tickers,amounts) if x is None]))
        if rows:matches.append(rows)
    if len(matches)!=1:raise ValueError('ETF table missing or ambiguous')
    rows=sorted(matches[0],key=lambda r:r['date'])
    if len({r['date'] for r in rows})!=len(rows):raise ValueError('duplicate ETF date')
    last=rows[-5:]
    five=sum(r['reported_total_usdm'] for r in last) if len(last)==5 and all(r['complete'] for r in last) else None
    latest=next((r for r in reversed(rows) if r['complete']),None)
    return dict(rows=rows[-20:],latest_complete=latest,five_reported_sessions_usdm=five,source='Farside Investors',url=URL,
                checked=now,scope='Third-party reported daily US spot BTC ETF flows in USD millions; incomplete rows and placeholders are not zero. Five sessions are reported rows, not necessarily five consecutive market sessions.')
class ETFCollector:
    def __init__(self,get,clock=time.time):
        self.get=get;self.clock=clock;self.lock=threading.Lock();self.last=None;self.checked=None;self.error=None
    def report(self):
        with self.lock:
            now=self.clock()
            if self.checked is None or now-self.checked>=900:
                self.checked=now
                try:self.last=parse(self.get(URL,raw=True),now);self.error=None
                except Exception as e:self.error=type(e).__name__
            if self.last is None:return dict(status='unavailable',error=self.error,rows=[],url=URL)
            age=now-self.last['checked']
            latest=self.last['latest_complete']
            days=(datetime.fromtimestamp(now,ZoneInfo('America/New_York')).date()-datetime.fromisoformat(latest['date']).date()).days if latest else None
            status='stale' if self.error or age>1800 or (days is not None and days>5) else 'partial' if not self.last['rows'][-1]['complete'] else 'ok'
            return dict(self.last,status=status,error=self.error,latest_complete_age_days=days)
