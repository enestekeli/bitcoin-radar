"""Checksum-verified monthly Binance spot archives; explicit UTC bounds."""
import calendar,csv,hashlib,io,re,zipfile,json
from datetime import date,datetime,timezone
from pathlib import Path
from urllib.request import urlopen
from urllib.parse import urlencode
from bitcoin_radar.orchestration.engine import parse_klines,INTERVALS
BASE='https://data.binance.vision/data/spot/monthly/klines/BTCUSDT/1h/'
# Documented exchange interruption, not a general missing-data tolerance.
OUTAGE_PARTIAL=1679659200000
OUTAGE_MISSING=1679662800000
OUTAGE_SOURCE='https://www.binance.com/en/support/announcement/detail/813a31506e9f478ea8c1058b425df87a'
def ms(day):return int(datetime.combine(day,datetime.min.time(),tzinfo=timezone.utc).timestamp()*1000)
def next_month(d):return date(d.year+(d.month==12),d.month%12+1,1)
def months(start,end):
    if start.day!=1 or end.day!=1 or not start<end:raise ValueError('month boundaries required')
    d=start
    while d<end:
        yield d;d=next_month(d)
def read(url,limit):
    with urlopen(url,timeout=20) as r:raw=r.read(limit+1)
    if len(raw)>limit:raise ValueError('archive response too large')
    return raw
def checksum(raw,name):
    line=raw.decode('ascii').strip().split()
    if len(line)!=2 or line[1].lstrip('*')!=name or not re.fullmatch(r'[a-fA-F0-9]{64}',line[0]):raise ValueError('invalid checksum')
    return line[0].lower()
def digest(raw):return hashlib.sha256(raw).hexdigest()
def checked_symbol(symbol):
    if not isinstance(symbol,str) or not re.fullmatch(r'[A-Z0-9]{2,16}USDT',symbol):raise ValueError('invalid archive symbol')
    return symbol

def parse_month(raw,month,allow_missing=False,symbol='BTCUSDT',rejected=None):
    checked_symbol(symbol)
    step=3600000;start=ms(month);end=ms(next_month(month))
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        names=z.infolist()
        if len(names)!=1 or names[0].filename!=symbol+'-1h-'+month.strftime('%Y-%m')+'.csv' or names[0].file_size>2_000_000:raise ValueError('unexpected archive member')
        with z.open(names[0]) as f:source=list(csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig')))
    if source and source[0][0].lower() in ('open_time','open time','opentime'):source.pop(0)
    if not allow_missing and len(source)!=(end-start)//step:raise ValueError(f'{month}: monthly coverage mismatch {len(source)} vs {(end-start)//step}')
    normalized=[];source_ends=[];previous=None
    for i,row in enumerate(source):
        if len(row)!=12:raise ValueError('invalid archive schema')
        t,e=int(row[0]),int(row[6])
        if month>=date(2025,1,1):
            if t%1000:raise ValueError('microsecond timestamp mismatch')
            t//=1000;e//=1000
        expected=t if allow_missing else start+i*step
        scheduled=expected+step-1
        if not start<=t<end or t%step or (previous is not None and t<=previous) or t!=expected:raise ValueError(f'{month}: invalid row open {t}')
        previous=t
        if not (0<=scheduled-e<=60000 or (t==OUTAGE_PARTIAL and t<=e<scheduled)):
            # Specific discovered source anomaly: never normalize a late close into a causal bar.
            if rejected is not None and allow_missing and symbol=='SOLUSDT' and t==1640318400000 and e==1640322000475:
                rejected[t]=dict(source_end=e,scheduled_end=scheduled,reason='late_source_close',row_sha256=digest(json.dumps(row,separators=(',',':')).encode()))
                continue
            raise ValueError(f'{month}: row {i}, open {t}, close {e}, expected {expected}/{scheduled}')
        # Some source candles end slightly early. Preserve source close, but never
        # expose their signal earlier than the scheduled UTC hour boundary.
        source_ends.append(e);row[0]=t;row[6]=scheduled;normalized.append(row)
    rows=parse_klines(normalized,now=end)
    for r,e in zip(rows,source_ends):
        r['source_end']=e
        if r['t']==OUTAGE_PARTIAL and r['end']-e>60000:r['disrupted']=True
    return rows
def recover_missing(rows,month,get,symbol='BTCUSDT'):
    checked_symbol(symbol)
    step=3600000;start=ms(month);end=ms(next_month(month));indexed={r['t']:r for r in rows}
    missing=sorted(set(range(start,end,step))-indexed.keys())
    if len(missing)>8:raise ValueError(f'{month}: too many missing hourly candles ({len(missing)})')
    recovered=[];outages=[]
    for t in missing:
        url='https://data-api.binance.vision/api/v3/klines?'+urlencode(dict(symbol=symbol,interval='1h',startTime=t,endTime=t+step-1,limit=1))
        try:
            raw=get(url,32768);items=json.loads(raw)
            if t==OUTAGE_MISSING and items==[]:
                outages.append(dict(open_ms=t,source=OUTAGE_SOURCE,rest_response_sha256=digest(raw),status='documented_exchange_halt_no_candle'));continue
            if not isinstance(items,list) or len(items)!=1 or int(items[0][0])!=t or int(items[0][6])!=t+step-1:raise ValueError('no exact official REST candle')
            parsed=parse_klines(items,now=t+step)
            if len(parsed)!=1:raise ValueError('invalid recovered candle')
            r=parsed[0];r['source_end']=r['end'];indexed[t]=r
            recovered.append(dict(open_ms=t,source='Binance public spot REST',response_sha256=digest(raw)))
        except Exception as e:raise ValueError(f'{month}: missing hourly candle at {datetime.fromtimestamp(t/1000,timezone.utc).isoformat()}; official REST recovery failed ({type(e).__name__}: {e})') from e
    # Leave missing hours absent. No fabricated prices, volumes or fills.
    return [indexed[t] for t in sorted(indexed)],recovered,outages

def fetch_month(month,root,get=read,symbol='BTCUSDT'):
    checked_symbol(symbol)
    base=BASE if symbol=='BTCUSDT' else 'https://data.binance.vision/data/spot/monthly/klines/'+symbol+'/1h/'
    name=symbol+'-1h-'+month.strftime('%Y-%m')+'.zip';root=Path(root);root.mkdir(parents=True,exist_ok=True)
    p=root/name;side=root/(name+'.CHECKSUM')
    if p.exists() and side.exists():
        raw=p.read_bytes();expected=checksum(side.read_bytes(),name)
        if digest(raw)!=expected:raise ValueError('cached archive checksum mismatch: '+name)
    else:
        c=get(base+name+'.CHECKSUM',4096);expected=checksum(c,name);raw=get(base+name,2_000_000)
        if digest(raw)!=expected:raise ValueError('download checksum mismatch: '+name)
        # Validate before publication; a crash may leave only one file, which is fetched again.
        parse_month(raw,month,allow_missing=True,symbol=symbol,rejected={})
        for dest,payload in ((p,raw),(side,c)):
            tmp=dest.with_suffix(dest.suffix+'.tmp');tmp.write_bytes(payload);tmp.replace(dest)
    rejected={}
    rows=parse_month(raw,month,allow_missing=True,symbol=symbol,rejected=rejected);rows,recovered,outages=recover_missing(rows,month,get,symbol=symbol);early=[r['end']-r['source_end'] for r in rows]
    for item in recovered:
        if item['open_ms'] in rejected:item['rejected_archive_row']=rejected[item['open_ms']]
    if set(rejected)-{item['open_ms'] for item in recovered}:raise ValueError('late archive candle not recovered')
    return rows,dict(month=month.isoformat(),file=name,sha256=expected,early_close_count=sum(x>0 for x in early),max_early_ms=max(early,default=0),rest_recovered=recovered,outages=outages)
def aggregate_4h(rows):
    from collections import defaultdict
    groups=defaultdict(list)
    for r in rows:groups[r['t']//14400000*14400000].append(r)
    out=[]
    for t,x in sorted(groups.items()):
        expected=list(range(t,t+14400000,3600000))
        actual=[r['t'] for r in x]
        missing=set(expected)-set(actual)
        if actual!=sorted(set(actual)) or actual[0]!=t or missing-{OUTAGE_MISSING} or any(r['end']!=r['t']+3600000-1 for r in x):raise ValueError('unaligned 4h group')
        interrupted=bool(missing or any(r.get('disrupted') for r in x))
        r=dict(t=t,end=t+14400000-1,o=x[0]['o'],h=max(r['h'] for r in x),l=min(r['l'] for r in x),c=x[-1]['c'],v=sum(r['v'] for r in x),q=sum(r['q'] for r in x),b=sum(r['b'] for r in x))
        if interrupted:r.update(disrupted=True,execution_bars=x)
        out.append(r)
    return out
