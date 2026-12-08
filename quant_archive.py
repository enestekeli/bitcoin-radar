"""Checksum-verified monthly Binance spot archives; explicit UTC bounds."""
import calendar,csv,hashlib,io,re,zipfile
from datetime import date,datetime,timezone
from pathlib import Path
from urllib.request import urlopen
from engine import parse_klines,INTERVALS
BASE='https://data.binance.vision/data/spot/monthly/klines/BTCUSDT/1h/'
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
def parse_month(raw,month):
    step=3600000;start=ms(month);end=ms(next_month(month))
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        names=z.infolist()
        if len(names)!=1 or names[0].filename!='BTCUSDT-1h-'+month.strftime('%Y-%m')+'.csv' or names[0].file_size>2_000_000:raise ValueError('unexpected archive member')
        with z.open(names[0]) as f:source=list(csv.reader(io.TextIOWrapper(f,encoding='utf-8-sig')))
    if source and source[0][0].lower() in ('open_time','open time','opentime'):source.pop(0)
    if len(source)!=(end-start)//step:raise ValueError(f'{month}: monthly coverage mismatch {len(source)} vs {(end-start)//step}')
    normalized=[];source_ends=[]
    for i,row in enumerate(source):
        if len(row)!=12:raise ValueError('invalid archive schema')
        t,e=int(row[0]),int(row[6]);expected=start+i*step
        if month>=date(2025,1,1):
            if t!=expected*1000 or not (expected+step-60000)*1000<=e< (expected+step)*1000:raise ValueError('microsecond timestamp mismatch')
            t//=1000;e//=1000
        scheduled=expected+step-1
        if t!=expected or not 0<=scheduled-e<=60000:raise ValueError(f'{month}: row {i}, open {t}, close {e}, expected {expected}/{scheduled}')
        # Some source candles end slightly early. Preserve source close, but never
        # expose their signal earlier than the scheduled UTC hour boundary.
        source_ends.append(e);row[0]=t;row[6]=scheduled;normalized.append(row)
    rows=parse_klines(normalized,now=end)
    for r,e in zip(rows,source_ends):r['source_end']=e
    return rows
def fetch_month(month,root,get=read):
    name='BTCUSDT-1h-'+month.strftime('%Y-%m')+'.zip';root=Path(root);root.mkdir(parents=True,exist_ok=True)
    p=root/name;side=root/(name+'.CHECKSUM')
    if p.exists() and side.exists():
        raw=p.read_bytes();expected=checksum(side.read_bytes(),name)
        if digest(raw)!=expected:raise ValueError('cached archive checksum mismatch: '+name)
    else:
        c=get(BASE+name+'.CHECKSUM',4096);expected=checksum(c,name);raw=get(BASE+name,2_000_000)
        if digest(raw)!=expected:raise ValueError('download checksum mismatch: '+name)
        # Validate before publication; a crash may leave only one file, which is fetched again.
        parse_month(raw,month)
        for dest,payload in ((p,raw),(side,c)):
            tmp=dest.with_suffix(dest.suffix+'.tmp');tmp.write_bytes(payload);tmp.replace(dest)
    rows=parse_month(raw,month);early=[r['end']-r['source_end'] for r in rows]
    return rows,dict(month=month.isoformat(),file=name,sha256=expected,early_close_count=sum(x>0 for x in early),max_early_ms=max(early,default=0))
def aggregate_4h(rows):
    if len(rows)%4:raise ValueError('incomplete 4h aggregation')
    out=[]
    for i in range(0,len(rows),4):
        x=rows[i:i+4];t=x[0]['t']
        if t%14400000 or any(r['t']!=t+j*3600000 or r['end']!=t+(j+1)*3600000-1 for j,r in enumerate(x)):raise ValueError('unaligned 4h group')
        out.append(dict(t=t,end=x[-1]['end'],o=x[0]['o'],h=max(r['h'] for r in x),l=min(r['l'] for r in x),c=x[-1]['c'],v=sum(r['v'] for r in x),q=sum(r['q'] for r in x),b=sum(r['b'] for r in x)))
    return out
