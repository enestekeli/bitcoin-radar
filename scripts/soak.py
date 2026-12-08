"""Measure a running local Radar instance, without sending orders or starting it."""
import argparse,csv,json,time,math
from pathlib import Path
from datetime import datetime,timezone
from urllib.request import urlopen
from runtime_metrics import percentile
BASE='http://127.0.0.1:8766'
FIELDS=('epoch','runtime_ok','live_ok','live_status','book_available','flow60_complete','rss_bytes','cpu_seconds','threads','market_ok','market_risk','runtime_ms','live_ms','market_ms')
def fetch(path):
    with urlopen(BASE+path,timeout=60 if path.startswith('/api/market') else 5) as r:
        raw=r.read(5_000_001)
    if len(raw)>5_000_000:raise ValueError('response too large')
    return json.loads(raw)
def sample(get=fetch,market=False):
    row=dict.fromkeys(FIELDS);row['epoch']=time.time()
    def request(name,path):
        start=time.monotonic()
        try:
            r=get(path);row[name+'_ok']=int(isinstance(r,dict) and 'error' not in r);return r if row[name+'_ok'] else {}
        except Exception:row[name+'_ok']=0;return {}
        finally:row[name+'_ms']=round((time.monotonic()-start)*1000,3)
    r=request('runtime','/api/runtime')
    for k in ('rss_bytes','cpu_seconds','threads'):row[k]=r.get(k)
    live=request('live','/api/live');row['live_status']=live.get('status')
    row['book_available']=int(row['live_ok'] and live.get('status')=='live' and bool(live.get('book')))
    row['flow60_complete']=int(row['live_ok'] and ((live.get('flow') or {}).get('windows',{}).get('60',{}).get('complete') is True))
    if market:
        m=request('market','/api/market?mode=auto');row['market_risk']=(m.get('risk') or {}).get('level')
    return row
def summary(rows):
    n=len(rows)
    def rate(key):return round(sum(bool(r.get(key)) for r in rows)/n*100,2) if n else None
    rss=[r['rss_bytes'] for r in rows if isinstance(r.get('rss_bytes'),int)]
    cpu=[r for r in rows if isinstance(r.get('cpu_seconds'),(int,float))]
    resets=sum(b['cpu_seconds']<a['cpu_seconds'] for a,b in zip(cpu,cpu[1:]))
    elapsed=cpu[-1]['epoch']-cpu[0]['epoch'] if len(cpu)>1 else 0
    return dict(samples=n,runtime_success_pct=rate('runtime_ok'),live_http_success_pct=rate('live_ok'),book_available_pct=rate('book_available'),flow60_complete_pct=rate('flow60_complete'),
                max_rss_bytes=max(rss) if rss else None,rss_change_bytes=rss[-1]-rss[0] if len(rss)>1 else None,cpu_counter_resets=resets,
                sampled_cpu_pct_one_core=round((cpu[-1]['cpu_seconds']-cpu[0]['cpu_seconds'])/elapsed*100,2) if elapsed>0 and not resets else None,
                market_attempts=sum(r.get('market_ok') is not None for r in rows),market_successes=sum(r.get('market_ok')==1 for r in rows),
                p95_ms={k:percentile([r[k+'_ms'] for r in rows if r.get(k+'_ok')==1 and r.get(k+'_ms') is not None],.95) for k in ('runtime','live','market')},
                scope='Sampled local API availability, not continuous uptime or trade performance; unsuccessful samples included in availability denominator. Market analysis optional.')
def run(minutes,interval,market_every,root):
    if not 1<=minutes<=1440 or not 5<=interval<=60 or market_every not in (0,60,120,300):raise ValueError('invalid soak settings')
    root=Path(root);root.mkdir(parents=True,exist_ok=True);stamp=datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%S%fZ')
    out=root/('soak-'+stamp+'.csv');report=root/('soak-'+stamp+'.json')
    rows=[];deadline=time.monotonic()+minutes*60;next_market=0
    with out.open('x',newline='',encoding='utf-8') as f:
        writer=csv.DictWriter(f,fieldnames=FIELDS);writer.writeheader()
        try:
            while time.monotonic()<deadline:
                start=time.monotonic();do_market=bool(market_every and start>=next_market)
                if do_market:next_market=start+market_every
                row=sample(market=do_market);rows.append(row);writer.writerow(row);f.flush()
                time.sleep(max(0,min(interval-(time.monotonic()-start),deadline-time.monotonic())))
        except KeyboardInterrupt:pass
        finally:
            result=summary(rows);report.write_text(json.dumps(result,indent=2,allow_nan=False),encoding='utf-8')
    print(json.dumps(result,indent=2));print('CSV:',out);print('Report:',report)
if __name__=='__main__':
    p=argparse.ArgumentParser();p.add_argument('--minutes',type=int,default=60);p.add_argument('--interval',type=int,default=10);p.add_argument('--market-every',type=int,default=0)
    a=p.parse_args();run(a.minutes,a.interval,a.market_every,Path(__file__).resolve().parents[1]/'logs')
