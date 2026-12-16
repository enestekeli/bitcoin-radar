"""Historical audit of the actual auto ranker, development-only fixed pilot."""
import argparse,bisect,csv,hashlib,io,json,math,zipfile
from collections import Counter,defaultdict
from datetime import date
from pathlib import Path
from bitcoin_radar.research.protocol_resources import read_protocol, data_root
from bitcoin_radar.research.registry import Journal
from bitcoin_radar.orchestration.engine import MODES,PREFERRED,INTERVALS,analyze,frame_rank,parse_klines
from bitcoin_radar.research.quant_archive import ms,months,next_month,read,checksum,digest,fetch_month

ROOT=Path(__file__).resolve().parents[2]
WARM_H=date(2024,2,1);WARM_M=date(2024,10,1);START=date(2024,11,1);END=date(2024,12,1)
MINUTE=60000;STRIDE=5*MINUTE;FORWARD=60*MINUTE;LOOKBACK=250
FEE=.001;SLIP=.0005

def protocol():
    raw=read_protocol(ROOT,"selector-development-v1.json");p=json.loads(raw)
    expected=dict(protocol="selector-development-v1",symbol="BTCUSDT",mode="auto",
        warmup_hourly_start=WARM_H.isoformat(),warmup_minute_start=WARM_M.isoformat(),
        start=START.isoformat(),end=END.isoformat(),decision_stride_minutes=5,closed_bars=LOOKBACK,
        forward_minutes=60,fee_bps=10,slippage_bps=5)
    if any(p.get(k)!=v for k,v in expected.items()):raise ValueError("selector protocol changed")
    return p,hashlib.sha256(raw).hexdigest()

def minute_month(month,root,get=read):
    if not WARM_M<=month<END:raise ValueError("outside fixed minute window")
    name="BTCUSDT-1m-"+month.strftime("%Y-%m")+".zip"
    base="https://data.binance.vision/data/spot/monthly/klines/BTCUSDT/1m/"
    root=Path(root);root.mkdir(parents=True,exist_ok=True)
    path=root/name;side=root/(name+".CHECKSUM")
    if path.is_file() and side.is_file():
        raw=path.read_bytes();expected=checksum(side.read_bytes(),name)
    else:
        c=get(base+name+".CHECKSUM",4096);expected=checksum(c,name);raw=get(base+name,16*1024*1024)
    if len(raw)>16*1024*1024 or digest(raw)!=expected:raise ValueError("minute archive checksum")
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        info=z.infolist()
        if len(info)!=1 or info[0].filename!=name[:-4]+".csv" or info[0].file_size>32*1024*1024:raise ValueError("minute archive member")
        with z.open(info[0]) as f:rows=list(csv.reader(io.TextIOWrapper(f,encoding="utf-8-sig")))
    if rows and rows[0][0].lower() in ("open_time","open time","opentime"):rows.pop(0)
    lo,hi=ms(month),ms(next_month(month))
    if len(rows)!=(hi-lo)//MINUTE:raise ValueError("minute coverage")
    early=[]
    for j,row in enumerate(rows):
        t=lo+j*MINUTE;end=t+MINUTE-1
        if len(row)!=12 or int(row[0])!=t or not 0<=end-int(row[6])<=1000:raise ValueError("minute timestamp")
        early.append(end-int(row[6]));row[6]=end
    parsed=parse_klines(rows,now=hi)
    if len(parsed)!=len(rows):raise ValueError("minute parse")
    if not path.is_file() or not side.is_file():
        for dest,data in ((path,raw),(side,c)):
            tmp=dest.with_suffix(dest.suffix+".tmp");tmp.write_bytes(data);tmp.replace(dest)
    return parsed,dict(file=name,sha256=expected,early_close_count=sum(x>0 for x in early),max_early_ms=max(early,default=0))

def aggregate(rows,source,target):
    step=INTERVALS[source]*1000;size=INTERVALS[target]*1000
    if size%step or size<step:raise ValueError("aggregation")
    if not rows or rows[0]["t"]%size or len(rows)%(size//step):raise ValueError("incomplete aggregation")
    out=[];width=size//step
    for i in range(0,len(rows),width):
        x=rows[i:i+width];t=x[0]["t"]
        if t%size or any(r["t"]!=t+j*step or r["end"]!=r["t"]+step-1 or r.get("disrupted") for j,r in enumerate(x)):raise ValueError("aggregation gap")
        out.append(dict(t=t,end=t+size-1,o=x[0]["o"],h=max(r["h"] for r in x),l=min(r["l"] for r in x),c=x[-1]["c"],
                        v=sum(r["v"] for r in x),q=sum(r["q"] for r in x),b=sum(r["b"] for r in x)))
    return out

class Selector:
    def __init__(self,series):
        if set(series)!=set(MODES["auto"]):raise ValueError("all live auto frames required")
        self.series=series;self.ends={k:[r["end"] for r in v] for k,v in series.items()};self.cache={}
        for i,rows in series.items():
            step=INTERVALS[i]*1000
            if any(r["t"]%step or r["end"]!=r["t"]+step-1 or r.get("disrupted") for r in rows) or any(b["t"]-a["t"]!=step for a,b in zip(rows,rows[1:])):
                raise ValueError("invalid frame series "+i)
    def at(self,t):
        frames=[]
        for i in MODES["auto"]:
            pos=bisect.bisect_left(self.ends[i],t)
            if pos<LOOKBACK or self.ends[i][pos-1]!=t//(INTERVALS[i]*1000)*(INTERVALS[i]*1000)-1:
                raise ValueError("missing exact closed context "+i)
            old=self.cache.get(i)
            if old is None or old[0]!=pos:
                f=analyze(self.series[i][pos-LOOKBACK:pos],i,now=t)
                self.cache[i]=(pos,f)
            frames.append(self.cache[i][1])
        return frames,frame_rank(frames,"auto")

def evaluate(series,start,end):
    if not ms(START)<=start<end<=ms(END) or start%STRIDE or end%STRIDE:raise ValueError("development pilot bounds")
    selector=Selector(series);minutes={r["t"]:r for r in series["1m"]}
    groups=defaultdict(lambda:dict(observations=0,candidate_observations=0,unique_candidates=0,resolved=0,positive=0,gross_sum=0.,net_sum=0.))
    seen=set();selections=Counter();failures=Counter();points=0
    for t in range(start,end-FORWARD+1,STRIDE):
        points+=1
        try:frames,ranks=selector.at(t)
        except ValueError as e:failures[str(e)]+=1;continue
        entry=minutes.get(t);exit=minutes.get(t+FORWARD-MINUTE)
        if not entry or not exit:failures["missing forward prices"]+=1;continue
        gross=(exit["c"]/entry["o"]-1)*100
        net=(exit["c"]*(1-SLIP)*(1-FEE)/(entry["o"]*(1+SLIP)*(1+FEE))-1)*100
        by={f["interval"]:f for f in frames};selected=ranks[0]["interval"];selections[selected]+=1
        for label,i in [("auto",selected),*((i,i) for i in PREFERRED["auto"])]:
            g=groups[label];g["observations"]+=1;f=by[i]
            signal=f["strategy_signals"]["adaptive"]
            if not signal["entry"]:continue
            g["candidate_observations"]+=1
            key=(label,i,f["last_close_ms"])
            if key in seen:continue
            seen.add(key);g["unique_candidates"]+=1;g["resolved"]+=1
            g["positive"]+=int(net>0);g["gross_sum"]+=gross;g["net_sum"]+=net
    result=[]
    for label in ("auto",*PREFERRED["auto"]):
        g=groups[label];n=g["resolved"];result.append(dict(label=label,**{k:v for k,v in g.items() if k not in ("positive","gross_sum","net_sum")},
            mean_gross_pct=g["gross_sum"]/n if n else None,mean_net_pct=g["net_sum"]/n if n else None,positive_net_fraction=g["positive"]/n if n else None))
    return dict(decision_points=points,valid_points=sum(selections.values()),selection_counts=dict(selections),failures=dict(failures),groups=result,
        scope="Same 5-minute decision grid, all eight exact closed contexts; first candidate per interval/candle in each arm, 60-minute next-open to close markout. Arms have different conditional cohorts; no causal selector advantage, portfolio PnL, gate replay or independent trials.")

def run(root,minute_loader=minute_month,hour_loader=fetch_month):
    p,sha=protocol();root=Path(root)
    with Journal(root,p["protocol"],sha,1) as journal:
        return _run(root,minute_loader,hour_loader,p,sha,journal)

def _run(root,minute_loader,hour_loader,p,sha,journal):
    manifest=[];minute=[];hour=[]
    for d in months(WARM_M,END):
        r,m=minute_loader(d,root/"minute");minute.extend(r);manifest.append(m)
    for d in months(WARM_H,END):
        r,m=hour_loader(d,root/"hour");hour.extend(r);manifest.append(m)
    series={i:aggregate(minute,"1m",i) if i!="1m" else minute for i in ("1m","3m","5m","15m","30m")}
    series.update({i:aggregate(hour,"1h",i) if i!="1h" else hour for i in ("1h","4h","1d")})
    # No selector or markout evaluation outside the fixed development month.
    journal.dataset_streams(manifest,series)
    key=journal.trial(dict(study="fixed_joint_selector_comparison"),p)
    try:
        result=evaluate(series,ms(START),ms(END))
    except Exception as e:
        journal.fail_trial(key,e)
        raise
    report=dict(protocol=p,protocol_sha256=sha,archive_manifest=manifest,holdout_read=False,**result)
    root.mkdir(parents=True,exist_ok=True)
    import uuid
    path=root/("selector-"+journal.run_id+".json")
    with path.open("x",encoding="utf-8") as f:json.dump(report,f,indent=2,allow_nan=False);f.write("\n")
    if result["failures"] or not result["valid_points"]:
        journal.fail_trial(key,ValueError("incomplete selector evaluation"))
        journal.finish_failed(path,"IncompleteSelector")
    else:
        journal.complete(key,result)
        journal.finish(path)
    print(json.dumps({k:v for k,v in report.items() if k!="archive_manifest"},allow_nan=False),flush=True)
    print("Report:",path,flush=True)
    return report
def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument("--data-root",type=Path);args=parser.parse_args()
    r=run(data_root(ROOT,"selector_data",args.data_root))
    if r["failures"] or not r["valid_points"]:raise SystemExit(1)

if __name__=="__main__":
    main()
