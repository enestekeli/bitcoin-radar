"""Separate fixed-horizon linear perpetual research; no execution or leverage."""
import argparse,csv,hashlib,io,json,math,zipfile,uuid
from datetime import date
from pathlib import Path
from bitcoin_radar.research.protocol_resources import read_protocol, data_root
from bitcoin_radar.research.registry import Journal
from statistics import mean
from bitcoin_radar.orchestration.engine import ema,parse_klines
from bitcoin_radar.research.quant_archive import ms,months,next_month,read,checksum,digest
from bitcoin_radar.research.selector_research import aggregate

ROOT=Path(__file__).resolve().parents[2]
WARM=date(2024,9,1);START=date(2024,11,1);END=date(2024,12,1)
HOUR=3600000;STEP=4*HOUR;FUND=8*HOUR;HOLD=3
FEE=.001;SLIP=.0005
BASE="https://data.binance.vision/data/futures/um/monthly/"
TYPES=("klines","markPriceKlines","fundingRate")

def protocol():
    raw=read_protocol(ROOT,"perp-direction-development-v1.json");p=json.loads(raw)
    expected=dict(protocol="perp-direction-development-v1",symbol="BTCUSDT",instrument="USD-M perpetual",
        warmup=WARM.isoformat(),start=START.isoformat(),end=END.isoformat(),interval="4h",
        fast=21,slow=50,hold_bars=HOLD,fee_bps=10,slippage_bps=5,funding_hours=8)
    if any(p.get(k)!=v for k,v in expected.items()):raise ValueError("perp protocol changed")
    return p,hashlib.sha256(raw).hexdigest()

def archive_name(kind,month):
    if kind not in TYPES or not WARM<=month<END or (kind!="klines" and month<START):raise ValueError("archive outside protocol")
    stem="BTCUSDT-"+("fundingRate-" if kind=="fundingRate" else "1h-")+month.strftime("%Y-%m")
    suffix="BTCUSDT/" if kind=="fundingRate" else "BTCUSDT/1h/"
    return stem+".zip",BASE+kind+"/"+suffix

def load_month(kind,month,root,get=read):
    name,base=archive_name(kind,month)
    root=Path(root)/kind;root.mkdir(parents=True,exist_ok=True)
    path=root/name;side=root/(name+".CHECKSUM")
    cached=path.is_file() and side.is_file()
    if cached:
        raw=path.read_bytes();check=side.read_bytes()
    else:
        check=get(base+name+".CHECKSUM",4096);raw=get(base+name,2_000_000)
    sha=checksum(check,name)
    if len(raw)>2_000_000 or digest(raw)!=sha:raise ValueError("archive checksum")
    with zipfile.ZipFile(io.BytesIO(raw)) as z:
        info=z.infolist()
        if len(info)!=1 or info[0].filename!=name[:-4]+".csv" or info[0].file_size>2_000_000:raise ValueError("archive member")
        with z.open(info[0]) as f:source=list(csv.reader(io.TextIOWrapper(f,encoding="utf-8-sig")))
    lo,hi=ms(month),ms(next_month(month))
    if kind=="fundingRate":
        if source and source[0]==["calc_time","funding_interval_hours","last_funding_rate"]:source.pop(0)
        data=parse_funding(source,lo,hi)
        manifest=dict(kind=kind,file=name,sha256=sha,records=len(data),max_settlement_offset_ms=max(abs(r["source_t"]-r["t"]) for r in data))
    else:
        if source and source[0][0].lower() in ("open_time","open time","opentime"):source.pop(0)
        if len(source)!=(hi-lo)//HOUR:raise ValueError("hourly archive coverage")
        for j,r in enumerate(source):
            t=lo+j*HOUR
            if len(r)!=12 or int(r[0])!=t or int(r[6])!=t+HOUR-1:raise ValueError("hourly archive timestamp")
        if kind=="klines":
            data=parse_klines(source,now=hi)
            if len(data)!=len(source):raise ValueError("hourly archive parsing")
        else:
            data=[]
            for r in source:
                o,h,l,c=map(float,r[1:5])
                if not all(math.isfinite(x) for x in (o,h,l,c)) or not 0<l<=min(o,c)<=max(o,c)<=h:raise ValueError("invalid mark OHLC")
                data.append(dict(t=int(r[0]),o=o))
        manifest=dict(kind=kind,file=name,sha256=sha,records=len(data))
    if not cached:
        for dest,blob in ((path,raw),(side,check)):
            tmp=dest.with_suffix(dest.suffix+".tmp");tmp.write_bytes(blob);tmp.replace(dest)
    return data,manifest

def parse_funding(source,lo,hi):
    expected=list(range(lo,hi,FUND));out=[]
    if len(source)!=len(expected):raise ValueError("funding coverage")
    for row,t in zip(source,expected):
        if len(row)!=3:raise ValueError("funding schema")
        actual=int(row[0]);hours=int(row[1]);rate=float(row[2])
        if hours!=8 or not 0<=actual-t<=60000 or not math.isfinite(rate) or abs(rate)>.05:raise ValueError("funding schedule or rate")
        out.append(dict(t=t,source_t=actual,rate=rate))
    return out

def markout(side,entry,exit,settlements):
    if side not in (-1,1) or not all(math.isfinite(x) and x>0 for x in (entry,exit)):raise ValueError("markout input")
    ep=entry*(1+side*SLIP);xp=exit*(1-side*SLIP)
    gross=side*(exit-entry)/entry*10000
    after=side*(xp-ep)/entry*10000
    fees=(ep+xp)/entry*FEE*10000
    funding=0.
    for rate,mark in settlements:
        if not math.isfinite(rate) or not math.isfinite(mark) or mark<=0:raise ValueError("funding input")
        funding-=side*rate*mark/entry*10000
    return dict(gross_bps=gross,slippage_cost_bps=gross-after,fee_cost_bps=fees,
                funding_bps=funding,net_bps=after-fees+funding)

def evaluate(hourly,marks,funding):
    rows=aggregate(hourly,"1h","4h")
    begin=(ms(START)-ms(WARM))//STEP
    if len(rows)!=(ms(END)-ms(WARM))//STEP or rows[0]["t"]!=ms(WARM) or rows[begin]["t"]!=ms(START) or rows[-1]["end"]!=ms(END)-1:raise ValueError("perp window coverage")
    if [r["t"] for r in marks]!=list(range(ms(START),ms(END),HOUR)):raise ValueError("mark coverage")
    if [r["t"] for r in funding]!=list(range(ms(START),ms(END),FUND)):raise ValueError("funding coverage")
    mark={r["t"]:r["o"] for r in marks}
    c=[r["c"] for r in rows];fast,slow=ema(c,21),ema(c,50)
    trades=[];signals={"long":0,"short":0};skips=0;until=begin
    for i in range(begin,len(rows)-HOLD+1):
        j=i-1
        side=1 if fast[j]>slow[j] and c[j]>fast[j] else -1 if fast[j]<slow[j] and c[j]<fast[j] else 0
        if not side:continue
        label="long" if side==1 else "short";signals[label]+=1
        if i<until:skips+=1;continue
        last=i+HOLD-1;entry_t=rows[i]["t"];exit_t=rows[last]["end"]
        # Fixed assumption: entry immediately after scheduled settlement, exit before next open.
        # Use scheduled-hour mark open as proxy for mark at actual funding assessment.
        paid=[dict(t=r["t"],source_t=r["source_t"],rate=r["rate"],mark_proxy=mark[r["t"]])
              for r in funding if entry_t<r["t"]<=exit_t]
        econ=markout(side,rows[i]["o"],rows[last]["c"],[(r["rate"],r["mark_proxy"]) for r in paid])
        trades.append(dict(side=label,signal_t=rows[j]["end"],entry_t=entry_t,exit_t=exit_t,
            entry=rows[i]["o"],exit=rows[last]["c"],settlements=paid,**econ))
        until=last+1
    groups=[]
    fields=("gross_bps","slippage_cost_bps","fee_cost_bps","funding_bps","net_bps")
    for label in ("long","short","combined"):
        ts=[t for t in trades if label=="combined" or t["side"]==label]
        groups.append(dict(side=label,trades=len(ts),positive_net_fraction=sum(t["net_bps"]>0 for t in ts)/len(ts) if ts else None,
            means={k:mean(t[k] for t in ts) if ts else None for k in fields}))
    return dict(groups=groups,trades=trades,signals=signals,overlapping_signals_skipped=skips,
        scope="Nonoverlapping 12h normalized linear-perp directional markouts, 4h closed trend rule and symmetric short. Actual archive funding rates, scheduled hour mark-open proxy; entry after scheduled funding boundary assumed. Fees/slippage assumed. No margin, leverage, liquidation, stop/target, portfolio PnL, live gates or strategy promotion.")

def run(root,loader=load_month):
    p,sha=protocol();root=Path(root)
    with Journal(root,p["protocol"],sha,1) as journal:
        return _run(root,loader,p,sha,journal)

def _run(root,loader,p,sha,journal):
    data={k:[] for k in TYPES};manifest=[]
    for k in TYPES:
        for d in months(WARM if k=="klines" else START,END):
            rows,m=loader(k,d,root/"archives");data[k].extend(rows);manifest.append(m)
    journal.dataset_streams(manifest,data)
    key=journal.trial(dict(study="fixed_directional_markouts"),p)
    try:
        result=evaluate(data["klines"],data["markPriceKlines"],data["fundingRate"])
    except Exception as e:
        journal.fail_trial(key,e)
        raise
    report=dict(protocol=p,protocol_sha256=sha,archive_manifest=manifest,holdout_read=False,**result)
    path=root/("perp-direction-"+journal.run_id+".json")
    with path.open("x",encoding="utf-8") as f:json.dump(report,f,indent=2,allow_nan=False);f.write("\n")
    journal.complete(key,{k:v for k,v in result.items() if k!="trades"})
    journal.finish(path)
    print(json.dumps(dict(groups=report["groups"],signals=report["signals"],overlapping_signals_skipped=report["overlapping_signals_skipped"]),allow_nan=False),flush=True)
    print("Report:",path,flush=True)
    return report

def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument("--data-root",type=Path);args=parser.parse_args()
    run(data_root(ROOT,"perp_research_data",args.data_root))

if __name__=="__main__":
    main()
