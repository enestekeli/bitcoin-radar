"""Fixed multi-symbol development research, independent sleeves, no live orders."""
import argparse,hashlib,json,math,random,time,uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path
from bitcoin_radar.research.protocol_resources import read_protocol, data_root
from statistics import mean,pstdev
from bitcoin_radar.simulation.backtest import Config,replay
from bitcoin_radar.research.quant_archive import ms,months,fetch_month,aggregate_4h,OUTAGE_MISSING
from bitcoin_radar.research.quant_lab import trial_log
from bitcoin_radar.research.registry import Journal

ROOT=Path(__file__).resolve().parents[2]
SYMBOLS=["BTCUSDT","ETHUSDT","BNBUSDT","XRPUSDT","ADAUSDT","SOLUSDT","DOGEUSDT","LTCUSDT","LINKUSDT","DOTUSDT"]
WARM=date(2021,10,1);START=date(2021,12,1);END=date(2024,12,1)
CONFIG=dict(fast=21,slow=50,atr_stop=2,reward_multiple=2,fee_bps=10,slippage_bps=5,
            allocation=.1,risk_fraction=.005,trailing=False,min_target_cost_multiple=4)
DAY=86400000;WEEK=7*DAY
SEED=20261214;DRAWS=2000;MIN_CLUSTERS=30

def protocol():
    raw=read_protocol(ROOT,"cross-section-dev-v1.json");p=json.loads(raw)
    if (p["protocol"]!="cross-section-dev-v1" or p["symbols"]!=SYMBOLS
        or (p["warmup_start"],p["development_start"],p["development_end"])!=(WARM.isoformat(),START.isoformat(),END.isoformat())
        or p["interval"]!="4h" or p["primary_strategy"]!="adaptive" or p["config"]!=CONFIG
        or p["bootstrap"]!=dict(cluster_days=7,draws=DRAWS,seed=SEED,min_clusters=MIN_CLUSTERS)):
        raise ValueError("cross-section protocol changed")
    return p,hashlib.sha256(raw).hexdigest()

def percentile(xs,p):
    j=(len(xs)-1)*p;i=int(j)
    return xs[i]+(xs[min(i+1,len(xs)-1)]-xs[i])*(j-i)

def dependence(trades):
    # All symbols in the same UTC seven-day block resampled together. Assign by entry.
    # Trades spanning blocks and dependence between blocks remain limitations.
    blocks=defaultdict(list);asset=defaultdict(list)
    for t in trades:
        v=t["r"]
        if not math.isfinite(v):raise ValueError("nonfinite R")
        blocks[t["entry_t"]//WEEK].append(v);asset[t["symbol"]].append(v)
    vals=[v for b in blocks.values() for v in b];n=len(vals)
    cluster=[(len(blocks[k]),sum(blocks[k])) for k in sorted(blocks)]
    result=dict(trades=n,nonempty_week_blocks=len(cluster),mean_r=mean(vals) if n else None,
        std_r=pstdev(vals) if n>1 else None,interval_r=None,status="insufficient",
        leave_one_symbol_out={s:mean([v for k,x in asset.items() if k!=s for v in x]) if n>len(asset[s]) else None for s in sorted(asset)},
        iid_power_example=dict(assumed_mean_r=.137,assumed_std_r=1.37,alpha=.05,power=.8,
            approximate_required_trades=math.ceil(((1.95996398454+.84162123357)*1.37/.137)**2)),
        scope="Trade-count weighted mean R. Exploratory percentile bootstrap on nonempty calendar week clusters across symbols; not independent trades, causal evidence, or confirmatory inference. IID power example is an assumption, not achieved effective sample size.")
    if len(cluster)<MIN_CLUSTERS:return result
    rng=random.Random(SEED);draws=[]
    for _ in range(DRAWS):
        count=0;total=0.
        for _ in cluster:
            c,v=cluster[rng.randrange(len(cluster))];count+=c;total+=v
        draws.append(total/count)
    draws.sort();result.update(status="exploratory",interval_r=[percentile(draws,.025),percentile(draws,.975)])
    return result

def daily_returns(equity):
    days={}
    for row in equity:days[row["t"]//DAY]=row["equity"]
    keys=sorted(days)
    return {b:days[b]/days[a]-1 for a,b in zip(keys,keys[1:]) if b==a+1 and days[a]>0}

def correlations(series):
    rows=[]
    names=sorted(series)
    for j,a in enumerate(names):
        for b in names[j+1:]:
            days=sorted(series[a].keys() & series[b].keys())
            x=[series[a][d] for d in days];y=[series[b][d] for d in days]
            corr=None
            if len(days)>=30 and pstdev(x)>0 and pstdev(y)>0:
                mx,my=mean(x),mean(y)
                corr=sum((u-mx)*(v-my) for u,v in zip(x,y))/len(x)/pstdev(x)/pstdev(y)
                corr=max(-1.,min(1.,corr))
            rows.append(dict(a=a,b=b,aligned_days=len(days),correlation=corr))
    return rows

def load_symbol(symbol,root,loader):
    dates=list(months(WARM,END))
    with ThreadPoolExecutor(max_workers=3) as pool:
        data=list(pool.map(lambda m:loader(m,root/symbol,symbol=symbol),dates))
    rows=[r for chunk,_ in data for r in chunk];manifest=[m for _,m in data]
    expected=set(range(ms(WARM),ms(END),3600000));actual=[r["t"] for r in rows]
    missing=expected-set(actual)
    if actual!=sorted(set(actual)) or set(actual)-expected or missing-{OUTAGE_MISSING}:
        raise ValueError("development coverage mismatch")
    if missing and not any(x.get("outages") for x in manifest):raise ValueError("missing outage provenance")
    series=aggregate_4h(rows)
    begin=(ms(START)-ms(WARM))//14400000
    if series[begin]["t"]!=ms(START) or series[-1]["end"]!=ms(END)-1:raise ValueError("development boundary")
    return series,begin,manifest

def run(root,loader=fetch_month):
    p,sha=protocol();root=Path(root);root.mkdir(parents=True,exist_ok=True)
    with Journal(root,p["protocol"],sha,len(SYMBOLS),dataset_mode="per_trial") as journal:
        return _run(root,loader,p,sha,journal)

def _run(root,loader,p,sha,journal):
    rid=journal.run_id;ledger=root/"cross-section-trials.jsonl"
    results=[];failures=[];trades=[];series={}
    for symbol in SYMBOLS:
        trial=dict(run_id=rid,protocol_hash=sha,symbol=symbol,event="started",epoch=time.time())
        config=Config(strategy="adaptive",**CONFIG)
        key=journal.trial(dict(symbol=symbol,interval="4h"),config)
        trial_log(ledger,trial)
        try:
            rows,begin,manifest=load_symbol(symbol,root/"archives",loader)
            journal.dataset_streams(dict(archives=manifest,begin=begin),{"4h":rows},trial_id=key)
            r=replay(rows,"4h",config,start=begin,allow_outage=True)
            ts=[]
            for t in r["trades"]:
                risk=t["modeled_stop_risk"]
                if not math.isfinite(risk) or risk<=0:raise ValueError("invalid modeled stop risk")
                ts.append(dict(t,symbol=symbol,r=t["pnl"]/risk))
            daily=daily_returns(r["equity"])
            # Independent 10k sleeves; static allocation benchmark not risk matched.
            m=r["metrics"];result=dict(symbol=symbol,metrics=m,static_10pct_return=m["buy_hold_return_pct"]*.1,
                archive_manifest=manifest,trades=ts)
            trial_log(ledger,dict(trial,event="completed",metrics=m))
            journal.complete(key,m)
            results.append(result);trades.extend(ts);series[symbol]=daily
        except Exception as e:
            if journal.poisoned:raise
            if journal.state.trials.get(key)!="started":raise
            journal.fail_trial(key,e)
            failure=dict(symbol=symbol,error=type(e).__name__,detail=str(e)[:300])
            failures.append(failure);trial_log(ledger,dict(trial,event="failed",failure=failure))
        print(json.dumps(dict(symbol=symbol,status="failed" if failures and failures[-1]["symbol"]==symbol else "completed")),flush=True)
    complete=len(results)==len(SYMBOLS) and not failures
    report=dict(run_id=rid,protocol=p,protocol_sha256=sha,status="development_only" if complete else "incomplete_basket",
        holdout_read=False,results=results,failures=failures,attempted_symbols=len(SYMBOLS),
        dependence=dependence(trades) if complete else None,daily_return_correlations=correlations(series) if complete else None,
        scope="Fixed convenience basket, no historical liquidity screen; survivorship and prior selection bias. Separate long/flat spot sleeves, not shared capital. No live gates, historical spread, short/maker fills, parameter selection or trading approval.")
    path=root/("cross-section-"+rid+".json")
    with path.open("x",encoding="utf-8") as f:json.dump(report,f,indent=2,allow_nan=False);f.write("\n")
    if complete:journal.finish(path)
    else:journal.finish_failed(path,"IncompleteBasket")
    print("Report:",path,flush=True)
    return report

def main():
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument("--data-root",type=Path);args=parser.parse_args()
    r=run(data_root(ROOT,"cross_section_data",args.data_root))
    if r["failures"]:raise SystemExit(1)

if __name__=="__main__":
    main()
