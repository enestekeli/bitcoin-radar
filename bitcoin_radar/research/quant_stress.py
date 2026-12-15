"""Fixed development-only 4h cost sensitivity study. No reserved data access."""
import hashlib
import json
import math
import os
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path
from bitcoin_radar.research.protocol_resources import read_protocol, data_root
from bitcoin_radar.research.registry import Journal
from bitcoin_radar.simulation.backtest import Config, replay
from bitcoin_radar.research.quant_archive import ms, months, fetch_month, aggregate_4h, OUTAGE_MISSING
from bitcoin_radar.research.quant_lab import protocol, trial_log, calendar_years, groups

ROOT = Path(__file__).resolve().parents[2]
STRATEGIES = ("trend", "mean_reversion", "breakout", "adaptive")
COSTS = (("reference",10,5),("moderate",15,10),("severe",20,15))
REFERENCE = {
    "trend": (4.54248136662414,175),
    "mean_reversion": (-9.384316175111529,161),
    "breakout": (5.049707452829777,142),
    "adaptive": (3.8683463775091464,144),
}

def stress_protocol():
    raw = read_protocol(ROOT,"cost-stress-v1.json")
    p = json.loads(raw)
    if (p["protocol"] != "cost-stress-v1" or p["interval"] != "4h"
        or tuple(p["strategies"]) != STRATEGIES or p["filter_multiples"] != [0,4]
        or tuple((x["id"],x["fee_bps"],x["slippage_bps"]) for x in p["costs"]) != COSTS
        or p["expected_trials"] != 24
        or p["baseline_commit"] != "23c3f438a4cba58c4f54a5cd6d9c73d45470c35b"
        or p["baseline_run"] != 48188764533):
        raise ValueError("cost stress protocol lock changed")
    return p, hashlib.sha256(raw).hexdigest()

def trial_configs(base):
    common = {k:base[k] for k in ("allocation","risk_fraction","fast","slow","atr_stop","reward_multiple","trailing")}
    return [(name, Config(strategy=s, min_target_cost_multiple=f, fee_bps=fee, slippage_bps=slip, **common))
            for name,fee,slip in COSTS for s in STRATEGIES for f in (0,4)]

def verify_reference(strategy, metrics):
    ret,n = REFERENCE[strategy]
    if metrics["trade_count"] != n or not math.isclose(metrics["return_pct"],ret,rel_tol=0,abs_tol=1e-8):
        raise ValueError("reference baseline drift: "+strategy)

def development_rows(base, root, loader=fetch_month):
    start=date.fromisoformat(base["warmup_start"])
    end=date.fromisoformat(base["development_end"])
    dates=list(months(start,end))
    with ThreadPoolExecutor(max_workers=3) as ex:
        data=list(ex.map(lambda m:loader(m,root/"archives"),dates))
    rows=[r for chunk,_ in data for r in chunk]
    manifest=[m for _,m in data]
    expected=set(range(ms(start),ms(end),3600000))
    actual=[r["t"] for r in rows]
    missing=expected-set(actual)
    if actual!=sorted(set(actual)) or set(actual)-expected or missing-{OUTAGE_MISSING}:
        raise ValueError("development coverage mismatch")
    if missing and not any(x.get("outages") for x in manifest):
        raise ValueError("missing outage provenance")
    series=aggregate_4h(rows)
    begin=(ms(date.fromisoformat(base["development_start"]))-ms(start))//14400000
    if series[begin]["t"]!=ms(date.fromisoformat(base["development_start"])):
        raise ValueError("development start mismatch")
    return series,begin,manifest,sorted(missing)

def run(root,loader=fetch_month):
    base,bhash=protocol()
    p,phash=stress_protocol()
    root=Path(root);root.mkdir(parents=True,exist_ok=True)
    with Journal(root,'cost-stress-v1',phash,p['expected_trials']) as journal:
        return _run(root,loader,base,bhash,p,phash,journal)

def _run(root,loader,base,bhash,p,phash,journal):
    rid=journal.run_id
    ledger=root/("stress-trials-"+rid+".jsonl")
    series,begin,manifest,missing=development_rows(base,root,loader)
    journal.dataset(dict(baseline_protocol_sha256=bhash,archives=manifest),series)
    results=[]
    for scenario,config in trial_configs(base):
        trial=dict(run_id=rid,protocol_hash=phash,scenario=scenario,interval="4h",
                   strategy=config.strategy,filter_multiple=config.min_target_cost_multiple,
                   fee_bps=config.fee_bps,slippage_bps=config.slippage_bps)
        key=journal.trial(dict(scenario=scenario,interval="4h"),config)
        trial_log(ledger,dict(trial,event="started"))
        try:
            r=replay(series,"4h",config,start=begin,allow_outage=True)
            m=r["metrics"]
            if scenario=="reference":
                verify_reference(config.strategy,m)
            row=dict(trial,metrics=m,calendar_year_return_pct=calendar_years(r["equity"],config.initial_cash),
                     entry_regimes=groups(r["trades"]))
            results.append(row)
            trial_log(ledger,dict(trial,event="completed",metrics=m))
            journal.complete(key,m)
            print(json.dumps(dict(trial,return_pct=m["return_pct"],trades=m["trade_count"],
                  mean_r=m["mean_r"],max_drawdown_pct=m["max_drawdown_pct"],
                  cost_rejections=m["cost_rejections"],static_buy_hold_pct=base["allocation"]*m["buy_hold_return_pct"]),allow_nan=False),flush=True)
        except Exception as e:
            if journal.state.trials.get(key)=="started":journal.fail_trial(key,e)
            trial_log(ledger,dict(trial,event="failed",error=type(e).__name__))
            raise
    if len(results)!=p["expected_trials"]:
        raise ValueError("incomplete cost grid")
    report=dict(run_id=rid,protocol=p,protocol_sha256=phash,baseline_protocol_sha256=bhash,
                archive_manifest=manifest,missing_hourly_opens=missing,results=results,completed_trials=len(results),
                code_commit=os.environ.get("GITHUB_SHA"),status="development_only",holdout_read=False,
                caveat="Hypothetical friction sensitivity; no independent evidence, no actual fee estimate, no selection. Prior market trial total unknown.")
    dest=root/("stress-"+rid+".json")
    dest.write_text(json.dumps(report,indent=2,allow_nan=False),encoding="utf-8")
    journal.finish(dest)
    print("Report:",dest,flush=True)
    return report

def main():
    import argparse
    parser=argparse.ArgumentParser(description=__doc__);parser.add_argument("--data-root",type=Path);args=parser.parse_args()
    run(data_root(ROOT,"quant_data",args.data_root))

if __name__=="__main__":
    main()
