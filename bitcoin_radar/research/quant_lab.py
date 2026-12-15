"""Pre-registered development-only baseline. No validation/holdout reader."""
import argparse,json,hashlib,os,time,uuid
from collections import defaultdict
from concurrent.futures import ThreadPoolExecutor
from datetime import date,datetime,timezone
from pathlib import Path
from bitcoin_radar.research.protocol_resources import read_protocol, data_root
from bitcoin_radar.research.registry import Journal
from statistics import mean
from bitcoin_radar.simulation.backtest import Config,replay
from bitcoin_radar.research.quant_archive import ms,months,fetch_month,aggregate_4h
ROOT=Path(__file__).resolve().parents[2]
def protocol():
    raw=read_protocol(ROOT,"quant_protocol.json");p=json.loads(raw)
    if p['protocol']!='baseline-v1' or (p['warmup_start'],p['development_start'],p['development_end'],p['validation_end'],p['holdout_end'])!=('2021-10-01','2021-12-01','2024-12-01','2025-12-01','2026-12-01'):raise ValueError('baseline date lock changed')
    return p,hashlib.sha256(raw).hexdigest()
def trial_log(path,event):
    with path.open('a',encoding='utf-8') as f:
        f.write(json.dumps(event,allow_nan=False)+'\n');f.flush();os.fsync(f.fileno())
def groups(trades):
    by=defaultdict(list)
    for t in trades:by[t['entry_regime']].append(t)
    result={}
    for key,rows in sorted(by.items()):
        pnls=[t['pnl'] for t in rows];r=[t['pnl']/t['modeled_stop_risk'] for t in rows if t['modeled_stop_risk']>0]
        result[key]=dict(trades=len(rows),net_pnl=sum(pnls),expectancy_usdt=mean(pnls),mean_r=mean(r) if r else None)
    return result
def calendar_years(equity,initial):
    years={}
    for x in equity:years[datetime.fromtimestamp(x['t']/1000,timezone.utc).year]=x['equity']
    result={};previous=initial
    for y,v in sorted(years.items()):result[str(y)]=(v/previous-1)*100;previous=v
    return result
def run(root,loader=fetch_month):
    p,phash=protocol();root=Path(root);root.mkdir(parents=True,exist_ok=True)
    expected=len(p['intervals'])*len(p['strategies'])*len(p['filter_multiples'])
    with Journal(root,'baseline-v1',phash,expected) as journal:
        return _run(root,loader,p,phash,journal)

def _run(root,loader,p,phash,journal):
    run_id=journal.run_id;ledger=root/'trials.jsonl'
    start=date.fromisoformat(p['warmup_start']);end=date.fromisoformat(p['development_end'])
    # No argument can select validation or holdout. Only development months enter the loader.
    dates=list(months(start,end))
    with ThreadPoolExecutor(max_workers=3) as ex:data=list(ex.map(lambda m:loader(m,root/'archives'),dates))
    rows=[r for chunk,_ in data for r in chunk];manifest=[m for _,m in data]
    from bitcoin_radar.research.quant_archive import OUTAGE_MISSING
    expected=set(range(ms(start),ms(end),3600000));actual=[r['t'] for r in rows]
    if actual!=sorted(set(actual)) or set(actual)-expected or expected-set(actual)-{OUTAGE_MISSING}:raise ValueError('development coverage mismatch')
    if expected-set(actual) and not any(x.get('outages') for x in manifest):raise ValueError('missing outage provenance')
    from bitcoin_radar.orchestration.engine import INTERVALS
    journal.dataset(manifest,rows)
    results=[]
    for interval in p['intervals']:
        series=rows if interval=='1h' else aggregate_4h(rows)
        step=INTERVALS[interval]*1000;begin=(ms(date.fromisoformat(p['development_start']))-ms(start))//step
        for strategy in p['strategies']:
            for multiple in p['filter_multiples']:
                config=Config(strategy=strategy,min_target_cost_multiple=multiple,**{k:p[k] for k in ('fee_bps','slippage_bps','allocation','risk_fraction','fast','slow','atr_stop','reward_multiple','trailing')})
                trial=dict(run_id=run_id,protocol_hash=phash,interval=interval,strategy=strategy,filter_multiple=multiple)
                key=journal.trial(dict(interval=interval,strategy=strategy,filter_multiple=multiple),config)
                trial_log(ledger,dict(trial,event='started',epoch=time.time()))
                try:
                    r=replay(series,interval,config,start=begin,allow_outage=True)
                    m=r['metrics']
                    result=dict(trial,metrics=m,calendar_year_return_pct=calendar_years(r['equity'],config.initial_cash),entry_regimes=groups(r['trades']),regime_bar_counts=r['regime_counts'])
                    results.append(result);trial_log(ledger,dict(trial,event='completed',metrics=m))
                    journal.complete(key,m)
                    print(json.dumps(dict(interval=interval,strategy=strategy,filter=multiple,return_pct=m['return_pct'],trades=m['trade_count'],mean_r=m['mean_r'],max_drawdown_pct=m['max_drawdown_pct'],cost_rejections=m['cost_rejections']),allow_nan=False),flush=True)
                except Exception as e:
                    if journal.state.trials.get(key)=='started':journal.fail_trial(key,e)
                    trial_log(ledger,dict(trial,event='failed',error=type(e).__name__));raise
    report=dict(run_id=run_id,protocol=p,protocol_sha256=phash,archive_manifest=manifest,results=results,attempted_trials=len(results),
                historical_bars=len(rows),missing_hourly_opens=sorted(expected-set(actual)),data_policy='documented-halt-v1; no new signals for 200 completed bars after disruption; existing positions carried; 4h disrupted group uses observed hourly protective checks',status='development_only',holdout_read=False,
                caveat='In-sample baseline only, no proven edge. Entry regimes use causal existing regime labels; year returns are marked equity, not independent trials. Prior experiments outside this log are unknown; no deflated Sharpe or significance claim.')
    path=root/('development-'+run_id+'.json');path.write_text(json.dumps(report,indent=2,allow_nan=False),encoding='utf-8')
    journal.finish(path)
    print('Report:',path,flush=True);return report
def main():
    parser=argparse.ArgumentParser();parser.add_argument("--data-root",type=Path);args=parser.parse_args();run(data_root(ROOT,"quant_data",args.data_root))

if __name__=="__main__":
    main()
