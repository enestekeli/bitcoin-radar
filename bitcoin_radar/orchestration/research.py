"""Bounded user-triggered historical research."""
import time,threading
from bitcoin_radar.orchestration.engine import INTERVALS
from bitcoin_radar.orchestration.historical import historical,SUPPORTED
from bitcoin_radar.simulation.backtest import replay,walk_forward,Config
LOCK=threading.Lock()
def run_research(get,interval='15m',days=14,now_ms=None):
    if interval not in SUPPORTED or not 7<=days<=30:raise ValueError('invalid interval/days')
    if not LOCK.acquire(blocking=False):raise RuntimeError('replay busy')
    try:
        step=INTERVALS[interval]*1000;now=int(time.time()*1000) if now_ms is None else now_ms
        end=now//step*step;start=end-days*86400000
        rows=historical(get,interval,start-200*step,end,now_ms=now)
        base=replay(rows,interval)
        n=len(rows)-200
        grid=[Config(),Config(fast=9,slow=21),Config(fast=12,slow=50)]
        train=max(50,n//2);test=max(20,n//6)
        wf=walk_forward(rows,interval,grid,train,test)
        # Limit graph payload, retain last and first points.
        for r in (base,wf):
            points=r['equity'];stride=max(1,len(points)//500)
            r['equity']=points[::stride]
            if points and r['equity'][-1]!=points[-1]:r['equity'].append(points[-1])
        base['trades']=base['trades'][-100:]
        return dict(baseline=base,walk_forward=wf,source='Binance spot closed candles',days=days)
    finally:LOCK.release()

def compare_periods(get,days=14,now_ms=None):
    if not 7<=days<=30:raise ValueError('invalid comparison days')
    if not LOCK.acquire(blocking=False):raise RuntimeError('replay busy')
    try:
        now=int(time.time()*1000) if now_ms is None else now_ms
        # All candidates share an exact UTC 4h-aligned evaluation range.
        end=now//14400000*14400000;start=end-days*86400000
        results=[];errors=[]
        for interval in SUPPORTED:
            step=INTERVALS[interval]*1000
            try:
                rows=historical(get,interval,start-200*step,end,now_ms=now)
                r=replay(rows,interval)
                results.append(dict(interval=interval,metrics=r['metrics'],start_ms=r['start_ms'],end_ms=r['end_ms']))
            except Exception as e:errors.append(dict(interval=interval,error=type(e).__name__))
        return dict(start_ms=start,end_ms=end-1,results=results,errors=errors,
                    caveat='Same historical range and fixed reference strategy. In-sample comparison, not a validated timeframe recommendation.')
    finally:LOCK.release()

def compare_strategies(get,interval='15m',days=30,risk_fraction=.005,now_ms=None,trailing=False):
    from bitcoin_radar.strategy.policies import STRATEGIES
    if interval not in SUPPORTED or not 7<=days<=30:raise ValueError('invalid interval/days')
    if not LOCK.acquire(blocking=False):raise RuntimeError('replay busy')
    try:
        step=INTERVALS[interval]*1000;now=int(time.time()*1000) if now_ms is None else now_ms
        end=now//step*step;start=end-days*86400000
        grid=[Config(strategy=k,risk_fraction=risk_fraction,trailing=trailing) for k in STRATEGIES]
        for c in grid:c.validate()
        rows=historical(get,interval,start-200*step,end,now_ms=now)
        results=[]
        for c in grid:
            r=replay(rows,interval,c)
            points=r['equity'];stride=max(1,len(points)//400)
            sampled=points[::stride]
            if sampled[-1]!=points[-1]:sampled.append(points[-1])
            results.append(dict(strategy=c.strategy,metrics=r['metrics'],equity=sampled,strategy_counts=r['strategy_counts'],regime_counts=r['regime_counts']))
        n=len(rows)-200
        wf=walk_forward(rows,interval,grid,max(50,n//2),max(20,n//6),abstain_on_insufficient=True)
        # Same held-out span for every fixed-policy benchmark, with identical forced-flat boundaries.
        benchmarks=[]
        from dataclasses import replace
        from bitcoin_radar.simulation.backtest import evaluate_metrics
        positions={r['t']:i for i,r in enumerate(rows)}
        for c in grid:
            capital=c.initial_cash;curve=[];trades=[]
            for fold in wf['folds']:
                begin=positions[fold['test_start']];finish=positions[fold['test_end']+1-step]+1
                fixed=replay(rows,interval,replace(c,initial_cash=capital),start=begin,end=finish)
                capital=fixed['metrics']['final_equity'];curve.extend(fixed['equity']);trades.extend(fixed['trades'])
            benchmarks.append(dict(strategy=c.strategy,metrics=evaluate_metrics(curve,trades,c.initial_cash) if curve else None))
        wf['fixed_benchmarks']=benchmarks
        wf['abstained_folds']=sum(f['abstained'] for f in wf['folds'])
        wf.pop('equity')
        return dict(interval=interval,start_ms=start,end_ms=end-1,risk_fraction=risk_fraction,trailing=trailing,results=results,walk_forward=wf,
                    scope='Identical historical windows/cost assumptions; full-window results are in-sample comparisons. Walk-forward selects only on earlier data; fewer than three training trades for every candidate means a flat fold. Fixed-policy benchmarks use the same held-out dates and forced-flat boundaries. No profitability or calibration claim.')
    finally:LOCK.release()

def compare_stops(get,interval='15m',days=14,risk_fraction=.005,now_ms=None):
    """Paired fixed/close-ratcheted replay; identical dates, costs, strategy and risk."""
    if interval not in SUPPORTED or not 7<=days<=30:raise ValueError('invalid interval/days')
    if not LOCK.acquire(blocking=False):raise RuntimeError('replay busy')
    try:
        step=INTERVALS[interval]*1000;now=int(time.time()*1000) if now_ms is None else now_ms
        end=now//step*step;start=end-days*86400000
        rows=historical(get,interval,start-200*step,end,now_ms=now)
        from bitcoin_radar.strategy.policies import STRATEGIES
        result=[]
        for kind in STRATEGIES:
            pair=[]
            for trailing in (False,True):
                r=replay(rows,interval,Config(strategy=kind,risk_fraction=risk_fraction,trailing=trailing))
                counts={}
                for t in r['trades']:counts[t['reason']]=counts.get(t['reason'],0)+1
                pair.append(dict(trailing=trailing,metrics=r['metrics'],exit_counts=counts))
            result.append(dict(strategy=kind,fixed=pair[0],trailing=pair[1]))
        return dict(interval=interval,start_ms=start,end_ms=end-1,results=result,
                    scope='Paired in-sample research, same costs and risk. Trailing ratchets only at closed candle closes, effective next bar; live 2-second sampled bid is not reconstructed. No profitability claim.')
    finally:LOCK.release()
