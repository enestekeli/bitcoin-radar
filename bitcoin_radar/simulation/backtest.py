"""Deterministic long/flat spot simulator. Reference strategy, not a live signal."""
from dataclasses import dataclass,asdict
from math import isfinite,sqrt
from statistics import mean,pstdev
from bitcoin_radar.orchestration.engine import ema,wilder,rsi,INTERVALS
from bitcoin_radar.strategy.policies import STRATEGIES,policy,position_budget
from bitcoin_radar.execution.costs import geometry

@dataclass(frozen=True)
class Config:
    fast:int=21
    slow:int=50
    atr_stop:float=2.
    reward_multiple:float=2.
    fee_bps:float=10.
    slippage_bps:float=5.
    allocation:float=.25
    initial_cash:float=10000.
    strategy:str='trend'
    risk_fraction:float|None=None
    trailing:bool=False
    min_target_cost_multiple:float=0.
    def validate(self):
        if not isfinite(self.min_target_cost_multiple) or not 0<=self.min_target_cost_multiple<=20:raise ValueError('invalid cost filter')
        if type(self.trailing) is not bool:raise ValueError('invalid trailing setting')
        if self.strategy not in STRATEGIES:raise ValueError('invalid strategy')
        if self.risk_fraction is not None and (not isfinite(self.risk_fraction) or not 0<self.risk_fraction<=.02):raise ValueError('invalid risk fraction')
        if type(self.fast) is not int or type(self.slow) is not int or not 2<=self.fast<self.slow<=200:raise ValueError('invalid EMA periods')
        if not all(isfinite(x) for x in (self.atr_stop,self.reward_multiple,self.fee_bps,self.slippage_bps,self.allocation,self.initial_cash)):raise ValueError('nonfinite config')
        if not .1<=self.atr_stop<=20 or not .1<=self.reward_multiple<=20 or not 0<=self.fee_bps<=100 or not 0<=self.slippage_bps<=100 or not 0<self.allocation<=1 or self.initial_cash<=0:raise ValueError('invalid configuration')

def validate_rows(rows,interval,allow_outage=False):
    step=INTERVALS[interval]*1000
    for i,r in enumerate(rows):
        if not all(isfinite(r[k]) for k in ('o','h','l','c')) or not 0<r['l']<=min(r['o'],r['c'])<=max(r['o'],r['c'])<=r['h']:raise ValueError('invalid OHLC')
        gap=i and r['t']!=rows[i-1]['t']+step
        if gap and not (allow_outage and interval=='1h' and rows[i-1]['t']==1679659200000 and r['t']==1679666400000):raise ValueError('invalid bar sequence')
        if r['end']!=r['t']+step-1:raise ValueError('invalid bar duration')
        if r.get('disrupted') and not (allow_outage and r['t']==1679659200000):raise ValueError('unexpected disruption')

def indicators(rows,config):
    c=[r['c'] for r in rows]
    tr=[rows[0]['h']-rows[0]['l']]+[max(x['h']-x['l'],abs(x['h']-p['c']),abs(x['l']-p['c'])) for p,x in zip(rows,rows[1:])]
    return ema(c,config.fast),ema(c,config.slow),wilder(tr,14)

def evaluate_metrics(equity,trades,initial):
    final=equity[-1]['equity'] if equity else initial
    peak=initial;dd=0
    for x in equity:
        peak=max(peak,x['equity']);dd=max(dd,1-x['equity']/peak)
    wins=[x['pnl'] for x in trades if x['pnl']>0];losses=[-x['pnl'] for x in trades if x['pnl']<0]
    # Use UTC calendar-day observations rather than extrapolating intraday bars.
    daily={}
    for x in equity:daily[x['t']//86400000]=x['equity']
    days=sorted(daily);returns=[daily[b]/daily[a]-1 for a,b in zip(days,days[1:]) if b==a+1 and daily[a]>0]
    sharpe=sortino=None
    if len(returns)>=10:
        sd=pstdev(returns);down=sqrt(mean(min(0,r)**2 for r in returns))
        if sd>1e-12:sharpe=mean(returns)/sd*sqrt(365)
        if down>1e-12:sortino=mean(returns)/down*sqrt(365)
    return dict(initial_cash=initial,final_equity=final,return_pct=(final/initial-1)*100,max_drawdown_pct=dd*100,
                trade_count=len(trades),win_rate_pct=100*len(wins)/len(trades) if trades else None,
                profit_factor=sum(wins)/sum(losses) if losses else None,profit_factor_undefined=not losses,
                sharpe=sharpe,sortino=sortino,daily_return_count=len(returns),fees=sum(t['fees'] for t in trades))

def replay(rows,interval,config=Config(),start=200,end=None,allow_outage=False):
    config.validate();validate_rows(rows,interval,allow_outage)
    end=len(rows) if end is None else end
    if not max(config.slow,41)<=start<end<=len(rows):raise ValueError('insufficient replay/warmup data')
    fast,slow,atr=indicators(rows[:end],config)
    rs=rsi([r['c'] for r in rows[:end]])
    regime_counts={};strategy_counts={}
    fee=config.fee_bps/10000;slip=config.slippage_bps/10000
    cash=config.initial_cash;pos=None;trades=[];equity=[];cost_rejections=0;entry_candidates=0;outage_blocks=0;fresh_streak=200
    def exit_trade(raw,t,reason):
        nonlocal cash,pos
        price=raw*(1-slip);gross=pos['qty']*price;exit_fee=gross*fee;cash+=gross-exit_fee
        trades.append(dict(entry_t=pos['t'],signal_t=pos['signal_t'],exit_t=t,entry=pos['price'],exit=price,qty=pos['qty'],
                           pnl=gross-exit_fee-pos['cost'],fees=pos['fee']+exit_fee,reason=reason,strategy=pos['strategy'],entry_regime=pos['regime'],modeled_stop_risk=pos['modeled_stop_risk'],initial_stop=pos['initial_stop'],final_stop=pos['stop'],trailing_active=pos['trailing_active']));pos=None
    for i in range(start,end):
        row=rows[i];prev=rows[i-1]
        # Signals observed at previous bar close; execute no earlier than next open.
        decision=policy(rows,i-1,fast,slow,atr,rs,config.strategy)
        regime_counts[decision['regime']]=regime_counts.get(decision['regime'],0)+1
        strategy_counts[decision['strategy']]=strategy_counts.get(decision['strategy'],0)+1
        # At the next observed open we know whether the previous bar was incomplete.
        # No new signal from interrupted/stale bars; rewarm on 200 complete observed bars.
        if prev.get('disrupted') or row['t']!=prev['end']+1:fresh_streak=0
        else:fresh_streak=min(200,fresh_streak+1)
        signal_ready=fresh_streak>=200
        if not signal_ready:outage_blocks+=1
        up=signal_ready and decision['entry']
        down=signal_ready and policy(rows,i-1,fast,slow,atr,rs,pos['strategy'])['exit'] if pos else False
        had_position=pos is not None
        if pos:
            if row['o']<=pos['stop']:exit_trade(row['o'],row['t'],'gap_trailing_stop' if pos['trailing_active'] else 'gap_stop')
            elif row['o']>=pos['target']:exit_trade(pos['target'],row['t'],'gap_target_conservative')
            elif down:exit_trade(row['o'],row['t'],'policy_exit')
        if not had_position and up and atr[i-1]>0:
            price=row['o']*(1+slip);distance=atr[i-1]*config.atr_stop
            if row['o']>distance:
                entry_candidates+=1
                costs=geometry(row['o'],row['o'],distance,config.reward_multiple,config.fee_bps,config.slippage_bps,config.min_target_cost_multiple)
                rejected=config.min_target_cost_multiple>0 and not costs['eligible']
                if rejected:cost_rejections+=1
                budget=0 if rejected else position_budget(cash,cash,price,distance,fee,slip,config.allocation,config.risk_fraction)
                if budget>0:
                    qty=budget/(price*(1+fee));entry_fee=qty*price*fee
                    modeled_risk=budget-qty*(price-distance)*(1-slip)*(1-fee)
                    cash-=budget;pos=dict(t=row['t'],signal_t=prev['end'],price=price,qty=qty,fee=entry_fee,cost=budget,stop=price-distance,target=price+distance*config.reward_multiple,strategy=decision['strategy'],regime=decision['regime'],modeled_stop_risk=modeled_risk,initial_stop=price-distance,distance=distance,peak=price,trailing_active=False)
        # Disrupted 4h groups execute protective checks on actual observed hourly bars,
        # never across the missing hour. The first resumed open can gap through a stop.
        for sub in row.get('execution_bars',[row]):
            if not pos:break
            if sub['o']<=pos['stop']:exit_trade(sub['o'],sub['t'],'gap_trailing_stop' if pos['trailing_active'] else 'gap_stop')
            elif sub['o']>=pos['target']:exit_trade(pos['target'],sub['t'],'gap_target_conservative')
            elif sub['l']<=pos['stop']:
                reason='stop_ambiguous' if sub['h']>=pos['target'] else 'trailing_stop' if pos['trailing_active'] else 'stop'
                exit_trade(pos['stop'],sub['t'],reason)
            elif sub['h']>=pos['target']:exit_trade(pos['target'],sub['t'],'target')
        # Only a completed bar's CLOSE can ratchet the stop for the next bar.
        # Never use a bar's high to retroactively trigger a new stop on its low.
        if pos and config.trailing and not row.get('disrupted'):
            pos['peak']=max(pos['peak'],row['c'])
            if pos['peak']>=pos['price']+pos['distance']:
                pos['trailing_active']=True
                pos['stop']=max(pos['stop'],pos['peak']-pos['distance'])
        if i==end-1 and pos:exit_trade(row['c'],row['end'],'end_of_window')
        marked=cash+(pos['qty']*row['c']*(1-slip)*(1-fee) if pos else 0)
        equity.append(dict(t=row['end'],equity=marked))
    metrics=evaluate_metrics(equity,trades,config.initial_cash)
    first=rows[start]['o']*(1+slip);last=rows[end-1]['c']*(1-slip)
    metrics['entry_candidates']=entry_candidates;metrics['cost_rejections']=cost_rejections;metrics['outage_blocked_bars']=outage_blocks
    metrics['expectancy_usdt']=mean([t['pnl'] for t in trades]) if trades else None
    multiples=[t['pnl']/t['modeled_stop_risk'] for t in trades if t['modeled_stop_risk']>0]
    metrics['mean_r']=mean(multiples) if multiples else None
    metrics['buy_hold_return_pct']=(last*(1-fee)/(first*(1+fee))-1)*100
    return dict(interval=interval,config=asdict(config),metrics=metrics,trades=trades,equity=equity,
                start_ms=rows[start]['t'],end_ms=rows[end-1]['end'],regime_counts=regime_counts,strategy_counts=strategy_counts,scope='Closed candle policy, long/flat spot only; no historical news/order book/funding replay. Trailing mode ratchets from closed-bar closes for the following bar, not tick replay. Modeled stop loss is not a bound on gap losses.')

def walk_forward(rows,interval,configs,train_bars,test_bars,start=200,abstain_on_insufficient=False):
    if not configs or len(configs)>8 or train_bars<50 or test_bars<20:raise ValueError('invalid fold sizes')
    for c in configs:c.validate()
    if start<max(200,max(c.slow for c in configs)):raise ValueError('insufficient warmup')
    folds=[];capital=configs[0].initial_cash;combined=[];all_trades=[]
    from dataclasses import replace
    cursor=start+train_bars
    while cursor+test_bars<=len(rows):
        ranked=[]
        for i,c in enumerate(configs):
            train=replay(rows,interval,c,start=cursor-train_bars,end=cursor)
            m=train['metrics'];objective=m['return_pct']-m['max_drawdown_pct']
            # Require trades; prefer first fixed config on ties.
            ranked.append((objective if m['trade_count']>=3 else float('-inf'),-i,c,m))
        best=max(ranked,key=lambda x:(x[0],x[1]))
        chosen=replace(best[2],initial_cash=capital)
        fallback=best[0]==float('-inf')
        abstained=bool(abstain_on_insufficient and fallback)
        if abstained:
            curve=[dict(t=r['end'],equity=capital) for r in rows[cursor:cursor+test_bars]]
            test=dict(start_ms=rows[cursor]['t'],end_ms=rows[cursor+test_bars-1]['end'],metrics=evaluate_metrics(curve,[],capital),equity=curve,trades=[])
        else:test=replay(rows,interval,chosen,start=cursor,end=cursor+test_bars)
        folds.append(dict(train_start=rows[cursor-train_bars]['t'],train_end=rows[cursor-1]['end'],test_start=test['start_ms'],test_end=test['end_ms'],config=asdict(best[2]),train_metrics=best[3],test_metrics=test['metrics'],fallback=fallback,abstained=abstained,selected_strategy=None if abstained else chosen.strategy))
        capital=test['metrics']['final_equity'];combined.extend(test['equity']);all_trades.extend(test['trades']);cursor+=test_bars
    return dict(folds=folds,metrics=evaluate_metrics(combined,all_trades,configs[0].initial_cash) if folds else None,
                equity=combined,unseen_bars=len(rows)-cursor if folds else len(rows)-start,
                caveat='Non-overlapping out-of-sample folds; forced flat at each boundary; small grid is illustrative, not validated strategy selection.')
