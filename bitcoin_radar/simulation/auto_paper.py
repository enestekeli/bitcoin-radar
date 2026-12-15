from bitcoin_radar.infra.system_log import event as log_event
"""Opt-in, isolated virtual spot strategy research. No exchange order API."""
import threading,time,hashlib
from math import isfinite
from bitcoin_radar.orchestration.engine import INTERVALS
from bitcoin_radar.simulation.ledger import PaperLedger,FEE,SLIP
from bitcoin_radar.simulation.limits import Limits
from bitcoin_radar.strategy.policies import position_budget
from bitcoin_radar.execution.costs import geometry

def fresh_frame(f,now):
    interval=f.get('interval')
    close=f.get('last_close_ms')
    return interval in INTERVALS and type(close) is int and 0<now*1000-close<=INTERVALS[interval]*1500
def fresh_analysis(m,now):
    a=m.get('analysis') or {}
    return bool(a and 0<=now-a.get('as_of_ms',0)/1000<=5)
def market_entry_gate(m):
    a=m.get('analysis') or {};f=m.get('selected') or {};risk=a.get('risk',{})
    if a.get('assessment')!='reviewable' or a.get('technical_bias')!='bullish' or risk.get('level')!='low' or a.get('blockers') or a.get('missing'):
        return 'entry gates not met'
    signal=f.get('strategy_signals',{}).get('adaptive',{})
    if signal.get('entry') is not True or signal.get('strategy') not in ('trend','mean_reversion','breakout'):
        return 'adaptive policy abstained'
    return None

def quote_entry_gate(f,bid,ask,limits):
    price=float(ask)*(1+float(SLIP));reference=f.get('price');atr=f.get('atr')
    if not isinstance(reference,(int,float)) or not isinstance(atr,(int,float)) or not all(isfinite(x) and x>0 for x in (reference,atr)):
        return dict(reason='invalid reference/ATR')
    if abs(price/reference-1)*10000>limits.max_entry_drift_bps:return dict(reason='entry quote drift')
    distance=atr*limits.atr_stop
    if not 0<distance<float(ask):return dict(reason='invalid stop geometry')
    costs=geometry(float(ask),float(bid),distance,limits.reward_multiple,float(FEE)*10000,float(SLIP)*10000,limits.min_target_cost_multiple)
    if limits.min_target_cost_multiple>0 and not costs['eligible']:return dict(reason='target cost filter',costs=costs)
    return dict(reason=None,costs=costs,price=price,distance=distance)

class AutoPaper:
    def __init__(self,path,market_fetch,live_fetch,enabled=False,clock=time.time,interval=60,limits=Limits(),opportunities=None):
        self.ledger=PaperLedger(path,clock=clock);self.limits=limits;self.opportunities=opportunities
        self.market_fetch=market_fetch;self.live_fetch=live_fetch;self.enabled=enabled
        self.clock=clock;self.interval=interval;self.stop_event=threading.Event();self.thread=None;self.monitor=None
        self.lock=threading.Lock();self.action_lock=threading.Lock();self.last=dict(state='idle' if enabled else 'disabled')
        self.monitor_status=dict(state='idle' if enabled else 'disabled')
    def _exit(self,account,live,m=None):
        plan=account['position_plan']
        if account['equity'] is None:return dict(state='skip',reason='fresh mark unavailable')
        if not account['qty']:return dict(state='flat')
        try:_,bid,_,_,_=self.ledger.top(live)
        except ValueError:return dict(state='skip',reason='fresh quote unavailable')
        reason=None;now=self.clock()
        if plan:
            if float(bid)<=plan['stop']:reason='sampled trailing stop' if plan.get('trailing_active') else 'sampled ATR stop'
            elif float(bid)>=plan['target']:reason='sampled ATR target'
            elif m and fresh_analysis(m,now):
                frames=[m.get('selected') or {}]+m.get('frames',[])
                f=next((f for f in frames if f.get('interval')==plan['interval'] and fresh_frame(f,now)),{})
                signal=f.get('strategy_signals',{}).get(plan['strategy'],{})
                if f.get('last_close_ms',0)>plan['signal_close_ms'] and signal.get('exit') is True:reason='entry policy exit'
        else:
            # Preserve pre-v0.14 holdings and their old exit thresholds; never invent metadata.
            pnl=account['unrealized_pnl'];basis=account['cost_basis']
            if basis>0 and pnl/basis<=-.02:reason='legacy simulated loss threshold'
            elif basis>0 and pnl/basis>=.04:reason='legacy simulated gain threshold'
            elif m and fresh_analysis(m,now) and m['analysis'].get('technical_bias')=='bearish' and m['analysis'].get('assessment')!='insufficient_data':reason='legacy technical direction changed'
        if not reason:
            if plan and plan.get('trailing_enabled') and not self.stop_event.is_set():
                updated=self.ledger.advance_trailing(plan['entry_id'],live)
                if updated and updated.get('trailing_active'):return dict(state='hold',reason='sampled trailing stop active',stop=updated['stop'])
            return dict(state='hold',reason='existing virtual position',legacy=plan is None)
        buy_id=plan['entry_id'] if plan else self.ledger.latest_buy_id()
        if not buy_id:return dict(state='skip',reason='unknown entry identity')
        if self.stop_event.is_set():return dict(state='skip',reason='stopping')
        id='auto_exit_'+hashlib.sha256(buy_id.encode()).hexdigest()[:40]
        fill=self.ledger.place('sell',0,id,live,exit_reason=reason)
        return dict(state='virtual_fill',side='sell',reason=reason,fill=fill)
    def evaluate(self,m):
        try:result=self._evaluate(m)
        except Exception as e:
            self.audit(m,dict(state='error',reason=type(e).__name__));raise
        self.audit(m,result);return result
    def audit(self,m,result):
        if self.opportunities:
            try:self.opportunities.record(m,result,self.limits,self.live_fetch())
            except Exception as e:log_event('opportunities','record_failed',type(e).__name__)
    def _evaluate(self,m):
        with self.action_lock:
            if self.stop_event.is_set():return dict(state='skip',reason='stopping')
            live=self.live_fetch();account=self.ledger.report(live)
            if account['qty']>0:return self._exit(account,live,m)
            a=m.get('analysis') or {};f=m.get('selected') or {};now=self.clock()
            if not fresh_analysis(m,now) or not fresh_frame(f,now):return dict(state='skip',reason='stale or missing analysis')
            if account['equity'] is None:return dict(state='skip',reason='fresh mark unavailable')
            reason=market_entry_gate(m)
            if reason:return dict(state='skip',reason=reason)
            signal=f.get('strategy_signals',{}).get('adaptive',{})
            strategy=signal.get('strategy')
            limits=self.ledger.limit_status(account['equity'],self.limits,update=True)
            if limits['reasons']:return dict(state='skip',reason='; '.join(limits['reasons']))
            _,bid,bq,ask,aq=self.ledger.top(live)
            check=quote_entry_gate(f,bid,ask,self.limits)
            if check['reason']:return dict(state='skip',**check)
            price,distance,costs=check['price'],check['distance'],check['costs']
            amount=position_budget(account['cash'],account['equity'],price,distance,float(FEE),float(SLIP),self.limits.max_allocation,self.limits.risk_fraction)
            # Round down to cents and cap by displayed best ask liquidity; no invented deeper fills.
            from math import floor
            amount=floor(min(amount,float(aq)*price*(1+float(FEE)),10000)*100)/100
            if amount<10:return dict(state='skip',reason='virtual budget/liquidity insufficient')
            interval=f['interval'];close=f['last_close_ms'];id='auto_buy_'+interval+'_'+str(close)
            if self.ledger.has_fill(id):return dict(state='skip',reason='candle already processed')
            plan=dict(strategy=strategy,interval=interval,signal_close_ms=close,regime=signal['regime'],costs=costs,stop=price-distance,target=price+distance*self.limits.reward_multiple,entry_price=price,modeled_risk=amount*(1-(price-distance)*(1-float(SLIP))*(1-float(FEE))/(price*(1+float(FEE)))))
            if self.limits.trailing:
                plan.update(trailing_enabled=True,trailing_active=False,initial_stop=plan['stop'],trailing_distance=distance,peak_bid=float(bid))
            if self.stop_event.is_set():return dict(state='skip',reason='stopping')
            fill=self.ledger.place('buy',amount,id,live,plan=plan,limits=self.limits)
            return dict(state='virtual_fill',side='buy',reason='adaptive virtual entry',strategy=strategy,costs=costs,fill=fill)
    def check_open(self):
        with self.action_lock:
            live=self.live_fetch();account=self.ledger.report(live)
            self.ledger.limit_status(account['equity'],self.limits,update=True)
            return self._exit(account,live)
    def run(self):
        while not self.stop_event.is_set():
            try:r=self.evaluate(self.market_fetch())
            except Exception as e:
                log_event('auto_paper','cycle_failed',type(e).__name__);r=dict(state='skip',reason=type(e).__name__)
            with self.lock:self.last=dict(r,checked_epoch=self.clock())
            if self.stop_event.wait(self.interval):break
    def monitor_run(self):
        while not self.stop_event.is_set():
            try:r=self.check_open()
            except Exception as e:
                log_event('auto_paper','cycle_failed',type(e).__name__);r=dict(state='skip',reason=type(e).__name__)
            with self.lock:self.monitor_status=dict(r,checked_epoch=self.clock())
            if self.stop_event.wait(2):break
    def start(self):
        if not self.enabled or self.thread and self.thread.is_alive():return
        self.stop_event.clear();self.thread=threading.Thread(target=self.run,daemon=True,name='auto-paper');self.monitor=threading.Thread(target=self.monitor_run,daemon=True,name='paper-monitor')
        self.thread.start();self.monitor.start()
    def stop(self):
        self.stop_event.set()
        for t in (self.thread,self.monitor):
            if t:t.join(timeout=2)
    def report(self):
        with self.lock:last=dict(self.last);monitor=dict(self.monitor_status)
        account=self.ledger.report(self.live_fetch())
        return dict(enabled=self.enabled,last=last,monitor=monitor,account=account,limits=self.limits.public(),
                    limit_status=self.ledger.limit_status(account['equity'],self.limits),
                    performance=self.ledger.strategy_performance(),
                    scope='Isolated virtual spot account; adaptive policy under strict low-risk bullish gates, including possible exclusion of ranging mean reversion. ATR stop/target set at entry, optional trailing stop activates after sampled +1R and never moves down, monitored every 2 seconds while enabled; stale quotes prevent fills. Modeled losses may be exceeded by gaps. No real orders or validated strategy.')
