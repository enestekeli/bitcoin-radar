"""Conservative experimental limits for isolated spot simulation, not real execution."""
from dataclasses import dataclass,asdict
from math import isfinite
from datetime import datetime,timezone

@dataclass(frozen=True)
class Limits:
    risk_fraction:float=.005
    max_allocation:float=.10
    max_drawdown:float=.05
    daily_loss:float=.02
    max_entries_per_day:int=6
    cooldown_seconds:int=300
    max_entry_drift_bps:float=20.
    atr_stop:float=2.
    reward_multiple:float=2.
    trailing:bool=False
    min_target_cost_multiple:float=4.
    def __post_init__(self):
        if not isfinite(self.min_target_cost_multiple) or not 0<=self.min_target_cost_multiple<=20:raise ValueError('invalid cost filter')
        if type(self.trailing) is not bool:raise ValueError('invalid trailing flag')
        nums=(self.risk_fraction,self.max_allocation,self.max_drawdown,self.daily_loss,self.max_entry_drift_bps,self.atr_stop,self.reward_multiple)
        if not all(isfinite(x) for x in nums) or not (0<self.risk_fraction<=.02 and 0<self.max_allocation<=.25 and 0<self.max_drawdown<=.2 and 0<self.daily_loss<=.1 and 0<self.max_entry_drift_bps<=100 and 0<self.atr_stop<=10 and 0<self.reward_multiple<=10):raise ValueError('invalid simulation limits')
        if type(self.max_entries_per_day) is not int or not 1<=self.max_entries_per_day<=30 or type(self.cooldown_seconds) is not int or not 0<=self.cooldown_seconds<=86400:raise ValueError('invalid count limits')
    def public(self):return asdict(self)
def utc_start(now):
    d=datetime.fromtimestamp(now,timezone.utc)
    return d.replace(hour=0,minute=0,second=0,microsecond=0).timestamp()
def gate(equity,peak,day_pnl,day_entries,last_exit,now,limits):
    reasons=[]
    if equity is None or not isfinite(equity) or equity<=0:return ['fresh marked equity unavailable']
    if equity<=9500 or equity<=peak*(1-limits.max_drawdown):reasons.append('virtual equity drawdown guard')
    if day_pnl<=-10000*limits.daily_loss:reasons.append('UTC daily realized loss guard')
    if day_entries>=limits.max_entries_per_day:reasons.append('UTC daily entry limit')
    if last_exit is not None and now-last_exit<limits.cooldown_seconds:reasons.append('post-exit cooldown')
    return reasons
