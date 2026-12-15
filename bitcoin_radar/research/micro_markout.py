"""Offline fixed-rule microstructure markout research; no live execution or strategy promotion."""
import argparse,json,math
from statistics import median
from collections import Counter,defaultdict
from dataclasses import dataclass
from pathlib import Path
from bitcoin_radar.data.orderbook import best_prices
from bitcoin_radar.analysis.micro_regime import Regime,REGIMES,VERSION as REGIME_VERSION

VERSION="micro-markout-v1"
HORIZONS=(1,5,15)
QTY=.01
NS=1_000_000_000
WAIT_NS=NS
COOLDOWN_NS=20*NS
BLOCK_NS=300*NS
CONTROL_VERSION='micro-controls-v1'
DIRECTIONS={"sell_absorption":1,"buy_absorption":-1,"down_sweep_reclaim":1,
            "up_sweep_reclaim":-1,"bid_refill":1,"ask_refill":-1}

@dataclass(frozen=True)
class Cost:
    name:str
    latency_ms:int
    fee_bps:float
    slippage_bps:float

COSTS=(Cost("reference",100,5,1),Cost("moderate",250,10,2),Cost("severe",500,10,5))

def economics(entry,exit,side,cost):
    """Fixed BTC size, bid/ask paid both ways; costs are assumptions per leg."""
    em=(entry[0]+entry[1])/2;xm=(exit[0]+exit[1])/2
    base=em
    e=entry[1] if side==1 else entry[0]
    x=exit[0] if side==1 else exit[1]
    gross=side*(xm-em)/base*10000
    touch=side*(x-e)/base*10000
    slip=cost.slippage_bps/10000
    ep=e*(1+side*slip);xp=x*(1-side*slip)
    after_slip=side*(xp-ep)/base*10000
    fee=(ep+xp)/base*cost.fee_bps
    return dict(gross_bps=gross,spread_cost_bps=gross-touch,
                slippage_cost_bps=touch-after_slip,fee_cost_bps=fee,net_bps=after_slip-fee)

class MarkoutStudy:
    horizons=HORIZONS
    block_ns=BLOCK_NS
    cooldown_ns=COOLDOWN_NS

    def _enqueue(self,p):self.pending.append(p)
    def _due(self,ns):return self.pending
    def _finish_pending(self,keep):self.pending=keep

    def __init__(self,controls=False,regimes=False,depth_qty=None):
        if depth_qty is not None and (type(depth_qty) not in (float,int) or not math.isfinite(depth_qty) or not 0<depth_qty<=10):raise ValueError('depth quantity')
        self.depth_qty=depth_qty
        self.pending=[];self.last_quote=None;self.last_ns=None
        self.active=set();self.last_candidate={}
        self.samples=Counter();self.groups=defaultdict(Counter);self.sums=defaultdict(Counter)
        self.controls=controls;self.control_slots={};self.blocks=defaultdict(lambda:defaultdict(Counter));self.quality=Counter()
        self.regime=Regime() if regimes else None

    @staticmethod
    def key(p):return (("control:" if p.get("control") else "")+p["kind"],p["cost"].name,p["horizon"])

    def keys(self,p):
        key=self.key(p)
        return (key,(p["regime"]+":"+key[0],*key[1:])) if self.regime is not None else (key,)

    def increment(self,p,field,amount=1):
        for key in self.keys(p):self.groups[key][field]+=amount

    def reset(self,reason):
        self.quality["reset_"+reason]+=1
        if self.regime is not None:self.regime.reset()
        for p in self.pending:self.increment(p,"missing_"+reason)
        self.pending=[];self.last_quote=None;self.last_ns=None
        self.active.clear();self.last_candidate.clear()

    def depth(self,ns,book):
        # Only called for newly accepted non-bootstrap depth events.
        if self.last_ns is not None and not 0<=ns-self.last_ns<=WAIT_NS:
            self.reset("depth_gap")
        if not book.synchronized or not book.bids or not book.asks:
            self.reset("invalid_book");return
        bid,ask=best_prices(book)
        if book.bid_boundary is None or book.ask_boundary is None or bid<book.bid_boundary or ask>book.ask_boundary:
            self.reset("uncovered_book");return
        q=(float(bid),float(ask),float(book.bids[bid]),float(book.asks[ask]))
        if not all(math.isfinite(v) and v>0 for v in q) or q[0]>=q[1]:
            self.reset("invalid_book");return
        self.last_ns=ns;self.last_quote=q
        if self.regime is not None:self.regime.observe(ns,(q[0]+q[1])/2)
        self.quality["usable_depth_updates"]+=1
        keep=[];walks={}
        for p in self._due(ns):
            target=p["target"]
            if ns<target:keep.append(p);continue
            if ns-target>WAIT_NS:
                self.increment(p,"missing_quote_timeout");continue
            side=p["side"]
            entering=p["entry"] is None
            fill=q
            buy=(side==1)==entering
            if self.depth_qty is not None:
                from bitcoin_radar.execution.depth import walk
                direction="buy" if buy else "sell"
                if direction not in walks:walks[direction]=walk(book,direction,self.depth_qty)
                if walks[direction] is None:
                    self.increment(p,"missing_displayed_depth");continue
                fill=(*q,walks[direction]["vwap"])
            elif (q[3] if buy else q[2])<QTY:
                self.increment(p,"missing_top_size");continue
            if entering:
                p["entry"]=fill;p["entry_ns"]=ns;p["target"]=ns+p["horizon"]*NS
                self.increment(p,"entries");keep.append(p)
            else:
                if self.depth_qty is not None:
                    from bitcoin_radar.execution.depth import economics as depth_economics
                    econ=depth_economics(p["entry"],fill,side,p["cost"])
                else:econ=economics(p["entry"],fill,side,p["cost"])
                self.increment(p,"resolved");self.increment(p,"positive_net",int(econ["net_bps"]>0))
                for key in self.keys(p):
                    sums=self.sums[key]
                    sums.update(econ)
                    sums["entry_delay_ms"]+=(p["entry_ns"]-p["signal_ns"])/1e6
                    sums["exit_lateness_ms"]+=(ns-target)/1e6
                    if self.controls:
                        b=self.blocks[key][p["signal_ns"]//self.block_ns]
                        b["resolved"]+=1;b["gross_bps"]+=econ["gross_bps"];b["net_bps"]+=econ["net_bps"]
        self._finish_pending(keep)

    def _schedule(self,kind,ns,control=False):
        for cost in COSTS:
            for horizon in self.horizons:
                p=dict(kind=kind,side=DIRECTIONS[kind],cost=cost,horizon=horizon,
                       signal_ns=ns,target=ns+cost.latency_ms*1_000_000,entry=None,control=control,
                       regime=self.regime.classify(ns) if self.regime is not None else None)
                self.increment(p,"candidates")
                if self.last_ns is None or not 0<=ns-self.last_ns<=WAIT_NS:
                    self.increment(p,"missing_signal_quote")
                else:self._enqueue(p)

    def sample(self,ns,patterns,refill):
        self.samples["samples"]+=1
        if self.regime is not None:self.samples["regime_"+self.regime.classify(ns)]+=1
        valid=set()
        if patterns.get("absorption_status")=="evaluated":
            valid.update(("sell_absorption","buy_absorption"))
        if patterns.get("sweep_status")=="evaluated":
            valid.update(("down_sweep_reclaim","up_sweep_reclaim"))
        if refill.get("status")=="evaluated":valid.update(("bid_refill","ask_refill"))
        present={c["kind"] for c in patterns.get("candidates",[]) if c["kind"] in valid}
        present.update(c["side"]+"_refill" for c in refill.get("candidates",[]) if c["side"]+"_refill" in valid)
        # Unknown observations do not create a new rising edge.
        rising=present-self.active
        self.active=(self.active-valid)|present
        for kind in sorted(valid):self.samples[kind+"_eligible_samples"]+=1
        if self.controls:
            for kind in sorted(valid-present):
                slot=ns//self.cooldown_ns
                if self.control_slots.get(kind)==slot:continue
                self.control_slots[kind]=slot
                self.samples[kind+"_control_episodes"]+=1
                self._schedule(kind,ns,control=True)
        for kind in sorted(rising):
            if ns-self.last_candidate.get(kind,-self.cooldown_ns)<self.cooldown_ns:
                self.samples[kind+"_cooldown_suppressed"]+=1;continue
            self.last_candidate[kind]=ns;self.samples[kind+"_episodes"]+=1
            self._schedule(kind,ns)

    def _group_report(self,control=False,prefix=""):
        groups=[]
        for kind in DIRECTIONS:
            for cost in COSTS:
                for horizon in self.horizons:
                    key=(prefix+("control:" if control else "")+kind,cost.name,horizon);g=self.groups[key];n=g["resolved"];s=self.sums[key]
                    missing={k:v for k,v in sorted(g.items()) if k.startswith("missing_")}
                    fields=("gross_bps","spread_cost_bps","slippage_cost_bps","fee_cost_bps","net_bps","entry_delay_ms","exit_lateness_ms")
                    if self.depth_qty is not None:fields+=("depth_impact_bps",)
                    groups.append(dict(kind=kind,direction="up" if DIRECTIONS[kind]==1 else "down",scenario=cost.name,
                        horizon_seconds=horizon,candidates=g["candidates"],entries=g["entries"],resolved=n,
                        missing=missing,pending=sum(key in self.keys(p) for p in self.pending),
                        resolution_fraction=n/g["candidates"] if g["candidates"] else None,
                        positive_net_fraction=g["positive_net"]/n if n else None,
                        means={k:s[k]/n if n else None for k in fields}))
        return groups

    def _comparisons(self,prefix=""):
        rows=[]
        for kind in DIRECTIONS:
            for cost in COSTS:
                for horizon in self.horizons:
                    key=(prefix+kind,cost.name,horizon);other=(prefix+"control:"+kind,cost.name,horizon)
                    a,b=self.blocks[key],self.blocks[other]
                    matched=sorted(a.keys() & b.keys())
                    def deltas(field):return [a[k][field]/a[k]["resolved"]-b[k][field]/b[k]["resolved"] for k in matched]
                    net=deltas("net_bps");gross=deltas("gross_bps")
                    rows.append(dict(kind=kind,scenario=cost.name,horizon_seconds=horizon,
                        matched_blocks=len(matched),candidate_resolved_in_blocks=sum(a[k]["resolved"] for k in matched),
                        control_resolved_in_blocks=sum(b[k]["resolved"] for k in matched),
                        mean_net_difference_bps=sum(net)/len(net) if net else None,
                        median_net_difference_bps=median(net) if net else None,
                        mean_gross_difference_bps=sum(gross)/len(gross) if gross else None,
                        positive_difference_blocks=sum(x>0 for x in net),
                        block_net_differences=[dict(block=k,net_bps=value) for k,value in zip(matched,net)]))
        return rows

    def report(self):
        groups=self._group_report()
        result=dict(version=VERSION,qty_btc=QTY,horizons_seconds=list(self.horizons),
            costs=[vars(c) for c in COSTS],samples=dict(self.samples),groups=groups,
            scope="Conditional descriptive markouts of observed episodes, not a portfolio backtest. Down direction is a hypothetical symmetric exposure, not executable spot short. Assumed fills at observed top, no queue or market impact. No statistical inference or promotion.",quality=dict(self.quality))
        if self.depth_qty is not None:
            result.update(version="micro-markout-depth-v1",qty_btc=self.depth_qty,
                scope="Conditional displayed-depth VWAP markouts at first eligible observed quote after fixed latency; residual slippage and fees assumed separately. No queue, hidden liquidity, market response, actual execution, or spot short. No promotion.")
        if self.controls:
            result["control"]=dict(version=CONTROL_VERSION,slot_seconds=self.cooldown_ns//NS,block_seconds=self.block_ns//NS,
                groups=self._group_report(control=True),comparisons=self._comparisons(),
                scope="First evaluated absence per type per fixed local 20s slot. Same direction, entry, exit and cost rules. Equal-weight mean differences across local 5-minute blocks with both resolved cohorts; descriptive only, not independent or causal estimates. Other events may be present.")
        if self.regime is not None:
            result["regimes"]=dict(version=REGIME_VERSION,groups={label:dict(groups=self._group_report(prefix=label+":"),
                control=dict(groups=self._group_report(control=True,prefix=label+":"),comparisons=self._comparisons(prefix=label+":")) if self.controls else None)
                for label in REGIMES},scope="Regime fixed at signal time from last 60 completed local seconds of depth midpoints; unknown is retained. High volatility uses observed midpoint range, not realized variance.")
        return result

def main():
    from bitcoin_radar.research.micro_replay import replay
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("archive",type=Path);p.add_argument("--output",type=Path)
    p.add_argument("--controls",action="store_true",help="compare with fixed-schedule evaluated absence samples")
    p.add_argument("--regimes",action="store_true",help="stratify by trailing depth midpoint regime")
    p.add_argument("--depth-qty",type=float,help="opt-in displayed-depth VWAP model, BTC quantity up to 10")
    args=p.parse_args()
    if args.output and (args.output.suffix.lower()!=".json" or args.output.exists()):
        p.error("output must be a new .json file")
    result=replay(args.archive,study=MarkoutStudy(controls=args.controls,regimes=args.regimes,depth_qty=args.depth_qty))
    report=json.dumps(result,indent=2,allow_nan=False)
    if args.output:
        with args.output.open("x",encoding="utf-8") as f:f.write(report+"\n")
    else:print(report)

if __name__=="__main__":main()
