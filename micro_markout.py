"""Offline fixed-rule microstructure markout research; no live execution or strategy promotion."""
import argparse,json,math
from collections import Counter,defaultdict
from dataclasses import dataclass
from pathlib import Path

VERSION="micro-markout-v1"
HORIZONS=(1,5,15)
QTY=.01
NS=1_000_000_000
WAIT_NS=NS
COOLDOWN_NS=20*NS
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
    def __init__(self):
        self.pending=[];self.last_quote=None;self.last_ns=None
        self.active=set();self.last_candidate={}
        self.samples=Counter();self.groups=defaultdict(Counter);self.sums=defaultdict(Counter)

    @staticmethod
    def key(p):return (p["kind"],p["cost"].name,p["horizon"])

    def reset(self,reason):
        for p in self.pending:
            self.groups[self.key(p)]["missing_"+reason]+=1
        self.pending=[];self.last_quote=None;self.last_ns=None
        self.active.clear();self.last_candidate.clear()

    def depth(self,ns,book):
        # Only called for newly accepted non-bootstrap depth events.
        if self.last_ns is not None and not 0<=ns-self.last_ns<=WAIT_NS:
            self.reset("depth_gap")
        if not book.synchronized or not book.bids or not book.asks:
            self.reset("invalid_book");return
        bid,ask=max(book.bids),min(book.asks)
        if book.bid_boundary is None or book.ask_boundary is None or bid<book.bid_boundary or ask>book.ask_boundary:
            self.reset("uncovered_book");return
        q=(float(bid),float(ask),float(book.bids[bid]),float(book.asks[ask]))
        if not all(math.isfinite(v) and v>0 for v in q) or q[0]>=q[1]:
            self.reset("invalid_book");return
        self.last_ns=ns;self.last_quote=q
        keep=[]
        for p in self.pending:
            g=self.groups[self.key(p)]
            target=p["target"]
            if ns<target:keep.append(p);continue
            if ns-target>WAIT_NS:
                g["missing_quote_timeout"]+=1;continue
            side=p["side"]
            entering=p["entry"] is None
            # Entry buy at ask / sell at bid; exit opposite. No depth walking or fabricated fill.
            size=q[3] if (side==1)==entering else q[2]
            if size<QTY:
                g["missing_top_size"]+=1;continue
            if entering:
                p["entry"]=q;p["entry_ns"]=ns;p["target"]=ns+p["horizon"]*NS
                g["entries"]+=1;keep.append(p)
            else:
                econ=economics(p["entry"],q,side,p["cost"])
                g["resolved"]+=1;g["positive_net"]+=int(econ["net_bps"]>0)
                sums=self.sums[self.key(p)]
                sums.update(econ)
                sums["entry_delay_ms"]+=(p["entry_ns"]-p["signal_ns"])/1e6
                sums["exit_lateness_ms"]+=(ns-target)/1e6
        self.pending=keep

    def sample(self,ns,patterns,refill):
        self.samples["samples"]+=1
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
        for kind in sorted(rising):
            if ns-self.last_candidate.get(kind,-COOLDOWN_NS)<COOLDOWN_NS:
                self.samples[kind+"_cooldown_suppressed"]+=1;continue
            self.last_candidate[kind]=ns;self.samples[kind+"_episodes"]+=1
            for cost in COSTS:
                for horizon in HORIZONS:
                    p=dict(kind=kind,side=DIRECTIONS[kind],cost=cost,horizon=horizon,
                           signal_ns=ns,target=ns+cost.latency_ms*1_000_000,entry=None)
                    g=self.groups[self.key(p)];g["candidates"]+=1
                    if self.last_ns is None or not 0<=ns-self.last_ns<=WAIT_NS:
                        g["missing_signal_quote"]+=1
                    else:self.pending.append(p)

    def report(self):
        groups=[]
        for kind in DIRECTIONS:
            for cost in COSTS:
                for horizon in HORIZONS:
                    key=(kind,cost.name,horizon);g=self.groups[key];n=g["resolved"];s=self.sums[key]
                    missing={k:v for k,v in sorted(g.items()) if k.startswith("missing_")}
                    fields=("gross_bps","spread_cost_bps","slippage_cost_bps","fee_cost_bps","net_bps","entry_delay_ms","exit_lateness_ms")
                    groups.append(dict(kind=kind,direction="up" if DIRECTIONS[kind]==1 else "down",scenario=cost.name,
                        horizon_seconds=horizon,candidates=g["candidates"],entries=g["entries"],resolved=n,
                        missing=missing,pending=sum(self.key(p)==key for p in self.pending),
                        positive_net_fraction=g["positive_net"]/n if n else None,
                        means={k:s[k]/n if n else None for k in fields}))
        return dict(version=VERSION,qty_btc=QTY,horizons_seconds=list(HORIZONS),
            costs=[vars(c) for c in COSTS],samples=dict(self.samples),groups=groups,
            scope="Conditional descriptive markouts of observed episodes, not a portfolio backtest. Down direction is a hypothetical symmetric exposure, not executable spot short. Assumed fills at observed top, no queue or market impact. No baseline, statistical inference or promotion.")

def main():
    from micro_replay import replay
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("archive",type=Path);p.add_argument("--output",type=Path)
    args=p.parse_args()
    if args.output and (args.output.suffix.lower()!=".json" or args.output.exists()):
        p.error("output must be a new .json file")
    result=replay(args.archive,study=MarkoutStudy())
    report=json.dumps(result,indent=2,allow_nan=False)
    if args.output:
        with args.output.open("x",encoding="utf-8") as f:f.write(report+"\n")
    else:print(report)

if __name__=="__main__":main()
