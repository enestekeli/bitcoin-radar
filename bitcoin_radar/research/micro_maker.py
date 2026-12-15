"""Offline passive-buy queue scenarios. Public L2/trades cannot prove actual fills."""
import argparse,json,math
from collections import Counter
from decimal import Decimal
from pathlib import Path
from bitcoin_radar.execution.depth import walk

NS=1_000_000_000
SLOT=20*NS
LATENCY=250_000_000
TTL=5*NS
HORIZON=5*NS
WAIT=NS
TRADE_FRESH=2*NS
QTY=Decimal(".01")
QUEUE=(1,2)
FEE=.001
EXIT_SLIP=.0005

class MakerStudy:
    def __init__(self):
        self.last_slot=None;self.last_depth=None;self.last_trade=None
        self.pending={};self.counts={k:Counter() for k in QUEUE}
        self.sums={k:Counter() for k in QUEUE};self.quality=Counter()

    def _censor(self,k,reason):
        p=self.pending.pop(k);g=self.counts[k]
        phase="postfill" if p["state"]=="filled" else "prefill"
        g["censored_"+phase]+=1;g["censored_"+reason]+=1

    def reset(self,reason):
        for k in list(self.pending):self._censor(k,reason)
        self.last_depth=self.last_trade=None
        # Do not open another episode in the same monotonic slot after reset.
        self.quality["reset_"+reason]+=1

    def _advance(self,ns):
        if self.last_depth is not None and not 0<=ns-self.last_depth<=WAIT:
            self.reset("depth_gap")
        if self.last_trade is not None and not 0<=ns-self.last_trade<=TRADE_FRESH:
            self.reset("trade_stale")
        for k,p in list(self.pending.items()):
            if p["state"]=="waiting" and ns>p["target"]+WAIT:self._censor(k,"activation_timeout")
            elif p["state"]=="active" and ns>=p["deadline"]:
                self.pending.pop(k);self.counts[k]["expired_unfilled"]+=1
            elif p["state"]=="filled" and ns>p["target"]+WAIT:self._censor(k,"exit_timeout")

    def trade(self,ns,wall,event):
        self._advance(ns)
        # Exclude delayed/future exchange timestamps from fill evidence.
        t=event.get("T")
        if type(t) is not int or not 0<=wall-t<=2000:
            self.reset("trade_timestamp");return
        self.last_trade=ns
        for k,p in list(self.pending.items()):
            if p["state"]!="active" or t<=p["activation_wall"]:continue
            price=Decimal(event["p"])
            if event["m"] is not True:continue
            if price<p["price"]:
                # A trade through the limit without proven queue exhaustion is
                # ambiguous under independent depth/trade arrival ordering.
                self._censor(k,"trade_through");continue
            if price!=p["price"]:continue
            p["remaining"]-=Decimal(event["q"])
            if p["remaining"]<=0:
                p.update(state="filled",fill_ns=ns,target=ns+HORIZON)
                self.counts[k]["modeled_filled"]+=1

    def depth(self,ns,wall,book):
        self._advance(ns)
        if not book.synchronized or not book.bids or not book.asks:
            self.reset("invalid_book");return
        bid,ask=book.best_bid,book.best_ask
        if book.bid_boundary is None or book.ask_boundary is None or bid<book.bid_boundary or ask>book.ask_boundary or bid>=ask:
            self.reset("uncovered_book");return
        self.last_depth=ns
        for k,p in list(self.pending.items()):
            if p["state"]=="waiting" and ns>=p["target"]:
                if self.last_trade is None or ns-self.last_trade>TRADE_FRESH:
                    self._censor(k,"activation_trade_stale");continue
                p.update(state="active",price=bid,remaining=book.bids[bid]*k+QTY,
                    activation_wall=wall,activation_ns=ns,deadline=ns+TTL,mid=float((bid+ask)/2))
                taker=walk(book,"buy",QTY)
                p["taker_entry"]=taker["vwap"] if taker else None
                self.counts[k]["activated"]+=1
            elif p["state"]=="active":
                # No cancellation credit. A vanished level or crossing is
                # unidentifiable, not proof of a fill or a clean cancellation.
                if p["price"] not in book.bids or ask<=p["price"]:
                    self._censor(k,"level_ambiguous")
            elif p["state"]=="filled" and ns>=p["target"]:
                exit_quote=walk(book,"sell",QTY)
                if exit_quote is None:
                    self._censor(k,"exit_depth");continue
                e=float(p["price"]);x=exit_quote["vwap"]*(1-EXIT_SLIP);mid=float((bid+ask)/2)
                net=(x*(1-FEE)/(e*(1+FEE))-1)*10000
                g=self.counts[k];s=self.sums[k];g["resolved"]+=1;g["positive_net"]+=int(net>0)
                s["net_bps"]+=net;s["mid_move_bps"]+=(mid/p["mid"]-1)*10000
                s["fill_delay_ms"]+=(p["fill_ns"]-p["activation_ns"])/1e6
                if p["taker_entry"] is not None:
                    te=p["taker_entry"]*(1+EXIT_SLIP)
                    taker_net=(x*(1-FEE)/(te*(1+FEE))-1)*10000
                    g["paired_taker"]+=1;s["paired_maker_net_bps"]+=net;s["paired_taker_net_bps"]+=taker_net
                self.pending.pop(k)
        slot=ns//SLOT
        if slot==self.last_slot or self.pending or self.last_trade is None or not 0<=ns-self.last_trade<=TRADE_FRESH:return
        self.last_slot=slot
        for k in QUEUE:
            self.pending[k]=dict(state="waiting",target=ns+LATENCY)
            self.counts[k]["scheduled"]+=1

    def report(self):
        rows=[]
        for k in QUEUE:
            g=self.counts[k];s=self.sums[k];n=g["resolved"];paired=g["paired_taker"]
            rows.append(dict(queue_multiplier=k,scheduled=g["scheduled"],activated=g["activated"],
                modeled_filled=g["modeled_filled"],resolved=n,expired_unfilled=g["expired_unfilled"],
                censored_prefill=g["censored_prefill"],censored_postfill=g["censored_postfill"],
                pending=int(k in self.pending),censor_reasons={key:v for key,v in sorted(g.items()) if key.startswith("censored_") and key not in ("censored_prefill","censored_postfill")},
                fill_fraction_of_activated=g["modeled_filled"]/g["activated"] if g["activated"] else None,
                positive_net_fraction=g["positive_net"]/n if n else None,
                means={key:s[key]/n if n else None for key in ("net_bps","mid_move_bps","fill_delay_ms")},
                paired_taker=dict(count=paired,maker_net_bps=s["paired_maker_net_bps"]/paired if paired else None,
                    taker_net_bps=s["paired_taker_net_bps"]/paired if paired else None)))
        return dict(version="maker-queue-scenarios-v1",qty_btc=float(QTY),slot_seconds=20,activation_latency_ms=250,
            order_ttl_seconds=5,exit_horizon_seconds=5,fee_bps_per_leg=10,taker_slippage_bps_per_leg=5,
            groups=rows,quality=dict(self.quality),
            scope="Independent hypothetical passive buys at activation best bid. Queue multipliers are assumptions, not bounds or probabilities. Only timely exact-price aggressive sells count; no cancellation credit, ambiguous levels/gaps censored, full modeled fills only. Conditional taker comparison buys at activation, exits at same observed quote after modeled maker fill, hence different holding durations and selection bias. No actual fills, queue identity, market response, portfolio PnL or promotion.")

def main():
    from bitcoin_radar.research.micro_replay import replay
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("archive",type=Path);p.add_argument("--output",type=Path,required=True)
    a=p.parse_args()
    if a.output.suffix.lower()!=".json" or a.output.exists():p.error("output must be a new .json file")
    result=replay(a.archive,maker=MakerStudy())
    with a.output.open("x",encoding="utf-8") as f:json.dump(result,f,indent=2,allow_nan=False);f.write("\n")

if __name__=="__main__":main()
