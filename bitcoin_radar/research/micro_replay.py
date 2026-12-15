"""Offline chronological replay of locally captured spot market events."""
import argparse,json,math,sqlite3,time
from contextlib import closing
from pathlib import Path
from bitcoin_radar.data.orderbook import OrderBook,ResyncRequired
from bitcoin_radar.data.tradeflow import TradeFlow,FlowGap
from bitcoin_radar.analysis.microstructure import MicroTape
from bitcoin_radar.data.micro_refill import RefillTracker
from collections import Counter
from bitcoin_radar.storage.micro_archive import FORMATS,KINDS,MAX_PAYLOAD,decode_payload

def replay(path,speed=0,on_event=None,sleep=time.sleep,clock=time.monotonic,patterns=False,study=None,maker=None):
    if not math.isfinite(speed) or speed<0:raise ValueError("speed must be finite and nonnegative")
    path=Path(path).resolve(strict=True)
    wall=[0.];mono=[0.]
    book=OrderBook(clock=lambda:mono[0]);flow=TradeFlow(clock=lambda:wall[0])
    patterns=patterns or study is not None
    tape=MicroTape(wall=lambda:wall[0],mono=lambda:mono[0]) if patterns else None
    refill=RefillTracker(clock=lambda:mono[0]) if patterns else None
    pattern_counts=Counter();sample_counts=Counter();refill_counts=Counter();last_sample=None
    pending=[];in_session=False;loaded=False;book_failed=False
    counts=dict(records=0,sessions=0,ended_sessions=0,snapshots=0,depth_updates=0,
                accepted_trades=0,trade_gaps=0,book_gaps=0)
    previous_ns=None;first_ns=None;previous_wall=None;first_wall=None;last_wall=None;wall_backsteps=0;arrival_gaps=0;largest_gap=0;started=clock();last_mid=None
    def reset_maker(reason):
        if maker is not None:maker.reset(reason)
    def apply_depth(e,bootstrap=False):
        nonlocal book_failed,last_mid
        if book_failed:return
        try:
            if book.apply(e):
                counts["depth_updates"]+=1
                last_mid=float((book.best_bid+book.best_ask)/2)
                if refill and not bootstrap:refill.observe(book,now=mono[0])
                if study is not None and not bootstrap:study.depth(previous_ns,book)
                if maker is not None and not bootstrap:maker.depth(previous_ns,previous_wall,book)
        except ResyncRequired:
            book_failed=True;counts["book_gaps"]+=1;last_mid=None
            if tape:tape.reset('book_gap')
            if refill:refill.reset()
            if study is not None:study.reset('book_gap')
            reset_maker('book_gap')
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=5)) as db:
        db.execute("PRAGMA query_only=ON");db.execute("BEGIN")
        meta=dict(db.execute("SELECT key,value FROM meta"))
        if meta.get("format") not in FORMATS or meta.get("state") not in ("recording","closed","failed"):
            raise ValueError("unsupported archive")
        if (study is not None or maker is not None) and meta["state"]!="closed":raise ValueError("study requires closed capture")
        for seq,wall_ms,ns,kind,raw in db.execute("SELECT seq,wall_ms,mono_ns,kind,payload FROM events ORDER BY seq"):
            if seq!=counts["records"]+1 or kind not in KINDS or len(raw)>MAX_PAYLOAD or (previous_ns is not None and ns<previous_ns):
                raise ValueError("invalid archive sequence")
            payload=decode_payload(raw)
            if first_ns is None:first_ns=ns;first_wall=wall_ms
            backstep=previous_wall is not None and wall_ms<previous_wall
            if backstep:wall_backsteps+=1
            if previous_ns is not None:
                gap=ns-previous_ns;largest_gap=max(largest_gap,gap)
                if gap>1_000_000_000:arrival_gaps+=1
            previous_wall=wall_ms;last_wall=wall_ms
            if speed:
                delay=(ns-first_ns)/1e9/speed-(clock()-started)
                if delay>0:sleep(delay)
            previous_ns=ns;wall[0]=wall_ms/1000;mono[0]=ns/1e9;counts["records"]+=1
            if backstep:
                if tape:tape.reset("wall_backstep");last_sample=None
                if refill:refill.reset()
                if study is not None:study.reset("wall_backstep")
                reset_maker("wall_backstep")
            if kind=="session_begin":
                if in_session:raise ValueError("nested session")
                in_session=True;loaded=False;book_failed=False;pending=[]
                book.reset();flow.reset();last_mid=None;counts["sessions"]+=1
                if tape:tape.reset("session_begin");last_sample=None
                if refill:refill.reset()
                if study is not None:study.reset("session_begin")
                reset_maker("session_begin")
            elif not in_session:
                raise ValueError("event outside session")
            elif kind=="session_end":
                in_session=False;book.reset();flow.reset();pending=[];last_mid=None
                counts["ended_sessions"]+=1
                if tape:tape.reset("session_end")
                if refill:refill.reset()
                if study is not None:study.reset("session_end")
                reset_maker("session_end")
            elif kind=="snapshot":
                if loaded:raise ValueError("duplicate snapshot")
                loaded=True;counts["snapshots"]+=1
                try:
                    book.load_snapshot(payload)
                    for e in pending:apply_depth(e,bootstrap=True)
                except ResyncRequired:
                    book_failed=True;counts["book_gaps"]+=1
                    if tape:tape.reset("book_gap")
                    if refill:refill.reset()
                    if study is not None:study.reset("book_gap")
                    reset_maker("book_gap")
                pending=[]
            elif payload.get("e")=="depthUpdate":
                if loaded:apply_depth(payload)
                elif not book_failed:
                    pending.append(payload)
                    if len(pending)>2000:
                        book_failed=True;pending=[];counts["book_gaps"]+=1
                        if tape:tape.reset("book_gap")
                        if refill:refill.reset()
                        if study is not None:study.reset("book_gap")
                        reset_maker("book_gap")
            elif payload.get("e")=="aggTrade":
                try:
                    if flow.apply(payload,now=wall_ms/1000):
                        counts["accepted_trades"]+=1
                        if maker is not None:maker.trade(ns,wall_ms,payload)
                        if tape:
                            tape.record(payload,received_mono=ns/1e9);refill.trade(payload,now=ns/1e9)
                            second=wall_ms//1000
                            if last_sample is None or second>last_sample:
                                last_sample=second
                                p=tape.patterns(now_ms=wall_ms,received_mono=ns/1e9)
                                sample_counts["samples"]+=1
                                for key in ("absorption_status","sweep_status"):
                                    sample_counts[key+"_"+p[key]]+=1
                                for c in p["candidates"]:pattern_counts[c["kind"]]+=1
                                f=refill.report(now=ns/1e9);refill_counts[f["status"]]+=1
                                for c in f["candidates"]:refill_counts[c["side"]+"_candidate_samples"]+=1
                                if study is not None:study.sample(ns,p,f)
                except FlowGap:
                    counts["trade_gaps"]+=1
                    if tape:tape.reset("trade_gap");last_sample=None
                    if refill:refill.reset()
                    if study is not None:study.reset("trade_gap")
                    reset_maker("trade_gap")
            else:raise ValueError("unknown event")
            if on_event:on_event(dict(seq=seq,wall_ms=wall_ms,elapsed_ms=(ns-first_ns)/1e6,kind=kind,
                                      mid=last_mid,book_synchronized=book.synchronized and not book_failed,
                                      accepted_trades=counts["accepted_trades"],trade_gaps=counts["trade_gaps"],book_gaps=counts["book_gaps"]))
    result=dict(**counts,capture_state=meta["state"],clean_end=meta["state"]=="closed" and not in_session,
                duration_seconds=(previous_ns-first_ns)/1e9 if first_ns is not None else 0,
                scope="Local arrival-order replay; missing periods are not filled. No orders, backtest returns or full exchange history.")
    result["capture_quality"]=dict(first_wall_ms=first_wall,last_wall_ms=last_wall,wall_backsteps=wall_backsteps,
        arrival_gaps_over_1s=arrival_gaps,largest_arrival_gap_ms=largest_gap/1e6,
        scope="All recorded events, including reconnect and shutdown boundaries; gaps do not estimate lost events.")
    if patterns:result["patterns"]=dict(version="micro-patterns-v1",samples=dict(sample_counts),candidate_samples=dict(pattern_counts),scope="First accepted trade arrival per second; overlapping samples are not independent events or performance.")
    if patterns:result["refill"]=dict(version="best-level-refill-v1",samples=dict(refill_counts),scope="Overlapping descriptive observations; not proven iceberg orders or outcomes.")
    if study is not None:
        if not result["clean_end"]:raise ValueError("study requires complete session boundaries")
        if wall_backsteps:raise ValueError("study requires nondecreasing wall clock")
        study.reset("archive_end")
        result["study"]=study.report()
    if maker is not None:
        if not result["clean_end"]:raise ValueError("maker requires complete session boundaries")
        if wall_backsteps:raise ValueError("maker requires nondecreasing wall clock")
        maker.reset("archive_end");result["maker"]=maker.report()
    return result

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("archive",type=Path);p.add_argument("--speed",type=float,default=0,help="0=as fast as possible, 1=real time, 10=10x")
    p.add_argument("--trace",action="store_true",help="print each replayed event state as JSON")
    p.add_argument("--patterns",action="store_true",help="count overlapping descriptive pattern samples")
    args=p.parse_args()
    print(json.dumps(replay(args.archive,args.speed,(lambda r:print(json.dumps(r))) if args.trace else None,patterns=args.patterns),indent=2))

if __name__=="__main__":main()
