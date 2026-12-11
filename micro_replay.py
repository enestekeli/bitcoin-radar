"""Offline chronological replay of locally captured spot market events."""
import argparse,json,math,sqlite3,time
from contextlib import closing
from pathlib import Path
from orderbook import OrderBook,ResyncRequired
from tradeflow import TradeFlow,FlowGap
from micro_archive import FORMAT,KINDS,MAX_PAYLOAD

def replay(path,speed=0,on_event=None,sleep=time.sleep,clock=time.monotonic):
    if not math.isfinite(speed) or speed<0:raise ValueError("speed must be finite and nonnegative")
    path=Path(path).resolve(strict=True)
    wall=[0.];mono=[0.]
    book=OrderBook(clock=lambda:mono[0]);flow=TradeFlow(clock=lambda:wall[0])
    pending=[];in_session=False;loaded=False;book_failed=False
    counts=dict(records=0,sessions=0,ended_sessions=0,snapshots=0,depth_updates=0,
                accepted_trades=0,trade_gaps=0,book_gaps=0)
    previous_ns=None;first_ns=None;started=clock();last_mid=None
    def apply_depth(e):
        nonlocal book_failed,last_mid
        if book_failed:return
        try:
            if book.apply(e):
                counts["depth_updates"]+=1
                last_mid=float((max(book.bids)+min(book.asks))/2)
        except ResyncRequired:
            book_failed=True;counts["book_gaps"]+=1;last_mid=None
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=5)) as db:
        db.execute("PRAGMA query_only=ON");db.execute("BEGIN")
        meta=dict(db.execute("SELECT key,value FROM meta"))
        if meta.get("format")!=FORMAT or meta.get("state") not in ("recording","closed","failed"):
            raise ValueError("unsupported archive")
        for seq,wall_ms,ns,kind,raw in db.execute("SELECT seq,wall_ms,mono_ns,kind,payload FROM events ORDER BY seq"):
            if seq!=counts["records"]+1 or kind not in KINDS or len(raw)>MAX_PAYLOAD or (previous_ns is not None and ns<previous_ns):
                raise ValueError("invalid archive sequence")
            payload=json.loads(raw)
            if not isinstance(payload,dict):raise ValueError("invalid payload")
            if first_ns is None:first_ns=ns
            if speed:
                delay=(ns-first_ns)/1e9/speed-(clock()-started)
                if delay>0:sleep(delay)
            previous_ns=ns;wall[0]=wall_ms/1000;mono[0]=ns/1e9;counts["records"]+=1
            if kind=="session_begin":
                if in_session:raise ValueError("nested session")
                in_session=True;loaded=False;book_failed=False;pending=[]
                book.reset();flow.reset();last_mid=None;counts["sessions"]+=1
            elif not in_session:
                raise ValueError("event outside session")
            elif kind=="session_end":
                in_session=False;book.reset();flow.reset();pending=[];last_mid=None
                counts["ended_sessions"]+=1
            elif kind=="snapshot":
                if loaded:raise ValueError("duplicate snapshot")
                loaded=True;counts["snapshots"]+=1
                try:
                    book.load_snapshot(payload)
                    for e in pending:apply_depth(e)
                except ResyncRequired:
                    book_failed=True;counts["book_gaps"]+=1
                pending=[]
            elif payload.get("e")=="depthUpdate":
                if loaded:apply_depth(payload)
                elif not book_failed:
                    pending.append(payload)
                    if len(pending)>2000:
                        book_failed=True;pending=[];counts["book_gaps"]+=1
            elif payload.get("e")=="aggTrade":
                try:
                    if flow.apply(payload):counts["accepted_trades"]+=1
                except FlowGap:counts["trade_gaps"]+=1
            else:raise ValueError("unknown event")
            if on_event:on_event(dict(seq=seq,wall_ms=wall_ms,elapsed_ms=(ns-first_ns)/1e6,kind=kind,
                                      mid=last_mid,book_synchronized=book.synchronized and not book_failed,
                                      accepted_trades=counts["accepted_trades"],trade_gaps=counts["trade_gaps"],book_gaps=counts["book_gaps"]))
    return dict(**counts,capture_state=meta["state"],clean_end=meta["state"]=="closed" and not in_session,
                duration_seconds=(previous_ns-first_ns)/1e9 if first_ns is not None else 0,
                scope="Local arrival-order replay; missing periods are not filled. No orders, backtest returns or full exchange history.")

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("archive",type=Path);p.add_argument("--speed",type=float,default=0,help="0=as fast as possible, 1=real time, 10=10x")
    p.add_argument("--trace",action="store_true",help="print each replayed event state as JSON")
    args=p.parse_args()
    print(json.dumps(replay(args.archive,args.speed,(lambda r:print(json.dumps(r))) if args.trace else None),indent=2))

if __name__=="__main__":main()
