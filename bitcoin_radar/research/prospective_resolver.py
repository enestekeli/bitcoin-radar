"""Resolve already-recorded prospective 4h outcomes without changing selection or entries."""
import hashlib
import json
import math
import sqlite3
import threading
import time
from contextlib import closing
from bitcoin_radar.orchestration.engine import parse_klines
from bitcoin_radar.research.prospective_review import protocol,epoch_ms,STEP
from bitcoin_radar.infra.system_log import event as log_event

class OutcomeResolver:
    def __init__(self,path,fetch,clock=time.time,interval=300):
        self.path=str(path);self.fetch=fetch;self.clock=clock;self.interval=interval
        p,_=protocol()
        self.window_start_ms=epoch_ms(p["observation_start_utc"])
        self.window_end_ms=epoch_ms(p["observation_end_utc"])
        self.stop_event=threading.Event();self.thread=None
        with closing(self.db()) as db,db:
            db.execute("""CREATE TABLE IF NOT EXISTS prospective_resolution (
                id TEXT PRIMARY KEY,due INTEGER NOT NULL,close REAL NOT NULL,
                resolved_ms INTEGER NOT NULL,response_sha256 TEXT NOT NULL)""")
    def db(self):
        return sqlite3.connect(self.path,timeout=10)
    def tick(self):
        now=int(self.clock()*1000)
        with closing(self.db()) as db:
            pending=db.execute("""SELECT id,due,reference,observed FROM opportunities
                WHERE interval='4h' AND observed>=? AND observed<? AND observed<=?
                AND due<? AND outcome_pct IS NULL AND reference>0 ORDER BY due,id""",
                (self.window_start_ms,self.window_end_ms,now,now)).fetchall()
        pending=[(id,due,ref) for id,due,ref,observed in pending
                 if type(due) is int and due==(observed//STEP+4)*STEP-1
                 and type(ref) in (int,float) and math.isfinite(ref) and ref>0]
        if not pending or self.stop_event.is_set():
            return 0
        due_set={r[1] for r in pending}
        lo,hi=min(due_set),max(due_set)
        limit=(hi-lo)//STEP+1
        # One bounded query; never request reserved historical windows, open bars or new signals.
        if not self.window_start_ms<=lo-STEP+1<=hi<min(now,self.window_end_ms+4*STEP) or not 1<=limit<=544:
            raise ValueError("prospective resolution bounds")
        raw=self.fetch(dict(symbol="BTCUSDT",interval="4h",startTime=lo-STEP+1,endTime=hi,limit=limit))
        if not isinstance(raw,list) or len(raw)>limit or any(not isinstance(x,list) or len(x)!=12 for x in raw):
            raise ValueError("invalid resolution response")
        digest=hashlib.sha256(json.dumps(raw,separators=(",",":"),allow_nan=False).encode()).hexdigest()
        rows=parse_klines(raw,now=now)
        if len(rows)!=len(raw) or any(r["end"]!=r["t"]+STEP-1 or r["t"]%STEP or not lo<=r["end"]<=hi for r in rows):
            raise ValueError("unexpected resolution candle")
        prices={r["end"]:r["c"] for r in rows if r["end"] in due_set}
        if self.stop_event.is_set():
            return 0
        count=0
        with closing(self.db()) as db,db:
            db.execute("BEGIN IMMEDIATE")
            for id,due,ref in pending:
                if due not in prices:
                    continue
                price=prices[due]
                value=(price/ref-1)*100
                if not math.isfinite(value):
                    continue
                changed=db.execute("UPDATE opportunities SET outcome_pct=? WHERE id=? AND due=? AND reference=? AND outcome_pct IS NULL",
                                   (value,id,due,ref)).rowcount
                if changed:
                    db.execute("INSERT INTO prospective_resolution VALUES (?,?,?,?,?)",(id,due,price,int(self.clock()*1000),digest))
                    count+=1
        return count
    def run(self):
        while not self.stop_event.is_set():
            try:self.tick()
            except Exception as e:log_event("prospective_resolver","cycle_failed",type(e).__name__)
            if self.stop_event.wait(self.interval):
                break
    def start(self):
        if self.thread and self.thread.is_alive():
            return
        self.stop_event.clear()
        self.thread=threading.Thread(target=self.run,daemon=True,name="prospective-resolver")
        self.thread.start()
    def stop(self):
        self.stop_event.set()
        if self.thread:
            self.thread.join(timeout=2)
