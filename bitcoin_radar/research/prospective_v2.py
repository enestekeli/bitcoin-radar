"""Prospective v2: actual auto-selected candles, independent of v1 and all ledgers."""
import hashlib,json,math,sqlite3,time,threading
from bitcoin_radar.research.protocol_resources import read_protocol
from contextlib import closing
from pathlib import Path
from bitcoin_radar.orchestration.engine import INTERVALS,PREFERRED,parse_klines
from bitcoin_radar.research.prospective_review import epoch_ms
from bitcoin_radar.simulation.auto_paper import fresh_analysis,fresh_frame,market_entry_gate,quote_entry_gate
from bitcoin_radar.simulation.limits import Limits
from bitcoin_radar.infra.system_log import event as log_event
from bitcoin_radar.research.gate_contrast import compare as gate_compare

ROOT = Path(__file__).resolve().parents[2]
ALLOWED=("1m","3m","5m","15m","30m","1h")
STRATEGIES=("trend","mean_reversion","breakout")
START=epoch_ms("2026-12-14T00:00:00Z")
END=epoch_ms("2027-03-14T00:00:00Z")
VERSION="prospective-shadow-v2"
def protocol():
    raw=read_protocol(ROOT,"prospective-v2.json");p=json.loads(raw)
    if (p["protocol"]!=VERSION or p["collector_mode"]!="auto" or tuple(p["eligible_intervals"])!=ALLOWED
        or tuple(PREFERRED["auto"])!=ALLOWED or p["symbol"]!="BTCUSDT"
        or epoch_ms(p["observation_start_utc"])!=START or epoch_ms(p["observation_end_utc"])!=END
        or p["minimum_unique_candidates"]!=100 or p["minimum_resolution_fraction"]!=.9
        or p["promotion_authorized"] is not False or p["mode"]!="descriptive_only"
        or tuple(p["allowed_strategies"])!=STRATEGIES or p["account_gates"]!="not_evaluated"
        or p["deduplication"]!="first exact selected closed candle per interval; including abstention"
        or p["forward_horizon"]!="three full bars after observation containing bar"):
        raise ValueError("prospective v2 lock changed")
    return p,hashlib.sha256(raw).hexdigest()

def positive(x):return type(x) in (int,float) and math.isfinite(x) and x>0

def snapshot(m,live,now_ms,top,limits):
    f=m.get("selected") or {};a=m.get("analysis") or {};i=f.get("interval")
    if m.get("mode")!="auto" or i not in ALLOWED or m.get("error") or not a:return None
    step=INTERVALS[i]*1000;close=f.get("last_close_ms")
    if type(close) is not int or close!=now_ms//step*step-1:return None
    ranks=m.get("selection") or []
    if not ranks or ranks[0].get("interval")!=i:return None
    signal=(f.get("strategy_signals") or {}).get("adaptive") or {}
    candidate=signal.get("entry") is True and signal.get("strategy") in STRATEGIES
    fresh=fresh_analysis(m,now_ms/1000) and fresh_frame(f,now_ms/1000)
    reason=market_entry_gate(m);reference=None;costs=None;quote_reason=None;quote=None
    try:
        _,bid,bq,ask,aq=top(live)
        bid,bq,ask,aq=map(float,(bid,bq,ask,aq))
        if not all(positive(x) for x in (bid,bq,ask,aq)) or bid>=ask:raise ValueError("quote")
        reference=(bid+ask)/2;quote=dict(bid=bid,ask=ask,bid_qty=bq,ask_qty=aq)
        if candidate:
            q=quote_entry_gate(f,bid,ask,limits);quote_reason=q["reason"];costs=q.get("costs")
    except (ValueError,TypeError,KeyError,IndexError,OverflowError):
        quote_reason="fresh synchronized quote unavailable"
    decision=("stale or missing analysis" if not fresh else reason or quote_reason or "market_gates_passed")
    # Passing market gates never implies account/position/portfolio eligibility.
    payload=dict(candidate=candidate,strategy=signal.get("strategy") if candidate else None,
        analysis_fresh=fresh,market_policy_reason=reason,quote_reason=quote_reason,
        decision=decision,account_gates="not_evaluated",assessment=a.get("assessment"),
        technical_bias=a.get("technical_bias"),risk=a.get("risk"),blockers=a.get("blockers",[]),
        missing=a.get("missing",[]),source_status=m.get("source_status",{}),version=a.get("version"),
        selection=ranks,quote=quote,costs=costs,limits=limits.public())
    return i,close,candidate,(now_ms//step+4)*step-1,reference,payload

class AuditV2:
    def __init__(self,path,fetch,top,limits=Limits(),clock=time.time,interval=300):
        self.path=str(path);self.fetch=fetch;self.top=top;self.limits=limits;self.clock=clock;self.interval=interval
        self.p,self.digest=protocol();self.stop_event=threading.Event();self.thread=None
        with closing(self.db()) as db,db:
            db.execute("CREATE TABLE IF NOT EXISTS v2_meta (id INTEGER PRIMARY KEY CHECK(id=1),sha TEXT NOT NULL)")
            db.execute("INSERT OR IGNORE INTO v2_meta VALUES (1,?)",(self.digest,))
            if db.execute("SELECT sha FROM v2_meta WHERE id=1").fetchone()[0]!=self.digest:raise ValueError("v2 database protocol mismatch")
            db.execute("""CREATE TABLE IF NOT EXISTS v2_decisions (interval TEXT,signal_close INTEGER,observed INTEGER NOT NULL,
                candidate INTEGER NOT NULL,due INTEGER NOT NULL,reference REAL,payload TEXT NOT NULL,
                outcome_pct REAL,resolved_ms INTEGER,response_sha256 TEXT,attempt_ms INTEGER,PRIMARY KEY(interval,signal_close))""")
            db.execute("CREATE INDEX IF NOT EXISTS v2_due ON v2_decisions(interval,candidate,due,attempt_ms)")
            db.execute("CREATE TABLE IF NOT EXISTS v2_polls (hour INTEGER PRIMARY KEY,attempts INTEGER,valid INTEGER,inserted INTEGER)")
    def db(self):return sqlite3.connect(self.path,timeout=10)
    def record(self,m,live):
        now=int(self.clock()*1000)
        if not START<=now<END:return False
        row=snapshot(m,live,now,self.top,self.limits)
        inserted=0
        with closing(self.db()) as db,db:
            if row:
                i,close,candidate,due,ref,payload=row
                inserted=db.execute("""INSERT OR IGNORE INTO v2_decisions(interval,signal_close,observed,candidate,due,reference,payload)
                    VALUES(?,?,?,?,?,?,?)""",(i,close,now,int(candidate),due,ref,json.dumps(payload,allow_nan=False))).rowcount
            db.execute("""INSERT INTO v2_polls VALUES(?,1,?,?) ON CONFLICT(hour) DO UPDATE SET
                attempts=attempts+1,valid=valid+excluded.valid,inserted=inserted+excluded.inserted""",
                (now//3600000*3600000,int(row is not None),inserted))
        return bool(inserted)
    def tick(self):
        now=int(self.clock()*1000);resolved=0
        for i in ALLOWED:
            if self.stop_event.is_set():break
            step=INTERVALS[i]*1000
            with closing(self.db()) as db,db:
                rows=db.execute("""SELECT signal_close,due,reference FROM v2_decisions WHERE interval=? AND candidate=1
                    AND reference>0 AND outcome_pct IS NULL AND due<? AND (attempt_ms IS NULL OR attempt_ms<=?)
                    ORDER BY due LIMIT 250""",(i,now,now-3600000)).fetchall()
                if not rows:continue
                lo=rows[0][1];rows=[r for r in rows if r[1]<lo+1000*step]
                hi=rows[-1][1];limit=(hi-lo)//step+1
                db.executemany("UPDATE v2_decisions SET attempt_ms=? WHERE interval=? AND signal_close=?",[(now,i,r[0]) for r in rows])
            try:
                if not START<=lo-step+1<=hi<min(now,END+4*step):raise ValueError("resolution bounds")
                raw=self.fetch(dict(symbol="BTCUSDT",interval=i,startTime=lo-step+1,endTime=hi,limit=limit))
                if not isinstance(raw,list) or len(raw)>limit or any(not isinstance(x,list) or len(x)!=12 for x in raw):raise ValueError("resolution payload")
                digest=hashlib.sha256(json.dumps(raw,allow_nan=False,separators=(",",":")).encode()).hexdigest()
                candles=parse_klines(raw,now=now)
                if len(candles)!=len(raw) or any(r["t"]%step or r["end"]!=r["t"]+step-1 or not lo<=r["end"]<=hi for r in candles):raise ValueError("resolution candles")
                prices={r["end"]:r["c"] for r in candles}
                if self.stop_event.is_set():break
                with closing(self.db()) as db,db:
                    for close,due,ref in rows:
                        if due not in prices or not positive(ref):continue
                        outcome=(prices[due]/ref-1)*100
                        if not math.isfinite(outcome):continue
                        resolved+=db.execute("""UPDATE v2_decisions SET outcome_pct=?,resolved_ms=?,response_sha256=?
                            WHERE interval=? AND signal_close=? AND outcome_pct IS NULL""",(outcome,int(self.clock()*1000),digest,i,close)).rowcount
            except Exception as e:log_event("prospective_v2","resolution_failed",type(e).__name__)
        return resolved
    def run(self):
        while not self.stop_event.is_set():
            try:self.tick()
            except Exception as e:log_event("prospective_v2","cycle_failed",type(e).__name__)
            if self.stop_event.wait(self.interval):break
    def start(self):
        if self.thread and self.thread.is_alive():return
        self.stop_event.clear();self.thread=threading.Thread(target=self.run,daemon=True,name="prospective-v2-resolver");self.thread.start()
    def stop(self):
        self.stop_event.set()
        if self.thread:self.thread.join(timeout=2)

def review(path,now_ms=None):
    p,digest=protocol();now=int(time.time()*1000) if now_ms is None else now_ms
    result=dict(protocol=VERSION,protocol_sha256=digest,status="not_started" if now<START else "not_initialized",
        unique_candidates=0,resolved=0,pending=0,selected_candles=0,by_interval=[],decisions=[],promotion_authorized=False,
        start_ms=START,end_ms=END,scope="Market gates only; account gates not evaluated, conditional price changes are not PnL. Mixed intervals and overlapping outcomes are dependent.")
    path=Path(path)
    if not path.is_file():return result
    with closing(sqlite3.connect(path.resolve().as_uri()+"?mode=ro",uri=True,timeout=5)) as db:
        db.execute("PRAGMA query_only=ON")
        if db.execute("SELECT sha FROM v2_meta WHERE id=1").fetchone()[0]!=digest:raise ValueError("v2 protocol mismatch")
        rows=db.execute("""SELECT interval,COUNT(*),SUM(candidate),
            SUM(CASE WHEN candidate=1 AND due<? THEN 1 ELSE 0 END),
            SUM(CASE WHEN candidate=1 AND due<? AND outcome_pct IS NOT NULL AND resolved_ms<=? THEN 1 ELSE 0 END),
            SUM(CASE WHEN candidate=1 AND due<? AND reference IS NULL THEN 1 ELSE 0 END)
            FROM v2_decisions WHERE observed>=? AND observed<? AND observed<=? GROUP BY interval""",
            (now,now,now,now,START,END,now)).fetchall()
        by=[dict(interval=i,selected=n,candidates=c,mature=m,resolved=r,no_reference=nr) for i,n,c,m,r,nr in rows]
        decisions={};cohorts={}
        for i,raw,due,outcome,resolved_ms in db.execute("""SELECT interval,payload,due,outcome_pct,resolved_ms FROM v2_decisions
            WHERE candidate=1 AND observed>=? AND observed<? AND observed<=?""",(START,END,now)):
            k=json.loads(raw)["decision"];decisions[k]=decisions.get(k,0)+1
            g=cohorts.setdefault((i,k),dict(interval=i,reason=k,candidates=0,mature=0,resolved=0,positive=0,total=0.))
            g["candidates"]+=1
            if due<now:
                g["mature"]+=1
                if type(outcome) in (int,float) and math.isfinite(outcome) and resolved_ms is not None and resolved_ms<=now:
                    g["resolved"]+=1;g["positive"]+=int(outcome>0);g["total"]+=outcome
        for g in cohorts.values():
            n=g["resolved"];total=g.pop("total");positive_count=g.pop("positive")
            g["mean_forward_pct"]=total/n if n else None
            g["positive_fraction"]=positive_count/n if n else None
            g["resolution_fraction"]=n/g["mature"] if g["mature"] else None
        contrasts=gate_compare(db.execute("""SELECT interval,observed,due,payload,outcome_pct,resolved_ms FROM v2_decisions
            WHERE candidate=1 AND observed>=? AND observed<? AND observed<=? AND due<?""",(START,END,now,now)),now)
        poll=db.execute("SELECT COALESCE(SUM(attempts),0),COALESCE(SUM(valid),0),COUNT(*) FROM v2_polls WHERE hour<=?",(now//3600000*3600000,)).fetchone()
    c=sum(x["candidates"] for x in by);m=sum(x["mature"] for x in by);r=sum(x["resolved"] for x in by)
    fraction=r/m if m else None
    status="not_started" if now<START else "collecting" if now<END+4*3600000 else "descriptive_review_ready" if c>=100 and fraction is not None and fraction>=.9 else "insufficient_coverage"
    result.update(status=status,selected_candles=sum(x["selected"] for x in by),unique_candidates=c,mature=m,resolved=r,pending=c-m,
        resolution_fraction=fraction,no_reference=sum(x["no_reference"] for x in by),by_interval=by,
        decisions=[dict(reason=k,count=v) for k,v in sorted(decisions.items())],
        gate_cohorts=[cohorts[k] for k in sorted(cohorts)],gate_contrasts=contrasts,
        coverage=dict(polls=poll[0],valid_polls=poll[1],observed_hours=poll[2]))
    return result
