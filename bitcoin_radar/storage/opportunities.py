"""Prospective signal/decision audit, not counterfactual fills."""
import hashlib,json,math,sqlite3,time
from contextlib import closing
from bitcoin_radar.orchestration.engine import INTERVALS
from bitcoin_radar.execution.costs import geometry
def positive(x):return type(x) in (int,float) and math.isfinite(x) and x>0
class OpportunityLog:
    def __init__(self,path,clock=time.time):
        self.path=str(path);self.clock=clock
        with closing(self.db()) as db,db:
            db.execute('CREATE TABLE IF NOT EXISTS opportunities (id TEXT PRIMARY KEY, observed INTEGER NOT NULL, interval TEXT NOT NULL, due INTEGER NOT NULL, reference REAL, payload TEXT NOT NULL, outcome_pct REAL)')
            db.execute('CREATE INDEX IF NOT EXISTS opportunities_due ON opportunities(interval,due)')
    def db(self):return sqlite3.connect(self.path,timeout=10)
    def record(self,m,decision,limits,live=None):
        now=int(self.clock()*1000);f=m.get('selected') or {};a=m.get('analysis') or {};interval=f.get('interval')
        if interval not in INTERVALS:return False
        step=INTERVALS[interval]*1000;close=f.get('last_close_ms')
        if type(close) is not int or not 0<now-close<=step*1.5:return False
        candles={r['end']:r['c'] for r in f.get('candles',[]) if type(r.get('end')) is int and r['end']<now and positive(r.get('c'))}
        signal=f.get('strategy_signals',{}).get('adaptive',{});kind=signal.get('strategy')
        with closing(self.db()) as db,db:
            db.execute('BEGIN IMMEDIATE')
            if candles:
                for id,due,ref in db.execute('SELECT id,due,reference FROM opportunities WHERE interval=? AND outcome_pct IS NULL AND reference IS NOT NULL AND due<=?',(interval,max(candles))):
                    if due in candles:db.execute('UPDATE opportunities SET outcome_pct=? WHERE id=? AND outcome_pct IS NULL',((candles[due]/ref-1)*100,id))
            if signal.get('entry') is not True or kind not in ('trend','mean_reversion','breakout'):return False
            state=decision.get('state','unknown');reason=decision.get('reason','unknown')
            if state=='virtual_fill' and decision.get('side')!='buy':state='blocked_by_open_position';reason='existing position exited'
            elif state in ('hold','flat'):state='blocked_by_open_position';reason='existing position'
            if not isinstance(reason,str):reason='unknown'
            version=str(a.get('version','unknown'))[:40]
            # One observation per candle, strategy and decision/reason; later changed decisions remain visible.
            key=hashlib.sha256(json.dumps([version,interval,close,kind,state,reason],ensure_ascii=False).encode()).hexdigest()
            book=(live or {}).get('book') or {};age=book.get('age_seconds');received=book.get('received_ms')
            ref=None;costs=decision.get('costs')
            if (live or {}).get('status')=='live' and type(received) is int and type(age) in (int,float) and 0<=now-received<=2000 and 0<=age+(now-received)/1000<=2:
                try:
                    bid=float(book['bids'][0][0]);ask=float(book['asks'][0][0])
                    if positive(bid) and positive(ask) and bid<=ask:
                        ref=(bid+ask)/2
                        if costs is None and positive(f.get('atr')) and f['atr']*limits.atr_stop<ask:
                            costs=geometry(ask,bid,f['atr']*limits.atr_stop,limits.reward_multiple,10,5,limits.min_target_cost_multiple)
                except (KeyError,IndexError,TypeError,ValueError,OverflowError):pass
            # Three complete bars AFTER the containing observation bar.
            due=(now//step+4)*step-1
            payload=dict(strategy=kind,signal_close_ms=close,regime=signal.get('regime'),decision=state,reason=reason,
                         version=version,analysis_assessment=a.get('assessment'),risk=a.get('risk'),blockers=a.get('blockers',[]),missing=a.get('missing',[]),
                         candle_reference=f.get('price'),live_mid=ref,costs=costs)
            r=db.execute('INSERT OR IGNORE INTO opportunities VALUES (?,?,?,?,?,?,NULL)',(key,now,interval,due,ref,json.dumps(payload,allow_nan=False)))
            return r.rowcount==1
    def report(self):
        with closing(self.db()) as db:
            counts=[dict(decision=state,reason=reason,count=n,resolved=resolved) for state,reason,n,resolved in db.execute("SELECT json_extract(payload,'$.decision'),json_extract(payload,'$.reason'),COUNT(*),COUNT(outcome_pct) FROM opportunities GROUP BY 1,2 ORDER BY 3 DESC")]
            rows=[dict(id=id,observed_ms=t,interval=i,due_ms=d,outcome_pct=o,**json.loads(p)) for id,t,i,d,p,o in db.execute('SELECT id,observed,interval,due,payload,outcome_pct FROM opportunities ORDER BY observed DESC LIMIT 100')]
        return dict(counts=counts,items=rows,scope='First observed adaptive candidate per selected candle and distinct decision/reason. Shadow-only when auto paper is disabled, not a simulated trade. Later exact close vs fresh observed mid after three full bars; unavailable outcomes stay null, not PnL. Selected-frame resolution is supplemented by exact public 4h closes for the frozen prospective window; other intervals still depend on observation. No causal filter effect or calibration claim.')
