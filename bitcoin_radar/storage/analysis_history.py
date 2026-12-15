"""Immutable sampled research reports and subsequent closed-candle observations."""
import sqlite3,json,time
from contextlib import closing
from bitcoin_radar.orchestration.engine import INTERVALS

class AnalysisHistory:
    def __init__(self,path,clock=time.time):
        self.path=str(path);self.clock=clock
        with closing(self.db()) as db,db:
            db.execute('CREATE TABLE IF NOT EXISTS reports (id INTEGER PRIMARY KEY, mode TEXT, interval TEXT, close_ms INTEGER, observed_ms INTEGER, reference REAL, assessment TEXT, bias TEXT, payload TEXT, due_ms INTEGER, outcome_price REAL, outcome_pct REAL, UNIQUE(mode,interval,close_ms))')
    def db(self):return sqlite3.connect(self.path,timeout=10)
    def record(self,market):
        a=market['analysis'];f=market['selected'];step=INTERVALS[f['interval']]*1000
        observed=a['as_of_ms'];close=f['last_close_ms']
        # Require a closed bar and a contemporaneous observation.
        if not 0<observed-close<=step*1.5:return None
        # Three full interval closes after the observation, not after a stale reference.
        due=(observed//step+3)*step-1
        with closing(self.db()) as db,db:
            db.execute('INSERT OR IGNORE INTO reports (mode,interval,close_ms,observed_ms,reference,assessment,bias,payload,due_ms) VALUES (?,?,?,?,?,?,?,?,?)',
                       (market['mode'],f['interval'],close,observed,f['price'],a['assessment'],a['technical_bias'],json.dumps(a,ensure_ascii=False,allow_nan=False),due))
            row=db.execute('SELECT id FROM reports WHERE mode=? AND interval=? AND close_ms=?',(market['mode'],f['interval'],close)).fetchone()
            self._observe(db,f['interval'],f.get('candles',[]),observed)
            db.execute('DELETE FROM reports WHERE observed_ms<?',(observed-90*86400000,))
            return row[0]
    def _observe(self,db,interval,candles,now):
        prices={r['end']:r['c'] for r in candles if r['end']<now}
        if not prices:return
        pending=db.execute('SELECT id,due_ms,reference FROM reports WHERE interval=? AND outcome_price IS NULL AND due_ms BETWEEN ? AND ?',(interval,min(prices),max(prices))).fetchall()
        for id,due,ref in pending:
            if due in prices and ref>0:
                p=prices[due];db.execute('UPDATE reports SET outcome_price=?,outcome_pct=? WHERE id=? AND outcome_price IS NULL',(p,(p/ref-1)*100,id))
    def recent(self):
        with closing(self.db()) as db,db:
            db.row_factory=sqlite3.Row
            return [dict(r) for r in db.execute('SELECT id,mode,interval,close_ms,observed_ms,reference,assessment,bias,due_ms,outcome_price,outcome_pct FROM reports ORDER BY observed_ms DESC,id DESC LIMIT 100')]
    def statistics(self):
        from bitcoin_radar.research.evaluation import summarize
        with closing(self.db()) as db,db:
            db.row_factory=sqlite3.Row
            rows=[dict(r) for r in db.execute('SELECT id,mode,interval,observed_ms,due_ms,bias,outcome_pct,payload FROM reports ORDER BY observed_ms DESC,id DESC LIMIT 10000')]
        for r in rows:r['analysis']=json.loads(r.pop('payload'))
        return summarize(rows)
    def detail(self,id):
        with closing(self.db()) as db,db:
            r=db.execute('SELECT payload FROM reports WHERE id=?',(id,)).fetchone()
        return json.loads(r[0]) if r else None
