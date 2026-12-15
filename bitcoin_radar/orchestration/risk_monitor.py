"""Durable debounced BTC risk state, independent of virtual trading."""
import time,threading,math
from contextlib import closing
from bitcoin_radar.infra.system_log import event as log_event

def classify(report,now):
    a=report.get('analysis') or {};risk=a.get('risk') or {}
    ts=a.get('as_of_ms')
    if type(ts) is not int or not 0<=now-ts/1000<=10:return 'insufficient'
    if a.get('assessment')=='insufficient_data' or a.get('missing') or risk.get('level')=='incomplete':return 'insufficient'
    if risk.get('level')=='high':return 'high'
    if a.get('assessment')=='caution' or risk.get('level')=='medium':return 'caution'
    if a.get('assessment')=='reviewable' and risk.get('level')=='low':return 'reviewable'
    return 'insufficient'

class RiskMonitor:
    def __init__(self,store,fetch,clock=time.time,interval=60):
        self.store=store;self.fetch=fetch;self.clock=clock;self.interval=interval
        self.stop_event=threading.Event();self.thread=None
        with closing(store.db()) as db,db:
            db.execute('CREATE TABLE IF NOT EXISTS btc_risk_state (id INTEGER PRIMARY KEY CHECK(id=1),confirmed TEXT,candidate TEXT,count INTEGER NOT NULL,last_seen REAL,last_alert REAL)')
            db.execute('INSERT OR IGNORE INTO btc_risk_state VALUES (1,NULL,NULL,0,NULL,NULL)')
    def observe(self,report):
        now=self.clock();state=classify(report,now)
        with closing(self.store.db()) as db,db:
            db.execute('BEGIN IMMEDIATE')
            confirmed,candidate,count,last_seen,last_alert=db.execute('SELECT confirmed,candidate,count,last_seen,last_alert FROM btc_risk_state WHERE id=1').fetchone()
            if last_seen is not None and 0<=now-last_seen<30:return False
            if candidate!=state or last_seen is None or not 0<=now-last_seen<=180:count=1
            else:count=min(2,count+1)
            changed=False
            if count>=2 and state!=confirmed and (last_alert is None or now-last_alert>=300):
                if confirmed is not None or state in ('high','insufficient'):
                    from hashlib import sha256
                    key=sha256(('btc_risk|'+str(confirmed)+'|'+state+'|'+str(now)).encode()).hexdigest()
                    labels={'high':'yuksek risk','insufficient':'eksik veya eski veri','caution':'ihtiyat','reviewable':'incelemeye elverisli'}
                    message='BTCUSDT: '+labels[state]+'. Iki ardisik gozlem. Model sinifi, islem sinyali degil.'
                    db.execute('INSERT OR IGNORE INTO alerts VALUES (?,?,?,?,?)',(key,now,'btc_risk_change',message,'pending' if self.store.telegram else 'local_only'))
                    self.store.prune(db,now)
                    last_alert=now;changed=True
                confirmed=state
            db.execute('UPDATE btc_risk_state SET confirmed=?,candidate=?,count=?,last_seen=?,last_alert=? WHERE id=1',(confirmed,state,count,now,last_alert))
            return changed
    def report(self):
        with closing(self.store.db()) as db:
            c,s,n,t,a=db.execute('SELECT confirmed,candidate,count,last_seen,last_alert FROM btc_risk_state WHERE id=1').fetchone()
        return dict(confirmed=c,candidate=s,consecutive=n,last_seen=t,last_alert=a,stale=t is None or not 0<=self.clock()-t<=180)
    def run(self):
        while not self.stop_event.is_set():
            try:self.fetch()
            except Exception as e:log_event('btc_risk','cycle_failed',type(e).__name__)
            if self.stop_event.wait(self.interval):break
    def start(self):
        if self.thread and self.thread.is_alive():return
        self.stop_event.clear();self.thread=threading.Thread(target=self.run,daemon=True,name='btc-risk');self.thread.start()
    def stop(self):
        self.stop_event.set()
        if self.thread:self.thread.join(timeout=2)
