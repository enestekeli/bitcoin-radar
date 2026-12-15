from bitcoin_radar.infra.system_log import event as log_event
"""Bounded independent polling of exact watched base-token identities."""
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor,as_completed
from bitcoin_radar.providers.launch_research import BASE,pair_candidate
import threading,time,json
class WatchScanner:
    def __init__(self,watch,get,clock=time.time,batch=10,period=60,alerts=None):
        if not 1<=batch<=10 or period<30:raise ValueError('invalid watch poll budget')
        self.alerts=alerts;self.watch=watch;self.get=get;self.clock=clock;self.batch=batch;self.period=period
        self.stop_event=threading.Event();self.thread=None;self.lock=threading.Lock();self.error=None
        with closing(watch.db()) as db,db:
            db.execute('CREATE TABLE IF NOT EXISTS watch_observations (chain TEXT NOT NULL,token TEXT NOT NULL,attempt REAL NOT NULL,status TEXT NOT NULL,observed REAL,payload TEXT,PRIMARY KEY(chain,token))')
            db.execute('CREATE TABLE IF NOT EXISTS watch_samples (chain TEXT NOT NULL,token TEXT NOT NULL,pool TEXT NOT NULL,observed INTEGER NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(chain,token,observed))')
    def scan(self):
        with self.lock:
            now=self.clock()
            with closing(self.watch.db()) as db:
                rows=db.execute('SELECT w.chain,w.token,w.added FROM watchlist w LEFT JOIN watch_observations o ON w.chain=o.chain AND w.token=o.token WHERE o.attempt IS NULL OR o.attempt<=? ORDER BY COALESCE(o.attempt,0),w.added,w.chain,w.token LIMIT ?',(now-300,self.batch)).fetchall()
            def fetch(chain,token):
                try:
                    raw=self.get(BASE+'token-pairs/v1/'+chain+'/'+token)
                    candidate=pair_candidate(raw,chain,token,self.clock(),max_age_days=None)
                    if not candidate:return 'no_matching_pool',None
                    candidate['discovery']=['watchlist_poll']
                    return 'observed',candidate
                except Exception as e:return 'unavailable:'+type(e).__name__,None
            with ThreadPoolExecutor(max_workers=3) as pool:
                fs={pool.submit(fetch,c,t):(c,t,added) for c,t,added in rows}
                for f in as_completed(fs):
                    c,t,added=fs[f];status,p=f.result();stamp=self.clock();alert=None
                    with closing(self.watch.db()) as db,db:
                        db.execute('BEGIN IMMEDIATE')
                        if not db.execute('SELECT 1 FROM watchlist WHERE chain=? AND token=? AND added=?',(c,t,added)).fetchone():continue
                        if p is None:
                            db.execute('INSERT INTO watch_observations VALUES (?,?,?,?,NULL,NULL) ON CONFLICT(chain,token) DO UPDATE SET attempt=excluded.attempt,status=excluded.status',(c,t,stamp,status))
                        else:
                            old=db.execute('SELECT observed,payload FROM watch_observations WHERE chain=? AND token=?',(c,t)).fetchone()
                            if self.alerts and old and old[1] and 0<=stamp-old[0]<=1800:
                                from bitcoin_radar.infra.alerts import liquidity_event
                                alert=liquidity_event(c,t,json.loads(old[1]),p,self.clock(),stamp)
                            payload=json.dumps(p,allow_nan=False)
                            db.execute('INSERT OR REPLACE INTO watch_observations VALUES (?,?,?,?,?,?)',(c,t,stamp,status,stamp,payload))
                            db.execute('INSERT OR REPLACE INTO watch_samples VALUES (?,?,?,?,?)',(c,t,p['pool'],int(stamp),payload))
                    if alert:
                        try:self.alerts.emit(alert[0],c+'|'+t+'|'+str(int(stamp)),alert[1])
                        except Exception as e:log_event('alerts','liquidity_record_failed',type(e).__name__)
            with closing(self.watch.db()) as db,db:
                db.execute('DELETE FROM watch_samples WHERE observed<?',(now-7*86400,))
            return len(rows)
    def run(self):
        while not self.stop_event.is_set():
            try:self.scan();self.error=None
            except Exception as e:
                self.error=type(e).__name__;log_event('watch_scanner','scan_failed',self.error)
            if self.stop_event.wait(self.period):break
    def start(self):
        if self.thread and self.thread.is_alive():return
        self.stop_event.clear();self.thread=threading.Thread(target=self.run,daemon=True,name='watch-scanner');self.thread.start()
    def stop(self):
        self.stop_event.set()
        if self.thread:self.thread.join(timeout=2)
