from bitcoin_radar.infra.system_log import event as log_event
"""Bounded refresh of provider-reported security, independent of discovery and pricing."""
import json,threading,time
from contextlib import closing
from concurrent.futures import ThreadPoolExecutor,as_completed
from bitcoin_radar.providers.memes import fetch_security
from bitcoin_radar.providers.holders import compare
def changes(old,new):
    if not old:return None
    a={f['code'] for f in old.get('flags',[])}
    b={f['code'] for f in new.get('flags',[])}
    return dict(new_flags=sorted(b-a),no_longer_reported=sorted(a-b),
                holder_changes=compare(old.get('holders'),new.get('holders',{})),
                scope='Reported flag changes only; missing flags do not prove risks were resolved.')
class WatchSecurity:
    def __init__(self,watch,get,clock=time.time,batch=3,period=60,alerts=None):
        if type(batch) is not int or not 1<=batch<=3 or period<60:raise ValueError('invalid security budget')
        self.alerts=alerts;self.watch=watch;self.get=get;self.clock=clock;self.batch=batch;self.period=period
        self.lock=threading.Lock();self.stop_event=threading.Event();self.thread=None;self.error=None
    def scan(self):
        with self.lock:
            now=self.clock()
            with closing(self.watch.db()) as db:
                rows=db.execute('SELECT w.chain,w.token,w.added FROM watchlist w LEFT JOIN watch_security s ON w.chain=s.chain AND w.token=s.token WHERE s.attempt IS NULL OR s.attempt<=? ORDER BY COALESCE(s.attempt,0),w.added,w.chain,w.token LIMIT ?',(now-1800,self.batch)).fetchall()
            def fetch(c,t):
                try:
                    r=fetch_security(self.get,c,t)
                    if r['status']=='unavailable':return 'unavailable',None
                    return r['status'],r
                except Exception as e:return 'unavailable:'+type(e).__name__,None
            with ThreadPoolExecutor(max_workers=2) as ex:
                jobs={ex.submit(fetch,c,t):(c,t,added) for c,t,added in rows}
                for f in as_completed(jobs):
                    c,t,added=jobs[f];status,r=f.result();stamp=self.clock();new_flags=[]
                    with closing(self.watch.db()) as db,db:
                        db.execute('BEGIN IMMEDIATE')
                        if not db.execute('SELECT 1 FROM watchlist WHERE chain=? AND token=? AND added=?',(c,t,added)).fetchone():continue
                        if r is None:
                            db.execute('INSERT INTO watch_security VALUES (?,?,?,?,NULL,NULL,NULL) ON CONFLICT(chain,token) DO UPDATE SET attempt=excluded.attempt,status=excluded.status',(c,t,stamp,status))
                            continue
                        prior=db.execute('SELECT payload FROM watch_security WHERE chain=? AND token=?',(c,t)).fetchone()
                        delta=changes(json.loads(prior[0]) if prior and prior[0] else None,r)
                        new_flags=delta['new_flags'] if delta else [f['code'] for f in r['flags']] if r['status']=='critical_flags' else []
                        payload=json.dumps(r,allow_nan=False)
                        db.execute('INSERT OR REPLACE INTO watch_security VALUES (?,?,?,?,?,?,?)',(c,t,stamp,status,stamp,payload,json.dumps(delta,allow_nan=False)))
                        db.execute('INSERT OR REPLACE INTO watch_security_samples VALUES (?,?,?,?)',(c,t,int(stamp),payload))
                    if new_flags and self.alerts:
                        try:self.alerts.emit('security_flags',c+'|'+t+'|'+str(int(stamp)),c+' '+t+': yeni bildirilen risk bayraklari: '+', '.join(new_flags)+'. Saglayici gozlemi, bagimsiz denetim degil.')
                        except Exception as e:log_event('alerts','security_record_failed',type(e).__name__)
            with closing(self.watch.db()) as db,db:
                db.execute('DELETE FROM watch_security_samples WHERE observed<?',(now-7*86400,))
            return len(rows)
    def run(self):
        while not self.stop_event.is_set():
            try:self.scan();self.error=None
            except Exception as e:
                self.error=type(e).__name__;log_event('watch_security','scan_failed',self.error)
            if self.stop_event.wait(self.period):break
    def start(self):
        if self.thread and self.thread.is_alive():return
        self.stop_event.clear();self.thread=threading.Thread(target=self.run,daemon=True,name='watch-security');self.thread.start()
    def stop(self):
        self.stop_event.set()
        if self.thread:self.thread.join(timeout=2)
