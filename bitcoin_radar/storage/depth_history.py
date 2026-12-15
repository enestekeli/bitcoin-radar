from bitcoin_radar.infra.system_log import event as log_event
"""Bounded sampled displayed-liquidity archive; no execution/cancellation inference."""
import json,sqlite3,time,threading,math
from contextlib import closing
from decimal import Decimal
BUCKET=Decimal('10')
STEP=5
RETENTION=86400
def buckets(bids,asks,mid,covered):
    if covered is not True:return None
    m=Decimal(str(mid))
    low=m*Decimal('.998');high=m*Decimal('1.002')
    if not 0<m<Decimal('10000000') or (high-low)/BUCKET>1000:return None
    result={}
    for side,levels in (('bid',bids),('ask',asks)):
        for p,q in levels.items():
            if not low<=p<=high:continue
            k=int(p//BUCKET)
            # Only report entire price bins inside verified snapshot coverage.
            if k*BUCKET<low or (k+1)*BUCKET>high:continue
            key=(k,side);result[key]=result.get(key,Decimal(0))+p*q
    rows=[[k*10,side,float(v)] for (k,side),v in sorted(result.items())]
    if not all(math.isfinite(x[2]) and x[2]>=0 for x in rows):return None
    return dict(bucket_usd=10,low=float(low),high=float(high),levels=rows)
class DepthHistory:
    def __init__(self,path,fetch,clock=time.time):
        self.path=str(path);self.fetch=fetch;self.clock=clock
        self.stop_event=threading.Event();self.thread=None;self.lock=threading.Lock();self.last_error=None
        with closing(self.db()) as db,db:
            db.execute('CREATE TABLE IF NOT EXISTS depth_samples (slot INTEGER PRIMARY KEY, received_ms INTEGER NOT NULL, update_id TEXT NOT NULL, payload TEXT NOT NULL)')
    def db(self):return sqlite3.connect(self.path,timeout=5)
    def sample(self):
        now=self.clock();slot=int(now)//STEP*STEP
        v=self.fetch();b=v.get('book') or {};heat=b.get('heatmap')
        received=b.get('received_ms',0);age=b.get('age_seconds',99)
        # Retention applies even when coverage is absent or the stream is offline.
        with closing(self.db()) as db,db:db.execute('DELETE FROM depth_samples WHERE slot<?',(slot-RETENTION,))
        if v.get('status')!='live' or b.get('type')!='WebSocket synchronized spot book' or b.get('band_covered') is not True or not heat or b.get('last_update_id') is None:return False
        if not 0<=now-received/1000<=2 or not 0<=age+now-received/1000<=2:return False
        payload=dict(heat,mid=b['mid'])
        with closing(self.db()) as db,db:
            r=db.execute('INSERT OR IGNORE INTO depth_samples VALUES (?,?,?,?)',(slot,received,str(b['last_update_id']),json.dumps(payload,allow_nan=False)))
            return r.rowcount==1
    def report(self,minutes=30):
        if type(minutes) is not int or not 5<=minutes<=60:raise ValueError('minutes 5–60')
        now=self.clock();end=int(now)//STEP*STEP;start=end-minutes*60+STEP
        with closing(self.db()) as db:
            rows=db.execute('SELECT slot,received_ms,payload FROM depth_samples WHERE slot BETWEEN ? AND ? ORDER BY slot',(start,end)).fetchall()
        samples=[dict(json.loads(p),slot=s,received_ms=t) for s,t,p in rows]
        with self.lock:error=self.last_error
        return dict(status='partial' if error else 'observed' if samples and end-samples[-1]['slot']<=10 else 'stale' if samples else 'empty',start=start,end=end,step_seconds=STEP,bucket_usd=10,
                    samples=samples,expected=minutes*60//STEP,error=error,
                    scope='Binance BTCUSDT spot displayed orders, sampled every 5 seconds, complete price bins inside verified ±20 bps band. Blank means not observed or no displayed orders in shown bins; missing time columns are gaps. Not actual trades or cancellation proof. 24h local retention.')
    def run(self):
        while not self.stop_event.is_set():
            try:
                self.sample()
                with self.lock:self.last_error=None
            except Exception as e:
                log_event('depth_history','sample_failed',type(e).__name__)
                with self.lock:self.last_error=type(e).__name__
            if self.stop_event.wait(STEP):break
    def start(self):
        if self.thread and self.thread.is_alive():return
        self.stop_event.clear();self.thread=threading.Thread(target=self.run,daemon=True,name='depth-history');self.thread.start()
    def stop(self):
        self.stop_event.set()
        if self.thread:self.thread.join(timeout=2)
