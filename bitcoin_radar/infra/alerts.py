"""Local durable research alerts; optional single-attempt Telegram delivery."""
import hashlib,json,math,re,sqlite3,threading,time
from contextlib import closing
from urllib.request import Request,build_opener,HTTPRedirectHandler
from bitcoin_radar.infra.system_log import event as log_event

class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self,*args,**kwargs):return None
class Telegram:
    def __init__(self,token,chat):
        if not re.fullmatch(r'[0-9]{5,20}:[A-Za-z0-9_-]{20,100}',token or '') or not re.fullmatch(r'-?[0-9]{1,20}',chat or ''):raise ValueError('invalid Telegram configuration')
        self.token=token;self.chat=chat
    def send(self,text):
        # No parse mode, no paid broadcasts, no untrusted links or secrets in the message.
        body=json.dumps(dict(chat_id=self.chat,text=text[:2000],link_preview_options={'is_disabled':True})).encode()
        req=Request('https://api.telegram.org/bot'+self.token+'/sendMessage',data=body,headers={'Content-Type':'application/json'},method='POST')
        with build_opener(NoRedirect()).open(req,timeout=10) as r:raw=r.read(65537)
        if len(raw)>65536:raise ValueError('Telegram response too large')
        result=json.loads(raw)
        if result.get('ok') is not True or type((result.get('result') or {}).get('message_id')) is not int:raise ValueError('Telegram delivery not confirmed')

def liquidity_event(chain,token,old,new,now,stamp):
    if not old or not new or old.get('pool')!=new.get('pool') or not old.get('pool'):return None
    a,b=old.get('liquidity'),new.get('liquidity')
    if not all(type(x) in (int,float) and math.isfinite(x) and x>=0 for x in (a,b)) or a<10000:return None
    drop=(1-b/a)*100
    if drop<30 or not 0<=now-stamp<=300:return None
    return ('liquidity_drop',f'{chain} {token}: ayni havuzda bildirilen likidite %{drop:.1f} azaldi. Gozlem, transfer veya rug pull kaniti degil.')

class AlertStore:
    def __init__(self,path,clock=time.time,telegram=None):
        self.path=str(path);self.clock=clock;self.telegram=telegram;self.send_lock=threading.Lock()
        with closing(self.db()) as db,db:
            db.execute('CREATE TABLE IF NOT EXISTS alerts (id TEXT PRIMARY KEY, created REAL NOT NULL, kind TEXT NOT NULL, message TEXT NOT NULL, delivery TEXT NOT NULL)')
            db.execute('CREATE INDEX IF NOT EXISTS alerts_created ON alerts(created)')
            db.execute("UPDATE alerts SET delivery='unknown' WHERE delivery='sending'")
    def db(self):return sqlite3.connect(self.path,timeout=5)
    def emit(self,kind,key,message):
        id=hashlib.sha256((kind+'|'+key).encode()).hexdigest()
        now=self.clock()
        with closing(self.db()) as db,db:
            db.execute('BEGIN IMMEDIATE')
            r=db.execute('INSERT OR IGNORE INTO alerts VALUES (?,?,?,?,?)',(id,now,kind,message[:1800],'pending' if self.telegram else 'local_only'))
            self.prune(db,now)
            return r.rowcount==1
    def prune(self,db,now):
        db.execute('DELETE FROM alerts WHERE created<?',(now-30*86400,))
        db.execute('DELETE FROM alerts WHERE id IN (SELECT id FROM alerts ORDER BY created DESC,rowid DESC LIMIT -1 OFFSET 2000)')
    def deliver_one(self):
        if not self.telegram:return False
        with self.send_lock:
            with closing(self.db()) as db,db:
                db.execute('BEGIN IMMEDIATE')
                db.execute("UPDATE alerts SET delivery='expired' WHERE delivery='pending' AND created<?",(self.clock()-900,))
                row=db.execute("SELECT id,message FROM alerts WHERE delivery='pending' ORDER BY created,rowid LIMIT 1").fetchone()
                if not row:return False
                db.execute("UPDATE alerts SET delivery='sending' WHERE id=?",(row[0],))
            try:self.telegram.send('Bitcoin Radar | Arastirma bildirimi\n'+row[1]);status='sent'
            except Exception as e:
                # Ambiguous failures cannot safely be retried without duplicate risk.
                status='unknown';log_event('telegram','delivery_unconfirmed',type(e).__name__)
            with closing(self.db()) as db,db:db.execute('UPDATE alerts SET delivery=? WHERE id=?',(status,row[0]))
            return True
    def report(self):
        with closing(self.db()) as db:
            db.row_factory=sqlite3.Row
            rows=[dict(r) for r in db.execute('SELECT * FROM alerts ORDER BY created DESC,rowid DESC LIMIT 100')]
            counts=dict(db.execute('SELECT delivery,COUNT(*) FROM alerts GROUP BY delivery'))
        return dict(telegram_enabled=self.telegram is not None,items=rows,counts=counts,
                    scope='Local observed risk alerts. Telegram opt-in, one attempt per event; unconfirmed delivery is not retried. No trade instructions.')

class AlertWorker:
    def __init__(self,store,clock=time.time):
        self.store=store;self.clock=clock;self.stop_event=threading.Event();self.thread=None
    def run(self):
        while not self.stop_event.is_set():
            try:self.store.deliver_one()
            except Exception as e:log_event('alerts','delivery_cycle_failed',type(e).__name__)
            if self.stop_event.wait(10):break
    def start(self):
        if self.thread and self.thread.is_alive():return
        self.stop_event.clear();self.thread=threading.Thread(target=self.run,daemon=True,name='alert-delivery');self.thread.start()
    def stop(self):
        self.stop_event.set()
        if self.thread:self.thread.join(timeout=2)
