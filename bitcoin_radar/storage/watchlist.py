"""Persistent local research watchlist, keyed by chain and contract address."""
import sqlite3,time,json
from contextlib import closing
from bitcoin_radar.providers.memes import address,NETWORKS
class Watchlist:
    def __init__(self,path,clock=time.time):
        self.path=str(path);self.clock=clock
        with closing(self.db()) as db,db:
            db.execute('CREATE TABLE IF NOT EXISTS watchlist (chain TEXT NOT NULL, token TEXT NOT NULL, added REAL NOT NULL, PRIMARY KEY(chain,token))')
            db.execute('CREATE TABLE IF NOT EXISTS watch_observations (chain TEXT NOT NULL,token TEXT NOT NULL,attempt REAL NOT NULL,status TEXT NOT NULL,observed REAL,payload TEXT,PRIMARY KEY(chain,token))')
            db.execute('CREATE TABLE IF NOT EXISTS watch_security (chain TEXT NOT NULL,token TEXT NOT NULL,attempt REAL NOT NULL,status TEXT NOT NULL,observed REAL,payload TEXT,delta TEXT,PRIMARY KEY(chain,token))')
            db.execute('CREATE TABLE IF NOT EXISTS watch_security_samples (chain TEXT NOT NULL,token TEXT NOT NULL,observed INTEGER NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(chain,token,observed))')
            db.execute('CREATE TABLE IF NOT EXISTS watch_samples (chain TEXT NOT NULL,token TEXT NOT NULL,pool TEXT NOT NULL,observed INTEGER NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(chain,token,observed))')
    def db(self):return sqlite3.connect(self.path,timeout=10)
    def change(self,action,chain,token):
        if action not in ('add','remove') or chain not in NETWORKS or not address(chain,token):raise ValueError('invalid watchlist action or identity')
        token=address(chain,token)
        with closing(self.db()) as db,db:
            db.execute('BEGIN IMMEDIATE')
            if action=='remove':
                for table in ('watchlist','watch_observations','watch_samples','watch_security','watch_security_samples'):db.execute('DELETE FROM '+table+' WHERE chain=? AND token=?',(chain,token))
            else:
                if not db.execute('SELECT 1 FROM watchlist WHERE chain=? AND token=?',(chain,token)).fetchone():
                    if db.execute('SELECT COUNT(*) FROM watchlist').fetchone()[0]>=100:raise ValueError('watchlist limit 100')
                    db.execute('INSERT INTO watchlist VALUES (?,?,?)',(chain,token,self.clock()))
        return dict(action=action,chain=chain,address=token)
    def report(self,radar=None):
        with closing(self.db()) as db:
            rows=db.execute('SELECT chain,token,added FROM watchlist ORDER BY added DESC,chain,token').fetchall()
            observations={(c,t):(a,s,o,p) for c,t,a,s,o,p in db.execute('SELECT chain,token,attempt,status,observed,payload FROM watch_observations')}
            security={(c,t):(a,s,o,p,d) for c,t,a,s,o,p,d in db.execute('SELECT chain,token,attempt,status,observed,payload,delta FROM watch_security')}
        # Use only already collected observations; never imply a new lookup occurred.
        result=[]
        for chain,token,added in rows:
            history=radar.history(chain,token) if radar else []
            latest=history[0] if history else None
            dedicated=None;obs=observations.get((chain,token))
            if obs:
                attempt,status,observed,payload=obs
                state='observed' if status=='observed' and observed is not None and 0<=self.clock()-observed<=900 else 'stale' if payload else status
                dedicated=dict(status=state,last_attempt=attempt,observed=observed,provider_status=status,latest=json.loads(payload) if payload else None)
            sec=None;item=security.get((chain,token))
            if item:
                attempt,status,observed,payload,delta=item
                state='observed' if payload and not status.startswith('unavailable') and observed is not None and 0<=self.clock()-observed<=3600 else 'stale' if payload else status
                sec=dict(status=state,provider_status=status,observed=observed,last_attempt=attempt,latest=json.loads(payload) if payload else None,changes=json.loads(delta) if delta else None)
            result.append(dict(chain=chain,address=token,added=added,latest=latest,dedicated=dedicated,security_refresh=sec,
                               observation_status='not_observed' if latest is None else 'recent_observation' if 0<=self.clock()-latest['observed']<=600 else 'stale'))
        return dict(items=result,scope='Existing GeckoTerminal archive and separate bounded DEX Screener token polls. Up to 10 tokens per minute, minimum 5 minutes between attempts per token; 100 tokens can take longer. Independent GoPlus security rechecks: up to 3 per minute, minimum 30 minutes per token. No provider timestamp guarantee, transfer verification or alerts.')
