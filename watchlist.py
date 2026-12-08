"""Persistent local research watchlist, keyed by chain and contract address."""
import sqlite3,time
from memes import address,NETWORKS
class Watchlist:
    def __init__(self,path,clock=time.time):
        self.path=str(path);self.clock=clock
        with self.db() as db:db.execute('CREATE TABLE IF NOT EXISTS watchlist (chain TEXT NOT NULL, token TEXT NOT NULL, added REAL NOT NULL, PRIMARY KEY(chain,token))')
    def db(self):return sqlite3.connect(self.path,timeout=10)
    def change(self,action,chain,token):
        if action not in ('add','remove') or chain not in NETWORKS or not address(chain,token):raise ValueError('invalid watchlist action or identity')
        token=address(chain,token)
        with self.db() as db:
            db.execute('BEGIN IMMEDIATE')
            if action=='remove':db.execute('DELETE FROM watchlist WHERE chain=? AND token=?',(chain,token))
            else:
                if not db.execute('SELECT 1 FROM watchlist WHERE chain=? AND token=?',(chain,token)).fetchone():
                    if db.execute('SELECT COUNT(*) FROM watchlist').fetchone()[0]>=100:raise ValueError('watchlist limit 100')
                    db.execute('INSERT INTO watchlist VALUES (?,?,?)',(chain,token,self.clock()))
        return dict(action=action,chain=chain,address=token)
    def report(self,radar=None):
        with self.db() as db:rows=db.execute('SELECT chain,token,added FROM watchlist ORDER BY added DESC,chain,token').fetchall()
        # Use only already collected observations; never imply a new lookup occurred.
        result=[]
        for chain,token,added in rows:
            history=radar.history(chain,token) if radar else []
            latest=history[0] if history else None
            result.append(dict(chain=chain,address=token,added=added,latest=latest,
                               observation_status='not_observed' if latest is None else 'recent_observation' if 0<=self.clock()-latest['observed']<=600 else 'stale'))
        return dict(items=result,scope='Local watchlist only; observations from existing GeckoTerminal scan archive. No dedicated price polling, transfers, alerts or investment ranking.')
