"""Event-window research around first local observation, not causal attribution."""
from bitcoin_radar.orchestration.historical import historical
import time,threading,math
STEP=300000
class ReactionResearch:
    def __init__(self,get,clock=time.time):
        self.get=get;self.clock=clock;self.lock=threading.Lock();self.cached=None;self.checked=None
    def report(self,news):
        with self.lock:
            now=int(self.clock()*1000)
            if self.cached is not None and now-self.checked<120000:return self.cached
            candidates=[n for n in news if n.get('priority')=='high' and isinstance(n.get('first_seen'),(float,int)) and 0<=now-n['first_seen']*1000<=48*3600000][:12]
            if not candidates:return dict(status='empty',rows=[],scope='No recently first-observed high-priority items.')
            start=min(int(n['first_seen']*1000)//STEP*STEP-12*STEP for n in candidates)
            end=now//STEP*STEP
            try:bars=historical(self.get,'5m',start,end,now_ms=now,max_bars=700)
            except Exception as e:return dict(status='unavailable',rows=[],error=type(e).__name__)
            index={r['t']:r for r in bars};rows=[]
            for n in candidates:
                anchor=int(n['first_seen']*1000)//STEP*STEP
                before=index.get(anchor-STEP);old=index.get(anchor-12*STEP)
                # Start after the event-containing bar; no mixing pre/post information.
                after=index.get(anchor+STEP)
                row=dict(title=n['title'],source=n.get('source'),first_seen=n['first_seen'],published=n.get('published'),link=n.get('link'),
                         pre_55m_pct=(before['c']/old['c']-1)*100 if before and old else None,after={})
                for minutes in (5,15,60):
                    target=index.get(anchor+minutes*60000)
                    row['after'][str(minutes)]=(target['c']/after['o']-1)*100 if after and target and target['end']<now else None
                rows.append(row)
            self.cached=dict(status='ok',rows=rows,checked=now,scope='BTC spot closed 5m candles around first local observation, not publication/event time. Excludes observation-containing bar; post windows begin next bar. No causal inference; simultaneous news may overlap.')
            self.checked=now
            return self.cached
