"""Opt-in local-only spot simulation using a separate ledger and explicit gates."""
import threading,time
from paper import PaperLedger

class AutoPaper:
    def __init__(self,path,market_fetch,live_fetch,enabled=False,clock=time.time,interval=60):
        self.ledger=PaperLedger(path,clock=clock)
        self.market_fetch=market_fetch;self.live_fetch=live_fetch;self.enabled=enabled
        self.clock=clock;self.interval=interval;self.stop_event=threading.Event();self.thread=None
        self.lock=threading.Lock();self.last=dict(state='idle' if enabled else 'disabled')
    def evaluate(self,m):
        a=m.get('analysis') or {};f=m.get('selected') or {};now=self.clock()
        if not a or not 0<=now-a.get('as_of_ms',0)/1000<=5:return dict(state='skip',reason='stale or missing analysis')
        live=self.live_fetch();account=self.ledger.report(live)
        if account['equity'] is None:return dict(state='skip',reason='fresh mark unavailable')
        # Fixed illustrative policy. Never add to an existing position.
        in_position=account['qty']>0
        risk=a.get('risk',{})
        if in_position:
            basis=account['cost_basis'];pnl=account['unrealized_pnl']
            exit_reason='simulated loss threshold' if basis>0 and pnl/basis<=-.02 else 'simulated gain threshold' if basis>0 and pnl/basis>=.04 else 'technical direction changed' if a.get('technical_bias')=='bearish' and a.get('assessment')!='insufficient_data' else None
            if not exit_reason:return dict(state='hold',reason='existing virtual position')
            side='sell';amount=0;reason=exit_reason
        else:
            if a.get('assessment')!='reviewable' or a.get('technical_bias')!='bullish' or risk.get('level')!='low' or a.get('blockers') or a.get('missing'):return dict(state='skip',reason='entry gates not met')
            if account['equity']<=9500:return dict(state='skip',reason='virtual account loss guard')
            amount=min(100,account['cash'])
            if amount<10:return dict(state='skip',reason='virtual cash insufficient')
            side='buy';reason='fixed illustrative trend policy'
        interval=f.get('interval','');close=f.get('last_close_ms')
        if interval not in ('1m','3m','5m','15m','30m','1h','4h','1d','1w') or type(close) is not int:return dict(state='skip',reason='invalid candle identity')
        id='auto_'+side+'_'+interval+'_'+str(close)
        # Ledger idempotency survives restart. A duplicate does not produce a new fill.
        if any(x['id']==id for x in account['fills']):return dict(state='skip',reason='candle already processed')
        fill=self.ledger.place(side,amount,id,live)
        return dict(state='virtual_fill',side=side,reason=reason,fill=fill)
    def run(self):
        while not self.stop_event.is_set():
            try:r=self.evaluate(self.market_fetch())
            except Exception as e:r=dict(state='skip',reason=type(e).__name__)
            with self.lock:self.last=dict(r,checked_epoch=self.clock())
            if self.stop_event.wait(self.interval):break
    def start(self):
        if not self.enabled or self.thread and self.thread.is_alive():return
        self.stop_event.clear();self.thread=threading.Thread(target=self.run,daemon=True,name='auto-paper');self.thread.start()
    def stop(self):
        self.stop_event.set()
        if self.thread:self.thread.join(timeout=2)
    def report(self):
        with self.lock:last=dict(self.last)
        return dict(enabled=self.enabled,last=last,account=self.ledger.report(self.live_fetch()),
                    scope='Separate virtual spot account, fixed 100 USDT entry, illustrative 2% loss / 4% gain checks on marked position, 5% initial-equity entry guard. Checks are sampled, not guaranteed stop fills. No real orders or validated strategy.')
