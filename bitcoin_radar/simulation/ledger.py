"""Local simulated spot ledger. Does not contact a trading endpoint."""
import sqlite3,time,math,re,json
from contextlib import closing
from decimal import Decimal,InvalidOperation

INITIAL=Decimal('10000')
FEE=Decimal('.001')
SLIP=Decimal('.0005')
def dec(x):
    try:d=Decimal(str(x))
    except (ValueError,InvalidOperation):raise ValueError('invalid numeric input')
    if not d.is_finite():raise ValueError('nonfinite value')
    return d

class PaperLedger:
    def __init__(self,path,clock=time.time):
        self.path=str(path);self.clock=clock
        with closing(self.db()) as db,db:
            db.execute('CREATE TABLE IF NOT EXISTS account (id INTEGER PRIMARY KEY CHECK(id=1), cash TEXT NOT NULL, qty TEXT NOT NULL, basis TEXT NOT NULL)')
            db.execute('INSERT OR IGNORE INTO account VALUES (1,?,?,?)',(str(INITIAL),'0','0'))
            db.execute('CREATE TABLE IF NOT EXISTS position_plan (id INTEGER PRIMARY KEY CHECK(id=1), payload TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS closed_plans (exit_id TEXT PRIMARY KEY, payload TEXT NOT NULL, pnl REAL NOT NULL, closed REAL NOT NULL, reason TEXT NOT NULL)')
            db.execute('CREATE TABLE IF NOT EXISTS risk_state (id INTEGER PRIMARY KEY CHECK(id=1), peak REAL NOT NULL)')
            db.execute('INSERT OR IGNORE INTO risk_state VALUES (1,10000)')
            db.execute('CREATE TABLE IF NOT EXISTS fills (id TEXT PRIMARY KEY, time REAL NOT NULL, side TEXT NOT NULL, amount TEXT NOT NULL, price TEXT NOT NULL, qty TEXT NOT NULL, fee TEXT NOT NULL, cash TEXT NOT NULL, basis TEXT NOT NULL, pnl TEXT, book_id TEXT NOT NULL)')
    def db(self):return sqlite3.connect(self.path,timeout=10)
    def top(self,live):
        book=live.get('book') if isinstance(live,dict) else None
        if not book or live.get('status')!='live' or book.get('type')!='WebSocket synchronized spot book':raise ValueError('fresh synchronized book required')
        age=self.clock()-book.get('received_ms',0)/1000
        if not 0<=age<=2 or not 0<=book.get('age_seconds',99)+age<=2:raise ValueError('stale book')
        bid,bq=map(dec,book['bids'][0]);ask,aq=map(dec,book['asks'][0])
        if not 0<bid<ask or min(bq,aq)<=0:raise ValueError('invalid book')
        if book.get('last_update_id') is None:raise ValueError('unknown book sequence')
        return book,bid,bq,ask,aq
    def place(self,side,amount,request_id,live,*,plan=None,limits=None,exit_reason=None):
        if side not in ('buy','sell') or not isinstance(request_id,str) or not re.fullmatch(r'[a-zA-Z0-9_-]{16,80}',request_id):raise ValueError('invalid request')
        amount=dec(amount) if side=='buy' else Decimal(0)
        if side=='buy' and not 10<=amount<=INITIAL:raise ValueError('buy budget must be 10–10000 USDT')
        with closing(self.db()) as db,db:
            db.row_factory=sqlite3.Row;db.execute('BEGIN IMMEDIATE')
            old=db.execute('SELECT * FROM fills WHERE id=?',(request_id,)).fetchone()
            if old:
                if old['side']!=side or dec(old['amount'])!=amount:raise ValueError('request ID collision')
                return dict(old)
            book,bid,bq,ask,aq=self.top(live)
            cash,qty,basis=map(dec,db.execute('SELECT cash,qty,basis FROM account WHERE id=1').fetchone())
            pnl=None
            if plan is not None:
                if side!='buy' or limits is None or qty!=0:raise ValueError('planned entry requires flat account')
                expected=ask*(1+SLIP)
                if abs(dec(plan['entry_price'])-expected)>expected*Decimal('0.00000001') or not 0<dec(plan['stop'])<expected<dec(plan['target']):raise ValueError('invalid position plan')
                if self._limit_status(db,float(cash),limits,True)['reasons']:raise ValueError('virtual risk limit')
                if amount>cash*dec(limits.max_allocation):raise ValueError('virtual exposure limit')
                modeled=amount*(1-dec(plan['stop'])*(1-SLIP)*(1-FEE)/(expected*(1+FEE)))
                if modeled>cash*dec(limits.risk_fraction)+Decimal('0.000001'):raise ValueError('virtual risk budget exceeded')
            if side=='buy':
                if plan is None and db.execute('SELECT 1 FROM position_plan WHERE id=1').fetchone():raise ValueError('cannot add to planned position')
                if amount>cash:raise ValueError('insufficient virtual cash')
                price=ask*(1+SLIP);filled=amount/(price*(1+FEE))
                if filled>aq:raise ValueError('insufficient observed top-level liquidity')
                fee=filled*price*FEE;cash-=amount;qty+=filled;basis+=amount
            else:
                if qty<=0:raise ValueError('no virtual BTC position')
                price=bid*(1-SLIP);filled=qty
                if filled>bq:raise ValueError('insufficient observed top-level liquidity')
                fee=filled*price*FEE;proceeds=filled*price-fee;cash+=proceeds;pnl=proceeds-basis;qty=Decimal(0);basis=Decimal(0)
            db.execute('UPDATE account SET cash=?,qty=?,basis=? WHERE id=1',(str(cash),str(qty),str(basis)))
            values=(request_id,self.clock(),side,str(amount),str(price),str(filled),str(fee),str(cash),str(basis),str(pnl) if pnl is not None else None,str(book['last_update_id']))
            db.execute('INSERT INTO fills VALUES (?,?,?,?,?,?,?,?,?,?,?)',values)
            if plan is not None:
                db.execute('INSERT INTO position_plan VALUES (1,?)',(json.dumps(dict(plan,entry_id=request_id),allow_nan=False),))
            elif side=='sell':
                row=db.execute('SELECT payload FROM position_plan WHERE id=1').fetchone()
                if row:
                    db.execute('INSERT INTO closed_plans VALUES (?,?,?,?,?)',(request_id,row[0],float(pnl),self.clock(),exit_reason or 'manual'))
                    db.execute('DELETE FROM position_plan WHERE id=1')
            return dict(db.execute('SELECT * FROM fills WHERE id=?',(request_id,)).fetchone())
    def advance_trailing(self,entry_id,live):
        """Update only the same existing plan, from fresh executable bid samples."""
        with closing(self.db()) as db,db:
            db.execute('BEGIN IMMEDIATE')
            row=db.execute('SELECT payload FROM position_plan WHERE id=1').fetchone()
            if not row:return None
            p=json.loads(row[0])
            if p.get('entry_id')!=entry_id or p.get('trailing_enabled') is not True:return None
            _,bid,bq,_,_=self.top(live)
            qty=dec(db.execute('SELECT qty FROM account WHERE id=1').fetchone()[0])
            if qty<=0 or qty>bq:return None
            b=float(bid)
            # Do not change stop after its trigger or the fixed target is observed.
            if b<=p['stop'] or b>=p['target']:return p
            peak=max(p['peak_bid'],b)
            distance=p['trailing_distance']
            active=p['trailing_active'] or peak>=p['entry_price']+distance
            stop=max(p['stop'],peak-distance) if active else p['stop']
            if peak!=p['peak_bid'] or active!=p['trailing_active'] or stop!=p['stop']:
                p.update(peak_bid=peak,trailing_active=active,stop=stop)
                db.execute('UPDATE position_plan SET payload=? WHERE id=1',(json.dumps(p,allow_nan=False),))
            return p
    def has_fill(self,id):
        with closing(self.db()) as db,db:return db.execute('SELECT 1 FROM fills WHERE id=?',(id,)).fetchone() is not None
    def latest_buy_id(self):
        with closing(self.db()) as db,db:
            r=db.execute("SELECT id FROM fills WHERE side='buy' ORDER BY time DESC,rowid DESC LIMIT 1").fetchone()
        return r[0] if r else None
    def _limit_status(self,db,equity,limits,update):
        from bitcoin_radar.simulation.limits import gate,utc_start
        now=self.clock();start=utc_start(now)
        peak=db.execute('SELECT peak FROM risk_state WHERE id=1').fetchone()[0]
        if equity is not None and math.isfinite(equity):
            peak=max(peak,equity)
            if update:db.execute('UPDATE risk_state SET peak=? WHERE id=1',(peak,))
        day_pnl=sum((dec(r[0]) for r in db.execute('SELECT pnl FROM fills WHERE pnl IS NOT NULL AND time>=? AND time<=?',(start,now))),Decimal(0))
        entries=db.execute("SELECT COUNT(*) FROM fills WHERE side='buy' AND time>=? AND time<=?",(start,now)).fetchone()[0]
        last_exit=db.execute("SELECT MAX(time) FROM fills WHERE side='sell'").fetchone()[0]
        return dict(peak=peak,utc_realized_pnl=float(day_pnl),utc_entries=entries,last_exit=last_exit,reasons=gate(equity,peak,float(day_pnl),entries,last_exit,now,limits))
    def limit_status(self,equity,limits,update=False):
        with closing(self.db()) as db,db:
            if update:db.execute('BEGIN IMMEDIATE')
            return self._limit_status(db,equity,limits,update)
    def strategy_performance(self):
        groups={}
        with closing(self.db()) as db,db:
            for raw,pnl in db.execute('SELECT payload,pnl FROM closed_plans'):
                k=json.loads(raw)['strategy'];g=groups.setdefault(k,dict(strategy=k,closed=0,net_pnl=0.,wins=0));g['closed']+=1;g['net_pnl']+=pnl;g['wins']+=int(pnl>0)
        return sorted(groups.values(),key=lambda g:g['strategy'])
    def report(self,live):
        with closing(self.db()) as db,db:
            db.execute('BEGIN')
            db.row_factory=sqlite3.Row
            cash,qty,basis=map(dec,db.execute('SELECT cash,qty,basis FROM account WHERE id=1').fetchone())
            trades=[dict(r) for r in db.execute('SELECT * FROM fills ORDER BY time DESC,rowid DESC LIMIT 100')]
            plan_row=db.execute('SELECT payload FROM position_plan WHERE id=1').fetchone()
            plan=json.loads(plan_row[0]) if plan_row else None
            realized=sum((dec(r[0]) for r in db.execute('SELECT pnl FROM fills WHERE pnl IS NOT NULL')),Decimal(0))
        mark=None
        try:
            _,bid,bq,_,_=self.top(live)
            if qty<=bq:mark=qty*bid*(1-SLIP)*(1-FEE)
        except (ValueError,KeyError,TypeError,IndexError):pass
        if qty==0:mark=Decimal(0)
        return dict(position_plan=plan,initial_cash=float(INITIAL),cash=float(cash),qty=float(qty),cost_basis=float(basis),
                    equity=float(cash+mark) if mark is not None else None,realized_pnl=float(realized),
                    unrealized_pnl=float(mark-basis) if mark is not None else None,fee_bps=10,slippage_bps=5,
                    fills=trades,scope='Virtual spot fills, single best quote with assumed slippage; not guaranteed market execution.')
