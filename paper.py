"""Local simulated spot ledger. Does not contact a trading endpoint."""
import sqlite3,time,math,re,json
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
        with self.db() as db:
            db.execute('CREATE TABLE IF NOT EXISTS account (id INTEGER PRIMARY KEY CHECK(id=1), cash TEXT NOT NULL, qty TEXT NOT NULL, basis TEXT NOT NULL)')
            db.execute('INSERT OR IGNORE INTO account VALUES (1,?,?,?)',(str(INITIAL),'0','0'))
            db.execute('CREATE TABLE IF NOT EXISTS fills (id TEXT PRIMARY KEY, time REAL NOT NULL, side TEXT NOT NULL, amount TEXT NOT NULL, price TEXT NOT NULL, qty TEXT NOT NULL, fee TEXT NOT NULL, cash TEXT NOT NULL, basis TEXT NOT NULL, pnl TEXT, book_id TEXT NOT NULL)')
    def db(self):return sqlite3.connect(self.path,timeout=10)
    def top(self,live):
        book=live.get('book') if isinstance(live,dict) else None
        if not book or live.get('status')!='live' or book.get('type')!='WebSocket synchronized spot book':raise ValueError('fresh synchronized book required')
        age=self.clock()-book.get('received_ms',0)/1000
        if not 0<=age<=2 or not 0<=book.get('age_seconds',99)<=2:raise ValueError('stale book')
        bid,bq=map(dec,book['bids'][0]);ask,aq=map(dec,book['asks'][0])
        if not 0<bid<ask or min(bq,aq)<=0:raise ValueError('invalid book')
        if book.get('last_update_id') is None:raise ValueError('unknown book sequence')
        return book,bid,bq,ask,aq
    def place(self,side,amount,request_id,live):
        if side not in ('buy','sell') or not isinstance(request_id,str) or not re.fullmatch(r'[a-zA-Z0-9_-]{16,80}',request_id):raise ValueError('invalid request')
        amount=dec(amount) if side=='buy' else Decimal(0)
        if side=='buy' and not 10<=amount<=INITIAL:raise ValueError('buy budget must be 10–10000 USDT')
        with self.db() as db:
            db.row_factory=sqlite3.Row;db.execute('BEGIN IMMEDIATE')
            old=db.execute('SELECT * FROM fills WHERE id=?',(request_id,)).fetchone()
            if old:
                if old['side']!=side or dec(old['amount'])!=amount:raise ValueError('request ID collision')
                return dict(old)
            book,bid,bq,ask,aq=self.top(live)
            cash,qty,basis=map(dec,db.execute('SELECT cash,qty,basis FROM account WHERE id=1').fetchone())
            pnl=None
            if side=='buy':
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
            return dict(db.execute('SELECT * FROM fills WHERE id=?',(request_id,)).fetchone())
    def report(self,live):
        with self.db() as db:
            db.row_factory=sqlite3.Row
            cash,qty,basis=map(dec,db.execute('SELECT cash,qty,basis FROM account WHERE id=1').fetchone())
            trades=[dict(r) for r in db.execute('SELECT * FROM fills ORDER BY time DESC,rowid DESC LIMIT 100')]
            realized=sum((dec(r[0]) for r in db.execute('SELECT pnl FROM fills WHERE pnl IS NOT NULL')),Decimal(0))
        mark=None
        try:
            _,bid,bq,_,_=self.top(live)
            if qty<=bq:mark=qty*bid*(1-SLIP)*(1-FEE)
        except (ValueError,KeyError,TypeError,IndexError):pass
        if qty==0:mark=Decimal(0)
        return dict(initial_cash=float(INITIAL),cash=float(cash),qty=float(qty),cost_basis=float(basis),
                    equity=float(cash+mark) if mark is not None else None,realized_pnl=float(realized),
                    unrealized_pnl=float(mark-basis) if mark is not None else None,fee_bps=10,slippage_bps=5,
                    fills=trades,scope='Virtual spot fills, single best quote with assumed slippage; not guaranteed market execution.')
