import unittest
from backtest import Config,replay,walk_forward,evaluate_metrics
from historical import historical
STEP=300000
def rows(n=500):
    return [dict(t=i*STEP,end=(i+1)*STEP-1,o=100+i*.1,h=101+i*.1,l=99+i*.1,c=100+i*.1,v=1,q=100,b=50) for i in range(n)]
class ReplayTests(unittest.TestCase):
    def test_next_open(self):
        r=replay(rows(),'5m')
        self.assertTrue(r['trades'])
        self.assertTrue(all(t['entry_t']>t['signal_t'] for t in r['trades']))
    def test_costs(self):
        a=replay(rows(),'5m',Config(fee_bps=0,slippage_bps=0))
        b=replay(rows(),'5m',Config(fee_bps=10,slippage_bps=5))
        self.assertGreater(b['metrics']['fees'],0)
        self.assertLess(b['metrics']['final_equity'],a['metrics']['final_equity'])
    def test_no_lookahead(self):
        a=rows();b=rows()
        b[301:]=[dict(x,o=x['o']*2,h=x['h']*2,l=x['l']*2,c=x['c']*2) for x in b[301:]]
        self.assertEqual(replay(a,'5m',end=301),replay(b,'5m',end=301))
    def test_both_hit_stop_first(self):
        r=rows(205);r[200].update(h=200,l=50)
        x=replay(r,'5m')['trades'][0]
        self.assertEqual(x['reason'],'stop_ambiguous')
    def test_invalid_gap(self):
        r=rows();del r[10]
        with self.assertRaises(ValueError):replay(r,'5m')
    def test_drawdown(self):
        m=evaluate_metrics([dict(t=1,equity=120),dict(t=2,equity=90)],[],100)
        self.assertAlmostEqual(m['max_drawdown_pct'],25)
        self.assertIsNone(m['profit_factor']);self.assertIsNone(m['sharpe'])
    def test_folds(self):
        x=walk_forward(rows(600),'5m',[Config(),Config(fast=9,slow=21)],100,50)
        self.assertEqual(len(x['folds']),6)
        for f in x['folds']:self.assertLess(f['train_end'],f['test_start'])
        for a,b in zip(x['folds'],x['folds'][1:]):self.assertLess(a['test_end'],b['test_start'])
    def test_config(self):
        with self.assertRaises(ValueError):replay(rows(),'5m',Config(allocation=2))
class HistoricalTests(unittest.TestCase):
    def test_paginated(self):
        def get(url,p):
            return [[t,'100','101','99','100','1',t+STEP-1,'100',1,'1','50',0] for t in range(p['startTime'],p['startTime']+p['limit']*STEP,STEP)]
        x=historical(get,'5m',0,1002*STEP,now_ms=1002*STEP)
        self.assertEqual(len(x),1002)
    def test_missing(self):
        with self.assertRaises(ValueError):historical(lambda *a:[],'5m',0,STEP,now_ms=STEP)

class TrailingReplayTests(unittest.TestCase):
    def test_next_bar_ratchet(self):
        r=rows(203)
        # Initial entry at 120, distance 4; first close 125 activates stop at 121.
        r[200].update(o=120,h=126,l=119,c=125)
        r[201].update(o=125,h=126,l=120,c=122)
        r[202].update(o=122,h=123,l=121,c=122)
        c=Config(trailing=True,fee_bps=0,slippage_bps=0)
        x=replay(r,'5m',c)['trades'][0]
        self.assertEqual(x['reason'],'trailing_stop')
        self.assertEqual(x['exit_t'],r[201]['t'])
        self.assertAlmostEqual(x['exit'],121)
        self.assertEqual(replay(r,'5m',Config(fee_bps=0,slippage_bps=0))['trades'][0]['reason'],'end_of_window')
    def test_high_alone_no_activation(self):
        r=rows(201);r[200].update(o=120,h=126,l=119,c=120)
        t=replay(r,'5m',Config(trailing=True,fee_bps=0,slippage_bps=0))['trades'][0]
        self.assertFalse(t['trailing_active'])
        self.assertEqual(t['initial_stop'],t['final_stop'])
    def test_stop_priority_unchanged(self):
        r=rows(201);r[200].update(h=200,l=50)
        self.assertEqual(replay(r,'5m',Config(trailing=True))['trades'][0]['reason'],'stop_ambiguous')
    def test_gap_trailing(self):
        r=rows(202);r[200].update(o=120,h=126,l=119,c=125);r[201].update(o=119,h=120,l=118,c=119)
        t=replay(r,'5m',Config(trailing=True,fee_bps=0,slippage_bps=0))['trades'][0]
        self.assertEqual(t['reason'],'gap_trailing_stop');self.assertEqual(t['exit'],119)
