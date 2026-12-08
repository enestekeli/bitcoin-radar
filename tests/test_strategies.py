import unittest
from dataclasses import replace
from strategies import policy,position_budget
from engine import ema,rsi,wilder
from backtest import Config,replay,walk_forward
from test_backtest import rows

class StrategyTests(unittest.TestCase):
    def test_breakout_prior_channel(self):
        r=rows(250);j=220
        r[j].update(o=122,h=130,l=121,c=129)
        c=[x['c'] for x in r];a=[1.]*len(r)
        p=policy(r,j,ema(c,21),ema(c,50),a,rsi(c),'breakout')
        self.assertTrue(p['entry'])
    def test_mean_reversion(self):
        r=rows(250)
        for i,x in enumerate(r):
            p=100 if i<220 else 100-(i-219)*.5
            x.update(o=p,c=p,h=p+1,l=p-1)
        c=[x['c'] for x in r]
        p=policy(r,220,ema(c,21),ema(c,50),[1.]*len(r),rsi(c),'mean_reversion')
        self.assertTrue(p['entry'])
    def test_all_causal(self):
        a=rows();b=rows()
        b[301:]=[dict(x,o=x['o']*2,h=x['h']*2,l=x['l']*2,c=x['c']*2) for x in b[301:]]
        for kind in ('trend','mean_reversion','breakout','adaptive'):
            c=Config(strategy=kind,risk_fraction=.005)
            self.assertEqual(replay(a,'5m',c,end=301),replay(b,'5m',c,end=301))
    def test_risk_budget_includes_cost(self):
        b=position_budget(10000,10000,100,5,.001,.0005,.25,.005)
        qty=b/(100*1.001)
        self.assertLessEqual(qty*(100*1.001-95*.9995*.999),50.000001)
        self.assertLessEqual(b,2500)
    def test_wider_stop_reduces_budget(self):
        a=position_budget(10000,10000,100,5,.001,.0005,.25,.005)
        b=position_budget(10000,10000,100,10,.001,.0005,.25,.005)
        self.assertLess(b,a)
    def test_trade_identity(self):
        r=replay(rows(),'5m',Config(strategy='trend',risk_fraction=.005))
        self.assertTrue(r['trades'])
        self.assertTrue(all(t['strategy']=='trend' and t['signal_t']<t['entry_t'] for t in r['trades']))
    def test_invalid_config(self):
        for c in (Config(strategy='bad'),Config(risk_fraction=.5)):
            with self.assertRaises(ValueError):c.validate()
    def test_adaptive_volatile_flat(self):
        r=rows(250);c=[x['c'] for x in r]
        p=policy(r,220,ema(c,21),ema(c,50),[20.]*len(r),rsi(c),'adaptive')
        self.assertEqual(p['strategy'],'flat')
    def test_walk_forward_grid(self):
        x=walk_forward(rows(600),'5m',[Config(strategy=k) for k in ('trend','mean_reversion','breakout','adaptive')],100,50)
        self.assertTrue(x['folds'])
        self.assertTrue(all(f['train_end']<f['test_start'] for f in x['folds']))

    def test_abstain_and_fixed_benchmark(self):
        from research import compare_strategies
        from test_research import get,NOW
        x=compare_strategies(get,'1h',14,.005,NOW)
        self.assertEqual(len(x['results']),4)
        wf=x['walk_forward']
        self.assertTrue(wf['folds'])
        self.assertEqual(wf['abstained_folds'],len(wf['folds']))
        self.assertEqual(wf['metrics']['trade_count'],0)
        self.assertEqual(wf['metrics']['final_equity'],10000)
        self.assertEqual(len(wf['fixed_benchmarks']),4)
        self.assertTrue(all(b['metrics']['trade_count']==0 for b in wf['fixed_benchmarks']))
    def test_no_complete_folds(self):
        from research import compare_strategies
        from test_research import get,NOW
        x=compare_strategies(get,'4h',7,.005,NOW)
        self.assertFalse(x['walk_forward']['folds'])
        self.assertIsNone(x['walk_forward']['metrics'])
        self.assertTrue(all(b['metrics'] is None for b in x['walk_forward']['fixed_benchmarks']))
