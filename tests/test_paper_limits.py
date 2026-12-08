import unittest,tempfile
from pathlib import Path
from paper_limits import Limits,gate
from auto_paper import AutoPaper
from engine import analyze

class LimitTests(unittest.TestCase):
    def test_guards(self):
        self.assertEqual(len(gate(9400,10000,-201,6,900,1000,Limits())),4)
    def test_invalid(self):
        with self.assertRaises(ValueError):Limits(risk_fraction=.5)
class AdaptivePaperTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'auto.db';self.now=1800000000.;self.bid=100.;self.ask=100.01
        self.auto=AutoPaper(self.path,lambda:{},self.live,clock=lambda:self.now)
    def live(self):
        return dict(status='live',book=dict(type='WebSocket synchronized spot book',received_ms=int(self.now*1000),age_seconds=.1,bids=[[self.bid,100]],asks=[[self.ask,100]],last_update_id=1))
    def market(self):
        return dict(selected=dict(interval='15m',last_close_ms=int(self.now*1000)-1,price=100,atr=.5,strategy_signals={'adaptive':dict(entry=True,strategy='breakout',regime='trending'),'breakout':dict(exit=False)}),analysis=dict(as_of_ms=int(self.now*1000),assessment='reviewable',technical_bias='bullish',risk=dict(level='low'),blockers=[],missing=[]))
    def test_restart_and_exit_without_analysis(self):
        self.assertEqual(self.auto.evaluate(self.market())['side'],'buy')
        a=self.auto.report()['account'];plan=a['position_plan'];self.assertEqual(plan['strategy'],'breakout');self.assertLessEqual(plan['modeled_risk'],50.00001)
        self.auto=AutoPaper(self.path,lambda:{},self.live,clock=lambda:self.now)
        self.assertEqual(self.auto.report()['account']['position_plan'],plan)
        self.bid=98;self.ask=98.01
        self.assertEqual(self.auto.check_open()['reason'],'sampled ATR stop')
        self.assertIsNone(self.auto.report()['account']['position_plan'])
        self.assertEqual(self.auto.report()['performance'][0]['strategy'],'breakout')
    def test_entry_drift(self):
        self.ask=101
        self.assertEqual(self.auto.evaluate(self.market())['reason'],'entry quote drift')
    def test_no_entry_without_policy(self):
        m=self.market();m['selected']['strategy_signals']={}
        self.assertEqual(self.auto.evaluate(m)['reason'],'adaptive policy abstained')
    def test_pinned_exit(self):
        self.auto.evaluate(self.market());self.now+=901
        m=self.market();m['selected']['interval']='5m';m['selected']['strategy_signals']={'breakout':{'exit':True}}
        self.assertEqual(self.auto.evaluate(m)['state'],'hold')
        m['frames']=[dict(interval='15m',last_close_ms=int(self.now*1000)-1,strategy_signals={'breakout':{'exit':True}})]
        self.assertEqual(self.auto.evaluate(m)['side'],'sell')
    def test_stale_exit_blocked(self):
        self.auto.evaluate(self.market());self.bid=98;self.ask=98.01
        self.auto.live_fetch=lambda:{'status':'stale'}
        self.assertEqual(self.auto.check_open()['state'],'skip')
        self.assertIsNotNone(self.auto.report()['account']['position_plan'])
    def test_cooldown_persistent(self):
        self.auto.evaluate(self.market());self.bid=98;self.ask=98.01;self.auto.check_open()
        self.now+=10;self.bid=100;self.ask=100.01
        a=AutoPaper(self.path,lambda:{},self.live,clock=lambda:self.now)
        self.assertIn('cooldown',a.evaluate(self.market())['reason'])
    def test_no_duplicate_after_exit(self):
        self.auto.evaluate(self.market());self.bid=98;self.ask=98.01;self.auto.check_open()
        self.assertEqual(len(self.auto.report()['account']['fills']),2)
        self.assertEqual(self.auto.check_open()['state'],'flat')
    def test_signal_generated(self):
        rows=[dict(t=(i-250)*300000+1800000000000,end=(i-249)*300000+1799999999999,o=100+i*.1,c=100+i*.1,h=100+i*.1+.01,l=100+i*.1-.01,v=1,q=100,b=50) for i in range(250)]
        f=analyze(rows,'5m',1800000000000)
        self.assertEqual(set(f['strategy_signals']),{'trend','mean_reversion','breakout','adaptive'})
        self.assertTrue(f['strategy_signals']['adaptive']['entry'])

    def test_plan_and_fill_atomic_rejection(self):
        from paper_limits import Limits
        p=self.auto.ledger
        plan=dict(strategy='trend',entry_price=self.ask*1.0005,stop=1,target=200)
        with self.assertRaises(ValueError):p.place('buy',1000,'atomic_invalid_0001',self.live(),plan=plan,limits=Limits())
        a=p.report(self.live())
        self.assertEqual(a['cash'],10000);self.assertEqual(a['fills'],[]);self.assertIsNone(a['position_plan'])
    def test_cannot_add_unplanned(self):
        self.auto.evaluate(self.market())
        with self.assertRaises(ValueError):self.auto.ledger.place('buy',100,'unplanned_add_0001',self.live())
        self.assertEqual(len(self.auto.report()['account']['fills']),1)
    def test_peak_persistence(self):
        from paper_limits import Limits
        self.auto.ledger.limit_status(11000,Limits(),update=True)
        a=AutoPaper(self.path,lambda:{},self.live,clock=lambda:self.now)
        self.assertEqual(a.report()['limit_status']['peak'],11000)
        self.assertIn('drawdown',a.evaluate(self.market())['reason'])

    def test_trailing_persists_and_never_retreats(self):
        self.auto=AutoPaper(self.path,lambda:{},self.live,clock=lambda:self.now,limits=Limits(trailing=True))
        self.auto.evaluate(self.market())
        p=self.auto.report()['account']['position_plan']
        self.assertFalse(p['trailing_active'])
        self.bid=101.5;self.ask=101.51
        self.auto.check_open()
        p=self.auto.report()['account']['position_plan']
        self.assertTrue(p['trailing_active']);self.assertAlmostEqual(p['stop'],100.5)
        self.auto=AutoPaper(self.path,lambda:{},self.live,clock=lambda:self.now)
        self.bid=101.2;self.ask=101.21;self.auto.check_open()
        self.assertEqual(self.auto.report()['account']['position_plan']['stop'],p['stop'])
        self.bid=100.4;self.ask=100.41
        self.assertEqual(self.auto.check_open()['reason'],'sampled trailing stop')
    def test_trailing_opt_in_only(self):
        self.auto.evaluate(self.market())
        self.bid=101.5;self.ask=101.51;self.auto.check_open()
        self.assertFalse(self.auto.report()['account']['position_plan'].get('trailing_enabled',False))
