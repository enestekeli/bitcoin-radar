import unittest
from trade_costs import geometry
from backtest import Config,replay
from test_backtest import rows
class CostTests(unittest.TestCase):
    def test_cost_filter(self):
        a=geometry(100,100,.3,2)
        self.assertFalse(a['eligible']);self.assertAlmostEqual(a['round_trip_cost_bps'],29.955,places=2)
        self.assertTrue(geometry(100,100,1,2)['eligible'])
    def test_spread(self):
        a=geometry(100,100,1,2);b=geometry(100,99.9,1,2)
        self.assertGreater(b['round_trip_cost_bps'],a['round_trip_cost_bps'])
    def test_zero_cost(self):
        r=geometry(100,100,1,2,0,0)
        self.assertTrue(r['eligible']);self.assertIsNone(r['target_to_cost']);self.assertEqual(r['net_reward_risk'],2)
    def test_invalid(self):
        with self.assertRaises(ValueError):geometry(100,101,1,2)
    def test_replay_filter(self):
        r=rows(205)
        for x in r:x.update(h=x['c']+.05,l=x['c']-.05)
        a=replay(r,'5m',Config(min_target_cost_multiple=4))
        self.assertGreater(a['metrics']['cost_rejections'],0)
        self.assertEqual(a['metrics']['trade_count'],0)
        self.assertGreater(replay(r,'5m')['metrics']['trade_count'],0)
    def test_net_stop_exact(self):
        r=geometry(100,100,1,2)
        self.assertAlmostEqual(r['net_reward_risk'],r['target_net_bps']/r['stop_loss_bps'])
