import tempfile,unittest
from pathlib import Path
from alerts import AlertStore
from risk_monitor import RiskMonitor,classify
class RiskMonitorTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.now=1800000000.;self.store=AlertStore(Path(self.tmp.name)/'a.db',lambda:self.now)
        self.m=RiskMonitor(self.store,lambda:None,lambda:self.now)
    def data(self,level='low',assessment='reviewable'):
        return dict(analysis=dict(as_of_ms=int(self.now*1000),risk={'level':level},assessment=assessment,missing=[]))
    def test_debounce_and_restart(self):
        self.assertFalse(self.m.observe(self.data()))
        self.now+=60;self.assertFalse(self.m.observe(self.data()))
        self.now+=60;self.assertFalse(self.m.observe(self.data('high','caution')))
        self.m=RiskMonitor(self.store,lambda:None,lambda:self.now)
        self.now+=60;self.assertTrue(self.m.observe(self.data('high','caution')))
        self.now+=60;self.assertFalse(self.m.observe(self.data('high','caution')))
        self.assertEqual(len(self.store.report()['items']),1)
    def test_stale_and_duplicate(self):
        x=self.data();self.now+=11
        self.assertEqual(classify(x,self.now),'insufficient')
        self.m.observe({});self.m.observe({})
        self.assertEqual(self.m.report()['consecutive'],1)
        self.now+=60;self.assertTrue(self.m.observe({}))
    def test_gap_resets(self):
        self.m.observe({});self.now+=181
        self.assertFalse(self.m.observe({}));self.assertEqual(self.m.report()['consecutive'],1)
    def test_cooldown(self):
        self.m.observe({});self.now+=60;self.m.observe({})
        self.now+=60;self.m.observe(self.data());self.now+=60
        self.assertFalse(self.m.observe(self.data()))
        self.assertEqual(self.m.report()['confirmed'],'insufficient')
        for _ in range(3):
            self.now+=60;self.m.observe(self.data())
        self.assertEqual(self.m.report()['confirmed'],'reviewable')
        self.assertEqual(len(self.store.report()['items']),2)
