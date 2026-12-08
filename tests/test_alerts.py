import tempfile,unittest
from pathlib import Path
from alerts import AlertStore,liquidity_event,Telegram
class Sink:
    def __init__(self,fail=False):self.messages=[];self.fail=fail
    def send(self,text):
        self.messages.append(text)
        if self.fail:raise OSError()
class AlertTests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.addCleanup(self.tmp.cleanup)
        self.path=Path(self.tmp.name)/'alerts.db';self.now=1800000000
    def test_dedup_and_restart(self):
        s=AlertStore(self.path,lambda:self.now)
        self.assertTrue(s.emit('risk','key','message'));self.assertFalse(s.emit('risk','key','message'))
        s=AlertStore(self.path,lambda:self.now)
        self.assertEqual(len(s.report()['items']),1);self.assertEqual(s.report()['items'][0]['delivery'],'local_only')
    def test_send_once(self):
        sink=Sink();s=AlertStore(self.path,lambda:self.now,sink)
        s.emit('risk','key','message');self.assertTrue(s.deliver_one());self.assertFalse(s.deliver_one())
        self.assertEqual(len(sink.messages),1);self.assertEqual(s.report()['items'][0]['delivery'],'sent')
    def test_unknown_not_retried(self):
        sink=Sink(True);s=AlertStore(self.path,lambda:self.now,sink)
        s.emit('risk','key','message');s.deliver_one()
        s=AlertStore(self.path,lambda:self.now,sink);self.assertFalse(s.deliver_one())
        self.assertEqual(s.report()['items'][0]['delivery'],'unknown')
    def test_expire(self):
        sink=Sink();s=AlertStore(self.path,lambda:self.now,sink)
        s.emit('risk','key','message');self.now+=901
        self.assertFalse(s.deliver_one());self.assertEqual(s.report()['items'][0]['delivery'],'expired')
    def test_liquidity_same_pool(self):
        a={'pool':'x','liquidity':100000};b={'pool':'x','liquidity':60000}
        self.assertIsNotNone(liquidity_event('base','abc',a,b,self.now,self.now))
        self.assertIsNone(liquidity_event('base','abc',a,dict(b,pool='y'),self.now,self.now))
        self.assertIsNone(liquidity_event('base','abc',a,b,self.now,self.now-301))
    def test_config_validation(self):
        with self.assertRaises(ValueError):Telegram('bad','1')
