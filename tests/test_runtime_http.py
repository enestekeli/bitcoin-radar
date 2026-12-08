import json,tempfile,threading,time,unittest
from pathlib import Path
from urllib.request import urlopen
from urllib.error import HTTPError
from unittest.mock import patch
from http.server import ThreadingHTTPServer
import app
from alerts import AlertStore
from risk_monitor import RiskMonitor
from runtime_metrics import RuntimeMetrics
class RuntimeHTTPTests(unittest.TestCase):
    def test_real_handlers(self):
        with tempfile.TemporaryDirectory() as d:
            now=[1800000000.]
            store=AlertStore(Path(d)/'a.db',lambda:now[0])
            risk=RiskMonitor(store,lambda:None,lambda:now[0])
            risk.observe({});now[0]+=60;risk.observe({})
            metrics=RuntimeMetrics()
            with patch('app.ALERTS',store),patch('app.RISK_MONITOR',risk),patch('app.METRICS',metrics),patch('runtime_metrics.METRICS',metrics):
                server=ThreadingHTTPServer(('127.0.0.1',0),app.Handler)
                t=threading.Thread(target=server.serve_forever,daemon=True);t.start()
                base='http://127.0.0.1:'+str(server.server_port)
                def get(path):
                    with urlopen(base+path,timeout=5) as r:return json.load(r)
                try:
                    a=get('/api/alerts');self.assertEqual(a['btc_risk']['confirmed'],'insufficient')
                    self.assertEqual(a['items'][0]['kind'],'btc_risk_change')
                    with self.assertRaises(HTTPError):get('/missing?secret=fixture')
                    m=get('/api/runtime')
                    self.assertEqual(m['routes'][0]['route'],'GET /api/alerts')
                    self.assertEqual(m['routes'][1]['route'],'GET other')
                    self.assertEqual(m['routes'][1]['client_errors'],1)
                    self.assertNotIn('secret',json.dumps(m))
                finally:server.shutdown();server.server_close();t.join(timeout=5)
