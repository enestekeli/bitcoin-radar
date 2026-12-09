import json
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch,Mock
from urllib.request import Request,urlopen
from urllib.error import HTTPError
from http.server import ThreadingHTTPServer
import app
from opportunities import OpportunityLog
from research_mode import shadow_enabled,auto_enabled,local_status

class ResearchModeTests(unittest.TestCase):
    def test_shadow_overrides_inherited_auto(self):
        env={"BITCOIN_RADAR_RESEARCH_SHADOW":"1","BITCOIN_RADAR_AUTO_PAPER":"1"}
        self.assertTrue(shadow_enabled(env))
        self.assertFalse(auto_enabled(env))
        self.assertTrue(auto_enabled({"BITCOIN_RADAR_AUTO_PAPER":"1"}))
        self.assertFalse(auto_enabled({}))
    def test_missing_db_does_not_create_file(self):
        with tempfile.TemporaryDirectory() as d:
            p=Path(d)/"missing.db"
            r=local_status(p,None,{"BITCOIN_RADAR_RESEARCH_SHADOW":"1"})
            self.assertEqual(r["status"],"database_not_initialized")
            self.assertFalse(p.exists())
            self.assertFalse(r["manual_virtual_fills_allowed"])
    def test_conflict_is_explicit(self):
        self.assertEqual(local_status("unused",SimpleNamespace(enabled=True),
                         {"BITCOIN_RADAR_RESEARCH_SHADOW":"1"})["status"],"mode_conflict")
    def test_real_http_status_and_manual_gate(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            OpportunityLog(root/"opportunities.sqlite3")
            paper=Mock()
            with patch.dict("os.environ",{"BITCOIN_RADAR_RESEARCH_SHADOW":"1"}),patch.object(app,"ROOT",root),patch.object(app,"PAPER",paper),patch.object(app,"AUTO",SimpleNamespace(enabled=False)):
                server=ThreadingHTTPServer(("127.0.0.1",0),app.Handler)
                thread=threading.Thread(target=server.serve_forever,daemon=True)
                thread.start()
                base="http://127.0.0.1:"+str(server.server_port)
                try:
                    with urlopen(base+"/api/research-status",timeout=5) as response:
                        status=json.load(response)
                    self.assertEqual(status["mode"],"research_shadow")
                    self.assertEqual(status["status"],"available")
                    self.assertFalse(status["promotion_authorized"])
                    req=Request(base+"/api/paper",data=b'{"side":"buy","amount":100,"id":"fixture"}',
                                headers={"Origin":"http://127.0.0.1:8766","Content-Type":"application/json"})
                    with self.assertRaises(HTTPError) as exc:
                        urlopen(req,timeout=5)
                    self.assertEqual(exc.exception.code,400)
                    with exc.exception as response:
                        self.assertIn("disabled",json.load(response)["error"])
                    paper.place.assert_not_called()
                finally:
                    server.shutdown();server.server_close();thread.join(timeout=5)
