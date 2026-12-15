"""Exercise the executable entry point, with unrelated external workers stubbed."""
import os
import runpy
import shutil
import tempfile
import threading
import unittest
from contextlib import ExitStack
from pathlib import Path
from unittest.mock import Mock,patch

ROOT=Path(__file__).resolve().parents[1]

class AppStartupTests(unittest.TestCase):
    def test_shadow_entrypoint_starts_and_stops_real_resolver(self):
        with tempfile.TemporaryDirectory() as d, ExitStack() as stack:
            root=Path(d)
            entry=root/"app.py"
            shutil.copyfile(ROOT/"app.py",entry)
            shutil.copyfile(ROOT/"index.html",root/"index.html")
            stack.enter_context(patch.dict(os.environ,{"BITCOIN_RADAR_RESEARCH_SHADOW":"1","BITCOIN_RADAR_AUTO_PAPER":"1","BITCOIN_RADAR_TELEGRAM":"0","BITCOIN_RADAR_RECORD_MICRO":"0","BITCOIN_RADAR_MICRO_SHADOW":"0"}))
            for name in ("news.NewsCollector","memes.MemeRadar","paper.PaperLedger",
                         "analysis_history.AnalysisHistory","watchlist.Watchlist",
                         "alerts.AlertStore","alerts.AlertWorker","watch_scanner.WatchScanner",
                         "watch_security.WatchSecurity","live.LiveMarket","liquidations.LiquidationStream",
                         "depth_history.DepthHistory","risk_monitor.RiskMonitor"):
                stack.enter_context(patch(name))
            stack.enter_context(patch("system_log.configure"))
            stack.enter_context(patch("system_log.event"))
            live_mock=stack.enter_context(patch("live.LiveMarket"))
            live_mock.return_value.archive=None
            live_mock.return_value.shadow=None
            net=stack.enter_context(patch("sources.get",side_effect=AssertionError("network not expected")))
            server=Mock()
            threads=[]
            from prospective_v2 import AuditV2,START,review
            from engine import choose_frame,frame_rank
            now=START+1000
            stack.enter_context(patch("prospective_v2.AuditV2",side_effect=lambda *a,**k:AuditV2(*a,clock=lambda:now/1000,**k)))
            frames=[dict(interval=i,last_close_ms=START-1,price=50000,atr=500,trend_strength=3 if i=="5m" else 1,
                         relative_volume=1,atr_pct=1,direction="bullish",strategy_signals=dict(adaptive=dict(entry=True,strategy="trend")))
                    for i in ("1m","3m","5m","15m","30m","1h","4h","1d")]
            result=dict(mode="auto",selected=choose_frame(frames,"auto"),selection=frame_rank(frames,"auto"),frames=frames,
                        analysis=dict(as_of_ms=now,assessment="caution",technical_bias="bullish",risk=dict(level="medium")))
            stack.enter_context(patch("sources.market",return_value=result))
            live_mock.return_value.report.return_value={}
            def serve():
                # Exercise the actual collector passed into the risk monitor by app startup.
                from risk_monitor import RiskMonitor
                callback=RiskMonitor.call_args.args[1]
                self.assertEqual(callback()["selected"]["interval"],"5m")
                status=review(root/"prospective-v2.sqlite3",now)
                self.assertEqual(status["unique_candidates"],1)
                self.assertEqual(status["by_interval"][0]["interval"],"5m")
                self.assertEqual(status["decisions"][0]["reason"],"entry gates not met")
                workers=[t for t in threading.enumerate() if t.name=="prospective-resolver" and t.is_alive()]
                self.assertEqual(len(workers),1)
                threads.extend(workers)
            server.serve_forever.side_effect=serve
            factory=stack.enter_context(patch("http.server.ThreadingHTTPServer",return_value=server))
            state=runpy.run_path(str(entry),run_name="__main__")["_state"]
            self.assertFalse(state["AUTO"].enabled)
            self.assertTrue((root/"opportunities.sqlite3").is_file())
            self.assertTrue(threads)
            self.assertFalse(threads[0].is_alive())
            factory.assert_called_once()
            server.serve_forever.assert_called_once()
            server.server_close.assert_called_once()
            net.assert_not_called()
