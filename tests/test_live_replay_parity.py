"""Exercise real LiveMarket.run/session and its actual archive, then replay."""
import json,tempfile,unittest
from unittest.mock import patch
from live import LiveMarket
from micro_archive import ArchiveRecorder
from micro_shadow import MicroShadow
from micro_markout import MarkoutStudy
from micro_replay import replay

NS=1_000_000_000
WALL=1700000000000

class ImmediateExecutor:
    def __init__(self,**kw):pass
    def __enter__(self):return self
    def __exit__(self,*a):pass
    def submit(self,fn):
        class Future:
            def done(self):return True
            def result(self):return fn()
        return Future()

def capture(d,book_gap=False):
    a=ArchiveRecorder(d,reserve_bytes=0);a.start()
    # Real archive uses a relative origin. Use an exactly representable clock
    # offset to exercise normal receipt-time math without machine clock jitter.
    a.origin=10*NS
    state={"ms":0};seq=1;tid=0;events=[]
    for i in range(170):
        ms=i*250
        seq+=1
        events.append((ms,dict(e="depthUpdate",s="BTCUSDT",U=seq,u=seq,b=[],a=[])))
        tid+=1
        # Sell pressure at constant price creates absorption candidates.
        events.append((ms+10,dict(e="aggTrade",s="BTCUSDT",a=tid,T=WALL+ms+10,p="50000",q="1",m=True)))
    if book_gap:events.append((43000,dict(e="depthUpdate",s="BTCUSDT",U=seq+2,u=seq+2,b=[],a=[])))
    m=LiveMarket(lambda:dict(lastUpdateId=1,bids=[["49999","10"],["49800","10"]],asks=[["50001","10"],["50200","10"]]))
    m.archive=a;m.shadow=MicroShadow(clock=lambda:10*NS+state["ms"]*1000000)
    class WS:
        def recv(self):
            if not events:
                m.stop_event.set();raise ConnectionError("fixture end")
            ms,event=events.pop(0);state["ms"]=ms
            if book_gap and not events:m.stop_event.set()
            return json.dumps({"data":event})
        def close(self):pass
    m.connector=lambda *args,**kw:WS()
    with patch("live.ThreadPoolExecutor",ImmediateExecutor),patch("live.time.monotonic_ns",side_effect=lambda:10*NS+state["ms"]*1000000),patch("live.time.time_ns",side_effect=lambda:(WALL+state["ms"])*1000000),patch("live.time.monotonic",side_effect=lambda:10+state["ms"]/1000),patch.object(m,"publish"):
        m.run()
    m.shadow.close();a.close()
    return m.shadow.report()["study"],replay(a.path,study=MarkoutStudy())

class LiveReplayParityTests(unittest.TestCase):
    def test_actual_capture_matches_live_groups(self):
        with tempfile.TemporaryDirectory() as d:
            live,offline=capture(d)
            self.assertTrue(offline["clean_end"])
            self.assertEqual(live["samples"],offline["study"]["samples"])
            self.assertEqual(live["groups"],offline["study"]["groups"])
            self.assertGreater(sum(g["resolved"] for g in live["groups"]),0)
    def test_book_gap_matches_live_groups(self):
        with tempfile.TemporaryDirectory() as d:
            live,offline=capture(d,True)
            self.assertEqual(offline["book_gaps"],1)
            self.assertEqual(live["groups"],offline["study"]["groups"])
