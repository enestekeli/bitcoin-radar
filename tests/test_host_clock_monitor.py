import json
from pathlib import Path
import struct
import sys
import tempfile
import unittest
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/"scripts"))
from host_clock_monitor import NS,MS,stamp,unstamp,decode,step,round_summary,monitor

T=1_800_000_000*NS

def clock(w,m):
    return {"wall_ns":w,"mono_ns":m,"bracket_ns":1000}

def response():
    p=bytearray(48)
    p[0]=0x24
    p[1]=2
    p[3]=(-20)&255
    p[16:24]=stamp(T-NS)
    p[24:32]=stamp(T)
    p[32:40]=stamp(T+15*MS)
    p[40:48]=stamp(T+16*MS)
    return p

class ClockTests(unittest.TestCase):
    def test_offset_delay(self):
        r=decode(response(),stamp(T),clock(T,NS),clock(T+21*MS,NS+21*MS))
        self.assertAlmostEqual(r["offset_ns"]/MS,5,places=5)
        self.assertAlmostEqual(r["delay_ns"]/MS,20,places=5)
        self.assertGreater(r["estimated_uncertainty_ns"],10*MS)

    def test_invalid_packets(self):
        for i,val in ((0,0xe4),(0,0x23),(1,0),(24,255)):
            p=response()
            p[i]=val
            with self.assertRaises(ValueError):
                decode(p,stamp(T),clock(T,NS),clock(T+21*MS,NS+21*MS))
        with self.assertRaises(ValueError):
            decode(response()[:-1],stamp(T),clock(T,NS),clock(T+21*MS,NS+21*MS))

    def test_clock_jump_and_gap(self):
        self.assertTrue(step(clock(T,NS),clock(T+2*NS,2*NS))["step_suspected"])
        self.assertTrue(step(clock(T,NS),clock(T+4*NS,5*NS))["sample_gap"])
        with self.assertRaises(ValueError):
            decode(response(),stamp(T),clock(T,NS),clock(T+80*MS,NS+21*MS))

    def test_era_rollover(self):
        for t in (T,2_200_000_000*NS):
            self.assertLess(abs(unstamp(stamp(t+123),t)-t-123),2)

    def test_consensus_needs_distinct_peers_and_all(self):
        a={"peer":"a","estimate":{"interval_ns":[-MS,MS]}}
        b={"peer":"b","estimate":{"interval_ns":[0,2*MS]}}
        self.assertTrue(round_summary([a,b],20*MS)["estimated_within_target"])
        self.assertFalse(round_summary([a,a],20*MS)["estimated_within_target"])
        self.assertFalse(round_summary([a,{"peer":"b","estimate":None}],20*MS)["estimated_within_target"])
        b["estimate"]["interval_ns"]=[2*MS,3*MS]
        self.assertFalse(round_summary([a,b],20*MS)["estimated_within_target"])

    def test_journal_and_no_overwrite(self):
        def fake(h):
            return {"server":h,"peer":h,"stop_server":False,"estimate":{"interval_ns":[-MS,MS]}}
        with tempfile.TemporaryDirectory() as tmp:
            p=Path(tmp)/"clock.jsonl"
            r=monitor(p,1,300,("a","b"),20,probe_fn=fake)
            self.assertEqual(r["qualified_rounds"],1)
            rows=[json.loads(x) for x in p.read_text().splitlines()]
            self.assertEqual([r["seq"] for r in rows],list(range(len(rows))))
            self.assertEqual(rows[-1]["kind"],"run_end")
            with self.assertRaises(FileExistsError):
                monitor(p,1,300,("a","b"),20,probe_fn=fake)

if __name__=="__main__":
    unittest.main()
