import unittest
from datetime import date
from perp_research import markout,parse_funding,archive_name,protocol,evaluate,FUND,HOUR,ms,WARM,START,END

class PerpResearchTests(unittest.TestCase):
    def test_funding_direction_and_cost_identity(self):
        a=markout(1,100,100,[(.001,100)])
        b=markout(-1,100,100,[(.001,100)])
        self.assertAlmostEqual(a["funding_bps"],-10)
        self.assertAlmostEqual(b["funding_bps"],10)
        for r in (a,b):
            self.assertAlmostEqual(r["net_bps"],r["gross_bps"]-r["slippage_cost_bps"]-r["fee_cost_bps"]+r["funding_bps"])
        self.assertGreater(markout(-1,100,90,[])["net_bps"],0)
        self.assertLess(markout(-1,100,110,[])["net_bps"],0)
    def test_funding_schedule_strict(self):
        r=parse_funding([[10,8,"0.001"],[FUND+20,8,"-0.002"]],0,2*FUND)
        self.assertEqual(r[1]["t"],FUND);self.assertEqual(r[1]["source_t"],FUND+20)
        for rows in ([[0,8,.001]],[[0,4,.001],[FUND,8,.001]],[[0,8,.001],[FUND+60001,8,.001]]):
            with self.assertRaises(ValueError):parse_funding(rows,0,2*FUND)
    def test_archive_lock(self):
        p,_=protocol();self.assertEqual(p["end"],"2024-12-01")
        self.assertEqual(archive_name("fundingRate",START)[0],"BTCUSDT-fundingRate-2024-11.zip")
        for kind,d in (("klines",END),("markPriceKlines",WARM),("other",START)):
            with self.assertRaises(ValueError):archive_name(kind,d)
    def test_nonoverlap_and_funding_at_entry_excluded(self):
        hourly=[]
        for j,t in enumerate(range(ms(WARM),ms(END),HOUR)):
            v=10000-j
            hourly.append(dict(t=t,end=t+HOUR-1,o=v,h=v+1,l=v-1,c=v-.5,v=1,q=v,b=v/2))
        marks=[dict(t=t,o=10000) for t in range(ms(START),ms(END),HOUR)]
        fund=[dict(t=t,source_t=t+1,rate=.0001) for t in range(ms(START),ms(END),FUND)]
        r=evaluate(hourly,marks,fund);ts=r["trades"]
        self.assertTrue(ts);self.assertTrue(all(t["side"]=="short" for t in ts))
        self.assertTrue(all(a["exit_t"]<b["entry_t"] for a,b in zip(ts,ts[1:])))
        self.assertTrue(all(t["entry_t"]<f["t"]<=t["exit_t"] for t in ts for f in t["settlements"]))
        self.assertTrue(all(t["funding_bps"]>0 for t in ts))
        with self.assertRaisesRegex(ValueError,"funding coverage"):evaluate(hourly,marks,fund[:-1])
