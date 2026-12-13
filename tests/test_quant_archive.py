import io,csv,zipfile,unittest,tempfile
from datetime import date
from pathlib import Path
from quant_archive import ms,next_month,parse_month,aggregate_4h,checksum,digest,fetch_month,months,recover_missing
from quant_lab import protocol,groups,calendar_years
def archive(month,broken=False,early_ms=0):
    t=ms(month);n=(ms(next_month(month))-t)//3600000;scale=1000 if month>=date(2025,1,1) else 1
    stream=io.StringIO();w=csv.writer(stream)
    for i in range(n):
        start=t+i*3600000
        w.writerow([start*scale+(1 if broken and i==1 else 0),100,102,99,101,10,(start+3600000-(early_ms if i==1 else 0))*scale-1,1000,10,5,500,0])
    out=io.BytesIO()
    with zipfile.ZipFile(out,'w',zipfile.ZIP_DEFLATED) as z:z.writestr('BTCUSDT-1h-'+month.strftime('%Y-%m')+'.csv',stream.getvalue())
    return out.getvalue()
class ArchiveTests(unittest.TestCase):
    def test_ms_and_us(self):
        for d in (date(2024,2,1),date(2025,2,1)):
            r=parse_month(archive(d),d);self.assertEqual(r[0]['t'],ms(d))
            self.assertEqual(r[-1]['end'],ms(next_month(d))-1)
            a=aggregate_4h(r);self.assertEqual(len(a)*4,len(r));self.assertEqual(a[0]['q'],4000)
    def test_gap_rejected(self):
        d=date(2025,1,1)
        with self.assertRaises(ValueError):parse_month(archive(d,True),d)
    def test_cache_verified(self):
        d=date(2024,1,1);raw=archive(d);name='BTCUSDT-1h-2024-01.zip'
        with tempfile.TemporaryDirectory() as tmp:
            def get(url,limit):return (digest(raw)+'  '+name).encode() if url.endswith('CHECKSUM') else raw
            a,m=fetch_month(d,tmp,get);b,_=fetch_month(d,tmp,lambda *a: self.fail('cached data fetched again'))
            self.assertEqual(a,b);self.assertEqual(m['sha256'],digest(raw))
            (Path(tmp)/name).write_bytes(b'bad')
            with self.assertRaises(ValueError):fetch_month(d,tmp,get)
    def test_lock(self):
        p,_=protocol();ds=list(months(date.fromisoformat(p['warmup_start']),date.fromisoformat(p['development_end'])))
        self.assertEqual(len(ds),38);self.assertEqual(ds[-1],date(2024,11,1))
        self.assertEqual(p['validation_end'],'2025-12-01')
    def test_group_metrics(self):
        x=groups([dict(entry_regime='ranging',pnl=5,modeled_stop_risk=2)])
        self.assertEqual(x['ranging']['mean_r'],2.5)

    def test_early_source_close_delays_signal(self):
        d=date(2021,12,1);rows=parse_month(archive(d,early_ms=5637),d)
        self.assertEqual(rows[1]['end']-rows[1]['source_end'],5637)
        self.assertEqual(rows[1]['end'],rows[1]['t']+3600000-1)
        with self.assertRaises(ValueError):parse_month(archive(d,early_ms=60001),d)

    def test_missing_exact_official_recovery(self):
        import json
        d=date(2023,3,1);rows=parse_month(archive(d),d);missing=rows.pop(2)
        def get(url,limit):
            self.assertIn('startTime='+str(missing['t']),url)
            return json.dumps([[missing['t'],100,102,99,101,10,missing['end'],1000,10,5,500,0]]).encode()
        complete,manifest,outages=recover_missing(rows,d,get)
        self.assertEqual(complete[2],missing);self.assertEqual(len(manifest),1)
        with self.assertRaisesRegex(ValueError,'missing hourly candle'):recover_missing(rows,d,lambda *a:b'[]')
    def test_gap_not_accepted_without_recovery(self):
        d=date(2023,3,1);rows=parse_month(archive(d),d);rows.pop(2)
        with self.assertRaises(ValueError):recover_missing(rows,d,lambda *a:b'[]')

    def test_documented_halt_no_fabricated_hour(self):
        from quant_archive import OUTAGE_MISSING,OUTAGE_PARTIAL
        d=date(2023,3,1);rows=parse_month(archive(d),d)
        rows=[r for r in rows if r['t']!=OUTAGE_MISSING]
        for r in rows:
            if r['t']==OUTAGE_PARTIAL:r['disrupted']=True
        kept,recovered,outages=recover_missing(rows,d,lambda *a:b'[]')
        self.assertEqual(kept,rows);self.assertFalse(recovered);self.assertEqual(len(outages),1)
        group=next(r for r in aggregate_4h(kept) if r['t']==OUTAGE_PARTIAL)
        self.assertEqual(len(group['execution_bars']),3);self.assertTrue(group['disrupted'])

    def test_late_sol_candle_requires_official_recovery(self):
        import json
        d=date(2021,12,1);t=1640318400000
        source=archive(d)
        with zipfile.ZipFile(io.BytesIO(source)) as z:
            rows=list(csv.reader(io.StringIO(z.read(z.namelist()[0]).decode())))
        row=next(r for r in rows if int(r[0])==t);row[6]="1640322000475"
        stream=io.StringIO();csv.writer(stream).writerows(rows)
        out=io.BytesIO();name="SOLUSDT-1h-2021-12.zip"
        with zipfile.ZipFile(out,"w") as z:z.writestr(name[:-4]+".csv",stream.getvalue())
        raw=out.getvalue()
        with self.assertRaises(ValueError):parse_month(raw,d,allow_missing=True,symbol="SOLUSDT")
        def get(url,limit):
            if url.endswith("CHECKSUM"):return (digest(raw)+"  "+name).encode()
            if url.endswith(".zip"):return raw
            self.assertIn("symbol=SOLUSDT",url);self.assertIn("startTime="+str(t),url)
            return json.dumps([[t,100,102,99,101,10,t+3599999,1000,10,5,500,0]]).encode()
        with tempfile.TemporaryDirectory() as tmp:
            r,m=fetch_month(d,tmp,get,symbol="SOLUSDT")
            self.assertEqual(len(r),744)
            self.assertEqual(m["rest_recovered"][0]["rejected_archive_row"]["source_end"],1640322000475)
