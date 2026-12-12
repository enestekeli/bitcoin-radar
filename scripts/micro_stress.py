"""Offline synthetic capture + replay benchmark. Never writes to production archives."""
import argparse,json,math,tempfile,time,sqlite3
from contextlib import closing
from micro_archive import ArchiveRecorder
from micro_replay import replay
from micro_markout import MarkoutStudy
from runtime_metrics import memory_bytes,percentile

def run(events=100000,rate=2000,study=False):
    if type(events) is not int or not 100<=events<=1000000:raise ValueError("events 100–1000000")
    if type(rate) is not int or not 0<=rate<=50000:raise ValueError("rate 0–50000")
    # Synthetic exchange clock is independent of wall benchmark time.
    base=1800000000000
    trades=depths=0;accepted_market=0;attempted=0;uid=1
    submit_us=[];cpu0=time.process_time();rss0,_=memory_bytes()
    with tempfile.TemporaryDirectory(prefix="btc-micro-bench-") as tmp:
        rec=ArchiveRecorder(tmp,reserve_bytes=0)
        rec.start();started=time.perf_counter()
        def send(kind,payload,ms):
            t=time.perf_counter_ns()
            ok=rec.submit(kind,payload,base+ms,rec.origin+ms*1000000)
            # Deterministic stride sampling bounds measurement storage.
            if kind=="event" and attempted%16==0:submit_us.append((time.perf_counter_ns()-t)/1000)
            return ok
        try:
            ready=send("session_begin",{},0) and send("snapshot",dict(lastUpdateId=1,
                bids=[[str(50000-i),"1"] for i in range(1,101)],
                asks=[[str(50000+i),"1"] for i in range(1,101)]),0)
            for i in range(events) if ready else ():
                attempted+=1
                ms=i*10+1
                if i%10==0:
                    uid+=1
                    event=dict(e="depthUpdate",s="BTCUSDT",U=uid,u=uid,E=base+ms,
                               b=[[str(49900+i%90),str(1+i%3)]],a=[])
                else:
                    event=dict(e="aggTrade",s="BTCUSDT",a=trades,T=base+ms,E=base+ms,
                               p=str(50000+i%5),q=".1",m=bool(i%2))
                if not send("event",event,ms):break
                accepted_market+=1
                if event["e"]=="depthUpdate":depths+=1
                else:trades+=1
                if rate and (i+1)%32==0:
                    wait=started+(i+1)/rate-time.perf_counter()
                    if wait>0:time.sleep(wait)
            if accepted_market==events:send("session_end",{"reason":"normal_stop"},events*10+1)
        finally:rec.close()
        capture_s=time.perf_counter()-started;capture_cpu=time.process_time()-cpu0
        health=rec.report();rss1,peak1=memory_bytes()
        report=dict(requested_market_events=events,attempted_market_events=attempted,
            accepted_market_events=accepted_market,target_events_per_second=rate,
            capture_seconds=capture_s,capture_cpu_seconds=capture_cpu,
            capture_events_per_second=accepted_market/capture_s if capture_s else None,
            submit_p50_us=percentile(submit_us,.5),submit_p95_us=percentile(submit_us,.95),
            rss_before_bytes=rss0,rss_after_capture_bytes=rss1,process_peak_after_capture_bytes=peak1,
            recorder=health,study_enabled=study)
        if health["state"]!="closed" or health["committed"]!=events+3 or accepted_market!=events:
            report.update(status="capture_failed",replay=None)
            return report
        with closing(sqlite3.connect(rec.path)) as db:
            integrity=db.execute("PRAGMA integrity_check").fetchone()[0]
        t=time.perf_counter();c=time.process_time()
        result=replay(rec.path,study=MarkoutStudy(controls=True) if study else None)
        elapsed=time.perf_counter()-t;cpu=time.process_time()-c
        rss2,peak2=memory_bytes()
        ok=(integrity=="ok" and result["clean_end"] and result["records"]==events+3
            and result["accepted_trades"]==trades and result["depth_updates"]==depths
            and result["trade_gaps"]==result["book_gaps"]==0)
        report.update(status="ok" if ok else "replay_mismatch",integrity=integrity,
            expected_trades=trades,expected_depth_updates=depths,
            bytes_per_market_event=health["file_bytes"]/events,replay_seconds=elapsed,replay_cpu_seconds=cpu,
            replay_events_per_second=result["records"]/elapsed if elapsed else None,
            rss_after_replay_bytes=rss2,process_peak_after_replay_bytes=peak2,
            replay={k:v for k,v in result.items() if k not in ("study","patterns","refill")})
        return report

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--events",type=int,default=100000);p.add_argument("--rate",type=int,default=2000)
    p.add_argument("--study",action="store_true",help="include candidate/control research in replay")
    a=p.parse_args();r=run(a.events,a.rate,a.study)
    print(json.dumps(r,indent=2,allow_nan=False))
    if r["status"]!="ok":raise SystemExit(1)

if __name__=="__main__":main()
