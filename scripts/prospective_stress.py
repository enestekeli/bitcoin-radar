"""Offline accelerated full-window integration replay with deterministic faults."""
import json
import sqlite3
import time
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory
from opportunities import OpportunityLog
from paper_limits import Limits
from prospective_coverage import CoverageLog
from prospective_resolver import OutcomeResolver
from prospective_review import epoch_ms, protocol, STEP, review_database

def require(condition, message):
    if not condition:
        raise AssertionError(message)

def run():
    p,_=protocol()
    start,end=map(epoch_ms,(p["observation_start_utc"],p["observation_end_utc"]))
    slots=(end-start)//STEP
    clock=[start]
    def now():return clock[0]/1000
    failed_requests=0
    requests=0
    fail=False
    def fetch(params):
        nonlocal requests,failed_requests
        requests+=1
        require(params["symbol"]=="BTCUSDT" and params["interval"]=="4h","unexpected symbol")
        lo,hi=params["startTime"],params["endTime"]
        require(start<=lo<=hi<min(clock[0],end+4*STEP),"unexpected data window")
        require(lo%STEP==0 and (hi+1)%STEP==0 and params["limit"]<=544,"unexpected request bounds")
        if fail:
            failed_requests+=1
            raise OSError("synthetic outage")
        return [[t,"101","101","101","101","1",t+STEP-1,"101",1,"1","50",0]
                for t in range(lo,hi+1,STEP)]
    wall=time.perf_counter()
    with TemporaryDirectory() as d:
        path=Path(d)/"opportunities.sqlite3"
        def reopen():
            return OpportunityLog(path,now),CoverageLog(path,now),OutcomeResolver(path,fetch,now)
        log,coverage,resolver=reopen()
        restarts=0
        expected_candidates=expected_duplicates=expected_resolved=0
        unobserved=failed_only=not_selected=no_signal=0
        for i in range(slots):
            clock[0]=start+i*STEP+1000
            if i and i%45==0:
                log,coverage,resolver=reopen()
                restarts+=1
            # Entire skipped slots model absent observations, never reconstructed as candidates.
            if i%29==0:
                unobserved+=1
                continue
            if i%17==0:
                coverage.record({})
                failed_only+=1
            else:
                f=dict(interval="4h",last_close_ms=start+i*STEP-1,price=100,atr=1,
                       strategy_signals={"adaptive":dict(entry=i%3!=0,strategy="trend",regime="trending")})
                selected=f if i%5 else dict(interval="1h")
                result=dict(selected=selected,frames=[f],analysis=dict(version="fixture",risk={"level":"low"}))
                coverage.record(result)
                if selected is not f:
                    not_selected+=1
                elif not f["strategy_signals"]["adaptive"]["entry"]:
                    no_signal+=1
                else:
                    live=dict(status="live",book=dict(received_ms=clock[0],age_seconds=0,bids=[[99.99,1]],asks=[[100.01,1]])) if i%13 else None
                    decision=dict(state="shadow_only",reason="fixture")
                    require(log.record(result,decision,Limits(),live),"missing first observation")
                    require(not log.record(result,decision,Limits(),live),"duplicate accepted")
                    require(log.record(result,dict(state="skip",reason="fixture alternate"),Limits(),live),"missing alternate decision")
                    expected_candidates+=1
                    expected_duplicates+=1
                    expected_resolved+=int(live is not None)
            fail=i%11==0
            try:
                resolver.tick()
            except OSError:
                require(fail,"unexpected provider failure")
        clock[0]=end+4*STEP
        fail=False
        resolver.tick()
        result=review_database(path,clock[0])
        cov=result["coverage"]
        require(cov["expected_complete_slots"]==slots,"slot count mismatch")
        require(cov["unobserved_slots"]==unobserved,"unobserved mismatch")
        require(cov["failed_only_slots"]==failed_only,"failed slot mismatch")
        require(cov["available_but_not_selected_slots"]==not_selected,"selection mismatch")
        require(cov["selected_without_candidate_slots"]==no_signal,"no signal mismatch")
        require(result["unique_candidates"]==expected_candidates,"candidate mismatch")
        require(result["duplicate_decisions"]==expected_duplicates,"decision mismatch")
        require(result["resolved"]==expected_resolved,"resolution mismatch")
        require(result["pending"]==0 and result["missing_outcome"]==0,"unresolved mature outcomes")
        require(result["no_reference"]==expected_candidates-expected_resolved,"missing reference mismatch")
        require(result["promotion_authorized"] is False,"promotion must remain disabled")
        with closing(sqlite3.connect(path)) as db:
            require(db.execute("PRAGMA integrity_check").fetchone()==("ok",),"database integrity failed")
            n=db.execute("SELECT COUNT(*) FROM prospective_resolution").fetchone()[0]
            require(n==expected_resolved*2,"resolution provenance mismatch")
        size=path.stat().st_size
    return dict(simulated_days=slots/6,slots=slots,restarts=restarts,requests=requests,
                simulated_provider_failures=failed_requests,unique_candidates=expected_candidates,
                duplicate_decisions=expected_duplicates,resolved=expected_resolved,missing_reference=result["no_reference"],
                coverage=cov,review_status=result["status"],sqlite_bytes=size,
                elapsed_seconds=round(time.perf_counter()-wall,3),
                scope="Deterministic synthetic integration replay using temporary SQLite and fake clock/provider. No real prices, orders, live uptime or profitability evidence.")
if __name__=="__main__":
    print(json.dumps(run(),indent=2,allow_nan=False))
