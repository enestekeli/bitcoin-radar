"""Bounded prospective 4h polling coverage; not a measure of process uptime."""
import sqlite3
import time
from contextlib import closing
from bitcoin_radar.research.prospective_review import protocol,epoch_ms,STEP

def exact_frame(frame,slot):
    return isinstance(frame,dict) and frame.get("interval")=="4h" and type(frame.get("last_close_ms")) is int and frame["last_close_ms"]==slot-1

class CoverageLog:
    def __init__(self,path,clock=time.time):
        self.path=str(path);self.clock=clock
        p,_=protocol()
        self.start=epoch_ms(p["observation_start_utc"])
        self.end=epoch_ms(p["observation_end_utc"])
        with closing(self.db()) as db,db:
            db.execute("""CREATE TABLE IF NOT EXISTS prospective_coverage (
                slot INTEGER PRIMARY KEY, first_ms INTEGER NOT NULL,last_ms INTEGER NOT NULL,
                attempts INTEGER NOT NULL, successful INTEGER NOT NULL, available_4h INTEGER NOT NULL,
                selected_4h INTEGER NOT NULL, candidate_4h INTEGER NOT NULL)""")
    def db(self):
        return sqlite3.connect(self.path,timeout=10)
    def record(self,result):
        now=int(self.clock()*1000)
        if not self.start<=now<self.end:
            return False
        slot=now//STEP*STEP
        selected=result.get("selected") or {}
        frames=result.get("frames") or []
        success=int(bool(result.get("analysis")) and not result.get("error"))
        available=int(bool(success and any(exact_frame(f,slot) for f in [selected,*frames])))
        chosen=int(bool(success and exact_frame(selected,slot)))
        signal=(selected.get("strategy_signals") or {}).get("adaptive") or {}
        candidate=int(bool(chosen and signal.get("entry") is True and signal.get("strategy") in ("trend","mean_reversion","breakout")))
        with closing(self.db()) as db,db:
            db.execute("""INSERT INTO prospective_coverage VALUES (?,?,?,?,?,?,?,?)
                ON CONFLICT(slot) DO UPDATE SET
                first_ms=MIN(first_ms,excluded.first_ms),last_ms=MAX(last_ms,excluded.last_ms),
                attempts=attempts+1,successful=successful+excluded.successful,
                available_4h=available_4h+excluded.available_4h,selected_4h=selected_4h+excluded.selected_4h,
                candidate_4h=candidate_4h+excluded.candidate_4h""",
                (slot,now,now,1,success,available,chosen,candidate))
        return True

def coverage_report(db,start,end,now_ms):
    # Only elapsed complete slots enter the denominator, not the current partial slot.
    cutoff=max(start,min(end,now_ms//STEP*STEP))
    expected=(cutoff-start)//STEP
    exists=db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='prospective_coverage'").fetchone()
    base=dict(expected_complete_slots=expected,scope="Polling coverage by UTC 4h slot, not uptime. Candidate count here is slots with a candidate, not unique opportunities. Automatic frame selection remains unchanged.")
    if not exists:
        return dict(base,status="unavailable",observed_slots=None,unobserved_slots=None,available_4h_slots=None,selected_4h_slots=None)
    rows=db.execute("SELECT attempts,successful,available_4h,selected_4h,candidate_4h FROM prospective_coverage WHERE slot>=? AND slot<?",(start,cutoff)).fetchall()
    observed=len(rows)
    successful=sum(r[1]>0 for r in rows)
    available=sum(r[2]>0 for r in rows)
    selected=sum(r[3]>0 for r in rows)
    candidate=sum(r[4]>0 for r in rows)
    return dict(base,status="recorded",observed_slots=observed,unobserved_slots=expected-observed,
                failed_only_slots=observed-successful,successful_slots=successful,
                successful_without_4h_slots=successful-available,available_4h_slots=available,
                available_but_not_selected_slots=available-selected,selected_4h_slots=selected,
                selected_without_candidate_slots=selected-candidate,candidate_slots=candidate,
                polling_coverage_fraction=observed/expected if expected else None,
                exact_4h_coverage_fraction=available/expected if expected else None)
