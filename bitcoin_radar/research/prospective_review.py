"""Read-only prospective decision audit. No network, orders, or simulated fills."""
import argparse
from bitcoin_radar.research.protocol_resources import read_protocol
import hashlib
import json
import math
import sqlite3
import time
from collections import Counter, defaultdict
from contextlib import closing
from datetime import datetime
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
STEP = 14_400_000
STRATEGIES = ("trend", "mean_reversion", "breakout")
def epoch_ms(value):
    return int(datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()*1000)

def protocol():
    raw = read_protocol(ROOT,"prospective-v1.json")
    p = json.loads(raw)
    if (p["protocol"] != "prospective-shadow-v1" or p["observation_start_utc"] != "2026-12-10T00:00:00Z"
        or p["observation_end_utc"] != "2027-03-10T00:00:00Z" or p["interval"] != "4h"
        or p["minimum_unique_candidates"] != 100 or p["minimum_resolution_fraction"] != .9
        or tuple(p["allowed_strategies"]) != STRATEGIES or p["mode"] != "descriptive_only"
        or p["promotion_authorized"] is not False):
        raise ValueError("prospective protocol lock changed")
    return p, hashlib.sha256(raw).hexdigest()

def summarize(rows, now_ms):
    p, phash = protocol()
    start, end = map(epoch_ms, (p["observation_start_utc"], p["observation_end_utc"]))
    first = {}
    invalid = duplicates = 0
    for id, observed, interval, due, reference, raw, outcome in rows:
        if interval != "4h" or not start <= observed < end or observed > now_ms:
            continue
        try:
            data = json.loads(raw)
            close = data["signal_close_ms"]
            strategy = data["strategy"]
            if (type(close) is not int or (close+1)%STEP or not 0<observed-close<=STEP*1.5
                or strategy not in STRATEGIES or due != (observed//STEP+4)*STEP-1
                or not isinstance(data["decision"],str) or not isinstance(data["reason"],str)
                or not isinstance(data["version"],str)):
                raise ValueError("invalid record")
        except (ValueError, TypeError, KeyError, AttributeError):
            invalid += 1
            continue
        key = (interval, close, strategy)
        row = (observed, id, due, reference, data, outcome)
        if key in first:
            duplicates += 1
            if row[:2] >= first[key][:2]:
                continue
        first[key] = row
    reasons, versions = Counter(), Counter()
    groups = defaultdict(lambda: dict(candidates=0,mature=0,resolved=0,no_reference=0,missing_outcome=0,pending=0))
    total = Counter()
    for observed,id,due,ref,data,outcome in first.values():
        reasons[(data["decision"],data["reason"])] += 1
        versions[data["version"]] += 1
        group = groups[data["strategy"]]
        def add(k):
            group[k] += 1
            total[k] += 1
        add("candidates")
        if due >= now_ms:
            add("pending")
            continue
        add("mature")
        if not (type(ref) in (int,float) and math.isfinite(ref) and ref>0):
            add("no_reference")
        elif type(outcome) in (int,float) and math.isfinite(outcome):
            add("resolved")
        else:
            add("missing_outcome")
    fraction = total["resolved"]/total["mature"] if total["mature"] else None
    # Final observations need up to four further bars to mature.
    if now_ms < start:
        status = "not_started"
    elif now_ms < end+4*STEP:
        status = "collecting"
    elif (total["candidates"] < p["minimum_unique_candidates"]
          or fraction is None or fraction < p["minimum_resolution_fraction"] or invalid):
        status = "insufficient_coverage"
    else:
        status = "descriptive_review_ready"
    return dict(protocol=p["protocol"],protocol_sha256=phash,status=status,as_of_ms=now_ms,
                unique_candidates=total["candidates"],duplicate_decisions=duplicates,invalid_records=invalid,
                mature=total["mature"],resolved=total["resolved"],pending=total["pending"],
                no_reference=total["no_reference"],missing_outcome=total["missing_outcome"],
                resolution_fraction=fraction,by_strategy=dict(groups),versions=dict(versions),
                decisions=[dict(decision=d,reason=r,count=n) for (d,r),n in sorted(reasons.items())],
                promotion_authorized=False,scope="Descriptive decision coverage only, not PnL or causal inference. Overlapping outcomes and changed versions are not independent trials. Only selected adaptive entry opportunities are logged; absent signals and uptime are not measured.")

def review_database(path, now_ms=None):
    p,_ = protocol()
    start,end=map(epoch_ms,(p["observation_start_utc"],p["observation_end_utc"]))
    now_ms=int(time.time()*1000) if now_ms is None else now_ms
    path=Path(path).resolve(strict=True)
    with closing(sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=10)) as db:
        db.execute("PRAGMA query_only=ON")
        rows=db.execute("SELECT id,observed,interval,due,reference,payload,outcome_pct FROM opportunities WHERE interval=? AND observed>=? AND observed<? AND observed<=? ORDER BY observed,id",("4h",start,end,now_ms))
        result=summarize(rows,now_ms)
        from bitcoin_radar.research.prospective_coverage import coverage_report
        result['coverage']=coverage_report(db,start,end,now_ms)
        return result

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database",type=Path)
    args=parser.parse_args()
    print(json.dumps(review_database(args.database),indent=2,allow_nan=False))

if __name__=="__main__":
    main()
