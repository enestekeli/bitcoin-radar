"""Offline loss-vs-volatility diagnostics from Binance reconciliation reports.

Day-paired moving-block bootstrap equivalence, not a claim of independent
minutes, exact parametric TOST, causal association or absence of outages.
"""
from __future__ import annotations

import argparse
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
import hashlib
import json
import math
from pathlib import Path
import random
import re
import statistics
import sys

from binance_reconcile import day_start
from rust_capture_audit import parse, require

MAX_REPORT_BYTES = 16 * 1024**2
MAX_DAYS = 366
SEED = 20261215
REPLICATES = 4999
ALPHA = .05


def read_json(path, limit=MAX_REPORT_BYTES):
    with path.open("rb") as f:
        raw = f.read(limit+1)
    require(len(raw)<=limit,"input exceeds byte cap")
    return parse(raw), hashlib.sha256(raw).hexdigest()


def count(n):
    require(type(n) is int and 0<=n<=2**63-1,"invalid count")
    return n


def money(s):
    require(type(s) is str and re.fullmatch(r"[0-9]{1,40}\.[0-9]{16}",s),"invalid notional")
    # Exact integer units of 10^-16 USDT.
    return int(s.replace(".",""))


def number(n):
    require(type(n) in (int,float) and math.isfinite(n) and n>=0,"invalid finite nonnegative number")
    return float(n)


def rate(n,d):
    return n/d*100 if d else None


def config(path):
    p,digest=read_json(path,4096)
    require(type(p) is dict and set(p)=={"version","market","start_day","end_day","low_max_bps","high_min_bps","margin_percentage_points","block_days","min_events_per_group_day"},"invalid protocol fields")
    require(p["version"]==1 and p["market"] in ("spot","usdt_perpetual"),"protocol identity")
    start,end=date.fromisoformat(p["start_day"]),date.fromisoformat(p["end_day"])
    n=(end-start).days+1
    require(1<=n<=MAX_DAYS,"protocol duration")
    require(0<=number(p["low_max_bps"])<number(p["high_min_bps"]),"regime boundaries")
    require(0<number(p["margin_percentage_points"])<=1,"margin must be in percentage points")
    require(type(p["block_days"]) is int and 2<=p["block_days"]<=14,"block length")
    require(1<=count(p["min_events_per_group_day"])<=1_000_000,"minimum group events")
    return p,digest,start,end


def load_day(path, p):
    r,digest=read_json(path)
    require(type(r) is dict and r.get("version")==1 and r.get("minute_metric_version")==2,"re-run reconciliation for minute metric v2")
    require((r.get("market"),r.get("symbol"))==(p["market"],"BTCUSDT"),"market mismatch")
    day=date.fromisoformat(r["utc_day"])
    start=day_start(day)
    require(r["window_ms"]==[start,start+86_400_000],"full UTC day required")
    ref=r["reference"]
    require(ref["checksum_matches"] is True and re.fullmatch(r"[0-9a-f]{64}",ref["sha256"]),"reference identity")
    require(r["reference_and_input_checks_ok"] is True,"reference or input integrity failed")
    for k in ("aggregate_id_holes","underlying_trade_id_holes","underlying_span_overlaps","timestamp_backsteps"):
        require(count(ref[k])==0,"reference discontinuity")
    rows=r["minute_diagnostics"]
    require(type(rows) is list and len(rows)<=1440,"invalid minute rows")
    groups={k:{"minutes":0,"expected":0,"missing":0,"mismatch":0,"notional":0,"missing_notional":0} for k in ("low","middle","high","unclassified")}
    seen=set()
    last=-1
    for v in rows:
        t=count(v["utc_minute_ms"])
        require(start<=t<start+86_400_000 and t%60000==0 and t>last,"invalid minute ordering")
        last=t
        seen.add(t)
        e,m,x=count(v["expected"]),count(v["missing"]),count(v["mismatch"])
        n,z=money(v["reference_notional_usdt"]),money(v["missing_notional_usdt"])
        returns=count(v["reference_return_count"])
        require(e>0 and m+x<=e and 0<n and z<=n and returns==e-1,"invalid minute totals")
        require((m==0)==(z==0),"inconsistent missing notional")
        vol=number(v["reference_realized_variation_bps"])
        require(returns or vol==0,"variation without returns")
        k="unclassified" if not returns else "low" if vol<=p["low_max_bps"] else "high" if vol>=p["high_min_bps"] else "middle"
        g=groups[k]
        for name,value in (("minutes",1),("expected",e),("missing",m),("mismatch",x),("notional",n),("missing_notional",z)):
            g[name]+=value
    c=r["counts"]
    for name,actual in (("reference",sum(g["expected"] for g in groups.values())),("archive_only",sum(g["missing"] for g in groups.values())),("field_mismatch",sum(g["mismatch"] for g in groups.values()))):
        require(count(c[name])==actual,"minute/count reconciliation mismatch")
    require(count(c["matched"])+count(c["archive_only"])+count(c["field_mismatch"])==count(c["reference"]),"inconsistent match counts")
    require(sum(g["notional"] for g in groups.values())==money(r["reference_notional_usdt"]) and sum(g["missing_notional"] for g in groups.values())==money(r["missing_notional_usdt"]),"minute/notional reconciliation mismatch")
    require(count(ref["all_day_rows"])==count(c["reference"]),"full-day reference row mismatch")
    # No minute with zero provider trades is fabricated. Missing reference
    # coverage is kept separate from capture loss.
    daily={"day":day.isoformat(),"sha256":digest,"reference_sha256":ref["sha256"],
           "first_id":count(ref["first_id"]),"last_id":count(ref["last_id"]),
           "first_trade_id":count(ref["first_underlying_trade_id"]),"last_trade_id":count(ref["last_underlying_trade_id"]),
           "reference_empty_minutes":1440-len(seen),"live_only":count(c["live_only"])}
    require(daily["last_id"]>=daily["first_id"] and daily["last_trade_id"]>=daily["first_trade_id"],"invalid reference ID span")
    return day,daily,groups


def interval(draws, alpha=ALPHA):
    a=sorted(draws)
    # Conservative empirical quantile indices.
    lo=max(0,math.floor(alpha*(len(a)-1)))
    hi=min(len(a)-1,math.ceil((1-alpha)*(len(a)-1)))
    return [a[lo],a[hi]]


def bootstrap(values,block,margin):
    n=len(values)
    mean=statistics.fmean(values) if n else None
    result={"days":n,"mean_high_minus_low_pp":mean,"ci90_pp":None,
            "equivalent":False,"status":"insufficient_days","block_days":block,
            "effective_block_count_floor":n//block}
    if n<max(30,10*block):
        return result
    if max(values)-min(values)<1e-15:
        result["status"]="degenerate_observations_no_inference"
        return result
    rng=random.Random(SEED)
    draws=[]
    blocks=[values[i:i+block] for i in range(n-block+1)]
    for _ in range(REPLICATES):
        sample=[]
        while len(sample)<n:
            sample.extend(blocks[rng.randrange(len(blocks))])
        draws.append(statistics.fmean(sample[:n]))
    ci=interval(draws)
    result["ci90_pp"]=ci
    result["equivalent"]=-margin<ci[0] and ci[1]<margin
    result["status"]="equivalent_under_bootstrap" if result["equivalent"] else "outside_margin" if ci[0]>=margin or ci[1]<=-margin else "inconclusive"
    return result


def analyze(protocol, paths):
    p,digest,start,end=config(protocol)
    require(1<=len(paths)<=MAX_DAYS,"report count limit")
    require(len({x.resolve() for x in paths})==len(paths),"duplicate input path")
    days={}
    for path in paths:
        day,info,groups=load_day(path,p)
        require(start<=day<=end and day not in days,"duplicate or out-of-protocol day")
        days[day]=(info,groups)
    ordered=[]
    missing_days=[]
    bad_boundaries=[]
    unavailable_pairs=[]
    count_diff=[]
    money_diff=[]
    previous=None
    for i in range((end-start).days+1):
        d=start+timedelta(days=i)
        if d not in days:
            missing_days.append(d.isoformat())
            previous=None
            continue
        info,g=days[d]
        if previous is not None and (previous["last_id"]+1!=info["first_id"] or previous["last_trade_id"]+1!=info["first_trade_id"]):
            bad_boundaries.append([previous["day"],info["day"]])
        previous=info
        pair=all(g[k]["expected"]>=p["min_events_per_group_day"] for k in ("low","high"))
        if not pair:
            unavailable_pairs.append(d.isoformat())
        else:
            count_diff.append(rate(g["high"]["missing"],g["high"]["expected"])-rate(g["low"]["missing"],g["low"]["expected"]))
            money_diff.append(rate(g["high"]["missing_notional"],g["high"]["notional"])-rate(g["low"]["missing_notional"],g["low"]["notional"]))
        ordered.append({**info,"groups":{k:{**{a:b for a,b in v.items() if a not in ("notional","missing_notional")},
                    "notional_fixed16":str(v["notional"]),"missing_notional_fixed16":str(v["missing_notional"]),
                    "missing_pct":rate(v["missing"],v["expected"]),"missing_notional_pct":rate(v["missing_notional"],v["notional"])} for k,v in g.items()},"paired":pair})
    # Do not compress missing days or unavailable pairs into a fake continuous series.
    blocked=bool(missing_days or bad_boundaries or unavailable_pairs or any(d["live_only"] for d in ordered))
    def metric(values):
        if blocked:
            return {"status":"incomplete_or_inconsistent_day_series","equivalent":False,"days":len(values),"ci90_pp":None}
        b=p["block_days"]
        # Require agreement across a longer block sensitivity case.
        primary=bootstrap(values,b,p["margin_percentage_points"])
        sensitivity=bootstrap(values,min(2*b,28),p["margin_percentage_points"])
        return {"status":"equivalent_under_both_block_lengths" if primary["equivalent"] and sensitivity["equivalent"] else "not_established",
                "equivalent":primary["equivalent"] and sensitivity["equivalent"],"primary":primary,"longer_block":sensitivity}
    counts=metric(count_diff)
    notionals=metric(money_diff)
    return {"version":1,"protocol":p,"protocol_sha256":digest,"days":ordered,
            "missing_days":missing_days,"reference_boundary_discontinuities":bad_boundaries,"unavailable_pair_days":unavailable_pairs,
            "count_loss_equivalence":counts,"notional_loss_equivalence":notionals,
            "joint_equivalence_established":counts["equivalent"] and notionals["equivalent"],
            "bootstrap":{"replicates":REPLICATES,"seed":SEED,"alpha_each_tail":ALPHA,"method":"paired UTC day non-circular moving-block percentile interval"},
            "scope":"exploratory provider loss association; strict 90% CI inside predeclared margin in both block lengths. Approximate bootstrap equivalence, not exact classical TOST, power guarantee, causality or absence of gaps. Daily rates equal-weighted. Protocol hash alone does not prove preregistration. Field mismatches reported separately from missing IDs."}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--protocol",type=Path,required=True)
    p.add_argument("--reports",type=Path,nargs="+",required=True)
    p.add_argument("--output",type=Path,required=True)
    a=p.parse_args()
    try:
        require(not a.output.exists(),"output exists")
        r=analyze(a.protocol,a.reports)
        with a.output.open("x",encoding="utf-8") as f:
            json.dump(r,f,indent=2,allow_nan=False)
            f.write("\n")
        print(json.dumps({"joint_equivalence_established":r["joint_equivalence_established"],
                          "count_status":r["count_loss_equivalence"]["status"],"notional_status":r["notional_loss_equivalence"]["status"]}))
        return 0 if r["joint_equivalence_established"] else 2
    except (OSError,ValueError,TypeError,KeyError,OverflowError,RecursionError) as e:
        print(json.dumps({"error":str(e)}),file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
