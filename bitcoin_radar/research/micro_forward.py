"""Two-stage chronological research fold; freeze development choice before test review."""
import argparse,hashlib,json,math,sqlite3
from datetime import datetime
from pathlib import Path
from contextlib import closing
from bitcoin_radar.storage.micro_archive import FORMATS
from bitcoin_radar.research.micro_markout import DIRECTIONS
from bitcoin_radar.research.micro_review import review

VERSION="micro-forward-fold-v1"
EMBARGO_MS=60000
SCENARIO="moderate"
HORIZON=5
MIN_RESOLVED=100
MIN_RESOLUTION=.9
MIN_BLOCKS=20

def utc_ms(value):
    dt=datetime.fromisoformat(value.replace("Z","+00:00"))
    if dt.utcoffset() is None or dt.utcoffset().total_seconds()!=0:
        raise ValueError("explicit UTC timestamp required")
    return int(dt.timestamp()*1000)

def windows(start,cutoff,end):
    if any(type(x) is not int for x in (start,cutoff,end)) or not start<cutoff<cutoff+EMBARGO_MS<end:
        raise ValueError("invalid chronological windows")
    return dict(train_start_ms=start,train_end_ms=cutoff,test_start_ms=cutoff+EMBARGO_MS,test_end_ms=end)

def bounded_paths(paths,start,end):
    if not 1<=len(paths)<=100:raise ValueError("provide 1–100 closed captures")
    resolved=[]
    for supplied in paths:
        p=Path(supplied).resolve(strict=True)
        with closing(sqlite3.connect(p.as_uri()+"?mode=ro",uri=True,timeout=2)) as db:
            db.execute("PRAGMA query_only=ON")
            meta=dict(db.execute("SELECT key,value FROM meta"))
            if meta.get("format") not in FORMATS or meta.get("state")!="closed":
                raise ValueError("closed capture required")
            first=db.execute("SELECT wall_ms FROM events ORDER BY seq LIMIT 1").fetchone()
            last=db.execute("SELECT wall_ms FROM events ORDER BY seq DESC LIMIT 1").fetchone()
            if not first or not last or not start<=first[0]<=last[0]<end:
                raise ValueError("capture outside window: "+p.name)
        resolved.append(p)
    return resolved

def checked_review(paths,start,end):
    result=review(bounded_paths(paths,start,end))
    # Revalidate the actual reviewed sources, not only the initial SQLite metadata.
    # Review computes the digest before/after replay and rejects unstable files.
    for source in result["sources"]:
        quality=source.get("quality")
        if not quality:raise ValueError("reviewed source lacks capture time bounds")
        first,last=quality["first_wall_ms"],quality["last_wall_ms"]
        if first is None or last is None or quality["wall_backsteps"] or not start<=first<=last<end:
            raise ValueError("reviewed capture outside window")
    return result

def primary_rows(result):
    p=result["pooled"]
    if result["excluded"] or p["status"]!="descriptive_only":
        raise ValueError("all supplied captures must pass batch quality checks")
    groups={(g["kind"],g["scenario"],g["horizon_seconds"]):g for g in p["groups"]}
    comps={(g["kind"],g["scenario"],g["horizon_seconds"]):g for g in p["comparisons"]}
    rows=[]
    for kind in DIRECTIONS:
        k=(kind,SCENARIO,HORIZON);g=groups[k];c=comps[k];a,b=g["candidate"],g["control"]
        net=a["means"]["net_bps"];difference=c["mean_net_difference_bps"]
        eligible=(a["resolved"]>=MIN_RESOLVED and b["resolved"]>=MIN_RESOLVED
            and (a["resolution_fraction"] or 0)>=MIN_RESOLUTION and (b["resolution_fraction"] or 0)>=MIN_RESOLUTION
            and c["matched_blocks"]>=MIN_BLOCKS and net is not None and net>0
            and difference is not None and difference>0)
        rows.append(dict(kind=kind,scenario=SCENARIO,horizon_seconds=HORIZON,eligible=eligible,
            candidate=a,control=b,comparison=c))
    return rows

def select(rows):
    candidates=[r for r in rows if r["eligible"]]
    return min(candidates,key=lambda r:(-r["comparison"]["mean_net_difference_bps"],r["kind"]))["kind"] if candidates else None

def plan(paths,start,cutoff,end):
    w=windows(start,cutoff,end)
    result=checked_review(paths,start,cutoff)
    rows=primary_rows(result)
    return dict(version=VERSION,windows=w,selected=select(rows),development=rows,
        training_sources=result["sources"],scope="Development choice only. Future test captures have not been replayed by this command. No trading approval.")

def canonical(obj):
    return (json.dumps(obj,sort_keys=True,indent=2,allow_nan=False)+"\n").encode("utf-8")

def write_new(path,obj):
    with Path(path).open("xb") as f:f.write(canonical(obj))

def load_plan(path,expected_sha):
    raw=Path(path).read_bytes()
    if hashlib.sha256(raw).hexdigest()!=expected_sha.lower():
        raise ValueError("plan fingerprint mismatch")
    p=json.loads(raw)
    if p.get("version")!=VERSION:raise ValueError("unsupported plan")
    w=p["windows"]
    if w!=windows(w["train_start_ms"],w["train_end_ms"],w["test_end_ms"]):
        raise ValueError("invalid plan windows")
    if p.get("selected") not in (None,*DIRECTIONS) or p["selected"]!=select(p["development"]):
        raise ValueError("invalid plan choice")
    return p

def evaluate(p,paths):
    if p["selected"] is None:
        return dict(version=VERSION,status="no_development_candidate",selected=None,
            scope="No test outcome accessed; fixed development filter failed.")
    w=p["windows"]
    result=checked_review(paths,w["test_start_ms"],w["test_end_ms"])
    old={s["sha256"] for s in p["training_sources"]}
    if old & {s["sha256"] for s in result["sources"]}:raise ValueError("training capture reused")
    rows=primary_rows(result)
    row=next(r for r in rows if r["kind"]==p["selected"])
    return dict(version=VERSION,status="heldout_descriptive",selected=p["selected"],
        windows=w,test_sources=result["sources"],test=row,
        scope="Only frozen primary choice reported. Eligible flag applies fixed descriptive coverage and positive-mean filters, not statistical confirmation. Other hypotheses computed internally by replay, not selected or published. No strategy promotion.")

def main():
    ap=argparse.ArgumentParser(description=__doc__);sub=ap.add_subparsers(dest="command",required=True)
    a=sub.add_parser("plan")
    a.add_argument("--train-start",required=True,type=utc_ms);a.add_argument("--train-end",required=True,type=utc_ms)
    a.add_argument("--test-end",required=True,type=utc_ms);a.add_argument("--output",required=True,type=Path)
    a.add_argument("captures",nargs="+",type=Path)
    b=sub.add_parser("evaluate")
    b.add_argument("--plan",required=True,type=Path);b.add_argument("--plan-sha256",required=True)
    b.add_argument("--output",required=True,type=Path);b.add_argument("captures",nargs="*",type=Path)
    args=ap.parse_args()
    if args.output.exists() or args.output.suffix.lower()!=".json":ap.error("output must be a new JSON file")
    if args.command=="plan":
        p=plan(args.captures,args.train_start,args.train_end,args.test_end)
        write_new(args.output,p)
        print(json.dumps(dict(selected=p["selected"],plan_sha256=hashlib.sha256(canonical(p)).hexdigest()),indent=2))
    else:
        p=load_plan(args.plan,args.plan_sha256);result=evaluate(p,args.captures)
        result["plan_sha256"]=args.plan_sha256.lower()
        write_new(args.output,result)
        print(json.dumps(dict(status=result["status"],selected=result["selected"]),indent=2))

if __name__=="__main__":main()
