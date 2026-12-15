"""Batch review of independent local capture shards; descriptive research only."""
import argparse,hashlib,json,math
from collections import Counter
from pathlib import Path
from bitcoin_radar.research.micro_markout import MarkoutStudy,DIRECTIONS,COSTS,HORIZONS
from bitcoin_radar.research.micro_replay import replay
from bitcoin_radar.research.micro_uncertainty import interval
from bitcoin_radar.analysis.micro_regime import REGIMES

VERSION="micro-batch-review-v1"

def digest(path):
    h=hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda:f.read(1024*1024),b""):h.update(chunk)
    return h.hexdigest()

def key(g):return (g["kind"],g["scenario"],g["horizon_seconds"])

def pool_group(rows):
    n=sum(r["resolved"] for r in rows);c=sum(r["candidates"] for r in rows)
    missing=Counter()
    for r in rows:missing.update(r["missing"])
    fields=rows[0]["means"].keys() if rows else ()
    means={k:sum(r["means"][k]*r["resolved"] for r in rows if r["resolved"])/n if n else None for k in fields}
    return dict(kind=rows[0]["kind"],scenario=rows[0]["scenario"],horizon_seconds=rows[0]["horizon_seconds"],
                candidates=c,entries=sum(r["entries"] for r in rows),resolved=n,missing=dict(missing),
                resolution_fraction=n/c if c else None,
                positive_net_fraction=sum(r["positive_net_fraction"]*r["resolved"] for r in rows if r["resolved"])/n if n else None,
                means=means)

def summarize(reports,uncertainty=False,horizons=HORIZONS):
    warnings=[];intervals=[]
    for name,result in reports:
        q=result["capture_quality"]
        if q["wall_backsteps"]:warnings.append(name+": wall clock moved backward")
        first,last=q["first_wall_ms"],q["last_wall_ms"]
        if first is None or last is None or last<first:warnings.append(name+": unusable capture time bounds")
        else:intervals.append((first,last,name))
    intervals.sort()
    max_end=None;prior=None
    for first,last,name in intervals:
        if max_end is not None and first<=max_end:
            warnings.append(name+": capture overlaps "+prior)
        if max_end is None or last>max_end:max_end=last;prior=name
    # Avoid pooling questionable chronology; individual studies remain available.
    if warnings or not reports:
        return dict(status="not_pooled",warnings=warnings or ["no usable captures"],groups=[],comparisons=[])
    studies=[r["study"] for _,r in reports]
    candidate=[{key(g):g for g in s["groups"]} for s in studies]
    controls=[{key(g):g for g in s["control"]["groups"]} for s in studies]
    comparison=[{key(g):g for g in s["control"]["comparisons"]} for s in studies]
    groups=[];comparisons=[]
    for kind in DIRECTIONS:
        for cost in COSTS:
            for horizon in horizons:
                k=(kind,cost.name,horizon)
                a=pool_group([s[k] for s in candidate]);b=pool_group([s[k] for s in controls])
                rows=[s[k] for s in comparison]
                n=sum(r["matched_blocks"] for r in rows)
                def mean(field):
                    return sum(r[field]*r["matched_blocks"] for r in rows if r["matched_blocks"])/n if n else None
                groups.append(dict(kind=kind,scenario=cost.name,horizon_seconds=horizon,candidate=a,control=b))
                comparisons.append(dict(kind=kind,scenario=cost.name,horizon_seconds=horizon,
                    matched_blocks=n,contributing_captures=sum(r["matched_blocks"]>0 for r in rows),
                    candidate_resolved_in_blocks=sum(r["candidate_resolved_in_blocks"] for r in rows),
                    control_resolved_in_blocks=sum(r["control_resolved_in_blocks"] for r in rows),
                    mean_net_difference_bps=mean("mean_net_difference_bps"),mean_gross_difference_bps=mean("mean_gross_difference_bps"),
                    positive_difference_blocks=sum(r["positive_difference_blocks"] for r in rows)))
                if uncertainty:
                    comparisons[-1]["uncertainty"]=interval([r.get("block_net_differences",[]) for r in rows])
    return dict(status="descriptive_only",warnings=[],groups=groups,comparisons=comparisons)

def review(paths,uncertainty=False,regimes=False):
    if not 1<=len(paths)<=100:raise ValueError("provide 1-100 capture files")
    seen=set();results=[];excluded=[];sources=[]
    for supplied in paths:
        path=Path(supplied)
        try:
            path=path.resolve(strict=True);sha=digest(path)
            if sha in seen:
                excluded.append(dict(file=path.name,reason="duplicate_content"));continue
            seen.add(sha)
            result=replay(path,study=MarkoutStudy(controls=True,regimes=regimes))
            if digest(path)!=sha:
                excluded.append(dict(file=path.name,reason="file_changed"));continue
            sources.append(dict(file=path.name,sha256=sha,bytes=path.stat().st_size,
                records=result["records"],sessions=result["sessions"],trade_gaps=result["trade_gaps"],
                book_gaps=result["book_gaps"],quality=result["capture_quality"]))
            results.append((path.name,result))
        except (OSError,ValueError,TypeError,KeyError,OverflowError) as e:
            excluded.append(dict(file=path.name,reason=type(e).__name__,detail=str(e)[:200]))
        except Exception as e:
            # e.g. malformed SQLite file; do not silently count it as valid.
            excluded.append(dict(file=path.name,reason=type(e).__name__))
    pooled=summarize(results,uncertainty=uncertainty)
    if regimes and pooled["status"]=="descriptive_only":
        pooled["regimes"]={label:summarize([(name,dict(result,study=result["study"]["regimes"]["groups"][label])) for name,result in results],uncertainty=False) for label in REGIMES}
    return dict(version=VERSION,sources=sources,excluded=excluded,pooled=pooled,
                individual=[dict(file=name,report=result) for name,result in results],
                scope="One study per closed shard; no carryover across files. Time overlap or wall backsteps prevent pooling. Dedup by full file SHA-256. Other missing data and selection bias remain. No statistical significance, strategy promotion or portfolio backtest.")

def print_summary(report):
    p=report["pooled"]
    print("MICRO REVIEW | "+p["status"])
    print(f"Captures: {len(report['sources'])} | Excluded: {len(report['excluded'])}")
    for x in report["excluded"]:print("EXCLUDED",x["file"],x["reason"])
    for w in p["warnings"]:print("WARNING",w)
    def fmt(x):return "-" if x is None else f"{x:.3f}"
    if p["groups"]:
        print("kind | scenario | seconds | candidate resolved/total | control resolved/total | candidate net bps | control net bps | matched blocks | difference bps")
        for g,c in zip(p["groups"],p["comparisons"]):
            a,b=g["candidate"],g["control"]
            print(f"{g['kind']} | {g['scenario']} | {g['horizon_seconds']} | {a['resolved']}/{a['candidates']} | {b['resolved']}/{b['candidates']} | {fmt(a['means']['net_bps'])} | {fmt(b['means']['net_bps'])} | {c['matched_blocks']} | {fmt(c['mean_net_difference_bps'])}")
    print("Descriptive only; no verified trading edge.")

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("captures",nargs="+",type=Path);p.add_argument("--output",type=Path)
    p.add_argument("--uncertainty",action="store_true",help="exploratory clustered bootstrap intervals")
    p.add_argument("--regimes",action="store_true",help="stratify by signal-time regime")
    args=p.parse_args()
    if args.output and (args.output.suffix.lower()!=".json" or args.output.exists()):p.error("output must be a new .json file")
    result=review(args.captures,uncertainty=args.uncertainty,regimes=args.regimes)
    if args.output:
        with args.output.open("x",encoding="utf-8") as f:json.dump(result,f,indent=2,allow_nan=False);f.write("\n")
    print_summary(result)

if __name__=="__main__":main()
