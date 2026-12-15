"""Separate seconds-to-minutes liquidity markout research. No trading."""
import argparse,hashlib,heapq,json
from pathlib import Path
from bitcoin_radar.research.protocol_resources import read_protocol, data_root
from bitcoin_radar.research.micro_markout import MarkoutStudy,COSTS,DIRECTIONS,NS
from bitcoin_radar.research.micro_replay import replay
from bitcoin_radar.research.micro_review import digest,summarize

ROOT=Path(__file__).resolve().parents[2]
VERSION="liquidity-horizon-development-v1"
HORIZONS=(5,30,60,300,900)
QTY=.01
MAX_PENDING=20000

def protocol():
    raw=read_protocol(ROOT,"liquidity-horizon-development-v1.json")
    p=json.loads(raw)
    expected=dict(version=VERSION,horizons_seconds=list(HORIZONS),
        primary=dict(scenario="moderate",horizon_seconds=300),qty_btc=QTY,
        costs=[vars(c) for c in COSTS],cooldown_seconds=20,matched_block_seconds=3600,
        minimum_candidates_resolved=100,minimum_controls_resolved=100,
        minimum_resolution_fraction=.9,minimum_matched_blocks=20,minimum_contributing_captures=3)
    if any(p.get(k)!=v for k,v in expected.items()):raise ValueError("liquidity protocol changed")
    return p,hashlib.sha256(raw).hexdigest()

class HorizonStudy(MarkoutStudy):
    horizons=HORIZONS
    block_ns=3600*NS
    def __init__(self):
        self._serial=0
        super().__init__(controls=True,regimes=False,depth_qty=QTY)

    @property
    def pending(self):
        # Base reset/report can inspect all unresolved items; depth only visits due items.
        return [p for _,_,p in self._heap]

    @pending.setter
    def pending(self,items):
        self._heap=[]
        for p in items:self._enqueue(p)

    def _enqueue(self,p):
        if len(self._heap)>=MAX_PENDING:
            self.increment(p,"missing_pending_capacity");return
        self._serial+=1
        heapq.heappush(self._heap,(p["target"],self._serial,p))

    def _due(self,ns):
        # Take a snapshot of all due items before entry reschedules them.
        out=[]
        while self._heap and self._heap[0][0]<=ns:out.append(heapq.heappop(self._heap)[2])
        return out

    def _finish_pending(self,keep):
        for p in keep:self._enqueue(p)

    def report(self):
        r=super().report()
        r.update(version=VERSION,scope="Fixed-size displayed-depth markouts at 5/30/60/300/900 seconds, observed arrival order. Same existing six hypotheses, no strategy selection, real fills or promotion. Long horizons overlap and reset at gaps and shard boundaries.")
        r["control"].update(version="liquidity-hourly-controls-v1",scope="First evaluated absence per type per 20s slot; equal-weight local monotonic hour block contrasts, within each capture. Observations overlap; not independent or causal.")
        return r

def primary_screen(pooled,p):
    if pooled["status"]!="descriptive_only":return []
    out=[]
    for g,c in zip(pooled["groups"],pooled["comparisons"]):
        if g["scenario"]!=p["primary"]["scenario"] or g["horizon_seconds"]!=p["primary"]["horizon_seconds"]:continue
        a,b=g["candidate"],g["control"]
        checks=dict(candidate_count=a["resolved"]>=p["minimum_candidates_resolved"],
            control_count=b["resolved"]>=p["minimum_controls_resolved"],
            candidate_coverage=(a["resolution_fraction"] or 0)>=p["minimum_resolution_fraction"],
            control_coverage=(b["resolution_fraction"] or 0)>=p["minimum_resolution_fraction"],
            matched_blocks=c["matched_blocks"]>=p["minimum_matched_blocks"],
            capture_count=c["contributing_captures"]>=p["minimum_contributing_captures"])
        sufficient=all(checks.values())
        net=a["means"]["net_bps"];delta=c["mean_net_difference_bps"]
        status="insufficient" if not sufficient else "positive_descriptive" if net is not None and net>0 and delta is not None and delta>0 else "not_positive_descriptive"
        out.append(dict(kind=g["kind"],status=status,checks=checks,candidate_net_bps=net,
            matched_difference_bps=delta,promotion_authorized=False))
    return out

def review(paths):
    p,sha=protocol()
    if not 1<=len(paths)<=100:raise ValueError("provide 1-100 captures")
    results=[];sources=[];excluded=[];seen=set()
    for supplied in paths:
        path=Path(supplied)
        try:
            path=path.resolve(strict=True);h=digest(path)
            if h in seen:raise ValueError("duplicate content")
            seen.add(h)
            result=replay(path,study=HorizonStudy())
            if digest(path)!=h:raise ValueError("capture changed")
            results.append((path.name,result))
            sources.append(dict(file=path.name,sha256=h,records=result["records"],quality=result["capture_quality"],book_gaps=result["book_gaps"],trade_gaps=result["trade_gaps"]))
        except Exception as e:excluded.append(dict(file=path.name,reason=type(e).__name__,detail=str(e)[:200]))
    pooled=summarize(results,horizons=HORIZONS) if not excluded else dict(status="not_pooled",warnings=["one or more supplied captures excluded"],groups=[],comparisons=[])
    return dict(version=VERSION,protocol=p,protocol_sha256=sha,sources=sources,excluded=excluded,pooled=pooled,
        primary_screen=primary_screen(pooled,p),individual=[dict(file=n,report=r) for n,r in results],promotion_authorized=False,
        scope="Exploratory development; no automatic winner selection. Long horizons overlap, block differences do not establish significance. Depth VWAP estimates plus assumed residual costs; no actual execution.")

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("captures",nargs="+",type=Path);p.add_argument("--output",required=True,type=Path)
    a=p.parse_args()
    if a.output.suffix.lower()!=".json" or a.output.exists():p.error("output must be a new .json file")
    r=review(a.captures)
    with a.output.open("x",encoding="utf-8") as f:json.dump(r,f,indent=2,allow_nan=False);f.write("\n")
    print(json.dumps(dict(status=r["pooled"]["status"],captures=len(r["sources"]),excluded=r["excluded"],primary_screen=r["primary_screen"]),indent=2,allow_nan=False))
    if r["pooled"]["status"]!="descriptive_only":raise SystemExit(1)

if __name__=="__main__":main()
