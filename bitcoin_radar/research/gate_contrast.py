"""Read-only V2 gate cohort contrasts, not causal gate effects."""
import json,math
from collections import defaultdict
from statistics import mean
from bitcoin_radar.orchestration.engine import INTERVALS

VERSION="gate-contrast-v1"
DAY=86400000
MIN_BLOCKS=20
MIN_RESOLVED=30
MIN_FRACTION=.9

def compare(rows,now):
    # Fixed comparisons: pass vs each first-block reason, within UTC day,
    # selected interval, adaptive strategy, analysis version and limit config.
    # Mature missing outcomes stay in denominators. No mixing across gate versions.
    blocks=defaultdict(lambda:defaultdict(lambda:[0,[]]))
    excluded=0
    for i,observed,due,raw,outcome,resolved_ms in rows:
        if due>=now:continue
        p=json.loads(raw)
        if i not in INTERVALS or p.get("strategy") not in ("trend","mean_reversion","breakout") or p.get("analysis_fresh") is not True or not isinstance(p.get("version"),str) or not p.get("version") or not isinstance(p.get("limits"),dict):
            excluded+=1;continue
        reason=p.get("decision")
        if not isinstance(reason,str) or reason=="stale or missing analysis":excluded+=1;continue
        k=(i,p["strategy"],p["version"],json.dumps(p["limits"],sort_keys=True,separators=(",",":")),observed//DAY)
        g=blocks[k][reason];g[0]+=1
        if type(outcome) in (int,float) and math.isfinite(outcome) and type(resolved_ms) is int and resolved_ms<=now:
            g[1].append(outcome)
    totals=defaultdict(lambda:dict(matched_blocks=0,pass_mature=0,blocked_mature=0,pass_resolved=0,blocked_resolved=0,deltas=[]))
    for (i,s,v,limits,day),groups in sorted(blocks.items()):
        passed=groups.get("market_gates_passed")
        for reason,blocked in sorted(groups.items()):
            if reason=="market_gates_passed":continue
            g=totals[(i,s,v,limits,reason)]
            if passed is None:continue
            g["pass_mature"]+=passed[0];g["blocked_mature"]+=blocked[0]
            g["pass_resolved"]+=len(passed[1]);g["blocked_resolved"]+=len(blocked[1])
            if passed[1] and blocked[1]:
                g["matched_blocks"]+=1;g["deltas"].append(mean(passed[1])-mean(blocked[1]))
    result=[]
    for (i,s,v,limits,reason),g in sorted(totals.items()):
        pr=g["pass_resolved"]/g["pass_mature"] if g["pass_mature"] else None
        br=g["blocked_resolved"]/g["blocked_mature"] if g["blocked_mature"] else None
        ok=(g["matched_blocks"]>=MIN_BLOCKS and min(g["pass_resolved"],g["blocked_resolved"])>=MIN_RESOLVED and min(pr or 0,br or 0)>=MIN_FRACTION)
        delta=g.pop("deltas")
        result.append(dict(interval=i,strategy=s,analysis_version=v,limits=json.loads(limits),blocked_reason=reason,**g,
            pass_resolution_fraction=pr,blocked_resolution_fraction=br,status="descriptive" if ok else "insufficient",
            mean_difference_pct=mean(delta) if ok else None))
    return dict(version=VERSION,excluded_mature=excluded,comparisons=result,
        thresholds=dict(min_matched_days=MIN_BLOCKS,min_resolved_per_arm=MIN_RESOLVED,min_resolution_fraction=MIN_FRACTION),
        scope="Equal-weight UTC-day differences of resolved midpoint forward moves, pass minus blocked, within same interval, adaptive strategy, analysis version and limits. Observational, selection and residual confounding remain. No cost, counterfactual execution, causal gate effect, significance or promotion. Other simultaneous gates may differ.")
