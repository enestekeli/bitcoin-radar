"""Exploratory non-overlapping cluster bootstrap for time-local block differences."""
import math,random

VERSION="micro-cluster-bootstrap-v1"
CLUSTER_BLOCKS=6
MIN_BLOCKS=60
MIN_CLUSTERS=20
MIN_CAPTURES=3
DRAWS=2000
SEED=20261212

def percentile(sorted_values,p):
    pos=(len(sorted_values)-1)*p
    i=int(pos);j=min(i+1,len(sorted_values)-1)
    return sorted_values[i]+(sorted_values[j]-sorted_values[i])*(pos-i)

def interval(captures):
    # 30-minute clusters on the original monotonic grid within each capture.
    # Missing intermediate 5min blocks do not collapse time or fabricate data.
    clusters=[];blocks=0;contributors=0
    for rows in captures:
        grouped={};seen=set()
        for row in rows:
            k,v=row["block"],row["net_bps"]
            if type(k) is not int or k in seen or not math.isfinite(v):
                raise ValueError("invalid matched block")
            seen.add(k)
            bucket=k//CLUSTER_BLOCKS
            n,total=grouped.get(bucket,(0,0.))
            grouped[bucket]=(n+1,total+v)
        if grouped:contributors+=1
        blocks+=len(seen)
        clusters.extend(grouped[k] for k in sorted(grouped))
    n=len(clusters)
    result=dict(version=VERSION,matched_blocks=blocks,clusters=n,contributing_captures=contributors,
                cluster_minutes=30,draws=DRAWS,seed=SEED,nominal_level=.95,
                interval_bps=None,estimate_bps=None,status="insufficient",
                scope="Exploratory percentile cluster bootstrap, assumes clusters approximately exchangeable; dependence across clusters and selection bias remain. No multiplicity adjustment, p-value or strategy promotion.")
    if blocks:result["estimate_bps"]=sum(v for _,v in clusters)/blocks
    if blocks<MIN_BLOCKS or n<MIN_CLUSTERS or contributors<MIN_CAPTURES:return result
    rng=random.Random(SEED);draws=[]
    for _ in range(DRAWS):
        count=0;total=0.
        for _ in range(n):
            c,v=clusters[rng.randrange(n)]
            count+=c;total+=v
        draws.append(total/count)
    draws.sort()
    result.update(status="exploratory",interval_bps=[percentile(draws,.025),percentile(draws,.975)])
    return result
