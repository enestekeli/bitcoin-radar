"""Descriptive out-of-sample observations; never treat heuristic risk as probability."""
from math import isfinite,sqrt
from statistics import mean,median
def summarize(rows):
    # One pre-recorded observation per non-overlapping interval horizon.
    groups={}
    for row in sorted(rows,key=lambda r:(r['observed_ms'],r['id'])):
        a=row['analysis'];key=(a.get('version','unknown'),row['interval'],row['mode'])
        groups.setdefault(key,[]).append(row)
    out=[]
    for (version,interval,mode),items in sorted(groups.items()):
        last_due=-1;selected=[];excluded=0
        for r in items:
            if r['observed_ms']<=last_due:excluded+=1;continue
            last_due=r['due_ms'];selected.append(r)
        buckets={}
        for r in selected:
            a=r['analysis'];risk=a.get('risk',{});score=risk.get('score')
            # Incomplete analyses remain separate; never imply low score means safe.
            label='incomplete' if a.get('assessment')=='insufficient_data' or risk.get('level')=='incomplete' else '0-29' if isinstance(score,(int,float)) and 0<=score<30 else '30-59' if isinstance(score,(int,float)) and 30<=score<60 else '60-100' if isinstance(score,(int,float)) and 60<=score<=100 else 'unknown'
            buckets.setdefault(label,[]).append(r)
        stats=[]
        for label,b in sorted(buckets.items()):
            obs=[r for r in b if isinstance(r.get('outcome_pct'),(int,float)) and isfinite(r['outcome_pct'])]
            values=[abs(r['outcome_pct']) for r in obs]
            directional=[r for r in obs if r['bias'] in ('bullish','bearish')]
            hits=sum((r['outcome_pct']>0 if r['bias']=='bullish' else r['outcome_pct']<0) for r in directional)
            n=len(directional)
            # Wilson interval is descriptive only; serial dependence can remain.
            ci=None
            if n>=20:
                p=hits/n;z=1.96;den=1+z*z/n
                center=(p+z*z/(2*n))/den
                margin=z*sqrt(p*(1-p)/n+z*z/(4*n*n))/den
                ci=[100*max(0,center-margin),100*min(1,center+margin)]
            stats.append(dict(bucket=label,observations=len(b),resolved=len(obs),pending=len(b)-len(obs),
                mean_absolute_move_pct=mean(values) if values else None,median_absolute_move_pct=median(values) if values else None,
                directional_count=n,directional_match_pct=100*hits/n if n>=20 else None,nominal_wilson95_pct=ci,
                sample_status='limited' if len(obs)<30 else 'descriptive'))
        out.append(dict(version=version,interval=interval,mode=mode,excluded_overlap=excluded,buckets=stats))
    return dict(groups=out,scope='Observed close-to-close movement, not simulated PnL. Non-overlap within version/mode/interval only; groups may overlap. Missing outcomes excluded from movement statistics. No automatic risk calibration or score changes; nominal intervals assume independent observations.')
