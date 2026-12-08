"""Local operator-supplied expectation/actual comparisons with explicit timing and units."""
from datetime import datetime,timezone
from pathlib import Path
from math import isfinite
from urllib.parse import urlsplit
import json
ALLOWED={'CPI_MOM':'percent','CORE_CPI_MOM':'percent','PPI_MOM':'percent','PAYROLLS':'thousand_jobs','UNEMPLOYMENT':'percent','FED_TARGET_UPPER':'percent'}
def timestamp(v):
    d=datetime.fromisoformat(v.replace('Z','+00:00'))
    if d.tzinfo is None:raise ValueError('timezone required')
    return d.timestamp()
def parse(rows,now):
    if not isinstance(rows,list) or len(rows)>200:raise ValueError('invalid rows')
    result=[];seen=set()
    for r in rows:
        k=r['indicator'];unit=r['unit']
        if k not in ALLOWED or ALLOWED[k]!=unit:raise ValueError('unknown indicator or mismatched unit')
        event=timestamp(r['release_at']);expected_at=timestamp(r['expected_at']);actual_at=timestamp(r['actual_at'])
        if not expected_at<event<=actual_at<=now:raise ValueError('invalid expectation/release timeline')
        vals=[r['expected'],r['actual']]
        if not all(isinstance(x,(int,float)) and not isinstance(x,bool) and isfinite(x) for x in vals):raise ValueError('invalid macro values')
        links=[r['expectation_source'],r['actual_source']]
        if not all(isinstance(x,str) and urlsplit(x).scheme=='https' and urlsplit(x).netloc for x in links):raise ValueError('source URL required')
        if (k,event) in seen:raise ValueError('duplicate release')
        seen.add((k,event))
        result.append(dict(indicator=k,unit=unit,release_at=r['release_at'],expected_at=r['expected_at'],actual_at=r['actual_at'],
                           expected=vals[0],actual=vals[1],difference=vals[1]-vals[0],
                           expectation_source=links[0],actual_source=links[1],verification='operator_supplied_unverified'))
    return sorted(result,key=lambda r:r['release_at'],reverse=True)
def report(path,now):
    path=Path(path)
    if not path.exists():return dict(status='not_configured',rows=[],scope='No licensed consensus provider configured; optional local macro_surprises.json.')
    try:
        with path.open('rb') as f:raw=f.read(200001)
        if len(raw)>200000:raise ValueError('file too large')
        rows=parse(json.loads(raw),now)
        return dict(status='operator_supplied',rows=rows[:50],scope='Expectation and actual supplied by operator with explicit sources and timestamps; values not independently verified. Difference is percentage points or thousands of jobs, not BTC direction.')
    except Exception as e:return dict(status='unavailable',rows=[],error=type(e).__name__)
