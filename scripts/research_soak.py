"""Read-only monitoring of a running research instance; no order or network-provider requests."""
import argparse,json,math,time
from datetime import datetime,timezone
from pathlib import Path
from scripts.soak import fetch
from runtime_metrics import percentile

ROUTES=dict(runtime="/api/runtime",live="/api/live",archive="/api/micro-archive",shadow="/api/micro-shadow",research="/api/research-status")
VERSION="research-soak-v1"

def finite(v):return type(v) in (int,float) and math.isfinite(v) and v>=0

def sample(get=fetch,wall=time.time,mono=time.monotonic):
    now=wall();row=dict(epoch=now,mono=mono(),requests={})
    data={}
    for key,path in ROUTES.items():
        t=mono()
        try:
            r=get(path)
            if not isinstance(r,dict):raise ValueError("response")
            # Some legitimate health reports carry a nullable or non-null
            # error field; HTTP success is separate from subsystem health.
            data[key]=r;ok=True
        except Exception:ok=False;data[key]={}
        row["requests"][key]=dict(ok=ok,ms=round((mono()-t)*1000,3))
    r,l,a,s,v=(data[k] for k in ROUTES)
    cp=s.get("checkpoint") or {};o=v.get("observation") or {};cov=o.get("coverage") or {}
    row.update(uptime=r.get("uptime_seconds"),cpu=r.get("cpu_seconds"),rss=r.get("rss_bytes"),threads=r.get("threads"),
        book=bool(l.get("status")=="live" and l.get("book")),
        flow60=(l.get("flow") or {}).get("windows",{}).get("60",{}).get("complete") is True,
        archive_state=a.get("state"),archive_error=a.get("error"),archive_file=a.get("file"),
        accepted=a.get("accepted"),committed=a.get("committed"),previous_committed=a.get("previous_committed"),
        pending_bytes=a.get("pending_bytes"),peak_pending_bytes=a.get("peak_pending_bytes"),rotations=a.get("rotations"),
        archive_bytes=a.get("archive_bytes"),archive_budget=a.get("archive_budget_bytes"),
        shadow_state=s.get("state"),checkpoint_state=cp.get("state"),checkpoint_file=cp.get("file"),
        checkpoint_age_seconds=now-cp["saved_ms"]/1000 if finite(cp.get("saved_ms")) else None,
        research_safe=v.get("mode")=="research_shadow" and v.get("auto_paper_enabled") is False and v.get("manual_virtual_fills_allowed") is False,
        v2_protocol=o.get("protocol"),v2_status=o.get("status"),polls=cov.get("polls"),
        valid_polls=cov.get("valid_polls"),candles=o.get("selected_candles"),candidates=o.get("unique_candidates"),resolved=o.get("resolved"))
    row["archive_ok"]=row["archive_state"]=="recording" and not row["archive_error"]
    row["checkpoint_ok"]=row["checkpoint_state"]=="saving" and finite(row["checkpoint_age_seconds"]) and row["checkpoint_age_seconds"]<=150
    row["v2_ok"]=row["v2_protocol"]=="prospective-shadow-v2" and row["v2_status"]=="collecting" and finite(row["polls"])
    return row

def summary(rows,requested_seconds,interval,completed):
    n=len(rows)
    def rate(k):return sum(bool(r.get(k)) for r in rows)/n if n else 0.
    def values(k):return [r[k] for r in rows if finite(r.get(k))]
    def change(k):
        x=values(k);return x[-1]-x[0] if len(x)>=2 else None
    def maximum(k):return max(values(k),default=None)
    def total(r,k):
        a,b=r.get(k),r.get("previous_committed")
        return a+b if finite(a) and finite(b) else None
    for r in rows:
        # previous_committed covers already drained shards.
        r["total_committed"]=total(r,"committed")
        r["total_accepted"]=total(r,"accepted")
    restarts=0
    for a,b in zip(rows,rows[1:]):
        old,new=a.get("uptime"),b.get("uptime")
        if finite(old) and finite(new) and new<old:restarts+=1
        elif a.get("checkpoint_file") and b.get("checkpoint_file") and a["checkpoint_file"]!=b["checkpoint_file"]:restarts+=1
    span=rows[-1]["mono"]-rows[0]["mono"] if n>1 else 0
    max_gap=max((b["mono"]-a["mono"] for a,b in zip(rows,rows[1:])),default=0)
    http={k:sum(bool(r.get("requests",{}).get(k,{}).get("ok")) for r in rows)/n if n else 0 for k in ROUTES}
    rates={k:rate(k) for k in ("book","flow60","archive_ok","checkpoint_ok","research_safe","v2_ok")}
    committed=change("total_committed");polls=change("polls");candles=change("candles");valid=change("valid_polls")
    problems=[]
    if not completed or span<requested_seconds-2*interval or max_gap>3*interval or n<max(2,math.floor(requested_seconds/interval*.9)):problems.append("insufficient_sample_coverage")
    if restarts:problems.append("process_restart")
    if min(http.values())<.99:problems.append("http_availability")
    if rates["research_safe"]<1:problems.append("research_mode_not_verified")
    if rates["archive_ok"]<.99 or any(r.get("archive_state")=="failed" for r in rows):problems.append("archive_health")
    if rates["book"]<.95 or rates["flow60"]<.9:problems.append("market_stream_coverage")
    if rates["checkpoint_ok"]<.95:problems.append("checkpoint_health")
    if rates["v2_ok"]<.99 or polls is None or polls<=0 or valid is None or valid<=0 or candles is None or candles<=0:problems.append("v2_no_progress")
    if committed is None or committed<=0:problems.append("archive_no_progress")
    if any(b<a for a,b in zip(values("total_committed"),values("total_committed")[1:])):problems.append("archive_counter_regression")
    if any(b<a for a,b in zip(values("polls"),values("polls")[1:])):problems.append("v2_counter_regression")
    growth=change("archive_bytes");budget=values("archive_budget");used=values("archive_bytes")
    return dict(version=VERSION,status="sampled_checks_passed" if not problems else "incomplete_or_unhealthy",problems=problems,
        requested_seconds=requested_seconds,observed_span_seconds=span,samples=n,max_sample_gap_seconds=max_gap,completed=completed,
        http_success_fraction=http,health_fraction=rates,restarts=restarts,committed_delta=committed,
        polls_delta=polls,valid_polls_delta=valid,candles_delta=candles,candidates_delta=change("candidates"),resolved_delta=change("resolved"),
        peak_sampled_rss_bytes=maximum("rss"),rss_change_bytes=change("rss"),cpu_seconds_delta=change("cpu"),
        max_threads=maximum("threads"),max_pending_bytes=maximum("pending_bytes"),peak_pending_bytes=maximum("peak_pending_bytes"),
        archive_growth_bytes=growth,archive_bytes_per_hour=growth/span*3600 if span>0 and growth is not None and growth>=0 and not restarts else None,
        archive_budget_remaining_bytes=budget[-1]-used[-1] if budget and used else None,
        p95_ms={k:percentile([r["requests"][k]["ms"] for r in rows if r.get("requests",{}).get(k,{}).get("ok")],.95) for k in ROUTES},
        scope="Sampled checks on running localhost process, not continuous uptime, complete data capture, replay parity or profitability. Zero candidates alone is not failure; selected candles and valid polls must advance. Thresholds are operational diagnostics, not research acceptance.")

def run(minutes,interval,root):
    if type(minutes) is not int or not 1<=minutes<=1440 or type(interval) is not int or not 10<=interval<=60:raise ValueError("soak bounds")
    root=Path(root);root.mkdir(parents=True,exist_ok=True)
    stamp=datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ");raw=root/("research-soak-"+stamp+".jsonl");report=root/("research-soak-"+stamp+".json")
    rows=[];deadline=time.monotonic()+minutes*60;completed=False
    with raw.open("x",encoding="utf-8") as f:
        try:
            while time.monotonic()<deadline:
                t=time.monotonic();r=sample();rows.append(r);f.write(json.dumps(r,allow_nan=False)+"\n");f.flush()
                time.sleep(max(0,min(interval-(time.monotonic()-t),deadline-time.monotonic())))
            completed=True
        except KeyboardInterrupt:pass
        finally:
            result=summary(rows,minutes*60,interval,completed)
            with report.open("x",encoding="utf-8") as out:json.dump(result,out,indent=2,allow_nan=False);out.write("\n")
    print(json.dumps(result,indent=2));print("Samples:",raw);print("Report:",report)
    return result

if __name__=="__main__":
    p=argparse.ArgumentParser(description=__doc__);p.add_argument("--minutes",type=int,default=1440);p.add_argument("--interval",type=int,default=30)
    a=p.parse_args();result=run(a.minutes,a.interval,Path(__file__).resolve().parents[1]/"logs")
    if result["status"]!="sampled_checks_passed":raise SystemExit(1)
