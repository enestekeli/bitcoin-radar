"""Independent Binance spot book replay and REST checkpoint comparison.

Only same-update-ID comparisons count as exact parity. A checkpoint inside
a batched event permits comparisons on untouched levels only, never a pass.
Separate read-only snapshot collector; no change to Rust capture.
"""
from __future__ import annotations

import argparse
from bisect import bisect_left, bisect_right
from collections import Counter
import hashlib
import json
from pathlib import Path
import sys
import time
import urllib.error
import urllib.request

from rust_capture_audit import audit, parse, require, MAX_LINE, MAX_FILE
from binance_reconcile import fixed, unsigned

URL = "https://data-api.binance.vision/api/v3/depth?symbol=BTCUSDT&limit=100"
FUTURES_URL = "https://fapi.binance.com/fapi/v1/depth?symbol=BTCUSDT&limit=100"
URLS = {"spot": URL, "usdt_perpetual": FUTURES_URL}
MAX_BODY = 4 * 1024 * 1024
MAX_PROBES = 120
MAX_PENDING = 2000
MAX_PENDING_BYTES = 16 * 1024 * 1024
MAX_LEVELS = 20_000
SCHEMA = 1


def levels(rows, zero=False):
    require(type(rows) is list and len(rows) <= MAX_LEVELS, "invalid depth rows")
    out = {}
    for row in rows:
        require(type(row) is list and len(row) == 2, "invalid level")
        p = fixed(row[0])
        q = 0 if zero and type(row[1]) is str and row[1] in ("0", *("0."+"0"*n for n in range(1,9))) else fixed(row[1])
        require(p not in out, "duplicate price")
        out[p] = q
    return out


def snapshot(raw):
    v = parse(raw)
    require(type(v) is dict and type(v.get("lastUpdateId")) is int, "bad snapshot")
    ident = unsigned(v["lastUpdateId"])
    b, a = levels(v["bids"]), levels(v["asks"])
    require(b and a and max(b) < min(a), "empty/crossed snapshot")
    # REST response order is part of the visible coverage contract.
    require(list(b) == sorted(b, reverse=True) and list(a) == sorted(a), "unordered snapshot")
    return ident, b, a


def delta(raw):
    obj = parse(raw)
    require(type(obj) is dict, "bad stream frame")
    if obj.get("stream") != "btcusdt@depth@100ms":
        require(obj.get("stream") == "btcusdt@aggTrade", "unexpected spot stream")
        return None
    v = obj["data"]
    require(type(v) is dict and v.get("e") == "depthUpdate" and v.get("s") == "BTCUSDT", "wrong depth identity")
    require(type(v.get("U")) is int and type(v.get("u")) is int, "bad depth ID type")
    u, last = unsigned(v["U"]), unsigned(v["u"])
    require(u <= last, "reversed update span")
    return u, last, levels(v["b"], True), levels(v["a"], True)


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def collect(path, probes, interval, market="spot"):
    url = URLS[market]
    require(1 <= probes <= MAX_PROBES and 10 <= interval <= 300, "probe limits")
    opener = urllib.request.build_opener(NoRedirect())
    with path.open("x", encoding="utf-8") as out:
        for i in range(probes):
            began = time.monotonic_ns()
            wall = time.time_ns() // 1_000_000
            status = None
            raw = None
            error = None
            try:
                req = urllib.request.Request(url, headers={"Cache-Control":"no-cache, no-store","User-Agent":"BitcoinRadarParity/1"})
                with opener.open(req, timeout=5) as response:
                    status = response.status
                    require(response.headers.get("Age","0") == "0", "cached checkpoint")
                    body = response.read(MAX_BODY+1)
                    require(len(body) <= MAX_BODY, "checkpoint too large")
                    raw = body.decode("utf-8")
                    snapshot(raw)
            except (OSError, ValueError, KeyError, TypeError, RecursionError) as exc:
                if isinstance(exc, urllib.error.HTTPError):
                    status = exc.code
                error = str(exc)[:512]
            row = {"version": SCHEMA,"probe": i,"source": "binance","market":market,"symbol":"BTCUSDT",
                   "url":url,"start_wall_ms":wall,"end_wall_ms":time.time_ns()//1_000_000,
                   "elapsed_ns":time.monotonic_ns()-began,"http_status":status,"error":error,"raw":raw}
            out.write(json.dumps(row,ensure_ascii=True)+"\n")
            out.flush()
            # Never continue polling after a rate-limit/ban or other HTTP failure.
            if status in (418,429) or (status is not None and status != 200):
                break
            if i+1 < probes:
                time.sleep(interval)
    return 0


def checkpoints(path, market="spot"):
    refs = []
    reports = []
    digest = hashlib.sha256()
    total = 0
    with path.open("rb") as f:
        while line := f.readline(MAX_LINE+1):
            total += len(line)
            require(total <= 128*1024*1024 and len(line)<=MAX_LINE and line.endswith(b"\n"),"checkpoint file bound")
            digest.update(line)
            r = parse(line)
            i = len(reports)
            require(i < MAX_PROBES and type(r) is dict and r.get("version")==SCHEMA and r.get("probe")==i
                    and (r.get("source"),r.get("market"),r.get("symbol"),r.get("url"))==("binance",market,"BTCUSDT",URLS[market]),
                    "checkpoint identity/sequence")
            report = {"probe":i,"status":"not_aligned","update_id":None}
            reports.append(report)
            if r.get("error") is not None or r.get("http_status") != 200:
                report.update(status="probe_failed",error=str(r.get("error"))[:512])
                continue
            require(type(r.get("raw")) is str,"missing checkpoint raw")
            ident,b,a = snapshot(r["raw"])
            report["update_id"]=ident
            refs.append((ident,i,b,a))
    require(reports,"no checkpoint attempts")
    refs.sort(key=lambda x:(x[0],x[1]))
    return refs,reports,digest.hexdigest()


def compare(local, reference, touched, n, bid, floor):
    """Use top-N at exact boundaries; mid-batch uses only shared known band.
    Unknown initial snapshot tail is never inferred to be zero."""
    lp = sorted(local,reverse=bid)[:n]
    rp = sorted(reference,reverse=bid)[:n]
    if len(lp)<n or len(rp)<n:
        return None
    inside = (lambda p:p>=floor) if bid else (lambda p:p<=floor)
    if not all(inside(p) for p in lp+rp):
        return None
    if touched is None:
        keys = set(lp)|set(rp)
        # For exact top-N membership, absence from a top-N list differs even
        # when the level exists farther down the full local book.
        bad = [p for p in keys if (p in lp)!=(p in rp) or (p in lp and local[p]!=reference[p])]
        return {"compared":len(keys),"excluded_touched":0,"mismatches":len(bad),"example_prices_fixed8":sorted(bad)[:10]}
    cutoff=max(lp[-1],rp[-1]) if bid else min(lp[-1],rp[-1])
    known=(lambda p:p>=cutoff) if bid else (lambda p:p<=cutoff)
    keys={p for p in lp+rp if known(p)}
    excluded=len(keys&touched)
    keys-=touched
    bad=[p for p in keys if local.get(p,0)!=reference.get(p,0)]
    return {"compared":len(keys),"excluded_touched":excluded,"mismatches":len(bad),"example_prices_fixed8":sorted(bad)[:10]}


class Replay:
    def __init__(self,refs,reports,n):
        self.refs=refs
        self.ids=[r[0] for r in refs]
        self.reports=reports
        self.n=n
        self.stats=Counter()
        self.sid=0
        self.reset()

    def reset(self):
        self.book=None
        self.pending=[]
        self.pending_bytes=0
        self.failed=False

    def invalidate(self,reason):
        self.stats[reason]+=1
        self.book=None
        self.pending=[]
        self.pending_bytes=0
        self.failed=True

    def check(self,lo,hi,touched,exact,book):
        ident,b,a,low,high=book
        for _,i,rb,ra in self.refs[bisect_left(self.ids,lo):bisect_right(self.ids,hi)]:
            r=self.reports[i]
            if r["status"] not in ("not_aligned","anchor_only","insufficient_coverage"):
                continue
            sides=[compare(b,rb,None if exact else touched[0],self.n,True,low),
                   compare(a,ra,None if exact else touched[1],self.n,False,high)]
            if any(s is None for s in sides) or not all(s["compared"]>0 for s in sides):
                r.update(status="insufficient_coverage",session=self.sid)
                continue
            bad=sum(s["mismatches"] for s in sides)
            r.update(status=("exact_mismatch" if bad else "exact_match") if exact else
                     ("partial_mismatch" if bad else "partial_consistent"),
                     session=self.sid,local_update_id=ident,bids=sides[0],asks=sides[1])

    def anchor(self,raw):
        if self.failed:
            return
        ident,b,a=snapshot(raw)
        require(len(b)+len(a)<=MAX_LEVELS,"snapshot capacity")
        self.book=(ident,b,a,min(b),max(a))
        self.stats["anchors"]+=1
        for _,i,_,_ in self.refs[bisect_left(self.ids,ident):bisect_right(self.ids,ident)]:
            if self.reports[i]["status"]=="not_aligned":
                self.reports[i].update(status="anchor_only",session=self.sid)
        pending=self.pending
        self.pending=[]
        self.pending_bytes=0
        for d in pending:
            if self.failed:
                break
            self.apply(d)

    def apply(self,d):
        u,last,db,da=d
        prev,b,a,low,high=self.book
        if last<=prev:
            self.stats["old_deltas"]+=1
            return
        if u>prev+1:
            self.invalidate("sequence_gaps")
            return
        # Validate candidate before publishing any comparison, even partial.
        # Partial checks need pre-event quantities only on untouched levels;
        # those are unchanged by the application below.
        for side,changes in ((b,db),(a,da)):
            for p,q in changes.items():
                if q:
                    side[p]=q
                else:
                    side.pop(p,None)
        if not b or not a or max(b)>=min(a) or len(b)+len(a)>MAX_LEVELS:
            self.invalidate("invalid_book_after_delta")
            return
        self.book=(last,b,a,low,high)
        self.stats["applied_deltas"]+=1
        if last>prev+1:
            self.check(prev+1,last-1,(set(db),set(da)),False,self.book)
        self.check(last,last,None,True,self.book)

    def event(self,raw):
        if self.failed:
            return
        d=delta(raw)
        if d is None:
            return
        if self.book is not None:
            self.apply(d)
            return
        self.pending_bytes+=len(raw.encode("utf-8"))
        if len(self.pending)>=MAX_PENDING or self.pending_bytes>MAX_PENDING_BYTES:
            self.invalidate("bootstrap_overflow")
            return
        self.pending.append(d)


class FuturesReplay(Replay):
    """USD-M bridge U <= snapshot ID <= u, then pu == preceding u.
    No inference that global futures update IDs are contiguous integers.
    Intermediate batched checkpoints deliberately remain unaligned.
    """
    def reset(self):
        super().reset()
        self.bridged=False
        self.previous_stream=None

    def event(self,raw):
        if self.failed:
            return
        obj=parse(raw)
        require(type(obj) is dict,"bad futures frame")
        if obj.get("stream") != "btcusdt@depth@100ms":
            require(obj.get("stream") in ("btcusdt@aggTrade","btcusdt@markPrice@1s","btcusdt@forceOrder"),"unknown futures stream")
            return
        v=obj["data"]
        require(type(v.get("pu")) is int and ("st" not in v or type(v["st"]) is int and v["st"]==1),"invalid futures previous ID or market")
        u,last,b,a=delta(raw)
        pu=unsigned(v["pu"])
        if pu>=last or self.previous_stream is not None and (pu!=self.previous_stream or last<=self.previous_stream):
            self.invalidate("sequence_gaps")
            return
        self.previous_stream=last
        d=(u,last,pu,b,a)
        if self.book is not None:
            self.apply(d)
            return
        self.pending_bytes+=len(raw.encode("utf-8"))
        if len(self.pending)>=MAX_PENDING or self.pending_bytes>MAX_PENDING_BYTES:
            self.invalidate("bootstrap_overflow")
            return
        self.pending.append(d)

    def apply(self,d):
        u,last,pu,db,da=d
        prev,b,a,low,high=self.book
        if not self.bridged:
            if last<prev:
                self.stats["old_deltas"]+=1
                return
            if not u<=prev<=last:
                self.invalidate("sequence_gaps")
                return
        elif pu!=prev or last<=prev:
            self.invalidate("sequence_gaps")
            return
        for side,changes in ((b,db),(a,da)):
            for p,q in changes.items():
                if q:
                    side[p]=q
                else:
                    side.pop(p,None)
        if not b or not a or max(b)>=min(a) or len(b)+len(a)>MAX_LEVELS:
            self.invalidate("invalid_book_after_delta")
            return
        self.book=(last,b,a,low,high)
        self.bridged=True
        self.stats["applied_deltas"]+=1
        # Equality with the primary anchor isn't independent replay evidence.
        if last>prev:
            self.check(last,last,None,True,self.book)


def run(capture,reference,n,market="spot"):
    require(1<=n<=100,"top N must be 1..100")
    a=audit(capture)
    m=a["metadata"]
    require((m["venue"],m["market"],m["symbol"])==("binance",market,"BTCUSDT"),"capture market mismatch")
    refs,reports,refhash=checkpoints(reference,market)
    replay=(Replay if market=="spot" else FuturesReplay)(refs,reports,n)
    h=hashlib.sha256()
    total=0
    with capture.open("rb") as f:
        while line:=f.readline(MAX_LINE+1):
            total+=len(line)
            require(total<=MAX_FILE and len(line)<=MAX_LINE and line.endswith(b"\n"),"capture size/line limit")
            h.update(line)
            r=parse(line)
            kind=r["kind"]
            if kind=="session_begin":
                replay.reset()
                replay.sid=r["session"]
            elif kind in ("session_end","session_error"):
                replay.reset()
            elif kind in ("snapshot","event"):
                try:
                    if kind=="snapshot":
                        replay.anchor(r["raw"])
                    else:
                        replay.event(r["raw"])
                except (ValueError,KeyError,TypeError,RecursionError):
                    replay.invalidate("invalid_replay_input")
    require(h.hexdigest()==a["sha256"],"capture changed during replay")
    counts=Counter(r["status"] for r in reports)
    exact=counts["exact_match"]+counts["exact_mismatch"]
    return {"version":SCHEMA,"market":market,"top_n_per_side":n,"raw_sha256":a["sha256"],"checkpoint_sha256":refhash,
            "checkpoint_attempts":len(reports),"checkpoint_status_counts":dict(counts),
            "exact_comparisons":exact,"exact_matches":counts["exact_match"],
            "exact_match_ratio":None if not exact else counts["exact_match"]/exact,
            "exact_coverage_ratio":exact/len(reports),"replay":dict(replay.stats),
            "collector_interruptions":a["collector_summary"]["interruptions"],"checkpoints":reports,
            "some_exact_comparison":bool(exact),"any_mismatch":bool(counts["exact_mismatch"]+counts["partial_mismatch"]),
            "scope":"independent offline parser; separate REST read path from same provider, not independent market truth or comparison of Rust in-memory state. Partial comparisons never count as exact. Futures uses exact boundaries only."}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    sub=p.add_subparsers(dest="command",required=True)
    c=sub.add_parser("collect")
    c.add_argument("output",type=Path)
    c.add_argument("--probes",type=int,default=6)
    c.add_argument("--interval",type=int,default=30)
    c.add_argument("--market",choices=URLS,default="spot")
    v=sub.add_parser("verify")
    v.add_argument("capture",type=Path)
    v.add_argument("checkpoints",type=Path)
    v.add_argument("output",type=Path)
    v.add_argument("--top",type=int,default=20)
    v.add_argument("--market",choices=URLS,default="spot")
    a=p.parse_args()
    try:
        if a.command=="collect":
            return collect(a.output,a.probes,a.interval,a.market)
        require(not a.output.exists(),"output exists")
        r=run(a.capture,a.checkpoints,a.top,a.market)
        with a.output.open("x",encoding="utf-8") as f:
            json.dump(r,f,indent=2,allow_nan=False)
            f.write("\n")
        print(json.dumps({k:r[k] for k in ("checkpoint_status_counts","exact_match_ratio","exact_coverage_ratio","replay")}))
        # No exact match evidence is inconclusive, even if partial checks agree.
        return 0 if r["some_exact_comparison"] and not r["any_mismatch"] and not any(r["replay"].get(k) for k in ("sequence_gaps","invalid_book_after_delta","invalid_replay_input","bootstrap_overflow")) else 2
    except (OSError,ValueError,TypeError,KeyError,RecursionError) as e:
        print(json.dumps({"error":str(e)}),file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
