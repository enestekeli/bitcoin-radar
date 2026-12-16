"""Development-only receipt-time Binance spot/perpetual lead-lag diagnostic.

One stopped supervisor run, verified raw and historical normalization, fresh
causal book replay. Descriptive correlations, not a significance test or signal.
"""
import argparse
from collections import Counter
import hashlib
import json
import math
import os
from pathlib import Path
import sys

from capture_bundle import load_bundle, check_raw, check_normalized, read_manifest, sha_file
from market_book_replay import build as replay_build, MAX_ROWS, MAX_OUTPUT
from market_book_features import best_levels
from rust_capture_audit import parse, require, integer, MAX_FILE, MAX_LINE
from verify_normalization import NORM_MAX

MODES = ("binance", "binance-futures")
STEP = 1_000_000_000
MAX_AGE = 500_000_000
CLOCK_TOLERANCE_MS = 250
LAGS = (-5, -2, -1, 0, 1, 2, 5)
MIN_PAIRS = 60
RETURN_SCALE = 10**12
MAX_BOOK_LINE = 128*1024


def verify_clock(path, expected_hash, before, after):
    """Check a common receipt origin, not external NTP or network latency."""
    h = hashlib.sha256()
    total = 0
    with path.open("rb") as f:
        while line := f.readline(MAX_LINE+1):
            total += len(line)
            require(total <= MAX_FILE and len(line) <= MAX_LINE and line.endswith(b"\n"),
                    "raw clock input bound")
            h.update(line)
            r = parse(line)
            origin = r["receipt_wall_ms"] - r["receipt_mono_ns"]//1_000_000
            require(before-CLOCK_TOLERANCE_MS <= origin <= after+CLOCK_TOLERANCE_MS,
                    "shared receipt clock anchor disagreement")
    require(h.hexdigest() == expected_hash, "raw changed during clock verification")


def rows(path, manifest):
    h = hashlib.sha256()
    total = n = 0
    previous = None
    states = Counter()
    with path.open("rb") as f:
        while line := f.readline(MAX_BOOK_LINE+1):
            total += len(line)
            n += 1
            require(total <= MAX_OUTPUT and n <= MAX_ROWS
                    and len(line) <= MAX_BOOK_LINE and line.endswith(b"\n"),
                    "book row bound")
            h.update(line)
            r = parse(line)
            require(type(r) is dict and r.get("version") == 1 and integer(r.get("raw_seq"))
                    and integer(r.get("available_mono_ns")), "invalid book row")
            key = (r["available_mono_ns"],r["raw_seq"])
            require(previous is None or (key[0] >= previous[0] and key[1] > previous[1]),
                    "book receipt order")
            previous = key
            states[r["state"]] += 1
            yield r
    require(n == manifest["rows"] and total == manifest["books_bytes"]
            and dict(states) == manifest["state_counts"]
            and h.hexdigest() == manifest["books_sha256"], "book output integrity mismatch")


def at_boundary(row, at, top):
    if row is None or row["state"] != "ready":
        return None
    require(integer(row["last_applied_receipt_mono_ns"])
            and row["last_applied_receipt_mono_ns"] <= row["available_mono_ns"] < at,
            "future book at boundary")
    if at-row["last_applied_receipt_mono_ns"] > MAX_AGE:
        return None
    b,_,a,_ = best_levels(row,top)
    return {"mid_twice_fixed8":b+a,"raw_seq":row["raw_seq"],"session":row["session"],
            "applied_raw_seq":row["last_applied_raw_seq"],
            "book_available_mono_ns":row["available_mono_ns"],
            "applied_receipt_mono_ns":row["last_applied_receipt_mono_ns"]}


class Grid:
    def __init__(self, iterable, top):
        self.iterator = iter(iterable)
        self.head = next(self.iterator,None)
        self.latest = None
        self.top = top

    def sample(self, at):
        # Strictly earlier than the grid time: events tied at the boundary
        # never leak in. Within a feed, sequence orders equal receipts.
        while self.head is not None and self.head["available_mono_ns"] < at:
            self.latest = self.head
            self.head = next(self.iterator,None)
        return at_boundary(self.latest,at,self.top)

    def finish(self):
        # Exhaust to trigger file accounting even beyond the last grid tick.
        while self.head is not None:
            self.head = next(self.iterator,None)


def signed_return(previous,current):
    require(previous > 0 and current > 0,"nonpositive mid")
    change = (current-previous)*RETURN_SCALE
    # Explicit integer truncation toward zero, never platform float prices.
    return (abs(change)//previous) * (-1 if change < 0 else 1)


class Moments:
    def __init__(self):
        self.n = self.x = self.y = self.xx = self.yy = self.xy = 0

    def add(self,x,y):
        self.n += 1
        self.x += x
        self.y += y
        self.xx += x*x
        self.yy += y*y
        self.xy += x*y

    def report(self):
        n = self.n
        vx,vy = n*self.xx-self.x*self.x,n*self.yy-self.y*self.y
        corr = None
        if n >= MIN_PAIRS and vx > 0 and vy > 0:
            corr = max(-1.0,min(1.0,(n*self.xy-self.x*self.y)/math.sqrt(vx*vy)))
        return {"pairs":n,"correlation":corr,
                "status":"descriptive" if corr is not None else
                         "insufficient_pairs" if n < MIN_PAIRS else "zero_variance"}


def correlations(returns):
    """Positive lag: spot return at t vs futures return at t+lag.
    Require a continuous joint-valid interval between both return endpoints.
    No stitching missing observations, and no data-driven best-lag selection.
    """
    result = []
    missing_prefix = [0]
    for pair in returns:
        missing_prefix.append(missing_prefix[-1]+int(pair is None))
    for lag in LAGS:
        m = Moments()
        for i,pair in enumerate(returns):
            j = i+lag
            if pair is None or not 0 <= j < len(returns):
                continue
            lo,hi = min(i,j),max(i,j)
            if missing_prefix[hi+1] != missing_prefix[lo]:
                continue
            m.add(pair[0],returns[j][1])
        result.append(dict(lag_seconds=lag,**m.report()))
    return result


def make_grid(left,right,seconds):
    samples = []
    returns = []
    previous = None
    for second in range(1,seconds+1):
        at = second*STEP
        a,b = left.sample(at),right.sample(at)
        pair = None
        if a is not None and b is not None and previous is not None:
            pa,pb = previous
            if a["session"] == pa["session"] and b["session"] == pb["session"]:
                pair = (signed_return(pa["mid_twice_fixed8"],a["mid_twice_fixed8"]),
                        signed_return(pb["mid_twice_fixed8"],b["mid_twice_fixed8"]))
        returns.append(pair)
        samples.append({"version":1,"grid_mono_ns":at,"spot":a,"futures":b,
                        "spot_return_scaled":None if pair is None else str(pair[0]),
                        "futures_return_scaled":None if pair is None else str(pair[1])})
        previous = (a,b) if a is not None and b is not None else None
    left.finish()
    right.finish()
    return samples,returns


def build(capture,output,expected=None):
    capture,output = Path(capture).resolve(),Path(output).resolve()
    require(not output.exists() and capture not in output.parents and capture != output,
            "new output directory outside capture required")
    run,report,rh,ph = load_bundle(capture)
    require(all(m in run["modes"] for m in MODES),"same-run Binance spot and futures required")
    before,after = run["clock"]["wall_before_ms"],run["clock"]["wall_after_ms"]
    require(0 <= after-before <= 100,"invalid shared clock bracket")
    sources = []
    for mode in MODES:
        row = report["results"][run["modes"].index(mode)]
        require(row["ok"] is True,"source live pipeline not passed")
        raw = capture/(mode+".jsonl")
        norm = capture/(mode+".jsonl.normalized.jsonl")
        a = check_raw(raw,mode,run["requested_seconds"],row)
        require(a["raw_digest_pinned_by_live_report"] and a["accepted_market_present"]
                and not a["wall_clock_backsteps"] and not a["collector_summary"]["interruptions"]
                and not a["record_counts"].get("malformed_payload",0),"source raw quality blocked")
        v = check_normalized(raw,norm,a,row,expected,True)
        require(v["rejected"] == 0,"source normalization rejected")
        verify_clock(raw,a["sha256"],before,after)
        sources.append((mode,raw,norm,a,v))
    output.mkdir()
    grids = []
    evidence = []
    for mode,raw,norm,a,v in sources:
        dest = output/(mode+"-books")
        m = replay_build(raw,norm,dest,top=1,expected=expected)
        require(m["raw_sha256"] == a["sha256"] and m["normalized_sha256"] == v["normalized_sha256"]
                and m["replay_checks_passed"],"causal book replay blocked")
        grids.append(Grid(rows(dest/"books.jsonl",m),1))
        evidence.append({"mode":mode,"raw_sha256":a["sha256"],
                         "normalized_sha256":v["normalized_sha256"],
                         "books_sha256":m["books_sha256"],
                         "book_manifest_sha256":read_manifest(dest/"manifest.json")[1]})
    samples,returns = make_grid(*grids,run["requested_seconds"])
    result_corr = correlations(returns)
    h = hashlib.sha256()
    total = 0
    with (output/"grid.jsonl").open("xb") as f:
        for row in samples:
            line = (json.dumps(row,separators=(",",":"),allow_nan=False)+"\n").encode()
            total += len(line)
            h.update(line)
            f.write(line)
        f.flush()
        os.fsync(f.fileno())
    for mode,raw,norm,a,v in sources:
        require(sha_file(raw,MAX_FILE) == a["sha256"]
                and sha_file(norm,NORM_MAX) == v["normalized_sha256"],"capture changed during study")
    require(read_manifest(capture/"run.json")[1] == rh
            and read_manifest(capture/"report.json")[1] == ph,"supervisor manifests changed")
    result = {"version":1,"sources":evidence,"run_sha256":rh,"report_sha256":ph,
              "grid_sha256":h.hexdigest(),"grid_bytes":total,"grid_rows":len(samples),
              "grid_step_ns":STEP,"max_applied_book_age_ns":MAX_AGE,
              "clock_anchor_tolerance_ms":CLOCK_TOLERANCE_MS,"return_scale":RETURN_SCALE,
              "joint_valid_samples":sum(r["spot"] is not None and r["futures"] is not None for r in samples),
              "joint_valid_returns":sum(r is not None for r in returns),
              "minimum_pairs":MIN_PAIRS,"correlations":result_corr,
              "descriptive_evidence_present":any(r["correlation"] is not None for r in result_corr),
              "significance_tested":False,"holdout_eligible":False,"trading_ready":False,
              "scope":"same-run Binance spot vs perpetual, receipt-time descriptive mid-return correlation; positive lag pairs spot t with futures t+lag; not causal identification, exchange-time ordering, statistical significance, or execution evidence"}
    with (output/"manifest.json").open("x",encoding="utf-8") as f:
        json.dump(result,f,indent=2,allow_nan=False)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("capture",type=Path)
    p.add_argument("new_output",type=Path)
    p.add_argument("--expect-implementation")
    a=p.parse_args()
    try:
        r=build(a.capture,a.new_output,a.expect_implementation)
        print(json.dumps(r,indent=2))
        return 0 if r["descriptive_evidence_present"] else 2
    except (OSError,ValueError,KeyError,TypeError,RecursionError) as e:
        print(json.dumps({"error":str(e)}),file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
