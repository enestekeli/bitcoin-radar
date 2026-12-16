"""Conservative five-second displayed-price resistance proxy, not hidden-order proof."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import sys

from market_book_replay import build as replay_build
from market_lead_lag import Grid, rows, STEP, MAX_AGE
from market_trade_features import scan, inputs, observed_trade
from capture_bundle import sha_file
from rust_capture_audit import audit, require, MAX_FILE
from verify_normalization import verify, NORM_MAX

WINDOW_SECONDS=5
MIN_TRADES=10
MIN_GROSS=10_000*10**16
# Fixed development thresholds, not optimized or calibrated.
TFI_NUM=3
TFI_DEN=5
MOVE_BPS=1


def classify(buy,sell,count,first,last):
    gross=buy+sell
    if count<MIN_TRADES or gross<MIN_GROSS:
        return "insufficient_activity"
    signed=buy-sell
    if abs(signed)*TFI_DEN<gross*TFI_NUM:
        return "balanced_flow"
    # Require low absolute mid movement, not simply a negative signed return.
    if abs(last-first)*10000>first*MOVE_BPS:
        return "material_price_move"
    return "buy_pressure_resisted" if signed>0 else "sell_pressure_resisted"


class CoverageGrid(Grid):
    """Track breaks between grid ticks; do not hide a transient bad state."""
    def __init__(self,iterable):
        self.generation=0
        self.previous_ready=None
        super().__init__(iterable,1)

    def sample(self,at):
        while self.head is not None and self.head["available_mono_ns"]<at:
            r=self.head
            if r["state"]!="ready":
                self.generation+=1
                self.previous_ready=None
            else:
                t=r["last_applied_receipt_mono_ns"]
                identity=(r["session"],r["anchor_raw_seq"])
                if self.previous_ready is not None:
                    old_t,old_identity=self.previous_ready
                    if t-old_t>2*STEP or identity!=old_identity:
                        self.generation+=1
                self.previous_ready=(t,identity)
            self.latest=r
            self.head=next(self.iterator,None)
        # Parent consumes no additional row here.
        value=super().sample(at)
        if value is None:
            self.generation+=1
        else:
            value["generation"]=self.generation
        return value


def window_rows(grid, paired, seconds, hashes):
    """Nonoverlapping [start,end) trades; end quote is strictly pre-end."""
    it=iter(paired)
    head=next(it,None)
    final_hashes=None
    def consume_until(at,collect):
        nonlocal head,final_hashes
        buy=sell=count=0
        while head is not None:
            r,p,h=head
            if h is not None:
                final_hashes=h
                head=next(it,None)
                break
            if r["receipt_mono_ns"]>=at:
                break
            if collect and r["kind"]=="event":
                v=observed_trade(r,p)
                if v is not None:
                    _,price,qty,side,_,_=v
                    count+=1
                    if side=="buy":
                        buy+=price*qty
                    else:
                        sell+=price*qty
            head=next(it,None)
        return buy,sell,count
    # First boundary at 1s; no fabricated book at capture start.
    start=STEP
    consume_until(start,False)
    left=grid.sample(start)
    for end_sec in range(1+WINDOW_SECONDS,seconds+1,WINDOW_SECONDS):
        end=end_sec*STEP
        points=[left]+[grid.sample(t*STEP) for t in range(end_sec-WINDOW_SECONDS+1,end_sec+1)]
        buy,sell,count=consume_until(end,True)
        valid=all(p is not None for p in points)
        if valid:
            valid=len({(p["session"],p["generation"]) for p in points})==1
        first=points[0]["mid_twice_fixed8"] if valid else None
        last=points[-1]["mid_twice_fixed8"] if valid else None
        gross=buy+sell
        label=classify(buy,sell,count,first,last) if valid else "book_coverage_blocked"
        yield {"version":1,"start_mono_ns":start,"available_mono_ns":end,
               "book_coverage_passed":valid,"label":label,
               "start_book_raw_seq":points[0]["raw_seq"] if valid else None,
               "end_book_raw_seq":points[-1]["raw_seq"] if valid else None,
               "start_mid_twice_fixed8":str(first) if valid else None,
               "end_mid_twice_fixed8":str(last) if valid else None,
               "mid_return_fraction":{"numerator":str(last-first),"denominator":str(first)} if valid else None,
               "buy_notional_fixed16":str(buy),"sell_notional_fixed16":str(sell),
               "aggregate_count":count,
               "tfi_fraction":{"numerator":str(buy-sell),"denominator":str(gross)} if gross else None}
        left=points[-1]
        start=end
    consume_until(2**64,False)
    grid.finish()
    require(final_hashes==hashes,"paired inputs changed during absorption export")


def build(raw,norm,output,expected=None):
    raw,norm,output=map(Path,(raw,norm,output))
    require(not output.exists(),"output exists")
    a=audit(raw)
    v=verify(raw,norm,expected)
    require(a["metadata"]["venue"]=="binance" and a["metadata"]["symbol"]=="BTCUSDT"
            and a["metadata"]["market"] in ("spot","usdt_perpetual")
            and a["sha256"]==v["raw_sha256"] and a["records"]==v["records"],
            "unsupported source or lineage mismatch")
    quality=scan(raw,norm,a,v)
    require(quality["development_trade_features_allowed"],"trade quality blocked: "+",".join(quality["blocking_reasons"]))
    output.mkdir()
    book_dir=output/"books"
    m=replay_build(raw,norm,book_dir,top=1,expected=expected)
    require(m["raw_sha256"]==a["sha256"] and m["normalized_sha256"]==v["normalized_sha256"]
            and m["replay_checks_passed"],"book replay quality blocked")
    grid=CoverageGrid(rows(book_dir/"books.jsonl",m))
    h=hashlib.sha256()
    total=0
    counts=Counter()
    with (output/"absorption.jsonl").open("xb") as f:
        for r in window_rows(grid,inputs(raw,norm),a["metadata"]["requested_seconds"],
                             (a["sha256"],v["normalized_sha256"])):
            line=(json.dumps(r,separators=(",",":"),allow_nan=False)+"\n").encode()
            h.update(line)
            total+=len(line)
            f.write(line)
            counts[r["label"]]+=1
        f.flush()
        os.fsync(f.fileno())
    require(sha_file(raw,MAX_FILE)==a["sha256"] and sha_file(norm,NORM_MAX)==v["normalized_sha256"],
            "input changed")
    result={"version":1,"source":a["metadata"],"raw_sha256":a["sha256"],
            "normalized_sha256":v["normalized_sha256"],"books_sha256":m["books_sha256"],
            "absorption_sha256":h.hexdigest(),"bytes":total,"windows":sum(counts.values()),
            "label_counts":dict(counts),"window_seconds":WINDOW_SECONDS,
            "minimum_aggregates":MIN_TRADES,"minimum_gross_notional_fixed16":str(MIN_GROSS),
            "minimum_abs_tfi":{"numerator":TFI_NUM,"denominator":TFI_DEN},
            "maximum_abs_mid_move_bps":MOVE_BPS,"grid_book_max_age_ns":MAX_AGE,
            "trade_quality":quality,"trading_ready":False,"holdout_eligible":False,
            "scope":"development diagnostic; labels available only after window ends; displayed price resistance proxy, not iceberg identification or proof of passive absorption; no future return or profitability claim"}
    with (output/"manifest.json").open("x",encoding="utf-8") as f:
        json.dump(result,f,indent=2,allow_nan=False)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    for name in ("raw","normalized","new_output"):
        p.add_argument(name,type=Path)
    p.add_argument("--expect-implementation")
    a=p.parse_args()
    try:
        r=build(a.raw,a.normalized,a.new_output,a.expect_implementation)
        print(json.dumps(r,indent=2))
        return 0 if r["windows"]>r["label_counts"].get("book_coverage_blocked",0) else 2
    except (OSError,ValueError,KeyError,TypeError,RecursionError) as e:
        print(json.dumps({"error":str(e)}),file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
