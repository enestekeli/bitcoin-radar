"""Same-run cross-venue mid returns and indicative perpetual basis/funding.

Only comparable quote currencies and market kinds are paired for lead-lag.
Binance uses replay; other venues use visible BBO observations, never deltas.
All results are development diagnostics, not executable prices or carry PnL.
"""
import argparse
from collections import Counter
from itertools import combinations
from fractions import Fraction
import hashlib
import json
import os
from pathlib import Path
import re
import sys

from binance_reconcile import fixed
from capture_bundle import load_bundle, check_raw, check_normalized, read_manifest, sha_file
from market_book_replay import build as replay_build
from market_lead_lag import (Grid, rows, verify_clock, correlations, signed_return,
                             STEP, MAX_AGE, RETURN_SCALE)
from market_trade_features import inputs
from rust_capture_audit import require, integer, MAX_FILE
from verify_normalization import NORM_MAX

GROUPS = (("binance","okx","bybit"), ("binance-futures","okx-futures","bybit-futures"),
          ("coinbase","kraken"))
MODES = tuple(m for group in GROUPS for m in group)
METRIC_MAX_AGE = 5*STEP
FUNDING_MAX_AGE = 60*STEP


def ratio(n,d):
    require(d>0,"nonpositive denominator")
    return {"numerator":str(n),"denominator":str(d)}


def exact_rate(text):
    require(type(text) is str and re.fullmatch(r"-?[0-9]{1,12}(?:\.[0-9]{1,18})?",text),
            "unsupported funding precision")
    x=Fraction(text)
    require(abs(x)<=Fraction(1,20),"funding rate outside research bound")
    return ratio(x.numerator,x.denominator)


def quote(r,p,mode):
    if p["type"] not in ("quote","book_snapshot"):
        return None
    unit="USD_per_BTC" if mode in GROUPS[2] else "USDT_per_BTC"
    require(p["price_unit"]==unit,"quote currency mismatch")
    stamp=p["exchange_time_ms"]
    require(integer(stamp),"missing source quote timestamp")
    if not -100 <= r["receipt_wall_ms"]-stamp <= 2000:
        return None
    if p["type"]=="quote":
        b,a=fixed(p["bid"]),fixed(p["ask"])
    else:
        require(p["coverage"]=="source_visible_levels","not a visible snapshot")
        b,a=fixed(p["bids"][0]["price"]),fixed(p["asks"][0]["price"])
    require(b<a,"crossed visible quote")
    return {"mid_twice_fixed8":b+a,"raw_seq":r["seq"],"session":r["session"],
            "book_available_mono_ns":r["receipt_mono_ns"],
            "applied_receipt_mono_ns":r["receipt_mono_ns"],
            "exchange_time_ms":stamp}


class Feed:
    def __init__(self,raw,norm,a,v,mode,book=None):
        self.a,self.v,self.mode=a,v,mode
        self.it=iter(inputs(raw,norm))
        self.head=next(self.it,None)
        self.book=book
        self.latest=None
        self.metrics={}
        self.counts=Counter()

    def consume(self,r,p):
        if r["kind"] in ("session_begin","session_end","session_error","run_end"):
            self.latest=None
            self.metrics.clear()
            return
        if self.book is None and p["type"] in ("quote","book_snapshot"):
            try:
                self.latest=quote(r,p,self.mode)
            except (ValueError,KeyError,TypeError,IndexError):
                self.latest=None
            self.counts["quote_usable" if self.latest else "quote_rejected"]+=1
        if self.mode.endswith("-futures") and p["type"]=="derivative_metrics":
            stamp=p.get("exchange_time_ms")
            fields=("mark_price","index_or_oracle_price","funding_rate_fraction")
            if not integer(stamp) or not -100<=r["receipt_wall_ms"]-stamp<=2000:
                for k in fields:
                    if p.get(k) is not None:
                        self.metrics.pop(k,None)
                if p.get("funding_rate_fraction") is not None:
                    self.metrics.pop("next_funding_ms",None)
                self.counts["metric_timestamp_rejected"]+=1
                return
            for k in fields:
                if p.get(k) is None:
                    continue
                # Missing delta fields do not refresh older observations.
                try:
                    require(p.get("price_unit")=="USDT_per_BTC","metric currency mismatch")
                    if k=="index_or_oracle_price":
                        require(p.get("reference_kind")=="index","not index price")
                    value=exact_rate(p[k]) if k=="funding_rate_fraction" else fixed(p[k])
                    self.metrics[k]=(r["receipt_mono_ns"],r["seq"],value,stamp)
                except (ValueError,KeyError,TypeError):
                    self.metrics.pop(k,None)
                    self.counts["metric_value_rejected"]+=1
            if p.get("next_funding_ms") is not None:
                t=p["next_funding_ms"]
                if integer(t) and t>stamp:
                    self.metrics["next_funding_ms"]=(r["receipt_mono_ns"],r["seq"],t,stamp)
                else:
                    self.metrics.pop("next_funding_ms",None)

    def advance(self,at):
        while self.head is not None:
            r,p,h=self.head
            if h is not None:
                require(h==(self.a["sha256"],self.v["normalized_sha256"]),"paired source changed")
                self.head=next(self.it,None)
                break
            if r["receipt_mono_ns"]>=at:
                break
            self.consume(r,p)
            self.head=next(self.it,None)

    def sample(self,at):
        self.advance(at)
        q=self.book.sample(at) if self.book else self.latest
        if q is not None and at-q["applied_receipt_mono_ns"]>MAX_AGE:
            q=None
        metrics={}
        for k,(mono,seq,value,stamp) in self.metrics.items():
            limit=FUNDING_MAX_AGE if k in ("funding_rate_fraction","next_funding_ms") else METRIC_MAX_AGE
            if 0<at-mono<=limit:
                metrics[k]={"value":value,"raw_seq":seq,"receipt_mono_ns":mono,"exchange_time_ms":stamp}
        return {"quote":q,"metrics":metrics}

    def finish(self):
        self.advance(2**64)
        require(self.head is None,"unconsumed source")
        if self.book:
            self.book.finish()


def pair_returns(samples,left,right):
    result=[]
    previous=None
    for row in samples:
        a,b=row["feeds"][left]["quote"],row["feeds"][right]["quote"]
        pair=None
        if a is not None and b is not None and previous is not None:
            pa,pb=previous
            if a["session"]==pa["session"] and b["session"]==pb["session"]:
                pair=(signed_return(pa["mid_twice_fixed8"],a["mid_twice_fixed8"]),
                      signed_return(pb["mid_twice_fixed8"],b["mid_twice_fixed8"]))
        result.append(pair)
        previous=(a,b) if a is not None and b is not None else None
    return result


def basis(spot,perp,grid_wall_ms):
    """Relative price differences, not funding earned or executable spread."""
    s=spot["quote"] if spot else None
    p=perp["quote"]
    m=perp["metrics"]
    mark=m.get("mark_price")
    index=m.get("index_or_oracle_price")
    rate=m.get("funding_rate_fraction")
    schedule=m.get("next_funding_ms")
    # Do not carry an expired schedule into the next settlement interval.
    if schedule is not None and schedule["value"]<=grid_wall_ms:
        schedule=None
        rate=None
    if rate is not None and schedule is None:
        # An observed rate without a known future settlement is still an
        # observation, but no scheduled funding estimate is emitted.
        estimated=None
    else:
        estimated=rate if rate is not None and rate.get("raw_seq")==schedule.get("raw_seq") and rate.get("raw_seq") is not None else None
    return {"mid_basis_fraction":ratio(p["mid_twice_fixed8"]-s["mid_twice_fixed8"],s["mid_twice_fixed8"])
            if s is not None and p is not None else None,
            "mark_index_premium_fraction":ratio(mark["value"]-index["value"],index["value"])
            if mark is not None and index is not None else None,
            "observed_funding_rate":rate,"scheduled_rate_observation":estimated,
            "next_funding_ms":schedule,"settled_funding":None}


def build(capture,output,expected=None):
    capture,output=Path(capture).resolve(),Path(output).resolve()
    require(not output.exists() and capture not in output.parents and capture!=output,
            "new output outside capture required")
    run,report,rh,ph=load_bundle(capture)
    before,after=run["clock"]["wall_before_ms"],run["clock"]["wall_after_ms"]
    require(0<=after-before<=100,"invalid shared clock bracket")
    output.mkdir()
    feeds={}
    source_files={}
    evidence=[]
    excluded=[]
    for mode in MODES:
        if mode not in run["modes"]:
            excluded.append({"mode":mode,"reason":"not captured"})
            continue
        try:
            row=report["results"][run["modes"].index(mode)]
            require(row["ok"] is True,"live pipeline not passed")
            raw=capture/(mode+".jsonl")
            norm=capture/(mode+".jsonl.normalized.jsonl")
            a=check_raw(raw,mode,run["requested_seconds"],row)
            require(a["raw_digest_pinned_by_live_report"] and a["accepted_market_present"]
                    and not a["wall_clock_backsteps"] and not a["collector_summary"]["interruptions"]
                    and not a["record_counts"].get("malformed_payload",0),"raw quality blocked")
            v=check_normalized(raw,norm,a,row,expected,True)
            require(not v["rejected"],"normalization rejected")
            verify_clock(raw,a["sha256"],before,after)
            book=None
            info={"mode":mode,"raw_sha256":a["sha256"],"normalized_sha256":v["normalized_sha256"],
                  "price_kind":"visible_bbo_mid","normalizer_implementation_sha256":v["implementation_sha256"]}
            if mode.startswith("binance"):
                dest=output/(mode+"-books")
                m=replay_build(raw,norm,dest,top=1,expected=expected)
                require(m["raw_sha256"]==a["sha256"] and m["normalized_sha256"]==v["normalized_sha256"]
                        and m["replay_checks_passed"],"replay blocked")
                book=Grid(rows(dest/"books.jsonl",m),1)
                info.update(price_kind="replayed_l1_mid",books_sha256=m["books_sha256"],
                            book_manifest_sha256=read_manifest(dest/"manifest.json")[1])
            feeds[mode]=Feed(raw,norm,a,v,mode,book)
            evidence.append(info)
            source_files[mode]=(raw,norm,a,v)
        except (OSError,ValueError,KeyError,TypeError,RecursionError) as e:
            excluded.append({"mode":mode,"reason":str(e)[:512]})
    require(feeds,"no verified feeds")
    samples=[]
    for second in range(1,run["requested_seconds"]+1):
        at=second*STEP
        values={mode:feed.sample(at) for mode,feed in feeds.items()}
        bases={m:basis(values.get(m.removesuffix("-futures")),value,before+second*1000)
               for m,value in values.items() if m.endswith("-futures")}
        samples.append({"version":1,"grid_mono_ns":at,"feeds":values,"basis":bases})
    for feed in feeds.values():
        feed.finish()
    pairs=[]
    for group in GROUPS:
        for left,right in combinations([m for m in group if m in feeds],2):
            result=correlations(pair_returns(samples,left,right))
            pairs.append({"left":left,"right":right,"correlations":result})
    availability=Counter()
    h=hashlib.sha256()
    total=0
    with (output/"grid.jsonl").open("xb") as f:
        for row in samples:
            for mode,values in row["basis"].items():
                for k,v in values.items():
                    if v is not None:
                        availability[mode+":"+k]+=1
            line=(json.dumps(row,separators=(",",":"),allow_nan=False)+"\n").encode()
            total+=len(line)
            require(total<=256*1024**2,"grid output bound")
            h.update(line)
            f.write(line)
        f.flush()
        os.fsync(f.fileno())
    for mode,(raw,norm,a,v) in source_files.items():
        require(sha_file(raw,MAX_FILE)==a["sha256"] and sha_file(norm,NORM_MAX)==v["normalized_sha256"],
                "source changed during study")
    require(read_manifest(capture/"run.json")[1]==rh and read_manifest(capture/"report.json")[1]==ph,
            "supervisor changed during study")
    result={"version":1,"run_sha256":rh,"report_sha256":ph,"sources":evidence,"excluded":excluded,
            "unsupported_modes":["hyperliquid","deribit-options"],"grid_rows":len(samples),
            "grid_sha256":h.hexdigest(),"grid_bytes":total,"step_ns":STEP,"max_quote_age_ns":MAX_AGE,
            "return_scale":RETURN_SCALE,"metric_max_age_ns":METRIC_MAX_AGE,"funding_max_age_ns":FUNDING_MAX_AGE,
            "pair_results":pairs,"basis_availability":dict(availability),
            "feed_counts":{m:dict(f.counts) for m,f in feeds.items()},
            "descriptive_lead_lag_present":any(c["correlation"] is not None for p in pairs for c in p["correlations"]),
            "significance_tested":False,"holdout_eligible":False,"trading_ready":False,
            "scope":"same-run receipt-grid diagnostics only; positive lag means left leads right in sample pairing; visible BBO or replayed L1, not executable or exchange-time causality. Funding observation is not a settled payment."}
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
        return 0 if r["descriptive_lead_lag_present"] or r["basis_availability"] else 2
    except (OSError,ValueError,KeyError,TypeError,RecursionError) as e:
        print(json.dumps({"error":str(e)}),file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
