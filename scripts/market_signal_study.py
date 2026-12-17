"""Fixed descriptive microstructure study; no fitting, ranking or significance claim."""
import argparse
from collections import Counter
from fractions import Fraction
import json
import math
import os
from pathlib import Path
import re
import sys
from itertools import zip_longest

from capture_bundle import ERRORS, read_manifest, require
from market_absorption_join import checked_rows, LABELS
from market_forward_grid import HORIZONS, MAX_SECONDS, STEP

MARKETS = {"binance": "spot", "binance-futures": "usdt_perpetual"}
SIGNALS = ("imbalance", "microprice_offset_bps", "ofi_1s", "ofi_5s",
           "tfi_1s", "tfi_5s", "tfi_30s", "absorption_reversal")
MAX_BATCHES = 16
MAX_CAPTURES = 128
MIN_PAIRS = 60


def number(value):
    require(type(value) is str and len(value) <= 80
            and re.fullmatch(r"-?[0-9]+", value) is not None, "invalid exact integer")
    return int(value)


def ratio(n, d):
    d = number(d)
    require(d > 0, "nonpositive denominator")
    return Fraction(number(n), d)


def signals(row):
    out = dict.fromkeys(SIGNALS)
    b, t, a = row["book_features"], row["trade_features"], row["absorption"]
    if b is not None:
        mid = Fraction(number(b["mid_twice_fixed8"]), 2)
        require(mid > 0, "invalid mid")
        out["imbalance"] = ratio(b["imbalance_numerator"], b["imbalance_denominator"])
        require(abs(out["imbalance"]) <= 1, "invalid imbalance")
        micro = ratio(b["microprice_fixed8_numerator"], b["microprice_fixed8_denominator"])
        out["microprice_offset_bps"] = (micro-mid)*10000/mid
        for h in (1, 5):
            value = b[f"ofi_{h}s_fixed8"]
            if value is not None:
                out[f"ofi_{h}s"] = Fraction(number(value), 10**8)
    if t is not None:
        for h in (1, 5, 30):
            w = t[f"{h}s"]
            if w is not None and w["tfi_denominator"] is not None:
                value = ratio(w["tfi_numerator"], w["tfi_denominator"])
                require(abs(value) <= 1, "invalid TFI")
                out[f"tfi_{h}s"] = value
    if a is not None:
        require(a["book_coverage_passed"] is True and a["label"] in LABELS
                and a["label"] != "book_coverage_blocked"
                and a["available_mono_ns"] == row["decision_mono_ns"],
                "invalid absorption feature")
        # Fixed contrarian hypothesis; zeros are observed non-signal windows,
        # absent windows remain missing. Not an assertion of reversal.
        out["absorption_reversal"] = Fraction(
            {"buy_pressure_resisted": -1, "sell_pressure_resisted": 1}.get(a["label"], 0))
    return out


class Stats:
    def __init__(self):
        self.n = self.active = self.hits = self.ties = 0
        self.x = self.y = self.xx = self.yy = self.xy = 0.0
        self.directional = self.long_only = 0.0
        self.counts = Counter()

    def observe(self, x, y):
        self.counts["scheduled"] += 1
        if x is None:
            self.counts["missing_feature"] += 1
        if y is None:
            self.counts["missing_target"] += 1
        if x is None or y is None:
            return
        a, b = float(x), float(y)
        require(math.isfinite(a) and math.isfinite(b), "nonfinite observation")
        self.n += 1
        self.x += a
        self.y += b
        self.xx += a*a
        self.yy += b*b
        self.xy += a*b
        if x:
            self.active += 1
            signed = y if x > 0 else -y
            self.hits += int(signed > 0)
            self.ties += int(signed == 0)
            self.directional += float(signed)
            self.long_only += b

    def report(self):
        vx = self.n*self.xx-self.x*self.x
        vy = self.n*self.yy-self.y*self.y
        corr = None
        if self.n >= MIN_PAIRS and vx > 0 and vy > 0:
            corr = max(-1.0, min(1.0, (self.n*self.xy-self.x*self.y)/math.sqrt(vx*vy)))
        return dict(scheduled=self.counts["scheduled"], pairs=self.n,
                    missing_feature=self.counts["missing_feature"],
                    missing_target=self.counts["missing_target"],
                    pearson=corr, active=self.active, hits=self.hits, ties=self.ties,
                    hit_fraction=self.hits/self.active if self.active else None,
                    mean_signed_mid_bps=self.directional/self.active if self.active else None,
                    matched_long_mid_bps=self.long_only/self.active if self.active else None,
                    mean_mid_bps=self.y/self.n if self.n else None)


def study_rows(features, targets, seconds):
    require(type(seconds) is int and 1 <= seconds <= MAX_SECONDS, "invalid duration")
    accum = {(s,h): Stats() for s in SIGNALS for h in HORIZONS}
    n = 0
    for n, (f,t) in enumerate(zip_longest(features, targets), 1):
        require(f is not None and t is not None and n <= seconds
                and f["grid_second"] == t["grid_second"] == n
                and f["decision_mono_ns"] == t["decision_mono_ns"] == n*STEP,
                "feature/target boundary mismatch")
        require("targets" not in f and set(t["targets"]) == {str(h) for h in HORIZONS},
                "feature leakage or unknown target policy")
        x = signals(f)
        for h in HORIZONS:
            target = t["targets"][str(h)]
            value = target["return_fraction"]
            y = None
            if value is not None:
                require(target["reason"] is None and n+h <= seconds
                        and target["target_mono_ns"] == (n+h)*STEP and f["quote"] is not None,
                        "invalid future target")
                y = ratio(value["numerator"],value["denominator"])*10000
                require(y > -10000, "invalid return")
            else:
                require(target["reason"] in ("quality_blocked","entry_uncovered",
                                             "capture_end","coverage_break"), "unknown censoring reason")
            # Fixed origin lattice; no overlapping return intervals within
            # one horizon, no searching for the best sample offset.
            if (n-1) % h == 0:
                for s in SIGNALS:
                    accum[s,h].observe(x[s], y)
    require(n == seconds, "grid row count mismatch")
    return {s:{str(h):accum[s,h].report() for h in HORIZONS} for s in SIGNALS}


def capture_study(root, entry):
    name, mode = entry["segment"], entry["mode"]
    require(type(name) is str and re.fullmatch(r"segment-[0-9]{6}",name)
            and mode in MARKETS, "invalid capture identity")
    directory = root/name/mode
    combined = directory/"combined"/"manifest.json"
    m, mh = read_manifest(combined)
    require(mh == entry["manifest_sha256"] and m["raw_sha256"] == entry["raw_sha256"]
            and m["development_allowed"] is True, "combined manifest mismatch")
    g, gh = read_manifest(directory/"grid"/"manifest.json")
    require(gh == m["grid_manifest_sha256"] and all(g[k] == m[k] for k in
            ("source","raw_sha256","normalized_sha256","targets"))
            and g["development_allowed"] is True and g["horizon_seconds"] == list(HORIZONS)
            and g["grid_step_ns"] == STEP, "grid lineage/policy mismatch")
    source = m["source"]
    require(source["venue"] == "binance" and source["symbol"] == "BTCUSDT"
            and source["market"] == MARKETS[mode], "market mismatch")
    result = study_rows(checked_rows(directory/"combined"/"features.jsonl",m["features"],MAX_SECONDS),
                        checked_rows(directory/"grid"/"targets.jsonl",m["targets"],MAX_SECONDS),
                        source["requested_seconds"])
    require(read_manifest(combined)[1] == mh
            and read_manifest(directory/"grid"/"manifest.json")[1] == gh,"input manifests changed")
    return dict(segment=name, mode=mode, raw_sha256=m["raw_sha256"],
                manifest_sha256=mh, metrics=result)


def summarize(captures):
    # Equal capture weighting, not pooled overlapping market observations.
    out = {}
    for mode in MARKETS:
        subset = [c for c in captures if c["mode"] == mode]
        out[mode] = {}
        for s in SIGNALS:
            out[mode][s] = {}
            for h in HORIZONS:
                rows = [c["metrics"][s][str(h)] for c in subset]
                active = [r for r in rows if r["active"]]
                correlations = [r["pearson"] for r in rows if r["pearson"] is not None]
                means = [r["mean_signed_mid_bps"] for r in active]
                out[mode][s][str(h)] = dict(
                    captures=len(rows), active_captures=len(active), pairs=sum(r["pairs"] for r in rows),
                    scheduled=sum(r["scheduled"] for r in rows),
                    active=sum(r["active"] for r in rows),
                    mean_capture_pearson=sum(correlations)/len(correlations) if correlations else None,
                    correlation_captures=len(correlations),
                    mean_capture_signed_mid_bps=sum(means)/len(means) if means else None,
                    positive_captures=sum(v>0 for v in means),
                    mean_capture_matched_long_bps=sum(r["matched_long_mid_bps"] for r in active)/len(active) if active else None)
    return out


def run(batches, output):
    require(1 <= len(batches) <= MAX_BATCHES, "batch bound")
    roots = [Path(p).resolve(strict=True) for p in batches]
    require(len(set(roots)) == len(roots), "duplicate batch")
    output = Path(output).resolve()
    require(not output.exists() and all(p not in output.parents for p in roots), "new external output required")
    captures, blocked, inputs = [], [], []
    seen = set()
    total = 0
    for root in roots:
        m, mh = read_manifest(root/"manifest.json")
        inputs.append(dict(batch=str(root), manifest_sha256=mh))
        for entry in m["entries"]:
            total += 1
            require(total <= MAX_CAPTURES, "capture limit")
            if entry["state"] != "ready":
                blocked.append(dict(batch=str(root),segment=entry["segment"],mode=entry["mode"],
                                    reason=entry.get("reason","not_ready")))
                continue
            require(entry["raw_sha256"] not in seen, "duplicate raw capture")
            seen.add(entry["raw_sha256"])
            captures.append(capture_study(root,entry))
        require(read_manifest(root/"manifest.json")[1] == mh, "batch changed")
    result = dict(version=1, inputs=inputs, captures=captures, blocked=blocked,
                  summary=summarize(captures), horizons=list(HORIZONS), signals=list(SIGNALS),
                  minimum_correlation_pairs=MIN_PAIRS,
                  trading_ready=False, holdout_eligible=False,
                  scope="Development-only descriptive fixed lattice; no significance, model fitting, costs, best-signal ranking or independence claim.")
    with output.open("x",encoding="utf-8") as f:
        json.dump(result,f,indent=2,allow_nan=False)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("new_report",type=Path)
    p.add_argument("batches",type=Path,nargs="+")
    a=p.parse_args()
    try:
        r=run(a.batches,a.new_report)
        print(json.dumps({"captures":len(r["captures"]),"blocked":len(r["blocked"])}))
        return 0 if any(v["pairs"] for mode in r["summary"].values()
                        for signal in mode.values() for v in signal.values()) else 2
    except ERRORS + (OverflowError,) as exc:
        print(json.dumps({"error":str(exc)}),file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
