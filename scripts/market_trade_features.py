"""Development-only Binance signed notional trade flow on receipt time.

Raw aggTrade and normalized payload must agree. Strict local aggregate ID
continuity is a conservative research screen, not exchange completeness proof.
"""
import argparse
from collections import Counter, deque
import hashlib
import json
import os
from pathlib import Path
import sys

from binance_reconcile import fixed, unsigned
from rust_capture_audit import audit, parse, require, integer, MAX_FILE, MAX_LINE
from verify_normalization import verify, NORM_MAX, NORM_LINE

HORIZONS = (1_000_000_000, 5_000_000_000, 30_000_000_000)
MAX_EVENTS = 100_000
MAX_ROWS = 1_000_000
MAX_OUTPUT = 2*1024**3
MAX_TRADE_AGE_NS = 15_000_000_000


def trade(raw, payload):
    """Independent extraction and exact normalized correspondence."""
    require(type(raw) is dict and raw.get("stream") == "btcusdt@aggTrade",
            "not Binance aggregate trade")
    d = raw["data"]
    require(type(d) is dict and d.get("e") == "aggTrade" and d.get("s") == "BTCUSDT"
            and ("st" not in d or type(d["st"]) is int and d["st"] == 1)
            and type(d.get("m")) is bool, "invalid trade identity")
    require(all(integer(d.get(k)) for k in ("a","f","l","E","T"))
            and d["f"] <= d["l"] and d["E"] > 0 and d["T"] > 0,
            "invalid trade fields")
    ident, p, q = unsigned(d["a"]), fixed(d["p"]), fixed(d["q"])
    side = "sell" if d["m"] else "buy"
    maker = "buy" if d["m"] else "sell"
    if "nq" in d:
        nq = d["nq"]
        normal = 0 if type(nq) is str and nq in ("0", *("0."+"0"*i for i in range(1,9))) else fixed(nq)
        require(normal <= q, "normal quantity exceeds total")
    require(payload.get("type") == "trade_batch" and type(payload.get("rows")) is list
            and len(payload["rows"]) == 1, "invalid normalized aggregate")
    n = payload["rows"][0]
    require(n["trade_id"] == str(ident) and n["price"] == d["p"] and n["quantity"] == d["q"]
            and n["exchange_time_ms"] == d["T"] and n["source_time"] == d["T"]
            and n["side"] == maker and n["side_role"] == "maker" and n["taker_side"] == side
            and n["price_unit"] == "USDT_per_BTC" and n["quantity_unit"] == "BTC"
            and n["aggregation"] == "provider_aggregate" and n.get("normal_quantity") == d.get("nq"),
            "raw/normalized trade mismatch")
    return ident, p, q, side, d["E"], d["T"]


class Window:
    def __init__(self, horizon):
        self.horizon = horizon
        self.events = deque()
        self.buy = self.sell = 0

    def observe(self, now, start, value=None):
        while self.events and self.events[0][0] <= now-self.horizon:
            _, side, amount = self.events.popleft()
            if side == "buy":
                self.buy -= amount
            else:
                self.sell -= amount
        if value is not None:
            side, amount = value
            require(len(self.events) < MAX_EVENTS, "trade window capacity")
            self.events.append((now, side, amount))
            if side == "buy":
                self.buy += amount
            else:
                self.sell += amount
        if now-start < self.horizon:
            return None
        gross = self.buy+self.sell
        return {"buy_notional_fixed16":str(self.buy),"sell_notional_fixed16":str(self.sell),
                "signed_notional_fixed16":str(self.buy-self.sell),"gross_notional_fixed16":str(gross),
                "tfi_numerator":str(self.buy-self.sell) if gross else None,
                "tfi_denominator":str(gross) if gross else None,
                "aggregate_count":len(self.events)}


class Flow:
    def __init__(self):
        self.stats = Counter()
        self.reset()

    def reset(self):
        self.last_id = None
        self.last_trade = None
        self.start = None
        self.windows = [Window(h) for h in HORIZONS]
        self.failed = False

    def observe(self, now, value=None):
        if self.failed:
            return None
        event = None
        if value is not None:
            ident, p, q, side, _, _ = value
            if self.last_id is not None and ident != self.last_id+1:
                self.stats["nonconsecutive_ids"] += 1
                if ident <= self.last_id:
                    self.stats["duplicate_or_regressed_ids"] += 1
                else:
                    self.stats["candidate_missing_ids"] += ident-self.last_id-1
                self.failed = True
                return None
            if self.last_trade is not None and now-self.last_trade > MAX_TRADE_AGE_NS:
                self.start = None
                self.windows = [Window(h) for h in HORIZONS]
                self.stats["stale_resets"] += 1
            if self.start is None:
                self.start = now
            self.last_id, self.last_trade = ident, now
            self.stats["accepted_observations"] += 1
            event = (side,p*q)
        if self.start is None or now-self.last_trade > MAX_TRADE_AGE_NS:
            return None
        return {f"{w.horizon//1_000_000_000}s":w.observe(now,self.start,event) for w in self.windows}


def inputs(raw, normalized):
    """Bounded paired stream; verify() establishes full envelope lineage."""
    with raw.open("rb") as rf, normalized.open("rb") as nf:
        rh, nh = hashlib.sha256(), hashlib.sha256()
        rb = nb = 0
        while rline := rf.readline(MAX_LINE+1):
            nline = nf.readline(NORM_LINE+1)
            rb += len(rline)
            nb += len(nline)
            require(rb <= MAX_FILE and nb <= NORM_MAX and len(rline) <= MAX_LINE
                    and 0 < len(nline) <= NORM_LINE and rline.endswith(b"\n")
                    and nline.endswith(b"\n"), "invalid paired line")
            rh.update(rline)
            nh.update(nline)
            r,n = parse(rline),parse(nline)
            require((r["seq"],r["session"],r["receipt_mono_ns"],r["receipt_wall_ms"]) ==
                    (n["raw_seq"],n["session"],n["receipt_mono_ns"],n["receipt_wall_ms"]),
                    "paired envelope mismatch")
            yield r,n["payload"],None
        terminal = nf.readline(NORM_LINE+1)
        require(0 < len(terminal) <= NORM_LINE and nb+len(terminal) <= NORM_MAX
                and terminal.endswith(b"\n") and not nf.read(1), "invalid paired terminal")
        nh.update(terminal)
        yield None,None,(rh.hexdigest(),nh.hexdigest())


def observed_trade(r,p):
    if r["kind"] != "event":
        require(p["type"] != "trade_batch","unexpected trade payload")
        return None
    raw = parse(r["raw"])
    is_trade = type(raw) is dict and raw.get("stream") == "btcusdt@aggTrade"
    require(is_trade == (p["type"] == "trade_batch"), "trade classification mismatch")
    if not is_trade:
        return None
    v = trade(raw,p)
    require(all(-5000 <= r["receipt_wall_ms"]-t <= 30000 for t in v[4:]),
            "trade timestamp out of range")
    return v


def scan(raw,norm,a,v):
    flow = Flow()
    seen = 0
    failures = Counter()
    for r,p,hashes in inputs(raw,norm):
        if hashes is not None:
            require(hashes == (a["sha256"],v["normalized_sha256"]),"inputs changed")
            break
        if r["kind"] in ("session_begin","session_end","session_error","run_end"):
            flow.reset()
            continue
        try:
            value = observed_trade(r,p)
        except (ValueError,KeyError,TypeError,RecursionError):
            failures["invalid_trade_observation"] += 1
            flow.failed = True
            continue
        if value is not None:
            seen += 1
        flow.observe(r["receipt_mono_ns"],value)
    reasons = []
    for condition,name in (
        (v["rejected"],"normalization_rejections"),
        (a["collector_summary"]["interruptions"],"collector_interruptions"),
        (a["record_counts"].get("malformed_payload",0),"malformed_raw"),
        (a["wall_clock_backsteps"],"wall_backsteps"),
        (failures,"invalid_trade_observation"),
        (flow.stats["nonconsecutive_ids"],"aggregate_id_discontinuity"),
        (seen != a["collector_summary"]["trade"],"collector_trade_count_mismatch"),
        (flow.stats["accepted_observations"] != seen,"unaccepted_trade_observations"),
        (not seen,"no_trade_observations"),
    ):
        if condition:
            reasons.append(name)
    return {"development_trade_features_allowed":not reasons,"blocking_reasons":reasons,
            "trade_observations":seen,"collector_trade_count":a["collector_summary"]["trade"],
            "flow_counts":dict(flow.stats),"validation_failures":dict(failures),
            "trading_ready":False,"holdout_eligible":False}


def build(raw,normalized,output,expected=None):
    raw,normalized,output = map(Path,(raw,normalized,output))
    require(not output.exists(),"output exists")
    a = audit(raw)
    m = a["metadata"]
    require(m["venue"] == "binance" and m["symbol"] == "BTCUSDT"
            and m["market"] in ("spot","usdt_perpetual"),"Binance BTCUSDT only")
    v = verify(raw,normalized,expected)
    require(v["raw_sha256"] == a["sha256"] and v["records"] == a["records"],
            "raw/normalized disagreement")
    quality = scan(raw,normalized,a,v)
    output.mkdir()
    flow = Flow()
    h = hashlib.sha256()
    nrows = total = 0
    availability = Counter()
    # All raw boundaries are emitted, so book rows can join by exact raw_seq
    # without forward filling or selecting a future trade.
    with (output/"trade_features.jsonl").open("xb") as out:
        for r,p,hashes in inputs(raw,normalized):
            if hashes is not None:
                require(hashes == (a["sha256"],v["normalized_sha256"]),"inputs changed")
                break
            features = None
            if r["kind"] in ("session_begin","session_end","session_error","run_end"):
                flow.reset()
            elif quality["development_trade_features_allowed"] and r["kind"] != "run_begin":
                value = observed_trade(r,p)
                features = flow.observe(r["receipt_mono_ns"],value)
            if features is not None:
                for key,val in features.items():
                    if val is not None:
                        availability[key] += 1
                        if val["tfi_denominator"] is not None:
                            availability[key+"_tfi"] += 1
            row = {"version":1,"raw_seq":r["seq"],"session":r["session"],
                   "available_mono_ns":r["receipt_mono_ns"],"available_wall_ms":r["receipt_wall_ms"],
                   "last_trade_receipt_mono_ns":flow.last_trade,"features":features}
            data = (json.dumps(row,separators=(",",":"),allow_nan=False)+"\n").encode()
            nrows += 1
            total += len(data)
            require(nrows <= MAX_ROWS and total <= MAX_OUTPUT,"trade feature output bound")
            h.update(data)
            out.write(data)
        out.flush()
        os.fsync(out.fileno())
    require(nrows == a["records"],"output row count mismatch")
    result = {"version":1,"source":m,"raw_sha256":a["sha256"],
              "normalized_sha256":v["normalized_sha256"],
              "normalizer_implementation_sha256":v["implementation_sha256"],
              "rows":nrows,"features_bytes":total,"features_sha256":h.hexdigest(),
              "notional_scale":10**16,"notional_unit":"USDT","window_ns":list(HORIZONS),
              "availability_counts":dict(availability),"quality_gate":quality,
              "scope":"development-only observed aggregate trade flow; receipt-order windows; strict ID screen is not independent exchange completeness; no execution or holdout claim"}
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
        return 0 if r["quality_gate"]["development_trade_features_allowed"] else 2
    except (OSError,ValueError,KeyError,TypeError,RecursionError) as e:
        print(json.dumps({"error":str(e)}),file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
