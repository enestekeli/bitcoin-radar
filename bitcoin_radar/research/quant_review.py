"""Offline audit of the frozen development artifact; never downloads market data."""
import argparse
import hashlib
import io
import json
import math
from pathlib import Path
from zipfile import ZipFile
from bitcoin_radar.research.quant_lab import protocol

MAX_BYTES = 8_000_000
BASELINE_SHA256 = "24c0a8095501ba80744bbbb9a44e1c5d23ee6783ce3eeab56368a601aa082c5a"

def require(condition, message):
    if not condition:
        raise ValueError(message)

def key(row):
    return (row["interval"], row["strategy"], row["filter_multiple"])

def review(raw, expected_sha256=BASELINE_SHA256):
    require(len(raw) <= MAX_BYTES, "archive too large")
    require(hashlib.sha256(raw).hexdigest() == expected_sha256, "artifact checksum mismatch")
    p, phash = protocol()
    with ZipFile(io.BytesIO(raw)) as archive:
        entries = archive.infolist()
        names = [x.filename for x in entries]
        reports = [x for x in names if x.startswith("development-") and x.endswith(".json")]
        require(len(names) == 2 and len(reports) == 1 and "trials.jsonl" in names, "unexpected archive layout")
        require(sum(x.file_size for x in entries) <= MAX_BYTES, "expanded archive too large")
        report = json.loads(archive.read(reports[0]))
        events = [json.loads(x) for x in archive.read("trials.jsonl").splitlines()]
    require(report["protocol"] == p and report["protocol_sha256"] == phash, "protocol mismatch")
    require(report["status"] == "development_only" and report["holdout_read"] is False, "not a development-only report")
    rid = report["run_id"]
    require(reports[0] == "development-" + rid + ".json", "run id mismatch")
    expected = {(i, s, f) for i in p["intervals"] for s in p["strategies"] for f in p["filter_multiples"]}
    results = report["results"]
    require(len(results) == len(expected) == report["attempted_trials"] and {key(x) for x in results} == expected, "missing or duplicate result")
    require(len(events) == 2 * len(expected), "incomplete trial ledger")
    by_key = {key(x): x for x in results}
    seen = set()
    for row in results:
        require(row["run_id"] == rid and row["protocol_hash"] == phash, "result provenance mismatch")
    for event in events:
        k = key(event)
        state = event["event"]
        require(k in expected and state in ("started", "completed"), "unexpected trial event")
        require(event["run_id"] == rid and event["protocol_hash"] == phash, "ledger provenance mismatch")
        require((k, state) not in seen, "duplicate trial event")
        if state == "completed":
            require((k, "started") in seen and event["metrics"] == by_key[k]["metrics"], "ledger metric mismatch")
        seen.add((k, state))
    require(seen == {(k, state) for k in expected for state in ("started", "completed")}, "missing ledger event")
    output = []
    for interval in p["intervals"]:
        for strategy in p["strategies"]:
            a = by_key[(interval, strategy, 0)]["metrics"]
            row = by_key[(interval, strategy, 4)]
            b = row["metrics"]
            for m in (a, b):
                for field in ("return_pct", "buy_hold_return_pct", "max_drawdown_pct"):
                    require(isinstance(m[field], (int, float)) and math.isfinite(m[field]), "invalid metric")
            require(math.isclose(a["buy_hold_return_pct"], b["buy_hold_return_pct"]), "benchmark mismatch")
            passive = p["allocation"] * b["buy_hold_return_pct"]
            output.append(dict(interval=interval, strategy=strategy,
                unfiltered_return_pct=a["return_pct"], filtered_return_pct=b["return_pct"],
                filter_delta_pp=b["return_pct"]-a["return_pct"],
                cost_rejections=b["cost_rejections"], trade_count=b["trade_count"],
                max_drawdown_pct=b["max_drawdown_pct"], mean_r=b["mean_r"],
                profit_factor=b["profit_factor"], sharpe=b["sharpe"],
                full_buy_hold_pct=b["buy_hold_return_pct"], static_allocation_buy_hold_pct=passive,
                excess_vs_static_allocation_pp=b["return_pct"]-passive,
                calendar_year_return_pct=row["calendar_year_return_pct"]))
    return dict(run_id=rid, artifact_sha256=expected_sha256, protocol_sha256=phash,
                historical_bars=report["historical_bars"], completed_trials=len(expected),
                paired_results=output, status="development_only_no_edge_claim",
                caveats=["Static allocation benchmark holds the initial allocation in BTC and the rest in cash; not exposure- or risk-matched.",
                         "Nominal Sharpe only. Prior historical trial count is incomplete. No validation, holdout, or live execution is authorized by this review."])

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("artifact", type=Path)
    args = parser.parse_args()
    with args.artifact.open("rb") as stream:
        raw = stream.read(MAX_BYTES+1)
    print(json.dumps(review(raw), indent=2, allow_nan=False))

if __name__ == "__main__":
    main()
