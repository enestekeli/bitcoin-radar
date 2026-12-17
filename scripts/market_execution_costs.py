"""Development taker-cost scenarios on fresh displayed L1, not an execution simulator."""
import argparse
from collections import Counter
from fractions import Fraction
import json
import os
from pathlib import Path
import sys

from capture_bundle import ERRORS, read_manifest, require
from market_absorption import CoverageGrid
from market_absorption_join import checked_rows
from market_forward_grid import MAX_SECONDS, STEP, HORIZONS
from market_lead_lag import rows as book_rows
from market_signal_study import SIGNALS, signals
from market_book_features import best_levels

# Fixed hypothetical fees, not account quotes. Quantity = 0.001 BTC.
QTY_FIXED8 = 100_000
BPS = 10_000
SCENARIOS = {
    "baseline": dict(delay_seconds=1, spot_fee_bps=10, perp_fee_bps=5, slip_bps=1),
    "stress": dict(delay_seconds=2, spot_fee_bps=15, perp_fee_bps=8, slip_bps=3),
}


def quote_grid(features, replay, seconds):
    require(type(seconds) is int and 1 <= seconds <= MAX_SECONDS, "invalid duration")
    g = CoverageGrid(replay)
    result = []
    for i, row in enumerate(features, 1):
        at = i*STEP
        require(i <= seconds and row["grid_second"] == i and row["decision_mono_ns"] == at
                and "targets" not in row, "invalid feature grid")
        q = g.sample(at)
        require(q == row["quote"], "feature/replay quote disagreement")
        tick = None
        if q is not None:
            b, bq, a, aq = best_levels(g.latest, 1)
            tick = dict(bid=b, ask=a, bid_qty=bq, ask_qty=aq,
                        session=q["session"], generation=q["generation"])
        result.append(dict(quote=tick, signals=signals(row)))
    g.finish()
    require(len(result) == seconds, "grid length mismatch")
    return result


def continuous(grid, start, end):
    if start < 0 or end >= len(grid) or end < start:
        return False
    first = grid[start]["quote"]
    if first is None:
        return False
    key = first["session"], first["generation"]
    return all(q is not None and (q["session"],q["generation"]) == key
               for q in (r["quote"] for r in grid[start:end+1]))


def displayed_enough(q, side):
    return q["ask_qty" if side == 1 else "bid_qty"] >= QTY_FIXED8


def economics(entry, exit, side, fee, slip):
    """Equal BTC quantity; bps normalized by entry mid notional."""
    require(side in (-1,1) and 0 <= fee < BPS and 0 <= slip < BPS,
            "invalid cost assumptions")
    p = Fraction(entry["bid"]+entry["ask"],2)
    q = Fraction(exit["bid"]+exit["ask"],2)
    e = entry["ask" if side == 1 else "bid"]
    x = exit["bid" if side == 1 else "ask"]
    ep = Fraction(e*(BPS+side*slip),BPS)
    xp = Fraction(x*(BPS-side*slip),BPS)
    gross = side*(q-p)
    spread = gross-side*(x-e)
    slippage = side*(x-e)-side*(xp-ep)
    fees = (ep+xp)*fee/BPS
    net = gross-spread-slippage-fees
    return {k: v*BPS/p for k,v in (
        ("gross_mid_bps",gross),("spread_bps",spread),("slippage_bps",slippage),
        ("fee_bps",fees),("net_bps",net))}


def evaluate(grid, signal, horizon, market, scenario):
    require(signal in SIGNALS and horizon in HORIZONS and market in ("spot","usdt_perpetual"),
            "unsupported hypothesis")
    delay = scenario["delay_seconds"]
    fee = scenario["spot_fee_bps" if market == "spot" else "perp_fee_bps"]
    counts = Counter()
    totals = Counter()
    wins = 0
    # One fixed, nonoverlapping position lattice per hypothesis. Exit may
    # coincide with next entry; independent displayed capacity, not portfolio.
    for i in range(0,len(grid),horizon):
        counts["scheduled"] += 1
        value = grid[i]["signals"][signal]
        if value is None:
            counts["missing_signal"] += 1
            continue
        if value == 0:
            counts["zero_signal"] += 1
            continue
        side = 1 if value > 0 else -1
        if market == "spot" and side < 0:
            counts["spot_short_skipped"] += 1
            continue
        counts["intents"] += 1
        start = i+delay
        end = start+horizon
        if not continuous(grid,i,start):
            counts["entry_unavailable"] += 1
            continue
        e = grid[start]["quote"]
        if not displayed_enough(e,side):
            counts["entry_depth_insufficient"] += 1
            continue
        counts["modeled_entries"] += 1
        if not continuous(grid,start,end):
            counts["exit_censored"] += 1
            continue
        x = grid[end]["quote"]
        if not displayed_enough(x,-side):
            counts["exit_depth_insufficient"] += 1
            continue
        r = economics(e,x,side,fee,scenario["slip_bps"])
        counts["completed"] += 1
        wins += int(r["net_bps"] > 0)
        totals.update(r)
    n = counts["completed"]
    fields = ("gross_mid_bps","spread_bps","slippage_bps","fee_bps","net_bps")
    return dict(counts={k:counts[k] for k in (
        "scheduled","missing_signal","zero_signal","spot_short_skipped","intents",
        "entry_unavailable","entry_depth_insufficient","modeled_entries",
        "exit_censored","exit_depth_insufficient","completed")},
        mean={k:float(totals[k]/n) if n else None for k in fields},
        net_win_fraction=wins/n if n else None)


def run(root, output):
    root = Path(root).resolve(strict=True)
    output = Path(output).resolve()
    require(not output.exists() and root not in output.parents and output != root,
            "new external report required")
    paths = {k:root/k/"manifest.json" for k in ("books","grid","combined")}
    b,bh = read_manifest(paths["books"])
    g,gh = read_manifest(paths["grid"])
    c,ch = read_manifest(paths["combined"])
    require(all(b[k]==g[k]==c[k] for k in ("source","raw_sha256","normalized_sha256"))
            and g["book_manifest_sha256"]==bh and c["grid_manifest_sha256"]==gh
            and b["top_n_per_side"]==1 and b["fixed_scale"]==10**8
            and b["price_unit"]=="USDT_per_BTC" and b["quantity_unit"]=="BTC"
            and b["replay_checks_passed"] is True and g["development_allowed"] is True
            and c["development_allowed"] is True and g["grid_step_ns"]==STEP,
            "capture lineage, units or quality blocked")
    source=c["source"]
    market=source["market"]
    require(source["venue"]=="binance" and source["symbol"]=="BTCUSDT"
            and market in ("spot","usdt_perpetual"), "unsupported market")
    grid=quote_grid(checked_rows(root/"combined"/"features.jsonl",c["features"],MAX_SECONDS),
                    book_rows(root/"books"/"books.jsonl",b),source["requested_seconds"])
    results={name:{s:{str(h):evaluate(grid,s,h,market,p) for h in HORIZONS}
                   for s in SIGNALS} for name,p in SCENARIOS.items()}
    require(all(read_manifest(paths[k])[1]==v for k,v in
                (("books",bh),("grid",gh),("combined",ch))),"input manifests changed")
    result=dict(version=1,source=source,raw_sha256=c["raw_sha256"],
                normalized_sha256=c["normalized_sha256"],book_manifest_sha256=bh,
                grid_manifest_sha256=gh,combined_manifest_sha256=ch,
                quantity_btc="0.001",scenarios=SCENARIOS,results=results,
                trading_ready=False,holdout_eligible=False,
                scope="Hypothetical displayed L1 taker markout; censored exits omitted from completed means, not zero; no actual fills, margin, funding, capital or portfolio PnL.")
    with output.open("x",encoding="utf-8") as f:
        json.dump(result,f,indent=2,allow_nan=False)
        f.write("\n")
        f.flush()
        os.fsync(f.fileno())
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("capture_research_root",type=Path)
    p.add_argument("new_report",type=Path)
    a=p.parse_args()
    try:
        r=run(a.capture_research_root,a.new_report)
        print(json.dumps({"market":r["source"]["market"],"scenarios":list(r["scenarios"])}))
        return 0 if any(h["counts"]["completed"] for s in r["results"].values()
                        for signal in s.values() for h in signal.values()) else 2
    except ERRORS + (OverflowError,) as exc:
        print(json.dumps({"error":str(exc)}),file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
