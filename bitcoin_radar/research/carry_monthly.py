"""One-position monthly carry contrast to frozen daily turnover stress."""
import argparse
from fractions import Fraction
import hashlib
import json
import os
from pathlib import Path

from bitcoin_radar.research.carry_research import (
    ROOT,START,END,HOUR,DAY,ms,exact,fraction,indexed,load,run as run_daily
)
from bitcoin_radar.research.protocol_resources import read_protocol,data_root
from bitcoin_radar.research.registry import Journal

NAME="funding-basis-carry-monthly-development-v1"
CONFIG={"protocol":"funding-basis-carry-monthly-development-v1","symbol":"BTCUSDT","start":"2024-11-01","end":"2024-12-01","entry_utc":"2024-11-01T01:00:00Z","exit_utc":"2024-11-30T23:00:00Z","position":"long spot / short USD-M perpetual, equal BTC quantity","fee_scenarios":[{"name":"matched_daily_costs","spot_fee_bps":10,"perp_fee_bps":10,"spot_slippage_bps":5,"perp_slippage_bps":5},{"name":"split_fee_sensitivity","spot_fee_bps":10,"perp_fee_bps":5,"spot_slippage_bps":5,"perp_slippage_bps":5}],"scope":"development only; no selection or holdout; fee assumptions not verified account rates"}


def protocol():
    raw=read_protocol(ROOT,NAME+".json")
    p=json.loads(raw)
    if p!=CONFIG:
        raise ValueError("monthly carry protocol changed")
    return p,hashlib.sha256(raw).hexdigest()


def costs(s0,s1,p0,p1,c):
    spot=s0+s1
    perp=p0+p1
    return {k: value*Fraction(c[k+"_bps"],10000) for k,value in (
        ("spot_fee",spot),("perp_fee",perp),
        ("spot_slippage",spot),("perp_slippage",perp))}


def evaluate(spot,perp,mark,funding):
    lo,hi=ms(START),ms(END)
    hours=list(range(lo,hi,HOUR))
    settlements=list(range(lo,hi,8*HOUR))
    s=indexed(spot,hours,"spot")
    p=indexed(perp,hours,"perp")
    m=indexed(mark,hours,"mark")
    f=indexed(funding,settlements,"funding")
    for source in (s,p,m):
        for r in source.values():
            exact(r["o"],True)
    entry,exit=lo+HOUR,hi-HOUR
    s0,s1=exact(s[entry]["o"],True),exact(s[exit]["o"],True)
    p0,p1=exact(p[entry]["o"],True),exact(p[exit]["o"],True)
    payments=[]
    income=Fraction(0)
    for t,r in f.items():
        actual=r["source_t"]
        rate=exact(r["rate"])
        if type(actual) is not int or not 0<=actual-t<=60_000 or abs(rate)>Fraction(1,20):
            raise ValueError("invalid funding settlement")
        if entry<actual<exit:
            proxy=exact(m[t]["o"],True)
            pay=rate*proxy
            income+=pay
            payments.append(dict(scheduled_ms=t,source_ms=actual,rate=fraction(rate),
                                 mark_open_proxy=fraction(proxy),short_payment_proxy=fraction(pay)))
    if len(payments)!=len(settlements)-1:
        raise ValueError("unexpected held settlement count")
    basis=s1-s0+p0-p1
    scenarios=[]
    for c in CONFIG["fee_scenarios"]:
        cost=costs(s0,s1,p0,p1,c)
        total=sum(cost.values(),Fraction(0))
        net=basis+income-total
        # Daily turnover cost sensitivity on the exact same archive and
        # position schedule; compare USDT per BTC, not sum of daily returns.
        daily_cost=Fraction(0)
        daily_basis=Fraction(0)
        daily_funding=Fraction(0)
        for t in range(lo,hi,DAY):
            a,b=t+HOUR,t+23*HOUR
            ds0,ds1=exact(s[a]["o"],True),exact(s[b]["o"],True)
            dp0,dp1=exact(p[a]["o"],True),exact(p[b]["o"],True)
            daily_cost+=sum(costs(ds0,ds1,dp0,dp1,c).values(),Fraction(0))
            daily_basis+=ds1-ds0+dp0-dp1
            for ft in (t+8*HOUR,t+16*HOUR):
                daily_funding+=exact(f[ft]["rate"])*exact(m[ft]["o"],True)
        scenarios.append({"assumptions":c,
                          "monthly_costs_usdt_per_btc":{k:fraction(v) for k,v in cost.items()},
                          "monthly_total_cost":fraction(total),
                          "monthly_net_before_capital_cost":fraction(net),
                          "monthly_without_funding":fraction(basis-total),
                          "monthly_net_bps_on_initial_spot_notional":fraction(net/s0*10000),
                          "monthly_incremental_funding_bps":fraction(income/s0*10000),
                          "daily_total_cost":fraction(daily_cost),
                          "daily_basis_pnl":fraction(daily_basis),
                          "daily_funding_pnl":fraction(daily_funding),
                          "daily_total_net_before_capital_cost":fraction(daily_basis+daily_funding-daily_cost),
                          "daily_without_funding":fraction(daily_basis-daily_cost),
                          "daily_minus_monthly_cost":fraction(daily_cost-total)})
    return {"entry_ms":entry,"exit_ms":exit,"funding_payments":payments,
            "summary":{"holding_hours":(exit-entry)//HOUR,"funding_settlements":len(payments),
                       "daily_funding_settlements":2*((hi-lo)//DAY),
                       "monthly_order_legs":4,"daily_order_legs":4*((hi-lo)//DAY),
                       "spot_entry":fraction(s0),"spot_exit":fraction(s1),
                       "perp_entry":fraction(p0),"perp_exit":fraction(p1),
                       "basis_pnl":fraction(basis),"funding_pnl":fraction(income),
                       "scenarios":scenarios},
            "holdout_read":False,"promotion_authorized":False,
            "scope":"November 2024 development only, one equal-BTC position held Nov 1 01:00 to Nov 30 23:00 UTC; comparison with daily turnover on same archive. Actual settled rates, hourly mark-open payment proxy, assumed hourly open fills; no margin, liquidation, borrow, capital cost or executable PnL. Fee scenarios assumed, not verified fee schedules. No significance or regime-generalization claim."}


def run(root,loader=load,both=False):
    root=Path(root)
    p,sha=protocol()
    # Each protocol gets an independent journal; both share exactly the
    # same in-memory checked dataset, not independently downloaded revisions.
    cache=None
    def shared_loader(path):
        nonlocal cache
        if cache is None:
            cache=loader(path)
        return cache
    with Journal(root,NAME,sha,1) as journal:
        streams,manifest=shared_loader(root/"archives")
        journal.dataset_streams(manifest,streams)
        key=journal.trial({"study":"one_position_monthly_carry"},p)
        try:
            result=evaluate(streams["spot"],streams["klines"],streams["markPriceKlines"],streams["fundingRate"])
            path=root/("carry-monthly-"+journal.run_id+".json")
            report={"protocol":p,"protocol_sha256":sha,"archive_manifest":manifest,**result}
            with path.open("x",encoding="utf-8") as f:
                json.dump(report,f,indent=2,allow_nan=False)
                f.write("\n")
                f.flush()
                os.fsync(f.fileno())
        except Exception as e:
            journal.fail_trial(key,e)
            raise
        journal.complete(key,result["summary"])
        journal.finish(path)
    print(json.dumps(result["summary"],indent=2),flush=True)
    print("Report:",path,flush=True)
    if both:
        run_daily(root,loader=shared_loader)
    return report


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data-root",type=Path)
    p.add_argument("--both",action="store_true")
    a=p.parse_args()
    run(data_root(ROOT,"carry_research_data",a.data_root),both=a.both)


if __name__=="__main__":
    main()
