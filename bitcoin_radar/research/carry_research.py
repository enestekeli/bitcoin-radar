"""Fixed historical BTC cash-and-carry development benchmark; no orders."""
import argparse
from datetime import date
from fractions import Fraction
import hashlib
import json
import math
import os
from pathlib import Path

from bitcoin_radar.research.protocol_resources import read_protocol,data_root
from bitcoin_radar.research.quant_archive import fetch_month,ms
from bitcoin_radar.research.perp_research import load_month
from bitcoin_radar.research.registry import Journal

ROOT=Path(__file__).resolve().parents[2]
START=date(2024,11,1)
END=date(2024,12,1)
HOUR=3_600_000
DAY=24*HOUR
NAME="funding-basis-carry-development-v1"
CONFIG={"protocol":"funding-basis-carry-development-v1","symbol":"BTCUSDT","start":"2024-11-01","end":"2024-12-01","entry_hour_utc":1,"exit_hour_utc":23,"funding_hours_utc":[8,16],"fee_bps_per_leg":10,"slippage_bps_per_leg":5,"position":"long spot / short USD-M perpetual, equal BTC quantity","scope":"development only; fixed always-on carry benchmark; no threshold tuning or holdout"}


def protocol():
    raw=read_protocol(ROOT,NAME+".json")
    p=json.loads(raw)
    if p!=CONFIG:
        raise ValueError("carry protocol changed")
    return p,hashlib.sha256(raw).hexdigest()


def exact(value,positive=False):
    # Existing checksum archive loaders produce floats. Preserve their decimal
    # representation; this cannot recover precision already lost in the loaders.
    if type(value) not in (int,float,str):
        raise ValueError("invalid source number")
    if type(value) is float and not math.isfinite(value):
        raise ValueError("nonfinite source number")
    x=Fraction(str(value))
    if positive and x<=0:
        raise ValueError("nonpositive price")
    return x


def fraction(x):
    return {"numerator":str(x.numerator),"denominator":str(x.denominator)}


def indexed(rows,expected,field):
    if [r.get("t") for r in rows]!=expected:
        raise ValueError("missing, duplicate, unordered or off-grid "+field)
    return {r["t"]:r for r in rows}


def leg_accounting(s0,s1,p0,p1,funding,fee_bps=10,slippage_bps=5):
    basis=s1-s0+p0-p1
    turnover=s0+s1+p0+p1
    fee=turnover*Fraction(fee_bps,10000)
    slip=turnover*Fraction(slippage_bps,10000)
    cost=fee+slip
    return {"spot_pnl":s1-s0,"short_perp_pnl":p0-p1,"basis_pnl":basis,
            "funding_pnl":funding,"four_leg_turnover":turnover,"fee":fee,"slippage":slip,
            "without_funding":basis-cost,"net_before_capital_cost":basis+funding-cost}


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
    for t,r in f.items():
        actual=r["source_t"]
        if type(actual) is not int or not 0<=actual-t<=60_000 or abs(exact(r["rate"]))>Fraction(1,20):
            raise ValueError("invalid settlement time/rate")
    days=[]
    totals={}
    normalized=[]
    for t in range(lo,hi,DAY):
        entry,exit=t+HOUR,t+23*HOUR
        s0,s1=exact(s[entry]["o"],True),exact(s[exit]["o"],True)
        p0,p1=exact(p[entry]["o"],True),exact(p[exit]["o"],True)
        payments=[]
        income=Fraction(0)
        for ft in (t+8*HOUR,t+16*HOUR):
            r=f[ft]
            if not entry<r["source_t"]<exit:
                raise ValueError("settlement outside held interval")
            rate=exact(r["rate"])
            proxy=exact(m[ft]["o"],True)
            pay=rate*proxy
            income+=pay
            payments.append({"scheduled_ms":ft,"source_ms":r["source_t"],
                             "rate":fraction(rate),"mark_open_proxy":fraction(proxy),
                             "short_payment_proxy":fraction(pay)})
        pnl=leg_accounting(s0,s1,p0,p1,income)
        for k,value in pnl.items():
            totals[k]=totals.get(k,Fraction(0))+value
        net=pnl["net_before_capital_cost"]/s0*10000
        without=pnl["without_funding"]/s0*10000
        normalized.append((net,without))
        days.append({"entry_ms":entry,"exit_ms":exit,
                     "spot_entry":fraction(s0),"spot_exit":fraction(s1),
                     "perp_entry":fraction(p0),"perp_exit":fraction(p1),
                     "entry_basis_fraction":fraction((p0-s0)/s0),
                     "exit_basis_fraction":fraction((p1-s1)/s1),
                     "funding_payments":payments,
                     "pnl_usdt_per_btc":{k:fraction(v) for k,v in pnl.items()},
                     "net_bps_on_spot_entry_notional":fraction(net),
                     "without_funding_bps_on_spot_entry_notional":fraction(without)})
    n=len(days)
    mean_net=sum((x[0] for x in normalized),Fraction(0))/n
    mean_no=sum((x[1] for x in normalized),Fraction(0))/n
    return {"days":days,"summary":{"days":n,"funding_settlements":2*n,
            "positive_net_days":sum(x[0]>0 for x in normalized),
            "positive_without_funding_days":sum(x[1]>0 for x in normalized),
            "equal_day_mean_net_bps":fraction(mean_net),
            "equal_day_mean_without_funding_bps":fraction(mean_no),
            "equal_day_mean_incremental_funding_bps":fraction(mean_net-mean_no),
            "total_usdt_per_btc":{k:fraction(v) for k,v in totals.items()}},
            "holdout_read":False,"promotion_authorized":False,
            "scope":"fixed daily 01:00-23:00 UTC equal-BTC long spot/short perpetual development markouts; archive settled rates with scheduled mark-open proxy, hourly open fills assumed, four fees/slippage legs; normalized on spot entry notional, not return on total committed capital. No capital cost, margin, borrow, liquidation, exact payment mark, executable fill or statistical edge claim."}


def load(root):
    s,sm=fetch_month(START,root/"spot")
    if sm["rest_recovered"] or sm["outages"] or sm["early_close_count"]:
        raise ValueError("spot archive not clean under carry protocol")
    streams={"spot":s}
    manifest=[dict(sm,kind="spot")]
    for k in ("klines","markPriceKlines","fundingRate"):
        rows,m=load_month(k,START,root/"perpetual")
        streams[k]=rows
        manifest.append(m)
    return streams,manifest


def run(root,loader=load):
    root=Path(root)
    p,sha=protocol()
    with Journal(root,NAME,sha,1) as journal:
        streams,manifest=loader(root/"archives")
        journal.dataset_streams(manifest,streams)
        key=journal.trial({"study":"always_on_carry_without_funding_contrast"},p)
        try:
            result=evaluate(streams["spot"],streams["klines"],streams["markPriceKlines"],streams["fundingRate"])
            path=root/("carry-"+journal.run_id+".json")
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
    return report


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("--data-root",type=Path)
    a=p.parse_args()
    run(data_root(ROOT,"carry_research_data",a.data_root))


if __name__=="__main__":
    main()
