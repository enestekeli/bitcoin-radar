"""Build a single-capture DuckDB/Parquet research dataset from verified lineage."""
import argparse
from decimal import Decimal, InvalidOperation
import hashlib
import json
from pathlib import Path
import re
import sys

from rust_capture_audit import parse, require
from verify_normalization import verify, NORM_LINE, NORM_MAX

SCHEMA = 2
PROJECTION_LIMIT = 10_000_000
TRADE_LIMIT = 10_000_000
BATCH = 1024
DECIMAL_RE = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]{1,4})?")


def file_sha(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for block in iter(lambda:f.read(1024*1024), b""):
            h.update(block)
    return h.hexdigest()


def exact_decimal(text, *, zero=False, signed=False):
    """Return exact DECIMAL(38,18) input or None, never rounded."""
    require(type(text) is str and len(text)<=128 and DECIMAL_RE.fullmatch(text), "invalid decimal text")
    try:
        v=Decimal(text)
    except InvalidOperation as e:
        raise ValueError("invalid decimal") from e
    require(v.is_finite() and (signed or v>=0) and (zero or v!=0), "invalid decimal sign/zero")
    if v==0:
        return "0"
    _,digits,exp=v.as_tuple()
    # Remove trailing zeros without Decimal.normalize() (context rounding).
    while digits[-1]==0:
        digits=digits[:-1]
        exp+=1
    if exp < -18 or len(digits)+exp > 20:
        return None
    return format(v,"f")


def label(v,name):
    require(type(v) is str and 0<len(v)<=128,"invalid "+name)
    return v


def uint(v):
    require(type(v) is int and 0<=v<=2**64-1,"invalid unsigned integer")
    return v


def nullable_uint(v):
    return None if v is None else uint(v)


def trade_rows(event):
    p=event["payload"]
    if p["type"]!="trade_batch":
        return
    rows=p.get("rows")
    require(type(rows) is list and len(rows)<=20_000,"invalid trade batch")
    for idx,r in enumerate(rows):
        require(type(r) is dict,"invalid trade row")
        price,qty=r["price"],r["quantity"]
        pd,qd=exact_decimal(price),exact_decimal(qty)
        side,role,taker=r["side"],r["side_role"],r["taker_side"]
        require(side in ("buy","sell") and role in ("maker","taker","source"),"invalid side")
        require(taker in (None,"buy","sell"),"invalid taker side")
        require(taker==(side if role=="taker" else ("sell" if side=="buy" else "buy") if role=="maker" else None),"inconsistent taker semantics")
        yield (event["raw_seq"],idx,event["session"],event["receipt_wall_ms"],event["receipt_mono_ns"],
               nullable_uint(r["exchange_time_ms"]),label(r["trade_id"],"trade ID"),
               label(r["price_unit"],"price unit"),label(r["quantity_unit"],"quantity unit"),
               price,qty,pd,qd,side,role,taker)



def optional_label(v,name):
    return None if v is None else label(v,name)


def decimal_pair(p,key,*,zero=False,signed=False,required=False):
    v=p.get(key)
    if v is None:
        require(not required,"missing "+key)
        return None,None
    return v,exact_decimal(v,zero=zero,signed=signed)


def json_text(v):
    return json.dumps(v,sort_keys=True,separators=(",",":"),ensure_ascii=True,allow_nan=False)


# All derived tables keep envelope identity and receipt clocks. No forward fill.
COMMON = "raw_seq UBIGINT, session UBIGINT, receipt_wall_ms UBIGINT, receipt_mono_ns UBIGINT, exchange_time_ms UBIGINT"
METRIC_FIELDS = ("mark_price","index_or_oracle_price","funding_rate_fraction","open_interest","open_interest_btc","open_interest_usd")
LIQ_FIELDS = ("order_quantity","filled_quantity","last_fill_quantity","order_price","average_price","bankruptcy_price")


def decimal_columns(fields):
    return ", ".join(f"{f}_text VARCHAR, {f}_decimal DECIMAL(38,18)" for f in fields)


PROJECTIONS = {
    "book_frames": (COMMON+", kind VARCHAR, coverage VARCHAR, price_unit VARCHAR, quantity_unit VARCHAR, sequence_json VARCHAR, bid_count UINTEGER, ask_count UINTEGER, PRIMARY KEY(raw_seq)",12,"raw_seq"),
    "book_levels": (COMMON+", side VARCHAR, level_index UINTEGER, price_unit VARCHAR, quantity_unit VARCHAR, "+decimal_columns(("price","quantity"))+", order_count_json VARCHAR, PRIMARY KEY(raw_seq,side,level_index)",14,"raw_seq,side,level_index"),
    "quotes": (COMMON+", price_unit VARCHAR, quantity_unit VARCHAR, time_role VARCHAR, "+decimal_columns(("bid","ask","bid_size","ask_size"))+", PRIMARY KEY(raw_seq)",16,"raw_seq"),
    "derivative_metrics": (COMMON+", price_unit VARCHAR, reference_kind VARCHAR, open_interest_unit VARCHAR, funding_period_seconds UBIGINT, funding_time_ms UBIGINT, next_funding_ms UBIGINT, update_kind VARCHAR, "+decimal_columns(METRIC_FIELDS)+", PRIMARY KEY(raw_seq)",24,"raw_seq"),
    "liquidations": (COMMON+", row_index UINTEGER, coverage VARCHAR, side VARCHAR, side_role VARCHAR, price_unit VARCHAR, quantity_unit VARCHAR, "+decimal_columns(LIQ_FIELDS)+", PRIMARY KEY(raw_seq,row_index)",23,"raw_seq,row_index"),
}


def envelope(event,p):
    return (uint(event["raw_seq"]),uint(event["session"]),uint(event["receipt_wall_ms"]),
            uint(event["receipt_mono_ns"]),nullable_uint(p.get("exchange_time_ms")))


def units(p):
    return label(p["price_unit"],"price unit"),label(p["quantity_unit"],"quantity unit")


def project(event):
    p=event["payload"]
    k=p["type"]
    common=envelope(event,p)
    if k in ("book_snapshot","book_delta"):
        delta=k=="book_delta"
        coverage=p["coverage"]
        require(coverage==("incremental_not_book" if delta else "source_visible_levels"),"invalid book coverage")
        u=units(p)
        bids,asks=p["bids"],p["asks"]
        require(all(type(x) is list and len(x)<=20_000 for x in (bids,asks)),"invalid book levels")
        yield "book_frames",common+(k,coverage,*u,json_text(p["sequence"]),len(bids),len(asks))
        for side,levels in (("bid",bids),("ask",asks)):
            for i,row in enumerate(levels):
                require(type(row) is dict,"invalid level")
                yield "book_levels",common+(side,i,*u,*decimal_pair(row,"price",required=True),
                    *decimal_pair(row,"quantity",zero=delta,required=True),json_text(row.get("order_count")))
    elif k=="quote":
        yield "quotes",common+(*units(p),optional_label(p.get("time_role"),"time role"),
            *decimal_pair(p,"bid",required=True),*decimal_pair(p,"ask",required=True),
            *decimal_pair(p,"bid_size",zero=True),*decimal_pair(p,"ask_size",zero=True))
    elif k=="derivative_metrics":
        price_unit=optional_label(p.get("price_unit"),"price unit")
        ref=optional_label(p.get("reference_kind"),"reference kind")
        oi_unit=optional_label(p.get("open_interest_unit"),"OI unit")
        require(ref in (None,"index","oracle"),"invalid reference kind")
        require(p.get("open_interest") is None or oi_unit is not None,"missing OI unit")
        require(all(p.get(f) is None for f in ("mark_price","index_or_oracle_price")) or price_unit is not None,"missing metric price unit")
        values=tuple(v for f in METRIC_FIELDS for v in decimal_pair(p,f,zero=f not in ("mark_price","index_or_oracle_price"),signed=f=="funding_rate_fraction"))
        yield "derivative_metrics",common+(price_unit,ref,oi_unit,nullable_uint(p.get("funding_period_seconds")),
            nullable_uint(p.get("funding_time_ms")),nullable_uint(p.get("next_funding_ms")),
            optional_label(p.get("update_kind"),"update kind"),*values)
    elif k=="liquidation_batch":
        coverage=p["coverage"]
        require(coverage in ("sampled","provider_all_liquidation_channel"),"unknown liquidation coverage")
        rows=p["rows"]
        require(type(rows) is list and len(rows)<=20_000,"invalid liquidation batch")
        for i,row in enumerate(rows):
            side,role=row["side"],row["side_role"]
            require(side in ("buy","sell") and role==("order" if coverage=="sampled" else "position"),"invalid liquidation semantics")
            # Separate bankruptcy, average and order prices; never substitute one for another.
            required=("order_quantity","filled_quantity","last_fill_quantity","order_price","average_price") if role=="order" else ("filled_quantity","bankruptcy_price")
            require(all(row.get(f) is None for f in LIQ_FIELDS if f not in required),"unexpected liquidation fields")
            values=tuple(v for f in LIQ_FIELDS for v in decimal_pair(row,f,zero=f not in ("order_quantity","bankruptcy_price") and role=="order",required=f in required))
            yield "liquidations",envelope(event,row)+(i,coverage,side,role,*units(row),*values)


def projection_summary(output,counts):
    import polars as pl
    result={}
    for name in PROJECTIONS:
        scan=pl.scan_parquet(str(Path(output)/(name+".parquet")))
        schema=scan.collect_schema()
        expr=[pl.len().alias("rows")]
        for col in schema.names():
            if col.endswith("_decimal"):
                text=col.removesuffix("_decimal")+"_text"
                expr.append((pl.col(text).is_not_null() & pl.col(col).is_null()).sum().alias(col.removesuffix("_decimal")+"_outside_decimal"))
        summary=scan.select(expr).collect().to_dicts()[0]
        require(summary["rows"]==counts[name],"projection row count mismatch")
        result[name]=summary
    return result


def quote_path(path):
    return "'" + Path(path).resolve().as_posix().replace("'","''") + "'"


def summarize(parquet):
    import polars as pl
    # Counts only: no float conversion, FX, unit merging, dedup or inference.
    return (pl.scan_parquet(str(parquet))
            .group_by("price_unit","quantity_unit","side_role","taker_side")
            .agg(pl.len().alias("rows"),
                 pl.col("price_decimal").is_null().sum().alias("price_outside_decimal"),
                 pl.col("quantity_decimal").is_null().sum().alias("quantity_outside_decimal"))
            .sort("price_unit","quantity_unit","side_role","taker_side")
            .collect().to_dicts())


def build(raw, normalized, output, expected_implementation=None):
    import duckdb
    import polars as pl
    raw,normalized,output=map(Path,(raw,normalized,output))
    lineage=verify(raw,normalized,expected_implementation)
    require(lineage["rejected"]==0,"rejected mappings: dataset not admitted")
    # Exclusive output directory, manifest is written last. Never resume/overwrite.
    output.mkdir()
    db=output/"market.duckdb"
    parquet=output/"trades.parquet"
    h=hashlib.sha256()
    seq=trade_count=total=0
    pending_events=[]
    pending_trades=[]
    pending_projection={name:[] for name in PROJECTIONS}
    counts_projection={name:0 for name in PROJECTIONS}
    pending_bytes=0
    source=None
    con=duckdb.connect(str(db),config={"threads":"2","memory_limit":"512MB"})
    try:
        con.execute("CREATE TABLE observations(raw_seq UBIGINT PRIMARY KEY, session UBIGINT, receipt_wall_ms UBIGINT, receipt_mono_ns UBIGINT, kind VARCHAR, normalized_line BLOB)")
        con.execute("""CREATE TABLE trades(raw_seq UBIGINT, row_index UINTEGER, session UBIGINT,
            receipt_wall_ms UBIGINT, receipt_mono_ns UBIGINT, exchange_time_ms UBIGINT,
            trade_id VARCHAR, price_unit VARCHAR, quantity_unit VARCHAR,
            price_text VARCHAR, quantity_text VARCHAR, price_decimal DECIMAL(38,18),
            quantity_decimal DECIMAL(38,18), side VARCHAR, side_role VARCHAR, taker_side VARCHAR,
            PRIMARY KEY(raw_seq,row_index))""")
        for name,(schema,_,_) in PROJECTIONS.items():
            con.execute(f"CREATE TABLE {name}({schema})")
        con.execute("BEGIN TRANSACTION")

        def flush_events():
            nonlocal pending_bytes
            if pending_events:
                con.executemany("INSERT INTO observations VALUES (?,?,?,?,?,?)",pending_events)
                pending_events.clear()
                pending_bytes=0

        def flush_trades():
            if pending_trades:
                con.executemany("INSERT INTO trades VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",pending_trades)
                pending_trades.clear()

        def flush_projection(name):
            rows=pending_projection[name]
            if rows:
                placeholders=",".join(["?"]*PROJECTIONS[name][1])
                con.executemany(f"INSERT INTO {name} VALUES ({placeholders})",rows)
                rows.clear()

        terminal=False
        with normalized.open("rb") as stream:
            while line:=stream.readline(NORM_LINE+1):
                total+=len(line)
                require(len(line)<=NORM_LINE and total<=NORM_MAX and line.endswith(b"\n") and not terminal,"normalized input bounds")
                h.update(line)
                event=parse(line)
                if event.get("type")=="normalization_end":
                    terminal=True
                    continue
                require(uint(event["raw_seq"])==seq,"sequence changed")
                if source is None:
                    source=event["source"]
                    for name in ("venue","market","symbol"):
                        label(source[name],name)
                require(event["source"]==source,"source changed")
                pending_events.append((seq,uint(event["session"]),uint(event["receipt_wall_ms"]),
                                       uint(event["receipt_mono_ns"]),label(event["payload"]["type"],"type"),line))
                pending_bytes+=len(line)
                if len(pending_events)>=BATCH or pending_bytes>=8*1024*1024:
                    flush_events()
                for row in trade_rows(event):
                    trade_count+=1
                    require(trade_count<=TRADE_LIMIT,"trade projection cap")
                    pending_trades.append(row)
                    if len(pending_trades)>=BATCH:
                        flush_trades()
                for name,row in project(event):
                    counts_projection[name]+=1
                    require(counts_projection[name]<=PROJECTION_LIMIT,"projection cap: "+name)
                    pending_projection[name].append(row)
                    if len(pending_projection[name])>=BATCH:
                        flush_projection(name)
                seq+=1
        require(terminal and seq==lineage["records"] and h.hexdigest()==lineage["normalized_sha256"],"normalized input changed after verification")
        require(file_sha(raw)==lineage["raw_sha256"],"raw input changed after verification")
        flush_events()
        flush_trades()
        for name in PROJECTIONS:
            flush_projection(name)
        con.execute("COMMIT")
        counts=con.execute("SELECT count(*) FROM observations").fetchone()[0],con.execute("SELECT count(*) FROM trades").fetchone()[0]
        require(counts==(seq,trade_count),"database row count mismatch")
        con.execute("COPY (SELECT * FROM trades ORDER BY raw_seq,row_index) TO "+quote_path(parquet)+" (FORMAT PARQUET, COMPRESSION ZSTD)")
        for name,(_,_,order) in PROJECTIONS.items():
            require(con.execute(f"SELECT count(*) FROM {name}").fetchone()[0]==counts_projection[name],"database projection count mismatch")
            con.execute(f"COPY (SELECT * FROM {name} ORDER BY {order}) TO "+quote_path(output/(name+".parquet"))+" (FORMAT PARQUET, COMPRESSION ZSTD)")
        con.execute("CHECKPOINT")
    finally:
        con.close()
    summary=summarize(parquet)
    require(sum(x["rows"] for x in summary)==trade_count,"Parquet row count mismatch")
    projected=projection_summary(output,counts_projection)
    files={"market.duckdb":file_sha(db),"trades.parquet":file_sha(parquet)}
    files.update({name+".parquet":file_sha(output/(name+".parquet")) for name in PROJECTIONS})
    manifest=dict(schema=SCHEMA,source=source,lineage=lineage,observations=seq,trades=trade_count,
                  files=files,projection_counts=counts_projection,projection_summary=projected,
                  versions={"duckdb":duckdb.__version__,"polars":pl.__version__},trade_groups=summary,
                  scope="one capture; normalized observations, not accepted replay; no completeness, FX, unit conversion, deduplication or trade eligibility",
                  promotion_authorized=False)
    with (output/"manifest.json").open("x",encoding="utf-8") as f:
        json.dump(manifest,f,indent=2,allow_nan=False)
        f.write("\n")
    return manifest


def inspect(output):
    import duckdb
    output=Path(output)
    manifest=parse((output/"manifest.json").read_bytes())
    version=manifest.get("schema")
    expected={"market.duckdb","trades.parquet"}
    if version==SCHEMA:
        expected.update(name+".parquet" for name in PROJECTIONS)
    require(version in (1,SCHEMA) and set(manifest["files"])==expected,"unsupported dataset")
    for name,digest in manifest["files"].items():
        require(file_sha(output/name)==digest,"dataset file digest mismatch")
    con=duckdb.connect(str(output/"market.duckdb"),read_only=True)
    try:
        counts=con.execute("SELECT count(*) FROM observations").fetchone()[0],con.execute("SELECT count(*) FROM trades").fetchone()[0]
        if version==SCHEMA:
            actual={name:con.execute(f"SELECT count(*) FROM {name}").fetchone()[0] for name in PROJECTIONS}
            require(actual==manifest["projection_counts"],"projection database counts mismatch")
    finally:
        con.close()
    require(counts==(manifest["observations"],manifest["trades"]),"dataset count mismatch")
    require(summarize(output/"trades.parquet")==manifest["trade_groups"],"trade summary mismatch")
    if version==SCHEMA:
        require(projection_summary(output,manifest["projection_counts"])==manifest["projection_summary"],"projection summary mismatch")
    return manifest


def main():
    p=argparse.ArgumentParser(description=__doc__)
    sub=p.add_subparsers(dest="command",required=True)
    b=sub.add_parser("build")
    for arg in ("raw","normalized","output"):
        b.add_argument(arg,type=Path)
    b.add_argument("--expect-implementation")
    v=sub.add_parser("inspect")
    v.add_argument("output",type=Path)
    a=p.parse_args()
    try:
        result=build(a.raw,a.normalized,a.output,a.expect_implementation) if a.command=="build" else inspect(a.output)
        print(json.dumps(result,indent=2,allow_nan=False))
        return 0
    except Exception as e:
        print(json.dumps({"error":type(e).__name__,"detail":str(e)[:400]}),file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
