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

SCHEMA = 1
TRADE_LIMIT = 10_000_000
BATCH = 1024
DECIMAL_RE = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]{1,4})?")


def file_sha(path):
    h = hashlib.sha256()
    with Path(path).open("rb") as f:
        for block in iter(lambda:f.read(1024*1024), b""):
            h.update(block)
    return h.hexdigest()


def exact_decimal(text):
    """Return exact DECIMAL(38,18) input or None, never rounded."""
    require(type(text) is str and len(text)<=128 and DECIMAL_RE.fullmatch(text), "invalid decimal text")
    try:
        v=Decimal(text)
    except InvalidOperation as e:
        raise ValueError("invalid decimal") from e
    require(v.is_finite() and v>0, "nonpositive trade decimal")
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
                seq+=1
        require(terminal and seq==lineage["records"] and h.hexdigest()==lineage["normalized_sha256"],"normalized input changed after verification")
        require(file_sha(raw)==lineage["raw_sha256"],"raw input changed after verification")
        flush_events()
        flush_trades()
        con.execute("COMMIT")
        counts=con.execute("SELECT count(*) FROM observations").fetchone()[0],con.execute("SELECT count(*) FROM trades").fetchone()[0]
        require(counts==(seq,trade_count),"database row count mismatch")
        con.execute("COPY (SELECT * FROM trades ORDER BY raw_seq,row_index) TO "+quote_path(parquet)+" (FORMAT PARQUET, COMPRESSION ZSTD)")
        con.execute("CHECKPOINT")
    finally:
        con.close()
    summary=summarize(parquet)
    require(sum(x["rows"] for x in summary)==trade_count,"Parquet row count mismatch")
    manifest=dict(schema=SCHEMA,source=source,lineage=lineage,observations=seq,trades=trade_count,
                  files={"market.duckdb":file_sha(db),"trades.parquet":file_sha(parquet)},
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
    require(manifest.get("schema")==SCHEMA and set(manifest["files"])=={"market.duckdb","trades.parquet"},"unsupported dataset")
    for name,digest in manifest["files"].items():
        require(file_sha(output/name)==digest,"dataset file digest mismatch")
    con=duckdb.connect(str(output/"market.duckdb"),read_only=True)
    try:
        counts=con.execute("SELECT count(*) FROM observations").fetchone()[0],con.execute("SELECT count(*) FROM trades").fetchone()[0]
    finally:
        con.close()
    require(counts==(manifest["observations"],manifest["trades"]),"dataset count mismatch")
    require(summarize(output/"trades.parquet")==manifest["trade_groups"],"trade summary mismatch")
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
