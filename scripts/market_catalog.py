"""Verified multi-capture catalog and bounded Parquet exports; no clock alignment."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sys

from market_dataset import inspect as inspect_dataset, file_sha, PROJECTIONS, SCHEMA
from rust_capture_audit import parse, require

VERSION=1
MAX_CAPTURES=128
MAX_MANIFEST=4*1024*1024
MAX_EXPORT_ROWS=10_000_000
TABLES={"trades":"raw_seq,row_index",**{k:v[2] for k,v in PROJECTIONS.items()}}
IDENTITY=("capture_id","raw_sha256","venue","market","symbol")


def sha(v):
    require(type(v) is str and re.fullmatch("[0-9a-f]{64}",v),"invalid SHA256")
    return v


def json_bytes(v):
    return (json.dumps(v,sort_keys=True,ensure_ascii=True,allow_nan=False,separators=(",",":"))+"\n").encode("ascii")


def bounded_read(path):
    with Path(path).open("rb") as f:
        raw=f.read(MAX_MANIFEST+1)
    require(len(raw)<=MAX_MANIFEST,"manifest exceeds limit")
    return raw


def write_new(path,value):
    raw=json_bytes(value)
    require(len(raw)<=MAX_MANIFEST,"manifest exceeds limit")
    with Path(path).open("xb") as f:
        f.write(raw)


def local_path(path):
    p=Path(path).resolve(strict=True)
    # DuckDB treats wildcard characters as globs even in a quoted path.
    require(not any(c in p.as_posix() for c in "*?[]"),"glob characters in path")
    return p


def literal(v):
    require(type(v) is str and "\x00" not in v,"invalid SQL literal")
    return "'"+v.replace("'","''")+"'"


def entry(path):
    root=local_path(path)
    raw=bounded_read(root/"manifest.json")
    m=inspect_dataset(root)
    require(raw==bounded_read(root/"manifest.json") and parse(raw)==m,"dataset manifest changed")
    require(m["schema"]==SCHEMA==2,"catalog requires warehouse schema 2")
    lineage=m["lineage"]
    require(lineage["verified_lineage"] is True and lineage["rejected"]==0,"unverified dataset")
    source=m["source"]
    for name in ("venue","market","symbol"):
        require(type(source[name]) is str and 0<len(source[name])<=128,"invalid source")
    counts={"trades":m["trades"],**m["projection_counts"]}
    require(set(counts)==set(TABLES) and all(type(v) is int and 0<=v<=MAX_EXPORT_ROWS for v in counts.values()),"invalid counts")
    return dict(path=str(root),manifest_sha256=hashlib.sha256(raw).hexdigest(),
                capture_id=sha(lineage["normalized_sha256"]),raw_sha256=sha(lineage["raw_sha256"]),
                implementation_sha256=sha(lineage["implementation_sha256"]),
                source=source,counts=counts)


def validate_entries(entries):
    require(type(entries) is list and 1<=len(entries)<=MAX_CAPTURES,"capture count outside bounds")
    for key in ("path","capture_id","raw_sha256"):
        vals=[x[key] for x in entries]
        require(len(vals)==len(set(vals)),"duplicate "+key)
    require(entries==sorted(entries,key=lambda x:x["capture_id"]),"noncanonical catalog ordering")


def build(output,paths):
    require(1<=len(paths)<=MAX_CAPTURES,"capture count outside bounds")
    entries=sorted((entry(p) for p in paths),key=lambda x:x["capture_id"])
    validate_entries(entries)
    result=dict(version=VERSION,warehouse_schema=SCHEMA,captures=entries,
                scope="capture-local observations; no cross-capture clock alignment, overlap removal, FX or accepted replay",
                promotion_authorized=False)
    write_new(output,result)
    return result


def inspect(path):
    raw=bounded_read(path)
    m=parse(raw)
    require(type(m) is dict and m.get("version")==VERSION and m.get("warehouse_schema")==SCHEMA,"unsupported catalog")
    require(m.get("promotion_authorized") is False,"invalid promotion flag")
    entries=m["captures"]
    validate_entries(entries)
    for expected in entries:
        require(entry(expected["path"])==expected,"catalog input changed")
    require(bounded_read(path)==raw,"catalog changed")
    return m,hashlib.sha256(raw).hexdigest()


def export(catalog,table,output,*,venue=None,market=None,symbol=None,max_rows=MAX_EXPORT_ROWS):
    import duckdb
    import polars as pl
    require(table in TABLES,"unknown export table")
    require(type(max_rows) is int and 1<=max_rows<=MAX_EXPORT_ROWS,"invalid row limit")
    output=Path(output)
    # Reject a wildcard destination before DuckDB sees it.
    require(not any(c in output.resolve().as_posix() for c in "*?[]"),"glob characters in output")
    m,cat_sha=inspect(catalog)
    filters={"venue":venue,"market":market,"symbol":symbol}
    selected=[x for x in m["captures"] if all(v is None or x["source"][k]==v for k,v in filters.items())]
    require(selected,"no matching captures")
    expected=sum(x["counts"][table] for x in selected)
    require(expected<=max_rows,"export row cap")
    output.mkdir()
    parquet=output/"data.parquet"
    con=duckdb.connect(":memory:",config={"threads":"2","memory_limit":"512MB"})
    try:
        parts=[]
        schema=None
        for x in selected:
            p=local_path(Path(x["path"])/(table+".parquet"))
            relation="read_parquet("+literal(p.as_posix())+")"
            columns=con.execute("DESCRIBE SELECT * FROM "+relation).fetchall()
            signature=[(row[0],row[1]) for row in columns]
            require(not set(IDENTITY)&{row[0] for row in signature},"source identity column collision")
            if schema is None:
                schema=signature
            require(signature==schema,"incompatible Parquet schema")
            values=(x["capture_id"],x["raw_sha256"],x["source"]["venue"],x["source"]["market"],x["source"]["symbol"])
            prefix=", ".join(literal(v)+" AS "+k for k,v in zip(IDENTITY,values))
            parts.append("SELECT "+prefix+", * FROM "+relation)
        query=" UNION ALL ".join(parts)
        con.execute("COPY (SELECT * FROM ("+query+") ORDER BY capture_id,"+TABLES[table]+") TO "+literal(parquet.resolve().as_posix())+" (FORMAT PARQUET, COMPRESSION ZSTD)")
    finally:
        con.close()
    # Counts grouped by capture, never global timestamps or economic quantities.
    counts=pl.scan_parquet(str(parquet)).group_by("capture_id").agg(pl.len().alias("rows")).collect().to_dicts()
    actual={x["capture_id"]:x["rows"] for x in counts}
    wanted={x["capture_id"]:x["counts"][table] for x in selected if x["counts"][table]}
    require(actual==wanted,"export count mismatch")
    after,after_sha=inspect(catalog)
    require(after==m and after_sha==cat_sha,"catalog changed during export")
    result=dict(version=VERSION,catalog_sha256=cat_sha,table=table,filters=filters,rows=expected,
                captures=[dict(capture_id=x["capture_id"],raw_sha256=x["raw_sha256"],
                               manifest_sha256=x["manifest_sha256"],rows=x["counts"][table]) for x in selected],
                parquet_sha256=file_sha(parquet),versions=dict(duckdb=duckdb.__version__,polars=pl.__version__),
                scope="UNION ALL; capture-local ordering only; overlapping captures may duplicate market events",
                promotion_authorized=False)
    write_new(output/"manifest.json",result)
    return result


def main():
    p=argparse.ArgumentParser(description=__doc__)
    sub=p.add_subparsers(dest="command",required=True)
    b=sub.add_parser("build")
    b.add_argument("output",type=Path)
    b.add_argument("datasets",nargs="+",type=Path)
    i=sub.add_parser("inspect")
    i.add_argument("catalog",type=Path)
    e=sub.add_parser("export")
    e.add_argument("catalog",type=Path)
    e.add_argument("table",choices=sorted(TABLES))
    e.add_argument("output",type=Path)
    for field in ("venue","market","symbol"):
        e.add_argument("--"+field)
    e.add_argument("--max-rows",type=int,default=MAX_EXPORT_ROWS)
    a=p.parse_args()
    try:
        if a.command=="build":
            result=build(a.output,a.datasets)
        elif a.command=="inspect":
            result=inspect(a.catalog)[0]
        else:
            result=export(a.catalog,a.table,a.output,venue=a.venue,market=a.market,symbol=a.symbol,max_rows=a.max_rows)
        print(json.dumps(result,indent=2,allow_nan=False))
        return 0
    except Exception as exc:
        print(json.dumps(dict(error=type(exc).__name__,detail=str(exc)[:400])),file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
