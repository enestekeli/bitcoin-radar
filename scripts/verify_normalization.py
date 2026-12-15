"""Verify complete normalized JSONL lineage without running the Rust parser."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import sys
from rust_capture_audit import parse, require, MAX_FILE, MAX_LINE

NORM_MAX = 2 * 1024**3
NORM_LINE = 32 * 1024**2
INPUT_NAMES = ("normalize.rs","live_quality.rs","provenance.rs","Cargo.toml","Cargo.lock")


def digest(v):
    require(type(v) is str and re.fullmatch(r"[a-f0-9]{64}",v),"invalid digest")
    return v


def uint(v):
    require(type(v) is int and 0<=v<=2**64-1,"invalid integer")
    return v


def verify(raw_path, normalized_path, expected_implementation=None):
    raw_hash=hashlib.sha256()
    prefix=hashlib.sha256()
    whole=hashlib.sha256()
    raw_bytes=norm_bytes=seq=mapped=rejected=0
    meta=None
    active=False
    session=0
    ended=False
    previous_mono=0
    with raw_path.open("rb") as raw, normalized_path.open("rb") as norm:
        while line:=raw.readline(MAX_LINE+1):
            raw_bytes+=len(line)
            require(raw_bytes<=MAX_FILE and len(line)<=MAX_LINE and line.endswith(b"\n") and not ended,"invalid raw bounds/lifecycle")
            raw_hash.update(line)
            r=parse(line)
            require(type(r) is dict and set(r)=={"version","seq","session","receipt_wall_ms","receipt_mono_ns","kind","raw"} and r["version"]==2 and uint(r["seq"])==seq,"raw schema/sequence")
            k,sid=r["kind"],uint(r["session"])
            wall,mono=uint(r["receipt_wall_ms"]),uint(r["receipt_mono_ns"])
            require(type(r["raw"]) is str and mono>=previous_mono,"raw monotonic/type")
            previous_mono=mono
            l=norm.readline(NORM_LINE+1)
            norm_bytes+=len(l)
            require(norm_bytes<=NORM_MAX and 0<len(l)<=NORM_LINE and l.endswith(b"\n"),"normalized prefix missing or oversized")
            prefix.update(l);whole.update(l)
            v=parse(l)
            require(type(v) is dict and set(v)=={"version","source","raw_seq","session","receipt_wall_ms","receipt_mono_ns","payload"} and v["version"]==1,"normalized schema")
            require(tuple(uint(v[x]) for x in ("raw_seq","session","receipt_wall_ms","receipt_mono_ns"))==(seq,sid,wall,mono),"normalized/raw envelope mismatch")
            p=v["payload"]
            require(type(p) is dict and type(p.get("type")) is str,"invalid payload")
            if k=="run_begin":
                require(seq==0 and sid==0,"invalid begin")
                meta=parse(r["raw"])
                require(type(meta) is dict and p["type"]==k,"invalid metadata")
            elif k=="session_begin":
                require(meta is not None and not active and sid==session+1 and r["raw"]=="" and p["type"]==k,"invalid session begin")
                active=True;session=sid
            elif k in ("session_end","session_error"):
                require(active and sid==session and p["type"]==k and p.get("reason")==r["raw"],"invalid session end")
                active=False
            elif k=="run_end":
                require(meta is not None and not active and sid==0 and p["type"]==k and p.get("raw_summary")==parse(r["raw"]),"invalid run end")
                ended=True
            else:
                require(k in ("event","snapshot","oi","oi_error","option_catalog","option_chain") and active and sid==session,"invalid observation")
                require(p["type"] not in ("run_begin","session_begin","session_end","session_error","run_end","normalization_end"),"unexpected control type")
                rejected+=int(p["type"]=="rejected")
                mapped+=int(p["type"]!="rejected")
            require(v["source"]==meta,"source metadata mismatch")
            seq+=1
        require(ended,"incomplete raw archive")
        line=norm.readline(NORM_LINE+1)
        require(0<len(line)<=NORM_LINE and norm_bytes+len(line)<=NORM_MAX and line.endswith(b"\n") and not norm.read(1),"missing terminal or extra output")
        whole.update(line)
        t=parse(line)
        require(type(t) is dict and t.get("type")=="normalization_end" and t.get("version")==1 and "enrichment_version" not in t,"invalid terminal")
        require(tuple(uint(t[x]) for x in ("input_records","mapped_records","rejected_records"))==(seq,mapped,rejected),"terminal counts mismatch")
        p=t["provenance"]
        require(type(p) is dict and p.get("version")==1,"missing provenance")
        require(digest(p["raw_sha256"])==raw_hash.hexdigest() and uint(p["raw_bytes"])==raw_bytes,"raw digest/length mismatch")
        require(digest(p["normalized_prefix_sha256"])==prefix.hexdigest() and uint(p["normalized_prefix_bytes"])==norm_bytes,"normalized digest/length mismatch")
        ident=p["implementation"]
        require(ident["normalizer_revision"]==2,"unsupported normalizer revision")
        inputs=ident["inputs_sha256"]
        require(type(inputs) is dict and set(inputs)==set(INPUT_NAMES),"invalid implementation inputs")
        h=hashlib.sha256()
        for name in INPUT_NAMES:
            h.update(name.encode()+b"\0"+digest(inputs[name]).encode()+b"\n")
        require(digest(ident["implementation_sha256"])==h.hexdigest(),"implementation digest mismatch")
        if expected_implementation is not None:
            require(digest(expected_implementation)==h.hexdigest(),"unexpected implementation")
    return {"version":1,"verified_lineage":True,"records":seq,"mapped":mapped,"rejected":rejected,
            "raw_sha256":raw_hash.hexdigest(),"normalized_sha256":whole.hexdigest(),"implementation_sha256":h.hexdigest(),
            "expected_implementation_checked":expected_implementation is not None,
            "scope":"byte integrity, envelope correspondence, self-reported source/lock fingerprint; not authenticated provenance, independent payload reconstruction or eligibility"}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("raw",type=Path)
    p.add_argument("normalized",type=Path)
    p.add_argument("--expect-implementation")
    a=p.parse_args()
    try:
        r=verify(a.raw,a.normalized,a.expect_implementation)
        print(json.dumps(r,indent=2))
        return 0 if not r["rejected"] else 2
    except (ValueError,KeyError,TypeError,OSError,RecursionError) as e:
        print(json.dumps({"verified_lineage":False,"error":str(e)}),file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
