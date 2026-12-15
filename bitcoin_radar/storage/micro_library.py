"""Bounded, read-only browser access to closed local capture files."""
import math,sqlite3
from pathlib import Path
from contextlib import closing
from bitcoin_radar.storage.micro_archive import CAPTURE_NAME,FORMATS,KINDS,decode_payload

def capture_path(root,name):
    if not CAPTURE_NAME.fullmatch(name):raise ValueError("invalid capture name")
    path=Path(root)/name
    if path.is_symlink() or not path.is_file():raise FileNotFoundError(name)
    return path.resolve()

def open_capture(path):
    db=sqlite3.connect(path.as_uri()+"?mode=ro",uri=True,timeout=2)
    try:
        db.execute("PRAGMA query_only=ON")
        meta=dict(db.execute("SELECT key,value FROM meta"))
        if meta.get("format") not in FORMATS or meta.get("state") not in ("closed","failed"):
            raise ValueError("capture not closed")
        return db,meta
    except BaseException:
        db.close();raise

def catalog(root):
    root=Path(root)
    if not root.is_dir():return {"files":[]}
    files=[]
    candidates=sorted((p for p in root.iterdir() if CAPTURE_NAME.fullmatch(p.name) and p.is_file() and not p.is_symlink()),key=lambda p:p.name,reverse=True)
    for p in candidates[:100]:
        try:
            db,meta=open_capture(p.resolve())
            with closing(db):
                first=db.execute("SELECT wall_ms,mono_ns FROM events ORDER BY seq LIMIT 1").fetchone()
                last=db.execute("SELECT seq,wall_ms,mono_ns FROM events ORDER BY seq DESC LIMIT 1").fetchone()
                files.append(dict(file=p.name,state=meta["state"],bytes=p.stat().st_size,records=last[0] if last else 0,
                    start_ms=first[0] if first else None,end_ms=last[1] if last else None,
                    duration_ms=(last[2]-first[1])/1e6 if last and first else 0))
        except (ValueError,OSError,sqlite3.Error):continue
    return {"files":files,"truncated":len(candidates)>100}

def event_page(root,name,after=0):
    if type(after) is not int or not 0<=after<=2**53-1:raise ValueError("invalid cursor")
    db,meta=open_capture(capture_path(root,name))
    with closing(db):
        first=db.execute("SELECT mono_ns FROM events ORDER BY seq LIMIT 1").fetchone()
        prev=db.execute("SELECT mono_ns FROM events WHERE seq=?",(after,)).fetchone() if after else None
        if after and prev is None:raise ValueError("unknown cursor")
        last_ns=prev[0] if prev else None
        rows=[]
        for seq,wall,ns,kind,raw in db.execute("SELECT seq,wall_ms,mono_ns,kind,payload FROM events WHERE seq>? ORDER BY seq LIMIT 201",(after,)):
            if len(rows)==200:return dict(state=meta["state"],rows=rows,next_cursor=rows[-1]["seq"],done=False)
            if seq!=after+len(rows)+1 or kind not in KINDS or (last_ns is not None and ns<last_ns):
                raise ValueError("invalid capture sequence")
            payload=decode_payload(raw);last_ns=ns
            row=dict(seq=seq,wall_ms=wall,elapsed_ms=(ns-first[0])/1e6,kind=kind)
            if kind=="event":
                row["event"]=payload.get("e")
                if row["event"]=="aggTrade":
                    try:
                        p,q=float(payload["p"]),float(payload["q"])
                        if not all(math.isfinite(x) and x>0 for x in (p,q,p*q)) or type(payload["T"]) is not int or type(payload["m"]) is not bool:
                            raise ValueError()
                        row.update(price=p,qty=q,trade_ms=payload["T"],side="sell" if payload["m"] else "buy")
                    except (KeyError,TypeError,ValueError,OverflowError):row["invalid_trade"]=True
                elif row["event"]=="depthUpdate":
                    row["bid_changes"]=len(payload.get("b",[]));row["ask_changes"]=len(payload.get("a",[]))
            elif kind=="session_end":row["reason"]=str(payload.get("reason",""))[:100]
            rows.append(row)
        return dict(state=meta["state"],rows=rows,next_cursor=rows[-1]["seq"] if rows else after,done=True)
