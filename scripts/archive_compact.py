"""Lossless closed-segment compaction; only worker calls reclaim between Rust children."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
import zipfile

CHUNK = 1024**2
MAX_FILE = 2*1024**3
MODES = ("binance","binance-futures","bybit","bybit-futures","okx","okx-futures")
NAMES = tuple(n for m in MODES for n in (m+".jsonl",m+".jsonl.normalized.jsonl"))
ARCHIVE = "observations.zip"
MANIFEST = "compaction.json"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def regular(p):
    return p.is_file() and not p.is_symlink() and not getattr(p,"is_junction",lambda:False)()


def measure(f, target=None, limit=MAX_FILE):
    h = hashlib.sha256()
    size = 0
    while data := f.read(CHUNK):
        size += len(data)
        require(size <= limit,"file bound exceeded")
        h.update(data)
        if target is not None:
            target.write(data)
    return dict(bytes=size,sha256=h.hexdigest())


def file_measure(p, limit=MAX_FILE):
    require(regular(p),"missing or linked file: "+p.name)
    with p.open("rb") as f:
        return measure(f,limit=limit)


def archive_measure(path):
    require(regular(path),"missing or linked archive")
    with zipfile.ZipFile(path) as z:
        infos = z.infolist()
        require(len(infos)==len(NAMES) and {i.filename for i in infos}==set(NAMES),
                "archive inventory mismatch")
        result={}
        for i in infos:
            require(0 <= i.file_size <= MAX_FILE and not i.is_dir(),"invalid archive member")
            with z.open(i) as f:
                result[i.filename]=measure(f)
            require(result[i.filename]["bytes"]==i.file_size,"archive size mismatch")
        return result


def publish_json(path, value):
    with tempfile.NamedTemporaryFile(dir=path.parent,prefix=".compact-",suffix=".tmp",
                                     delete=False,mode="w",encoding="utf-8") as f:
        tmp=Path(f.name)
        try:
            json.dump(value,f,indent=2,allow_nan=False)
            f.write("\n")
            f.flush()
            os.fsync(f.fileno())
        except BaseException:
            f.close()
            tmp.unlink(missing_ok=True)
            raise
    try:
        require(not path.exists(),"manifest exists")
        os.replace(tmp,path)
    finally:
        tmp.unlink(missing_ok=True)


def read_compaction(segment):
    p=segment/MANIFEST
    require(regular(p) and p.stat().st_size<=128*1024,"invalid compaction manifest")
    m=json.loads(p.read_text(encoding="utf-8"))
    require(m["version"]==1 and m["archive"]==ARCHIVE and set(m["files"])==set(NAMES),
            "invalid compaction inventory")
    require(file_measure(segment/ARCHIVE,limit=MAX_FILE*len(NAMES))==m["archive_digest"],
            "compressed archive digest mismatch")
    require(archive_measure(segment/ARCHIVE)==m["files"],"decompressed digest mismatch")
    return m


def compact_closed(segment):
    """Trusted stopped segment; exclusive collector worker is responsible for ownership."""
    segment=Path(segment)
    require(segment.is_dir() and not segment.is_symlink()
            and not getattr(segment,"is_junction",lambda:False)()
            and re.fullmatch(r"segment-[0-9]{6}",segment.name) is not None,
            "invalid segment")
    require(regular(segment/"report.json") and regular(segment/"run.json"),
            "closed supervisor report required")
    archive=segment/ARCHIVE
    manifest=segment/MANIFEST
    if manifest.exists():
        m=read_compaction(segment)
    else:
        # Crash after ZIP publication but before manifest: all originals must
        # still exist. Reverify the existing ZIP, never blindly trust it.
        originals={n:file_measure(segment/n) for n in NAMES}
        if not archive.exists():
            with tempfile.NamedTemporaryFile(dir=segment,prefix=".compact-",suffix=".tmp",
                                             delete=False) as temp:
                tmp=Path(temp.name)
            try:
                with zipfile.ZipFile(tmp,"w",compression=zipfile.ZIP_DEFLATED,compresslevel=3,
                                     allowZip64=True) as z:
                    for n in NAMES:
                        with (segment/n).open("rb") as src,z.open(n,"w",force_zip64=True) as dst:
                            require(measure(src,dst)==originals[n],"source changed during compression")
                with tmp.open("r+b") as f:
                    os.fsync(f.fileno())
                require(archive_measure(tmp)==originals,"round-trip verification failed")
                require(tmp.stat().st_size<sum(v["bytes"] for v in originals.values()),
                        "compression does not save space")
                require(not archive.exists(),"archive appeared during compression")
                os.replace(tmp,archive)
            finally:
                tmp.unlink(missing_ok=True)
        require(archive_measure(archive)==originals,"existing archive differs from originals")
        m=dict(version=1,archive=ARCHIVE,codec="zip-deflate-3",files=originals,
               archive_digest=file_measure(archive,limit=MAX_FILE*len(NAMES)))
        publish_json(manifest,m)
    # Manifest and full decompressed verification are prerequisites to any
    # removal. Recheck each remaining original before unlinking. A crash
    # midway leaves a recoverable mix of originals and verified archive.
    reclaimed=0
    for n in NAMES:
        p=segment/n
        if p.exists():
            require(file_measure(p)==m["files"][n],"original changed; refuse reclaim")
            reclaimed+=p.stat().st_size
            p.unlink()
    return dict(segment=segment.name,original_bytes=sum(v["bytes"] for v in m["files"].values()),
                archive_bytes=m["archive_digest"]["bytes"],reclaimed_bytes=reclaimed)


def compact_backlog(rotation, limit=2):
    """Called only between child runs by the lease-owning Windows worker."""
    if not rotation.exists():
        return dict(compacted=[],errors=[])
    dirs=sorted(p for p in rotation.iterdir() if re.fullmatch(r"segment-[0-9]{6}",p.name))
    done=[]
    errors=[]
    attempted=0
    # Exclude newest conservatively, even if completed. Never compact
    # interrupted/no-report prefixes or incomplete sets of source files.
    for p in dirs[:-1]:
        if attempted>=limit:
            break
        if not regular(p/"report.json") or not regular(p/"run.json"):
            continue
        if (p/MANIFEST).exists() and not any((p/n).exists() for n in NAMES):
            continue
        if not (p/MANIFEST).exists() and not all(regular(p/n) for n in NAMES):
            continue
        attempted+=1
        try:
            done.append(compact_closed(p))
        except (OSError,ValueError,KeyError,TypeError,zipfile.BadZipFile,RuntimeError) as exc:
            errors.append(dict(segment=p.name,error=str(exc)[:512]))
    return dict(compacted=done,errors=errors)


def restore(segment, output):
    segment=Path(segment).resolve(strict=True)
    output=Path(output).resolve()
    require(not output.exists() and output!=segment and segment not in output.parents,
            "use a new external restore directory")
    m=read_compaction(segment)
    output.mkdir()
    with zipfile.ZipFile(segment/ARCHIVE) as z:
        for n in NAMES:
            with z.open(n) as src,(output/n).open("xb") as dst:
                require(measure(src,dst)==m["files"][n],"restore digest mismatch")
                dst.flush()
                os.fsync(dst.fileno())
    # Preserve supervisor and sidecar bytes, excluding maintenance artifacts.
    for p in segment.iterdir():
        if p.name in (*NAMES,ARCHIVE,MANIFEST) or p.name.startswith(".compact-"):
            continue
        require(regular(p),"unsupported segment entry")
        with p.open("rb") as src,(output/p.name).open("xb") as dst:
            shutil.copyfileobj(src,dst,CHUNK)
            dst.flush()
            os.fsync(dst.fileno())
    require(read_compaction(segment)==m,"archive changed during restore")
    return m


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument("segment",type=Path)
    p.add_argument("new_output",type=Path)
    a=p.parse_args()
    try:
        m=restore(a.segment,a.new_output)
        print(json.dumps({"restored_files":len(m["files"]),"output":str(a.new_output)}))
        return 0
    except (OSError,ValueError,KeyError,TypeError,zipfile.BadZipFile,RuntimeError) as exc:
        print(json.dumps({"error":str(exc)}),file=sys.stderr)
        return 1


if __name__=="__main__":
    sys.exit(main())
