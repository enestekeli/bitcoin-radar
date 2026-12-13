"""Bounded periodic shadow summaries; never restore pending markouts or merge sessions."""
import json,os,re,threading,time,uuid
from pathlib import Path

VERSION="micro-shadow-checkpoint-v1"
NAME=re.compile(r"shadow-[0-9a-f]{32}\.json")
MAX_FILE=256*1024
MAX_FILES=256
MAX_BYTES=64*1024*1024

def read_checkpoint(path):
    path=Path(path)
    if not NAME.fullmatch(path.name) or path.is_symlink():raise ValueError("checkpoint name")
    with path.open("rb") as f:raw=f.read(MAX_FILE+1)
    if len(raw)>MAX_FILE:raise ValueError("checkpoint size")
    v=json.loads(raw)
    if (not isinstance(v,dict) or v.get("version")!=VERSION
        or v.get("session_id")!=path.stem.removeprefix("shadow-")
        or type(v.get("final")) is not bool
        or not isinstance(v.get("shadow"),dict)):
        raise ValueError("checkpoint format")
    return v

class ShadowCheckpoint:
    def __init__(self,root,shadow,archive_report,interval=60,wall=time.time):
        if interval<=0:raise ValueError("interval")
        self.root=Path(root);self.shadow=shadow;self.archive_report=archive_report
        self.interval=interval;self.wall=wall;self.id=uuid.uuid4().hex
        self.path=self.root/("shadow-"+self.id+".json")
        self.tmp=self.root/("shadow-"+self.id+".tmp")
        self.started_ms=int(wall()*1000);self.stop_event=threading.Event()
        self.lock=threading.Lock();self.thread=None;self.state="not_started";self.error=None
        self.saved_ms=None;self.writes=0

    def _save(self,final=False):
        try:
            self.root.mkdir(parents=True,exist_ok=True)
            # Bounded admission; no automatic deletion or overwrite of earlier sessions.
            files=[p for p in self.root.iterdir() if NAME.fullmatch(p.name) and p.is_file() and not p.is_symlink()]
            if not self.path.exists() and len(files)>=MAX_FILES:raise ValueError("checkpoint_file_limit")
            used=sum(p.stat().st_size for p in files)
            shadow=self.shadow.report();archive=self.archive_report()
            stamp=int(self.wall()*1000)
            v=dict(version=VERSION,session_id=self.id,started_ms=self.started_ms,saved_ms=stamp,
                   final=bool(final and shadow.get("state")=="stopped"),shadow=shadow,
                   archive=dict(state=archive.get("state"),error=archive.get("error"),file=archive.get("file"),
                                committed=archive.get("committed"),previous_committed=archive.get("previous_committed")),
                   scope="Process-session summary, not replay-validated results; archive status sampled at checkpoint.")
            raw=(json.dumps(v,allow_nan=False,separators=(",",":"))+"\n").encode("utf-8")
            if len(raw)>MAX_FILE or used+len(raw)>MAX_BYTES:raise ValueError("checkpoint_byte_limit")
            with self.tmp.open("wb") as f:
                f.write(raw);f.flush();os.fsync(f.fileno())
            os.replace(self.tmp,self.path)
            with self.lock:
                self.saved_ms=stamp;self.writes+=1;self.error=None
                self.state="closed" if final else "saving"
            return True
        except Exception as e:
            with self.lock:self.error=type(e).__name__;self.state="failed"
            try:self.tmp.unlink(missing_ok=True)
            except OSError:pass
            return False

    def _run(self):
        self._save()
        while not self.stop_event.wait(self.interval):self._save()
        self._save(final=True)

    def start(self):
        if self.thread is not None:raise RuntimeError("single use")
        self.thread=threading.Thread(target=self._run,name="micro-shadow-checkpoint",daemon=True)
        try:self.thread.start()
        except Exception as e:
            with self.lock:self.state="failed";self.error=type(e).__name__

    def close(self,timeout=10):
        self.stop_event.set()
        if self.thread and self.thread.ident is not None:self.thread.join(timeout)
        if self.thread and self.thread.is_alive():
            with self.lock:self.state="failed";self.error="close_timeout"

    def report(self):
        with self.lock:return dict(state=self.state,error=self.error,file=self.path.name,
                                   saved_ms=self.saved_ms,writes=self.writes,interval_seconds=self.interval)

def history(root):
    root=Path(root)
    if not root.is_dir():return {"sessions":[]}
    files=sorted((p for p in root.iterdir() if NAME.fullmatch(p.name) and p.is_file() and not p.is_symlink()),
                 key=lambda p:p.stat().st_mtime,reverse=True)
    rows=[];skipped=0
    for p in files[:50]:
        try:
            v=read_checkpoint(p);s=v["shadow"]
            groups=(s.get("study") or {}).get("groups",[])
            # Expose only primary scenario; never aggregate sessions or call counts independent.
            rows.append(dict(file=p.name,started_ms=v["started_ms"],saved_ms=v["saved_ms"],final=v["final"],
                             shadow_state=s.get("state"),archive_state=v.get("archive",{}).get("state"),
                             groups=[g for g in groups if g.get("scenario")=="moderate" and g.get("horizon_seconds")==5][:6]))
        except (OSError,ValueError,TypeError,KeyError,AttributeError):skipped+=1
    return dict(sessions=rows,skipped=skipped,truncated=len(files)>50,
                scope="Recent process-session checkpoints, not pooled or independently validated.")
