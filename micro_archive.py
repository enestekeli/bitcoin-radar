"""Opt-in bounded asynchronous capture of the local spot stream."""
import json,queue,shutil,sqlite3,threading,time,uuid
from contextlib import closing
from pathlib import Path

FORMAT="btc-spot-capture-v1"
KINDS=("session_begin","session_end","snapshot","event")
MAX_PAYLOAD=512*1024

class ArchiveRecorder:
    def __init__(self,root,max_bytes=512*1024**2,queue_bytes=16*1024**2,
                 queue_items=4096,reserve_bytes=1024**3):
        if min(max_bytes,queue_bytes,queue_items)<1 or reserve_bytes<0:
            raise ValueError("archive bounds")
        self.root=Path(root);self.max_bytes=max_bytes;self.queue_bytes=queue_bytes
        self.reserve_bytes=reserve_bytes;self.q=queue.Queue(maxsize=queue_items)
        self.lock=threading.Lock();self.done=threading.Event()
        self.path=None;self.thread=None;self.state="not_started";self.error=None
        self.accepted=0;self.committed=0;self.pending_bytes=0;self.last_mono=None
        self.origin=time.monotonic_ns()

    def _fail(self,reason):
        with self.lock:
            self.error=self.error or reason;self.state="failed";self.done.set()

    def _connect(self):
        db=sqlite3.connect(self.path,timeout=5)
        try:
            db.execute("PRAGMA journal_mode=DELETE")
            db.execute("PRAGMA synchronous=FULL")
            page=db.execute("PRAGMA page_size").fetchone()[0]
            db.execute("PRAGMA max_page_count="+str(max(1,self.max_bytes//page)))
            return db
        except BaseException:
            db.close();raise

    def start(self):
        if self.state!="not_started":raise RuntimeError("recorder is single use")
        try:
            self.root.mkdir(parents=True,exist_ok=True)
            if shutil.disk_usage(self.root).free<self.reserve_bytes:raise OSError("disk reserve")
            self.path=self.root/("capture-"+time.strftime("%Y%m%d-%H%M%S",time.gmtime())+"-"+uuid.uuid4().hex[:12]+".sqlite3")
            with closing(self._connect()) as db,db:
                db.execute("CREATE TABLE meta (key TEXT PRIMARY KEY,value TEXT NOT NULL)")
                db.executemany("INSERT INTO meta VALUES (?,?)",[("format",FORMAT),("state","recording")])
                db.execute("CREATE TABLE events (seq INTEGER PRIMARY KEY,wall_ms INTEGER NOT NULL,mono_ns INTEGER NOT NULL,kind TEXT NOT NULL,payload TEXT NOT NULL)")
            with self.lock:self.state="recording"
            self.thread=threading.Thread(target=self._run,name="micro-archive",daemon=True)
            self.thread.start()
        except (OSError,sqlite3.Error,RuntimeError) as e:self._fail(type(e).__name__)

    def submit(self,kind,payload,wall_ms=None,mono_ns=None):
        # No disk waits on producer. Failed enqueue ends capture, not the live stream.
        with self.lock:
            if self.state!="recording":return False
        try:
            wall_ms=time.time_ns()//1_000_000 if wall_ms is None else wall_ms
            mono_ns=time.monotonic_ns() if mono_ns is None else mono_ns
            if kind not in KINDS or type(wall_ms) is not int or type(mono_ns) is not int:
                raise ValueError("event metadata")
            raw=json.dumps(payload,separators=(",",":"),ensure_ascii=True,allow_nan=False)
            size=len(raw)+128
            if size>MAX_PAYLOAD:raise ValueError("payload limit")
            with self.lock:
                if self.state!="recording":return False
                if self.last_mono is not None and mono_ns<self.last_mono:
                    self.error="monotonic_order";self.state="failed";self.done.set();return False
                if self.pending_bytes+size>self.queue_bytes or self.q.full():
                    self.error="queue_overflow";self.state="failed";self.done.set();return False
                seq=self.accepted+1
                self.q.put_nowait((size,(seq,wall_ms,mono_ns-self.origin,kind,raw)))
                self.accepted=seq;self.pending_bytes+=size;self.last_mono=mono_ns
                return True
        except (ValueError,TypeError,OverflowError) as e:
            self._fail(type(e).__name__);return False

    def _run(self):
        try:
            with closing(self._connect()) as db:
                while not self.done.is_set() or not self.q.empty():
                    try:batch=[self.q.get(timeout=.2)]
                    except queue.Empty:continue
                    deadline=time.monotonic()+.05
                    while len(batch)<256:
                        remaining=deadline-time.monotonic()
                        if remaining<=0:break
                        try:batch.append(self.q.get(timeout=remaining))
                        except queue.Empty:break
                    if shutil.disk_usage(self.root).free<self.reserve_bytes:
                        raise OSError("disk reserve")
                    with db:
                        db.executemany("INSERT INTO events VALUES (?,?,?,?,?)",[r for _,r in batch])
                    with self.lock:
                        self.committed+=len(batch);self.pending_bytes-=sum(n for n,_ in batch)
                with self.lock:
                    state="failed" if self.error else "closed"
                with db:db.execute("UPDATE meta SET value=? WHERE key='state'",(state,))
                with self.lock:
                    if not self.error:self.state=state
        except (OSError,sqlite3.Error) as e:
            self._fail(type(e).__name__)
            try:
                with closing(self._connect()) as db,db:
                    db.execute("UPDATE meta SET value='failed' WHERE key='state'")
            except (OSError,sqlite3.Error):pass

    def close(self,timeout=15):
        with self.lock:
            if self.state=="recording":self.state="draining"
            self.done.set()
        if self.thread and self.thread.ident is not None:self.thread.join(timeout)
        if self.thread and self.thread.is_alive():self._fail("close_timeout")

    def report(self):
        with self.lock:
            result=dict(state=self.state,error=self.error,file=self.path.name if self.path else None,
                        accepted=self.accepted,committed=self.committed,pending_bytes=self.pending_bytes,
                        max_file_bytes=self.max_bytes)
        try:result["file_bytes"]=self.path.stat().st_size if self.path else 0
        except OSError:result["file_bytes"]=None
        return result
