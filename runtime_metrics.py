"""Bounded local runtime measurements; no secrets, raw request paths or payloads."""
import math,os,sys,time,threading
from collections import deque
from functools import wraps
from urllib.parse import urlsplit

def memory_bytes():
    try:
        if sys.platform=='win32':
            import ctypes as c
            from ctypes import wintypes as w
            class Counters(c.Structure):
                _fields_=[('cb',w.DWORD),('PageFaultCount',w.DWORD)]+[(k,c.c_size_t) for k in ('PeakWorkingSetSize','WorkingSetSize','QuotaPeakPagedPoolUsage','QuotaPagedPoolUsage','QuotaPeakNonPagedPoolUsage','QuotaNonPagedPoolUsage','PagefileUsage','PeakPagefileUsage')]
            k=c.WinDLL('kernel32',use_last_error=True);p=c.WinDLL('psapi',use_last_error=True)
            k.GetCurrentProcess.restype=w.HANDLE
            p.GetProcessMemoryInfo.argtypes=[w.HANDLE,c.POINTER(Counters),w.DWORD]
            p.GetProcessMemoryInfo.restype=w.BOOL
            r=Counters();r.cb=c.sizeof(r)
            if p.GetProcessMemoryInfo(k.GetCurrentProcess(),c.byref(r),r.cb):return int(r.WorkingSetSize),int(r.PeakWorkingSetSize)
        elif sys.platform.startswith('linux'):
            with open('/proc/self/statm',encoding='ascii') as f:rss=int(f.read().split()[1])*os.sysconf('SC_PAGE_SIZE')
            import resource
            return rss,int(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)*1024
    except (OSError,ValueError,AttributeError,ImportError,IndexError):pass
    return None,None

def percentile(values,q):
    if not values:return None
    x=sorted(values);return x[max(0,math.ceil(q*len(x))-1)]

ROUTES=frozenset(('/', '/api/market','/api/live','/api/news','/api/memes','/api/meme-status','/api/meme-history','/api/watchlist','/api/alerts','/api/backtest','/api/backtest-compare','/api/strategy-compare','/api/stop-compare','/api/paper','/api/auto-paper','/api/evaluation','/api/analysis-history','/api/analysis-detail','/api/explain','/api/depth-history','/api/launch-research','/api/chain-transfers','/api/cache-stats','/api/macro-context','/api/macro-surprise','/api/etf','/api/news-reaction','/api/runtime','/api/opportunities','/api/research-status','/api/microstructure','/api/micro-archive','/api/micro-library','/api/micro-replay','/api/micro-shadow','/api/micro-shadow-history'))
class RuntimeMetrics:
    def __init__(self,clock=time.monotonic,cpu=time.process_time,memory=memory_bytes):
        self.clock=clock;self.cpu=cpu;self.memory=memory;self.started=clock();self.cpu_start=cpu()
        self.lock=threading.Lock();self.rows={}
    def record(self,method,path,status,seconds):
        if not math.isfinite(seconds) or seconds<0:return
        route=path if path in ROUTES else 'other'
        key=('POST' if method=='POST' else 'GET')+' '+route
        with self.lock:
            r=self.rows.setdefault(key,dict(count=0,client_errors=0,server_errors=0,aborted=0,latencies=deque(maxlen=256)))
            r['count']+=1;r['client_errors']+=int(400<=status<500);r['server_errors']+=int(status>=500);r['aborted']+=int(status==0)
            r['latencies'].append(round(seconds*1000,3))
    def report(self):
        elapsed=max(0,self.clock()-self.started);cpu=max(0,self.cpu()-self.cpu_start);rss,peak=self.memory()
        with self.lock:
            rows=[dict(route=k,count=r['count'],client_errors=r['client_errors'],server_errors=r['server_errors'],aborted=r['aborted'],sample_count=len(r['latencies']),p50_ms=percentile(r['latencies'],.5),p95_ms=percentile(r['latencies'],.95)) for k,r in sorted(self.rows.items())]
        return dict(uptime_seconds=round(elapsed,2),cpu_seconds=round(cpu,3),mean_cpu_pct_one_core=round(cpu/elapsed*100,2) if elapsed else None,
                    rss_bytes=rss,peak_rss_bytes=peak,threads=threading.active_count(),routes=rows,
                    scope='CPU is lifetime average relative to one core; can exceed 100%. RSS is process working set on Windows/Linux, not GPU memory. Latency quantiles use last 256 completed/failed requests per known route.')
METRICS=RuntimeMetrics()
def measured(fn):
    @wraps(fn)
    def wrap(self,*args,**kwargs):
        start=time.monotonic();self._metric_status=0;finished=False
        try:
            result=fn(self,*args,**kwargs);finished=True;return result
        finally:
            METRICS.record(self.command,urlsplit(self.path).path,self._metric_status if finished else 0,time.monotonic()-start)
    return wrap
