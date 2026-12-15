"""Small bounded single-flight cache for derived public observations."""
from collections import OrderedDict
from copy import deepcopy
from concurrent.futures import Future
from threading import Lock
from time import monotonic
from urllib.error import HTTPError

class CachedFailure(RuntimeError):pass
class DataCache:
    def __init__(self,capacity=32,clock=monotonic):
        if capacity<1:raise ValueError('invalid capacity')
        self.capacity=capacity;self.clock=clock;self.lock=Lock()
        self.entries=OrderedDict();self.pending={}
        self.counters=dict(hits=0,misses=0,joined=0,failures=0,blocked=0,evicted=0)
    def _store(self,key,entry):
        self.entries[key]=entry;self.entries.move_to_end(key)
        while len(self.entries)>self.capacity:
            self.entries.popitem(last=False);self.counters['evicted']+=1
    def get(self,key,ttl,fetch):
        if ttl<=0:raise ValueError('invalid TTL')
        with self.lock:
            now=self.clock();entry=self.entries.get(key)
            if entry and now<entry[0]:
                self.entries.move_to_end(key)
                if entry[1]:
                    self.counters['blocked']+=1;raise CachedFailure(entry[2])
                self.counters['hits']+=1
                return deepcopy(entry[2])
            self.entries.pop(key,None)
            future=self.pending.get(key)
            leader=future is None
            if leader:
                if len(self.pending)>=self.capacity:raise RuntimeError('cache request budget exhausted')
                future=Future();self.pending[key]=future;self.counters['misses']+=1
            else:self.counters['joined']+=1
        if not leader:return deepcopy(future.result(timeout=30))
        try:
            value=deepcopy(fetch())
            with self.lock:
                self._store(key,(self.clock()+ttl,False,value))
                self.pending.pop(key,None)
                future.set_result(value)
            return deepcopy(value)
        except BaseException as e:
            with self.lock:
                self.counters['failures']+=1
                if isinstance(e,Exception):
                    status=e.code if isinstance(e,HTTPError) else None
                    delay=120 if status in (403,451) else 15
                    label=type(e).__name__+(' HTTP '+str(status) if status else '')
                    self._store(key,(self.clock()+delay,True,label))
                self.pending.pop(key,None)
                future.set_exception(e)
            raise
    def stats(self):
        with self.lock:return dict(self.counters,entries=len(self.entries),in_flight=len(self.pending),capacity=self.capacity)
