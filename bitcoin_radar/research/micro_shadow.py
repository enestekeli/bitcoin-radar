"""Opt-in bounded process-lifetime micro markouts, no orders or position ledger."""
import threading,time
from bitcoin_radar.research.micro_markout import MarkoutStudy
VERSION="micro-shadow-v1"

class MicroShadow:
    def __init__(self,clock=time.monotonic_ns):
        self.clock=clock;self.lock=threading.Lock()
        # No control block history in live mode; offline replay provides comparisons.
        self.study=MarkoutStudy(controls=False,regimes=False)
        self.started=clock();self.last_event=None;self.last_trade_ns=None;self.last_sample_second=None
        self.last_wall=None;self.error=None;self.stopped=False

    def _fail(self,exc):
        self.error=type(exc).__name__
        try:self.study.reset("shadow_failure")
        except Exception:pass

    def reset(self,reason):
        with self.lock:
            if self.error or self.stopped:return
            try:
                self.study.reset(reason);self.last_sample_second=None;self.last_wall=None
                self.last_event=None;self.last_trade_ns=None
            except Exception as e:self._fail(e)

    def depth(self,ns,book):
        with self.lock:
            if self.error or self.stopped:return
            try:self.study.depth(ns,book);self.last_event=ns
            except Exception as e:self._fail(e)

    def trade(self,ns,wall_ms,tape,refill):
        with self.lock:
            if self.error or self.stopped:return
            try:
                if self.last_wall is not None and wall_ms<self.last_wall:
                    self.study.reset("wall_backstep")
                    self.last_sample_second=None
                    # Do not evaluate possibly inconsistent wall-time windows at this event.
                    self.last_wall=wall_ms;self.last_event=ns;self.last_trade_ns=None
                    return
                self.last_wall=wall_ms;self.last_event=ns;self.last_trade_ns=ns
                second=wall_ms//1000
                if self.last_sample_second is not None and second<=self.last_sample_second:return
                self.last_sample_second=second
                self.study.sample(ns,tape.patterns(now_ms=wall_ms,received_mono=ns/1e9),refill.report(now=ns/1e9))
            except Exception as e:self._fail(e)

    def close(self):
        with self.lock:
            if self.stopped:return
            try:self.study.reset("shutdown")
            except Exception as e:self._fail(e)
            self.stopped=True;self.last_event=None;self.last_trade_ns=None

    def report(self):
        with self.lock:
            now=self.clock()
            age=(now-self.last_event)/1e6 if self.last_event is not None else None
            depth_age=(now-self.study.last_ns)/1e6 if self.study.last_ns is not None else None
            trade_age=(now-self.last_trade_ns)/1e6 if self.last_trade_ns is not None else None
            fresh=(depth_age is not None and 0<=depth_age<=1000 and trade_age is not None and 0<=trade_age<=2000)
            state="failed" if self.error else "stopped" if self.stopped else "observing" if fresh else "waiting"
            # Only cumulative counts are shown when stale, never a current signal.
            result=self.study.report() if not self.error else None
            return dict(version=VERSION,state=state,error=self.error,uptime_seconds=max(0,(now-self.started)/1e9),
                receive_age_ms=age if age is not None and age>=0 else None,
                depth_age_ms=depth_age if depth_age is not None and depth_age>=0 else None,
                trade_age_ms=trade_age if trade_age is not None and trade_age>=0 else None,study=result,
                scope="Process-lifetime experimental markouts only, no orders or position ledger. No controls, persistence or validated returns. Restart resets summary; use closed capture replay for research.")
