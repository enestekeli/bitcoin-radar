//! Bounded, lock-free local timing counters. Histograms are upper bounds.
use serde_json::{json,Value};
use std::{sync::atomic::{AtomicU64,Ordering},time::{Duration,Instant}};
pub(super) struct Histogram{bins:[AtomicU64;64],max:AtomicU64}
impl Histogram{
    pub(super) fn new()->Self{Self{bins:std::array::from_fn(|_|AtomicU64::new(0)),max:AtomicU64::new(0)}}
    pub(super) fn add(&self,d:Duration){
        let n=d.as_nanos().min(u64::MAX as u128) as u64;
        let b=if n<=1{0}else{(64-(n-1).leading_zeros()).min(63) as usize};
        self.bins[b].fetch_add(1,Ordering::Relaxed);self.max.fetch_max(n,Ordering::Relaxed);
    }
    pub(super) fn report(&self)->Value{
        let bins:Vec<_>=self.bins.iter().map(|n|n.load(Ordering::Relaxed)).collect();
        let n:u64=bins.iter().sum();
        let q=|p:u64|->Option<u64>{
            if n==0{return None;}let rank=((n as u128*p as u128+99)/100) as u64;
            let mut sum=0;for(i,v)in bins.iter().enumerate(){sum+=v;if sum>=rank{return Some(if i==63{u64::MAX}else{1u64<<i});}}None
        };
        json!({"samples":n,"p50_upper_ns":q(50),"p95_upper_ns":q(95),"p99_upper_ns":q(99),"max_ns":if n==0{None}else{Some(self.max.load(Ordering::Relaxed))}})
    }
}
pub(super) struct Telemetry{
    pub(super) attempted:AtomicU64,pub(super) enqueued:AtomicU64,pub(super) rejected:AtomicU64,
    pub(super) written:AtomicU64,pub(super) written_bytes:AtomicU64,pub(super) synced:AtomicU64,
    pub(super) writer_errors:AtomicU64,pub(super) peak_bytes:AtomicU64,
    pub(super) receipt_to_raw:Histogram,pub(super) queue_wait:Histogram,pub(super) buffer_write:Histogram,pub(super) sync:Histogram,
    handler:Histogram,enqueue:Histogram,
}
impl Telemetry{
    pub(super) fn new()->Self{Self{
        attempted:0.into(),enqueued:0.into(),rejected:0.into(),written:0.into(),written_bytes:0.into(),synced:0.into(),
        writer_errors:0.into(),peak_bytes:0.into(),receipt_to_raw:Histogram::new(),queue_wait:Histogram::new(),buffer_write:Histogram::new(),
        sync:Histogram::new(),handler:Histogram::new(),enqueue:Histogram::new(),
    }}
    pub(super) fn attempt(&self)->Attempt<'_>{Attempt{t:self,began:Instant::now(),success:false}}
    pub(super) fn handler(&self,origin:Instant,receipt_ns:u64)->Handler<'_>{Handler{hist:&self.handler,origin,receipt_ns}}
    pub(super) fn balanced(&self)->bool{
        let get=|x:&AtomicU64|x.load(Ordering::Acquire);
        get(&self.attempted)==get(&self.enqueued)&&get(&self.rejected)==0&&get(&self.enqueued)==get(&self.written)
        &&get(&self.written)==get(&self.synced)&&get(&self.writer_errors)==0
    }
    pub(super) fn report(&self,remaining:usize)->Value{
        let get=|x:&AtomicU64|x.load(Ordering::Acquire);
        json!({"record_attempts":get(&self.attempted),"enqueued_records":get(&self.enqueued),"rejected_records":get(&self.rejected),
            "written_records":get(&self.written),"synced_records":get(&self.synced),"writer_errors":get(&self.writer_errors),
            "peak_reserved_queue_bytes":get(&self.peak_bytes),"remaining_reserved_queue_bytes":remaining,
            "local_archive_accounting_balanced":self.balanced()&&remaining==0,
            "websocket_text_handler":self.handler.report(),"archive_record_call":self.enqueue.report(),
            "receipt_to_raw_buffered":self.receipt_to_raw.report(),"archive_queue_wait":self.queue_wait.report(),"archive_buffer_write":self.buffer_write.report(),"flush_and_sync":self.sync.report(),
            "scope":"handler includes validation and synchronous work, including failed/control messages; no network time, REST request or buffered depth replay latency; write is not durability until sync"})
    }
}
pub(super) struct Attempt<'a>{t:&'a Telemetry,began:Instant,pub(super) success:bool}
impl Drop for Attempt<'_>{fn drop(&mut self){
    if !self.success{self.t.rejected.fetch_add(1,Ordering::Relaxed);}
    self.t.enqueue.add(self.began.elapsed());
}}
pub(super) struct Handler<'a>{hist:&'a Histogram,origin:Instant,receipt_ns:u64}
impl Drop for Handler<'_>{fn drop(&mut self){
    self.hist.add(self.origin.elapsed().saturating_sub(Duration::from_nanos(self.receipt_ns)));
}}
#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn histogram_bounds(){
        let h=Histogram::new();assert!(h.report()["p99_upper_ns"].is_null());
        for n in [0,2,3,4,100]{h.add(Duration::from_nanos(n));}
        assert_eq!(h.report()["p50_upper_ns"],4);assert_eq!(h.report()["p99_upper_ns"],128);
        assert_eq!(h.report()["max_ns"],100);
    }
    #[test]fn failed_attempt_and_handler_counted(){
        let t=Telemetry::new();t.attempted.fetch_add(1,Ordering::Relaxed);
        {let _a=t.attempt();let _h=t.handler(Instant::now(),0);}
        let r=t.report(0);assert_eq!(r["rejected_records"],1);assert_eq!(r["websocket_text_handler"]["samples"],1);
        assert!(!t.balanced());
    }
}
