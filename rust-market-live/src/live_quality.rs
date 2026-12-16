//! Bounded side worker: raw writer never waits for normalization or quality.
use super::{Result,normalize::{self,Source},data_quality::Quality,telemetry::Histogram,provenance::Lineage};
use serde_json::{json,Value};
use std::{fs::{File,OpenOptions},io::{BufWriter,Write},path::Path,sync::{Arc,mpsc,atomic::{AtomicBool,AtomicU64,AtomicUsize,Ordering}},thread,time::Instant};
const QUEUE_BYTES:usize=16*1024*1024;
// Absorb short record-count bursts while retaining the independent byte bound.
const QUEUE_RECORDS:usize=4096;
const OUTPUT_LIMIT:u64=2*1024*1024*1024;
const LINE_LIMIT:usize=32*1024*1024;

struct Item{line:String,offered:Instant}
pub(super) struct Stats{
    offered:AtomicU64,queued:AtomicU64,skipped:AtomicU64,processed:AtomicU64,
    pending:AtomicUsize,peak:AtomicUsize,disabled:AtomicBool,wait:Histogram,work:Histogram,e2e:Histogram,
    first_failed_offer:AtomicU64,queue_failure:AtomicU64,
    last_book:AtomicU64,last_trade:AtomicU64,last_mark:AtomicU64,last_chain:AtomicU64,last_catalog:AtomicU64,
    rejects:AtomicU64,diagnostics:AtomicU64,source_errors:AtomicU64,interruptions:AtomicU64,
}
impl Stats{
    fn new()->Self{Self{offered:0.into(),queued:0.into(),skipped:0.into(),processed:0.into(),
        pending:0.into(),peak:0.into(),disabled:false.into(),wait:Histogram::new(),work:Histogram::new(),e2e:Histogram::new(),
        first_failed_offer:0.into(),queue_failure:0.into(),
        last_book:0.into(),last_trade:0.into(),last_mark:0.into(),last_chain:0.into(),last_catalog:0.into(),
        rejects:0.into(),diagnostics:0.into(),source_errors:0.into(),interruptions:0.into()}}
    pub(super) fn report(&self)->Value{
        let get=|a:&AtomicU64|a.load(Ordering::Acquire);
        json!({"offered":get(&self.offered),"queued":get(&self.queued),"skipped":get(&self.skipped),
            "processed":get(&self.processed),"remaining_bytes":self.pending.load(Ordering::Acquire),
            "peak_reserved_bytes":self.peak.load(Ordering::Acquire),"queue_disabled":self.disabled.load(Ordering::Acquire),
            "queue_record_limit":QUEUE_RECORDS,"queue_byte_limit":QUEUE_BYTES,
            "first_failed_offer":get(&self.first_failed_offer).checked_sub(1).map(|v|v+1),
            "queue_failure":match get(&self.queue_failure){1=>Some("byte_limit"),2=>Some("record_limit"),3=>Some("receiver_disconnected"),_=>None},
            "queue_wait":self.wait.report(),"processing_and_buffer_write":self.work.report(),"receipt_to_normalized_buffered":self.e2e.report()})
    }
    pub(super) fn health(&self,now:u64)->Value{
        let get=|a:&AtomicU64|a.load(Ordering::Acquire);
        let age=|a:&AtomicU64|get(a).checked_sub(1).map(|v|now.saturating_sub(v)/1_000_000);
        json!({"book_age_ms":age(&self.last_book),"trade_age_ms":age(&self.last_trade),"mark_age_ms":age(&self.last_mark),
            "option_chain_age_ms":age(&self.last_chain),"option_catalog_age_ms":age(&self.last_catalog),
            "normalization_rejections":get(&self.rejects),"diagnostic_errors":get(&self.diagnostics),
            "source_errors":get(&self.source_errors),"interruptions":get(&self.interruptions),
            "skipped":get(&self.skipped),"disabled":self.disabled.load(Ordering::Acquire),
            "pending_bytes":self.pending.load(Ordering::Acquire),"processed":get(&self.processed)})
    }
    pub(super) fn failure(&self,error:&str)->Value{json!({"ok":false,"complete":false,"error":error,"accounting":self.report()})}
}
pub(super) struct Sink{tx:mpsc::SyncSender<Item>,stats:Arc<Stats>}
impl Sink{
    pub(super) fn offer(&self,line:String){
        // The raw archive writer is the sole producer. This ordinal is one-based
        // and describes offers, not exchange sequence numbers.
        let s=&self.stats;let ordinal=s.offered.fetch_add(1,Ordering::Relaxed)+1;
        if s.disabled.load(Ordering::Acquire){s.skipped.fetch_add(1,Ordering::Relaxed);return;}
        let n=line.len();
        let reason=if let Some(prev)=super::reserve_bytes(&s.pending,n,QUEUE_BYTES){
            s.peak.fetch_max(prev+n,Ordering::Relaxed);
            let reason=match self.tx.try_send(Item{line,offered:Instant::now()}){
                Ok(())=>{s.queued.fetch_add(1,Ordering::Release);return;},
                Err(mpsc::TrySendError::Full(_))=>2,
                Err(mpsc::TrySendError::Disconnected(_))=>3,
            };
            s.pending.fetch_sub(n,Ordering::AcqRel);reason
        }else{1};
        // Never resume after a gap: subsequent output would look contiguous.
        s.first_failed_offer.store(ordinal,Ordering::Release);
        s.queue_failure.store(reason,Ordering::Release);
        s.disabled.store(true,Ordering::Release);s.skipped.fetch_add(1,Ordering::Relaxed);
    }
}
fn u(v:&Value,k:&str)->Result<u64>{v.get(k).and_then(Value::as_u64).ok_or_else(||format!("missing live integer {k}").into())}
fn s<'a>(v:&'a Value,k:&str)->Result<&'a str>{v.get(k).and_then(Value::as_str).ok_or_else(||format!("missing live string {k}").into())}
struct Worker{
    out:BufWriter<File>,quality:Quality,source:Option<Source>,meta:Value,
    seq:u64,sid:u64,active:bool,ended:bool,mono:u64,mapped:u64,rejected:u64,diagnostic_errors:u64,
    bytes:u64,last_quality_error:Option<String>,lineage:Lineage,
}
impl Worker{
    fn new(file:File)->Self{Self{out:BufWriter::new(file),quality:Quality::new(),source:None,meta:Value::Null,seq:0,sid:0,
        active:false,ended:false,mono:0,mapped:0,rejected:0,diagnostic_errors:0,bytes:0,last_quality_error:None,lineage:Lineage::default()}}
    fn write(&mut self,v:&Value,include_in_prefix:bool)->Result<()>{
        let line=serde_json::to_vec(v)?;let n=line.len()+1;
        if n>LINE_LIMIT||n as u64>OUTPUT_LIMIT-self.bytes{return Err("live normalized output bound".into());}
        self.out.write_all(&line)?;self.out.write_all(b"\n")?;self.bytes+=n as u64;
        if include_in_prefix{self.lineage.normalized(&line);self.lineage.normalized(b"\n");}Ok(())
    }
    fn handle(&mut self,line:&str,stats:&Stats)->Result<u64>{
        self.lineage.raw(line.as_bytes());self.lineage.raw(b"\n");
        let r:Value=serde_json::from_str(line)?;
        if self.ended||u(&r,"version")?!=2||u(&r,"seq")?!=self.seq{return Err("live raw sequence mismatch".into());}
        let kind=s(&r,"kind")?;let raw=s(&r,"raw")?;let sid=u(&r,"session")?;
        let wall=u(&r,"receipt_wall_ms")?;let mono=u(&r,"receipt_mono_ns")?;
        if mono<self.mono{return Err("live raw monotonic regression".into());}self.mono=mono;
        let p=match kind{
            "run_begin" if self.seq==0&&sid==0=>{self.meta=serde_json::from_str(raw)?;self.source=Some(Source::parse(&self.meta)?);json!({"type":"run_begin"})}
            "session_begin" if self.source.is_some()&&!self.active&&sid==self.sid+1&&raw.is_empty()=>{
                self.active=true;self.sid=sid;json!({"type":"session_begin"})
            }
            "session_end"|"session_error" if self.active&&sid==self.sid=>{self.active=false;json!({"type":kind,"reason":raw})}
            "run_end" if self.source.is_some()&&!self.active&&sid==0=>{self.ended=true;json!({"type":"run_end","raw_summary":serde_json::from_str::<Value>(raw)?})}
            "event"|"snapshot"|"oi"|"oi_error"|"option_catalog"|"option_chain" if self.active&&sid==self.sid=>{
                match normalize::normalize(self.source.ok_or("missing live source")?,kind,raw){
                    Ok(p)=>{self.mapped+=1;p},
                    Err(e)=>{self.rejected+=1;json!({"type":"rejected","reason":e.to_string()})}
                }
            }
            _=>return Err("live archive lifecycle mismatch".into()),
        };
        self.quality.clock(wall,mono);
        if let Err(e)=self.quality.payload(&p,&self.meta,sid,wall,mono){
            self.diagnostic_errors+=1;self.last_quality_error=Some(e.to_string().chars().take(512).collect());
        }
        self.write(&json!({"version":1,"source":self.meta,"raw_seq":self.seq,"session":sid,
            "receipt_wall_ms":wall,"receipt_mono_ns":mono,"payload":p}),true)?;
        self.seq+=1;
        let stamp=mono.saturating_add(1);
        match p["type"].as_str(){
            Some("quote"|"book_snapshot"|"book_delta")=>stats.last_book.store(stamp,Ordering::Release),
            Some("trade_batch")=>stats.last_trade.store(stamp,Ordering::Release),
            Some("derivative_metrics") if p["mark_price"].is_string()=>stats.last_mark.store(stamp,Ordering::Release),
            Some("option_chain")=>stats.last_chain.store(stamp,Ordering::Release),
            Some("option_catalog")=>stats.last_catalog.store(stamp,Ordering::Release),
            Some("source_error")=>{stats.source_errors.fetch_add(1,Ordering::Relaxed);},
            Some("session_begin"|"session_error"|"session_end")=>{
                for a in [&stats.last_book,&stats.last_trade,&stats.last_mark,&stats.last_chain,&stats.last_catalog]{a.store(0,Ordering::Release);}
                if p["type"]=="session_error"{stats.interruptions.fetch_add(1,Ordering::Relaxed);}
            },_=>{}
        }
        stats.rejects.store(self.rejected,Ordering::Release);stats.diagnostics.store(self.diagnostic_errors,Ordering::Release);
        Ok(mono)
    }
    fn finish(&mut self,stats:&Stats)->Result<bool>{
        let complete=self.ended&&!stats.disabled.load(Ordering::Acquire)&&stats.skipped.load(Ordering::Acquire)==0
            &&stats.queued.load(Ordering::Acquire)==self.seq&&stats.processed.load(Ordering::Acquire)==self.seq
            &&stats.pending.load(Ordering::Acquire)==0;
        if complete{
            let provenance=self.lineage.report();
            self.write(&json!({"version":1,"type":"normalization_end","input_records":self.seq,"mapped_records":self.mapped,
                "rejected_records":self.rejected,"scope":"raw observations, not accepted-event replay","provenance":provenance}),false)?;
        }
        self.out.flush()?;self.out.get_ref().sync_all()?;
        Ok(complete)
    }
}
fn worker(file:File,rx:mpsc::Receiver<Item>,stats:Arc<Stats>,name:String,origin:Option<Instant>)->Value{
    let mut w=Worker::new(file);
    let mut error=None;
    for item in rx{
        let n=item.line.len();stats.wait.add(item.offered.elapsed());
        let began=Instant::now();
        if error.is_none(){
            match w.handle(&item.line,&stats){
                Ok(mono)=>{stats.processed.fetch_add(1,Ordering::Release);if let Some(start)=origin{stats.e2e.add(start.elapsed().saturating_sub(std::time::Duration::from_nanos(mono)));}}
                Err(e)=>{stats.disabled.store(true,Ordering::Release);error=Some(e.to_string());}
            }
        }
        stats.work.add(began.elapsed());stats.pending.fetch_sub(n,Ordering::AcqRel);
    }
    let complete=if error.is_none(){match w.finish(&stats){Ok(v)=>v,Err(e)=>{error=Some(e.to_string());false}}}else{false};
    let ok=complete&&w.rejected==0&&w.diagnostic_errors==0;
    json!({"ok":ok,"complete":complete,"normalized_archive":name,"normalized_records":w.seq,"mapped_records":w.mapped,
        "normalization_rejections":w.rejected,"quality_diagnostic_errors":w.diagnostic_errors,"last_quality_error":w.last_quality_error,
        "error":error,"accounting":stats.report(),"quality":w.quality.report(&w.meta,w.seq),
        "provenance":if complete{w.lineage.report()}else{Value::Null},
        "scope":"asynchronous raw-observation normalization; raw capture remains independent; not accepted-event replay or readiness"})
}
#[cfg(test)]
pub(super) fn start(path:&Path)->Result<(Sink,thread::JoinHandle<Value>,Arc<Stats>)>{start_with_origin(path,None)}
pub(super) fn start_with_origin(path:&Path,origin:Option<Instant>)->Result<(Sink,thread::JoinHandle<Value>,Arc<Stats>)>{
    let name=format!("{}.normalized.jsonl",path.file_name().and_then(|x|x.to_str()).ok_or("invalid archive filename")?);
    let output=path.with_file_name(&name);
    let file=OpenOptions::new().create_new(true).write(true).open(output)?;
    let (tx,rx)=mpsc::sync_channel(QUEUE_RECORDS);
    let stats=Arc::new(Stats::new());let other=stats.clone();
    let job=thread::spawn(move||worker(file,rx,other,name,origin));
    Ok((Sink{tx,stats:stats.clone()},job,stats))
}
#[cfg(test)]
mod tests{
    use super::*;
    fn temp()->std::path::PathBuf{
        let p=std::env::temp_dir().join(format!("radar-livequality-{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        std::fs::create_dir(&p).unwrap();p
    }
    fn fixture(bad:bool)->Vec<String>{
        let begin=json!({"venue":"coinbase","market":"spot","symbol":"BTC-USD","requested_seconds":60}).to_string();
        let trade=r#"{"type":"match","product_id":"BTC-USD","price":"100.01","size":"0.1","trade_id":1,"side":"sell","time":"1970-01-01T00:00:01Z"}"#;
        [(0,"run_begin",begin),(1,"session_begin","".into()),(1,"event",if bad{"bad".into()}else{trade.into()}),
        (1,"session_end","time limit".into()),(0,"run_end",json!({"sessions":1}).to_string())].into_iter().enumerate().map(|(i,(sid,k,raw))|
            json!({"version":2,"seq":i,"session":sid,"receipt_wall_ms":1000+i,"receipt_mono_ns":i*1000,"kind":k,"raw":raw}).to_string()).collect()
    }
    #[test]fn live_output_matches_offline_bytewise(){
        let d=temp();let path=d.join("raw.jsonl");let offline=d.join("offline.jsonl");
        let lines=fixture(false);
        std::fs::write(&path,lines.join("\n")+"\n").unwrap();
        let(s,j,_)=start(&path).unwrap();
        for l in lines{s.offer(l);}drop(s);
        let r=j.join().unwrap();assert_eq!(r["ok"],true);assert_eq!(r["accounting"]["processed"],5);assert_eq!(r["provenance"]["implementation"]["normalizer_revision"],2);
        normalize::run(&path,&offline).unwrap();
        assert_eq!(std::fs::read(offline).unwrap(),std::fs::read(d.join("raw.jsonl.normalized.jsonl")).unwrap());
        std::fs::remove_dir_all(d).unwrap();
    }
    #[test]fn rejected_mapping_preserves_terminal_but_degrades(){
        let d=temp();let(s,j,_)=start(&d.join("raw.jsonl")).unwrap();
        for l in fixture(true){s.offer(l);}drop(s);let r=j.join().unwrap();
        assert_eq!(r["complete"],true);assert_eq!(r["ok"],false);assert_eq!(r["normalization_rejections"],1);
        std::fs::remove_dir_all(d).unwrap();
    }
    #[test]fn overflow_disables_sidecar_without_blocking(){
        let(tx,_rx)=mpsc::sync_channel(1);let stats=Arc::new(Stats::new());
        let s=Sink{tx,stats:stats.clone()};s.offer("a".into());s.offer("b".into());s.offer("c".into());
        assert_eq!(stats.queued.load(Ordering::Acquire),1);assert_eq!(stats.skipped.load(Ordering::Acquire),2);
        assert!(stats.disabled.load(Ordering::Acquire));assert_eq!(stats.pending.load(Ordering::Acquire),1);
        assert_eq!(stats.report()["queue_failure"],"record_limit");
        assert_eq!(stats.report()["first_failed_offer"],2);
    }
    #[test]fn bounded_burst_and_first_failure_sticky(){
        let(tx,rx)=mpsc::sync_channel(QUEUE_RECORDS);let stats=Arc::new(Stats::new());
        let s=Sink{tx,stats:stats.clone()};
        for _ in 0..QUEUE_RECORDS{s.offer("x".into());}
        assert!(!stats.disabled.load(Ordering::Acquire));
        s.offer("overflow".into());
        let item=rx.try_recv().unwrap();stats.pending.fetch_sub(item.line.len(),Ordering::AcqRel);
        s.offer("must not resume".into());
        let r=stats.report();
        assert_eq!(r["queued"],QUEUE_RECORDS as u64);
        assert_eq!(r["skipped"],2);assert_eq!(r["first_failed_offer"],QUEUE_RECORDS as u64+1);
        assert_eq!(r["queue_failure"],"record_limit");
    }
    #[test]fn queue_byte_bound_and_disconnection_are_distinct(){
        let(tx,rx)=mpsc::sync_channel(QUEUE_RECORDS);let stats=Arc::new(Stats::new());
        let s=Sink{tx,stats:stats.clone()};
        s.offer("x".repeat(QUEUE_BYTES));s.offer("y".into());
        let r=stats.report();assert_eq!(r["queue_failure"],"byte_limit");
        assert_eq!(r["remaining_bytes"],QUEUE_BYTES as u64);assert_eq!(r["first_failed_offer"],2);
        drop(rx);
        let(tx,rx)=mpsc::sync_channel(QUEUE_RECORDS);drop(rx);
        let stats=Arc::new(Stats::new());let s=Sink{tx,stats:stats.clone()};
        s.offer("x".into());let r=stats.report();
        assert_eq!(r["queue_failure"],"receiver_disconnected");assert_eq!(r["remaining_bytes"],0);
        assert_eq!(r["first_failed_offer"],1);assert_eq!(r["queued"],0);
    }
    #[test]fn overflowed_valid_prefix_has_no_terminal(){
        let d=temp();let file=OpenOptions::new().create_new(true).write(true).open(d.join("partial.jsonl")).unwrap();
        let(tx,rx)=mpsc::sync_channel(1);let stats=Arc::new(Stats::new());
        let s=Sink{tx,stats:stats.clone()};
        for l in fixture(false){s.offer(l);}drop(s);
        let r=worker(file,rx,stats,"partial.jsonl".into(),None);
        assert_eq!(r["complete"],false);assert_eq!(r["ok"],false);
        assert_eq!(r["accounting"]["processed"],1);assert_eq!(r["accounting"]["skipped"],4);
        assert_eq!(r["accounting"]["remaining_bytes"],0);
        assert!(!std::fs::read_to_string(d.join("partial.jsonl")).unwrap().contains("normalization_end"));
        std::fs::remove_dir_all(d).unwrap();
    }
    #[test]fn partial_capture_has_no_normalization_end(){
        let d=temp();let(s,j,_)=start(&d.join("raw.jsonl")).unwrap();
        for l in fixture(false).into_iter().take(3){s.offer(l);}drop(s);
        let r=j.join().unwrap();assert_eq!(r["complete"],false);assert_eq!(r["ok"],false);
        assert!(!std::fs::read_to_string(d.join("raw.jsonl.normalized.jsonl")).unwrap().contains("normalization_end"));
        std::fs::remove_dir_all(d).unwrap();
    }
}
