//! Independent bounded liveness journal. No network or trading readiness claims.
use super::{Result,telemetry::Telemetry,live_quality::Stats,mono_ns};
use serde_json::{json,Value};
use std::{fs::OpenOptions,io::{BufWriter,Write},path::Path,sync::{Arc,mpsc,atomic::{AtomicUsize,Ordering}},thread,time::{Duration,Instant}};
pub(super) struct Monitor{stop:mpsc::Sender<()>,job:thread::JoinHandle<Result<Value>>}
fn number(v:&Value,k:&str)->u64{v[k].as_u64().unwrap_or(0)}
fn status(q:&Value,raw:&Value,elapsed_ms:u64,options:bool,futures:bool)->(&'static str,Vec<&'static str>){
    let mut reasons=Vec::new();
    if number(raw,"rejected_records")>0||number(raw,"writer_errors")>0{reasons.push("raw_archive_failure");}
    if q["disabled"]==true||number(q,"skipped")>0{reasons.push("quality_queue_failure");}
    if number(q,"normalization_rejections")>0||number(q,"diagnostic_errors")>0{reasons.push("quality_rejection");}
    if number(q,"source_errors")>0{reasons.push("source_error_observed");}
    if number(q,"interruptions")>0{reasons.push("interruption_observed");}
    if number(raw,"remaining_reserved_queue_bytes")>=12*1024*1024||number(q,"pending_bytes")>=12*1024*1024{reasons.push("queue_pressure");}
    if !reasons.is_empty(){return ("degraded",reasons);}
    let required:Vec<(&str,u64,&str)>=if options{vec![("option_catalog_age_ms",360_000,"catalog_stale_or_absent"),("option_chain_age_ms",90_000,"chain_stale_or_absent")]}
        else if futures{vec![("book_age_ms",10_000,"book_stale_or_absent"),("trade_age_ms",15_000,"trade_stale_or_absent"),("mark_age_ms",15_000,"mark_stale_or_absent")]}
        else{vec![("book_age_ms",10_000,"book_stale_or_absent"),("trade_age_ms",15_000,"trade_stale_or_absent")]};
    let grace=if options{60_000}else{20_000};
    let mut warming=false;
    for(k,limit,reason)in required{
        match q[k].as_u64(){Some(v) if v<=limit=>{},None if elapsed_ms<grace=>warming=true,_=>reasons.push(reason)}
    }
    if !reasons.is_empty(){("stale",reasons)}else if warming{("warming_up",reasons)}else{("observing",reasons)}
}
pub(super) fn start(path:&Path,origin:Instant,raw:Arc<Telemetry>,queued:Arc<AtomicUsize>,quality:Arc<Stats>,options:bool,futures:bool)->Result<Monitor>{
    let name=format!("{}.health.jsonl",path.file_name().and_then(|x|x.to_str()).ok_or("invalid health filename")?);
    let file=OpenOptions::new().create_new(true).write(true).open(path.with_file_name(&name))?;
    let(tx,rx)=mpsc::channel();
    let job=thread::spawn(move||{
        let mut out=BufWriter::new(file);let mut samples=0u64;let mut stale=0u64;let mut degraded=0u64;
        let mut reason_counts=std::collections::BTreeMap::new();
        loop{
            let stop=match rx.recv_timeout(Duration::from_secs(5)){Ok(())|Err(mpsc::RecvTimeoutError::Disconnected)=>true,Err(mpsc::RecvTimeoutError::Timeout)=>false};
            let now=mono_ns(origin);let q=quality.health(now);
            // Read only counters, not expensive percentile histograms, in the monitor.
            let r=json!({"rejected_records":raw.rejected.load(Ordering::Acquire),"writer_errors":raw.writer_errors.load(Ordering::Acquire),
                "remaining_reserved_queue_bytes":queued.load(Ordering::Acquire),"enqueued":raw.enqueued.load(Ordering::Acquire),
                "written":raw.written.load(Ordering::Acquire),"synced":raw.synced.load(Ordering::Acquire)});
            let (state,reasons)=if stop{("stopped",vec![])}else{status(&q,&r,now/1_000_000,options,futures)};
            if state=="stale"{stale+=1;}if state=="degraded"{degraded+=1;}
            for reason in &reasons{*reason_counts.entry(*reason).or_insert(0u64)+=1;}
            let v=json!({"version":1,"sample":samples,"mono_ns":now,"state":state,"reasons":reasons,"quality":q,"raw":r});
            serde_json::to_writer(&mut out,&v)?;out.write_all(b"\n")?;out.flush()?;samples+=1;
            if stop{break;}if samples>=1000{return Err("health journal sample limit".into());}
        }
        out.get_ref().sync_all()?;
        Ok(json!({"ok":true,"journal":name,"samples":samples,"stale_samples":stale,"degraded_samples":degraded,"reason_sample_counts":reason_counts,
            "scope":"monitor IO succeeded; not market readiness; five-second sampling may miss transient stalls"}))
    });
    Ok(Monitor{stop:tx,job})
}
pub(super) fn finish(m:Result<Monitor>)->Value{
    match m{
        Ok(m)=>{let _=m.stop.send(());match m.job.join(){Ok(Ok(v))=>v,Ok(Err(e))=>json!({"ok":false,"error":e.to_string()}),Err(_)=>json!({"ok":false,"error":"health worker panic"})}},
        Err(e)=>json!({"ok":false,"error":e.to_string()}),
    }
}
#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn liveness_and_degradation(){
        let empty=json!({});let q=json!({"book_age_ms":1,"trade_age_ms":2});
        assert_eq!(status(&empty,&empty,100,false,false).0,"warming_up");
        assert_eq!(status(&empty,&empty,21000,false,false).0,"stale");
        assert_eq!(status(&q,&empty,21000,false,false).0,"observing");
        assert_eq!(status(&q,&empty,21000,false,true).0,"stale");
        assert_eq!(status(&q,&json!({"rejected_records":1}),100,false,false).0,"degraded");
        assert_eq!(status(&json!({"disabled":true}),&empty,100,false,false).0,"degraded");
    }
    #[test]fn stale_reasons_distinguish_market_streams(){
        let empty=json!({});
        let q=json!({"book_age_ms":10001,"trade_age_ms":1,"mark_age_ms":15001});
        assert_eq!(status(&q,&empty,30000,false,true),("stale",vec!["book_stale_or_absent","mark_stale_or_absent"]));
        // A missing stream during startup must not hide an already stale one.
        let q=json!({"trade_age_ms":15001});
        assert_eq!(status(&q,&empty,100,false,false),("stale",vec!["trade_stale_or_absent"]));
        assert_eq!(status(&empty,&empty,60000,true,false),("stale",vec!["catalog_stale_or_absent","chain_stale_or_absent"]));
    }
}
