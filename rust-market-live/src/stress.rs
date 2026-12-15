//! Deterministic CPU stress and separate paced, real disk pipeline benchmark.
use super::{Result,decode,Event,apply_depth,Counts,Archive,live_quality,normalize::{self,Source},data_quality::Quality,telemetry::Histogram,mono_ns};
use radar_market_core::{quality::TimedBook,flow::{Trade,TradeFlow,TradeApply},Fixed};
use serde_json::{json,Value};
use std::{fs::{self,OpenOptions},io::Write,path::Path,time::{Duration,Instant}};
const BASE:u64=1_700_000_000_000;
fn event(i:u64)->String{
    let id=i/2+1;let ts=BASE+i*10;
    if i%2==0{
        let q=if id%2==0{"0"}else{"0.125"};
        format!(r#"{{"stream":"btcusdt@depth@100ms","data":{{"e":"depthUpdate","s":"BTCUSDT","U":{id},"u":{id},"E":{ts},"b":[["100","{q}"]],"a":[]}}}}"#)
    }else{
        let maker=if id%2==0{"true"}else{"false"};
        format!(r#"{{"stream":"btcusdt@aggTrade","data":{{"e":"aggTrade","s":"BTCUSDT","a":{id},"E":{ts},"T":{ts},"p":"100","q":"0.125","m":{maker}}}}}"#)
    }
}
fn source()->Value{json!({"venue":"binance","market":"spot","symbol":"BTCUSDT","requested_seconds":60})}
fn write_new(path:&Path,v:&Value)->Result<()>{
    let mut f=OpenOptions::new().create_new(true).write(true).open(path)?;
    serde_json::to_writer_pretty(&mut f,v)?;f.write_all(b"\n")?;f.sync_all()?;Ok(())
}
fn cpu(n:u64)->Result<Value>{
    if !(2..=100_000_000).contains(&n)||n%2!=0{return Err("stress count must be even, 2..100000000".into());}
    let mut book=TimedBook::new(20_000);
    book.snapshot(0,&[("99","1")],&[("101","1")]).map_err(|e|format!("{e:?}"))?;
    let mut flow=TradeFlow::new(100_000);let mut counts=Counts::default();let mut quality=Quality::new();
    let src=source();let h=Histogram::new();let began=Instant::now();
    for i in 0..n{
        let t=Instant::now();let raw=event(i);let wall=BASE+i*10;
        let payload=normalize::normalize(Source::Binance,"event",&raw)?;
        match decode(&raw)?{
            e@Event::Depth{..}=>{
                apply_depth(&mut book,e,i*10_000_000,&mut counts)?;
                let want=if (i/2+1)%2==0{"99"}else{"100"};
                if book.book().best().map(|(b,_)|b)!=Fixed::parse(want).ok()||payload["type"]!="book_delta"{return Err("stress book mismatch".into());}
            }
            Event::Trade{symbol,id,trade_ms,price,qty,maker,..}=>{
                let trade=Trade{symbol:&symbol,kind:"aggTrade",id,exchange_ms:trade_ms,price:&price,qty:&qty,buyer_is_maker:maker};
                if flow.apply(trade,wall).map_err(|e|format!("{e:?}"))?!=TradeApply::Accepted||payload["type"]!="trade_batch"
                    ||payload["rows"][0]["trade_id"]!=id.to_string(){return Err("stress trade mismatch".into());}
                counts.trade+=1;
            }
        }
        quality.clock(wall,i*10_000_000);quality.payload(&payload,&src,1,wall,i*10_000_000)?;
        h.add(t.elapsed());
    }
    let elapsed=began.elapsed();let m=flow.metrics(BASE+(n-1)*10).map_err(|e|format!("{e:?}"))?;
    let expected=if (n/2)%2==0{0}else{12_500_000};
    if counts.depth!=n/2||counts.trade!=n/2||counts.old!=0||m.session_count!=n/2||m.cvd_base!=expected||book.book().last_id()!=Some(n/2)||flow.last_id()!=Some(n/2){return Err("stress terminal invariant".into());}
    let q=quality.report(&src,n);
    if q["trade_ids"]["repeat_observations"]!=0||q["binance_depth_candidate_chain"]["candidate_gaps"]!=0{return Err("stress quality invariant".into());}
    Ok(json!({"version":1,"ok":true,"events":n,"depth":counts.depth,"trades":counts.trade,
        "elapsed_seconds":elapsed.as_secs_f64(),"events_per_second":n as f64/elapsed.as_secs_f64(),"local_event":h.report(),
        "retained_trades":flow.retained(),"last_book_id":book.book().last_id(),"last_trade_id":flow.last_id(),
        "cvd_base_units":m.cvd_base.to_string(),"quality":q,
        "scope":"synthetic Binance mixed events; generation, JSON decode, normalization, book, flow, quality; no network, disk, live queues or multi-venue concurrency"}))
}
pub(super) fn run(n:u64,path:&Path)->Result<()>{
    if path.exists(){return Err("benchmark report exists".into());}
    let r=cpu(n)?;write_new(path,&r)?;println!("{}",serde_json::to_string_pretty(&r)?);Ok(())
}
pub(super) fn pipeline(n:u64,dir:&Path)->Result<()>{
    if !(2..=100_000).contains(&n)||n%2!=0{return Err("disk benchmark even count 2..100000".into());}
    fs::create_dir(dir)?;let path=dir.join("raw.jsonl");let origin=Instant::now();
    let(sink,job,qs)=live_quality::start_with_origin(&path,Some(origin))?;
    let(a,w)=Archive::open_inner(&path,Some(sink),Some(origin))?;
    let stats=a.telemetry.clone();let queued=a.queued_bytes.clone();
    let result:Result<()>= (||{
        a.record("run_begin",0,BASE,mono_ns(origin),&source().to_string())?;
        a.record("session_begin",1,BASE,mono_ns(origin),"")?;
        a.record("snapshot",1,BASE,mono_ns(origin),r#"{"lastUpdateId":0,"bids":[["99","1"]],"asks":[["101","1"]]}"#)?;
        // Deliberate offered-load cap 1000 events/s. No retries on queue failure.
        let began=Instant::now();
        for i in 0..n{
            let deadline=Duration::from_millis(i);
            if let Some(wait)=deadline.checked_sub(began.elapsed()){std::thread::sleep(wait);}
            let raw=event(i);let mono=mono_ns(origin);
            let _handler=stats.handler(origin,mono);let _=decode(&raw)?;
            a.record("event",1,BASE+i*10,mono,&raw)?;
        }
        a.record("session_end",1,BASE+n*10,mono_ns(origin),"time limit")?;
        a.record("run_end",0,BASE+n*10,mono_ns(origin),&json!({"sessions":1,"depth":n/2,"trade":n/2,"old":0,"interruptions":0}).to_string())?;
        Ok(())
    })();
    drop(a);
    let writer=w.join().map_err(|_|"benchmark writer panic").and_then(|r|r.map_err(|_|"benchmark writer IO error"));
    let q=job.join().unwrap_or_else(|_|qs.failure("benchmark quality panic"));
    let elapsed=origin.elapsed();
    let ok=result.is_ok()&&writer.is_ok()&&stats.balanced()&&stats.enqueued.load(std::sync::atomic::Ordering::Acquire)==n+5&&q["ok"]==true;
    let r=json!({"version":1,"ok":ok,"offered_market_events":n,"target_events_per_second":1000,"elapsed_seconds":elapsed.as_secs_f64(),
        "producer_error":result.err().map(|e|e.to_string()),"writer_error":writer.err(),"telemetry":stats.report(queued.load(std::sync::atomic::Ordering::Acquire)),
        "quality":q,"scope":"paced synthetic raw writer and live quality disk pipeline; no actual WebSocket or venue accepted-state updates"});
    write_new(&dir.join("benchmark.json"),&r)?;println!("{}",serde_json::to_string_pretty(&r)?);
    if !ok{return Err("disk pipeline degraded".into());}Ok(())
}
#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn small_mixed_stress(){let r=cpu(200).unwrap();assert_eq!(r["events"],200);assert_eq!(r["trades"],100);assert_eq!(r["ok"],true);}
}
