//! Bounded multi-venue supervisor, shared monotonic origin, isolated writers.
use super::{capture,mono_ns,wall_ms,Result};
use serde_json::{json,Value};
use std::{collections::HashSet,fs::{self,OpenOptions},io::Write,path::Path,time::Instant};
use tokio::task::JoinHandle;
const MODES:[&str;10]=["binance","okx","bybit","coinbase","kraken","binance-futures","okx-futures","bybit-futures","hyperliquid","deribit-options"];
type Worker=(String,JoinHandle<Result<Value>>);

pub(super) fn modes(selection:&str)->Result<Vec<&'static str>>{
    if selection=="all"{return Ok(MODES.to_vec());}
    let mut seen=HashSet::new();let mut out=Vec::new();
    for name in selection.split(','){
        let mode=MODES.iter().copied().find(|m|*m==name).ok_or("unknown multi capture mode")?;
        if !seen.insert(mode){return Err("duplicate multi capture mode".into());}
        out.push(mode);
    }
    if out.is_empty(){return Err("empty multi capture".into());}
    Ok(out)
}
fn write_new(path:&Path,value:&Value)->Result<()>{
    let mut f=OpenOptions::new().create_new(true).write(true).open(path)?;
    serde_json::to_writer_pretty(&mut f,value)?;
    f.write_all(b"\n")?;f.sync_all()?;Ok(())
}
async fn collect(workers:Vec<Worker>)->Vec<Value>{
    let mut results=Vec::with_capacity(workers.len());
    // All workers were spawned before the first await. One failure cannot
    // cancel another; keep a row even on panic or file/transport failure.
    for (mode,job) in workers{
        let mut row=match job.await{
            Ok(Ok(v))=>v,
            Ok(Err(e))=>json!({"mode":mode,"ok":false,"error":e.to_string()}),
            Err(e)=>json!({"mode":mode,"ok":false,"error":format!("worker join: {e}")}),
        };
        row["archive"]=json!(format!("{mode}.jsonl"));
        results.push(row);
    }
    results
}
pub(super) async fn run(dir:&Path,seconds:u64,selection:&str)->Result<()>{
    let selected=modes(selection)?;
    // No reuse of a directory, even an empty one: avoid cross-run mixing.
    fs::create_dir(dir)?;
    let wall_before=wall_ms()?;
    let start=Instant::now();
    let wall_after=wall_ms()?;
    write_new(&dir.join("run.json"),&json!({"version":1,"requested_seconds":seconds,
        "modes":selected,"clock":{"origin":"shared process monotonic","wall_before_ms":wall_before,"wall_after_ms":wall_after},
        "archive_limit_bytes_per_source":super::ARCHIVE_LIMIT,"queue_limit_bytes_per_source":super::QUEUE_BYTES}))?;
    let mut workers:Vec<Worker>=Vec::new();
    for mode in selected{
        let path=dir.join(format!("{mode}.jsonl"));
        let name=mode.to_owned();let worker_name=name.clone();
        workers.push((name,tokio::spawn(async move{capture(&path,seconds,worker_name,start).await})));
    }
    let results=collect(workers).await;
    let passed=results.iter().filter(|r|r["ok"].as_bool()==Some(true)).count();
    let requested=results.len();
    let samples=results.iter().filter(|r|r["accepted_samples_present"].as_bool()==Some(true)).count();
    let report=json!({"version":1,"requested_sources":requested,"sources_with_accepted_market_samples":samples,
        "sources_with_complete_pipeline":passed,"all_sources_present":passed==requested,"finished_mono_ns":mono_ns(start),"results":results,
        "scope":"bounded capture only; not synchronized exchange clocks or complete data"});
    // Write a new temporary file then rename in the private newly created dir.
    let temp=dir.join("report.json.tmp");
    write_new(&temp,&report)?;
    fs::rename(&temp,dir.join("report.json"))?;
    println!("{}",serde_json::to_string_pretty(&report)?);
    if passed!=requested{return Err("one or more sources or live quality pipelines failed; see report.json".into());}
    Ok(())
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn selection_is_bounded_and_safe(){
        assert_eq!(modes("all").unwrap().len(),10);
        assert_eq!(modes("binance,bybit-futures").unwrap(),vec!["binance","bybit-futures"]);
        for s in ["","../x","binance,binance","binance,","all,okx"]{assert!(modes(s).is_err());}
    }
    #[tokio::test]async fn failure_does_not_cancel_other_worker(){
        let bad:Worker=("binance".into(),tokio::spawn(async{Err("synthetic outage".into())}));
        let good:Worker=("okx".into(),tokio::spawn(async{
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            Ok(json!({"mode":"okx","ok":true,"bytes":123}))
        }));
        let panic:Worker=("bybit".into(),tokio::spawn(async{panic!("synthetic panic")}));
        let r=collect(vec![bad,good,panic]).await;
        assert_eq!(r.len(),3);assert_eq!(r[0]["ok"],false);assert_eq!(r[1]["ok"],true);
        assert_eq!(r[2]["ok"],false);assert_eq!(r[1]["archive"],"okx.jsonl");
    }
    #[test]fn metadata_never_overwrites(){
        let dir=std::env::temp_dir().join(format!("radar-supervisor-{}-{}",std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        fs::create_dir(&dir).unwrap();let p=dir.join("run.json");
        write_new(&p,&json!({"a":1})).unwrap();
        assert!(write_new(&p,&json!({"a":2})).is_err());
        assert_eq!(serde_json::from_str::<Value>(&fs::read_to_string(&p).unwrap()).unwrap()["a"],1);
        fs::remove_dir_all(dir).unwrap();
    }
}
