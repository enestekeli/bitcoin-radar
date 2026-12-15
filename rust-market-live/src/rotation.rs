//! Bounded independent capture epochs; preserve interrupted prefixes without inventing data.
use super::{Result,ARCHIVE_LIMIT,supervisor,storage::State};
use fs2::FileExt;
use serde_json::{json,Value};
use sha2::{Digest,Sha256};
use std::{fs::{self,File,OpenOptions},io::{BufRead,BufReader,BufWriter,Read,Write},path::Path};
const GIB:u64=1024*1024*1024;
const MAX_SEGMENTS:u64=10_000;
const MAX_BATCH:u64=1440;
const LINE:u64=8*1024*1024+1;
// Raw <=512MiB and normalized <=2GiB/source plus metadata/report reserve.
const SOURCE_RESERVE:u64=ARCHIVE_LIMIT+2*GIB;
const EXTRA:u64=32*1024*1024;
fn u(v:&Value,k:&str)->Result<u64>{v.get(k).and_then(Value::as_u64).ok_or_else(||format!("missing rotation integer {k}").into())}
fn s<'a>(v:&'a Value,k:&str)->Result<&'a str>{v.get(k).and_then(Value::as_str).ok_or_else(||format!("missing rotation string {k}").into())}
fn read_json(path:&Path)->Result<Value>{
    let mut b=Vec::new();File::open(path)?.take(4*1024*1024+1).read_to_end(&mut b)?;
    if b.len()>4*1024*1024{return Err("rotation metadata cap".into());}Ok(serde_json::from_slice(&b)?)
}
fn publish(dir:&Path,name:&str,v:&Value)->Result<()>{
    let dest=dir.join(name);if dest.exists(){return Err("rotation metadata exists".into());}
    let temp=dir.join(format!("{name}.tmp"));
    let mut f=OpenOptions::new().create_new(true).write(true).open(&temp)?;
    serde_json::to_writer_pretty(&mut f,v)?;f.write_all(b"\n")?;f.sync_all()?;drop(f);
    fs::rename(&temp,&dest)?;Ok(())
}
fn lock(root:&Path)->Result<File>{
    if !fs::symlink_metadata(root)?.file_type().is_dir(){return Err("rotation root must be a real directory".into());}
    let p=root.join("writer.lock");
    if p.exists()&&!fs::symlink_metadata(&p)?.file_type().is_file(){return Err("invalid rotation lock file".into());}
    let f=OpenOptions::new().create(true).truncate(false).read(true).write(true).open(p)?;
    FileExt::try_lock_exclusive(&f).map_err(|_|"rotation root already in use or cannot lock")?;
    Ok(f)
}
fn plan(seconds:u64,selection:&str,budget:u64)->Result<Value>{
    let modes=supervisor::modes(selection)?;
    if !(10..=3600).contains(&seconds)||!(1..=4096).contains(&budget){return Err("invalid rotation duration/budget".into());}
    let reserve=SOURCE_RESERVE*modes.len() as u64+EXTRA;
    if budget*GIB<reserve{return Err("budget below worst-case one segment reservation".into());}
    Ok(json!({"version":1,"segment_seconds":seconds,"selection":selection,"modes":modes,
        "budget_bytes":budget*GIB,"segment_reserve_bytes":reserve,
        "scope":"independent bounded capture epochs; no continuous order book across segments"}))
}
fn validate_plan(v:&Value)->Result<()>{
    if u(v,"version")?!=1||u(v,"budget_bytes")?%GIB!=0{return Err("invalid rotation plan".into());}
    if plan(u(v,"segment_seconds")?,s(v,"selection")?,u(v,"budget_bytes")?/GIB)?!=*v{return Err("rotation plan mismatch".into());}
    Ok(())
}
fn prefix(input:&Path,mut output:Option<&mut dyn Write>)->Result<Value>{
    let f=File::open(input)?;let initial=f.metadata()?;
    let size=initial.len();
    if size>ARCHIVE_LIMIT+LINE{return Err("raw recovery input exceeds cap".into());}
    let mut reader=BufReader::new(f);let mut state=State::default();let mut hash=Sha256::new();
    let mut valid_bytes=0u64;let mut reason=None::<String>;
    loop{
        let mut line=Vec::new();let n=reader.by_ref().take(LINE+1).read_until(b'\n',&mut line)?;
        if n==0{break;}
        if n as u64>LINE||!line.ends_with(b"\n"){
            reason=Some("oversize or unterminated raw line".into());break;
        }
        let mut next=state.clone();
        if let Err(e)=next.parse(line.clone()){reason=Some(e.to_string());break;}
        if let Some(out)=output.as_deref_mut(){out.write_all(&line)?;}
        hash.update(&line);valid_bytes+=n as u64;state=next;
    }
    let final_meta=reader.get_ref().metadata()?;
    if final_meta.len()!=size||initial.modified().ok()!=final_meta.modified().ok(){return Err("recovery source changed during scan; stop collector first".into());}
    let mut report=state.prefix_report();
    let complete=report["has_run_end"]==true&&valid_bytes==size&&reason.is_none();
    if !complete&&reason.is_none(){reason=Some("missing run_end".into());}
    report["original_bytes"]=json!(size);report["excluded_suffix_bytes"]=json!(size-valid_bytes);
    report["sha256_valid_prefix"]=json!(format!("{:x}",hash.finalize()));
    report["structurally_complete"]=json!(complete);report["first_failure"]=json!(reason);
    report["scope"]=json!("structural prefix only; no invented terminal or missing exchange events");
    Ok(report)
}
pub(super) fn recover(input:&Path,dir:&Path)->Result<()>{
    if !fs::symlink_metadata(input)?.file_type().is_file(){return Err("recovery input must be stopped regular file".into());}
    fs::create_dir(dir)?;
    let mut out=BufWriter::new(OpenOptions::new().create_new(true).write(true).open(dir.join("prefix.jsonl"))?);
    let report=prefix(input,Some(&mut out))?;
    out.flush()?;out.get_ref().sync_all()?;drop(out);
    publish(dir,"recovery.json",&report)?;
    println!("{}",serde_json::to_string_pretty(&report)?);Ok(())
}
fn disk_usage(root:&Path)->Result<u64>{
    fn walk(p:&Path,depth:u32,count:&mut u64)->Result<u64>{
        if depth>3{return Err("rotation directory nesting cap".into());}
        let mut bytes=0u64;
        for entry in fs::read_dir(p)?{
            let e=entry?;*count+=1;if *count>500_000{return Err("rotation file count cap".into());}
            let t=e.file_type()?;
            let n=if t.is_file(){e.metadata()?.len()}else if t.is_dir(){walk(&e.path(),depth+1,count)?}else{return Err("unsupported rotation directory entry".into());};
            bytes=bytes.checked_add(n).ok_or("rotation size overflow")?;
        }
        Ok(bytes)
    }
    walk(root,0,&mut 0)
}
fn segments(root:&Path)->Result<Vec<u64>>{
    let mut out=Vec::new();
    for e in fs::read_dir(root)?{
        let e=e?;let n=e.file_name();let n=n.to_str().ok_or("invalid rotation entry name")?;
        if let Some(t)=n.strip_prefix("segment-"){
            let i=t.parse::<u64>()?;
            if i>=MAX_SEGMENTS||n!=format!("segment-{i:06}")||!e.file_type()?.is_dir(){return Err("invalid segment directory".into());}
            out.push(i);
        }
    }
    out.sort_unstable();
    if out.iter().enumerate().any(|(i,&x)|i as u64!=x){return Err("rotation segment index gap".into());}Ok(out)
}
fn inspect_interrupted(dir:&Path,p:&Value)->Result<()>{
    let mut rows=Vec::new();
    for n in p["modes"].as_array().ok_or("missing modes")?{
        let name=n.as_str().ok_or("bad mode")?;
        let file=dir.join(format!("{name}.jsonl"));
        let row=if file.exists(){
            match prefix(&file,None){Ok(v)=>json!({"mode":name,"prefix":v}),Err(e)=>json!({"mode":name,"error":e.to_string()})}
        }else{json!({"mode":name,"error":"raw archive absent"})};
        rows.push(row);
    }
    publish(dir,"interrupted.json",&json!({"version":1,"recovered_prefixes":rows,"complete_pipeline":false,
        "scope":"supervisor report missing; do not treat as completed epoch"}))
}
fn prior(root:&Path,p:&Value)->Result<(u64,u64)>{
    let all=segments(root)?;let mut degraded=0;
    for i in &all{
        let dir=root.join(format!("segment-{i:06}"));
        if dir.join("report.json").exists(){
            let r=read_json(&dir.join("report.json"))?;
            if u(&r,"version")?!=1||u(&r,"requested_sources")?!=p["modes"].as_array().ok_or("missing modes")?.len() as u64{return Err("previous supervisor report mismatch".into());}
            if r["all_sources_present"]!=true{degraded+=1;}
        }else{
            if !dir.join("interrupted.json").exists(){inspect_interrupted(&dir,p)?;}
            else if read_json(&dir.join("interrupted.json"))?["complete_pipeline"]!=false{return Err("invalid interruption report".into());}
            degraded+=1;
        }
    }
    Ok((all.len() as u64,degraded))
}
fn capacity(root:&Path,p:&Value)->Result<()>{
    let used=disk_usage(root)?;let reserve=u(p,"segment_reserve_bytes")?;
    if used.checked_add(reserve).is_none_or(|n|n>p["budget_bytes"].as_u64().unwrap_or(0)){return Err("rotation logical disk budget reached; no deletion performed".into());}
    if fs2::available_space(root)?<reserve{return Err("not enough free disk space for next segment reserve".into());}
    Ok(())
}
async fn execute(root:&Path,p:&Value,count:u64)->Result<()>{
    if !(1..=MAX_BATCH).contains(&count){return Err("invalid additional segment count".into());}
    let(start,prior_bad)=prior(root,p)?;
    if start+count>MAX_SEGMENTS{return Err("rotation segment limit".into());}
    let mut degraded=0u64;
    for i in start..start+count{
        capacity(root,p)?;
        let dir=root.join(format!("segment-{i:06}"));
        match supervisor::run(&dir,u(p,"segment_seconds")?,s(p,"selection")?).await{
            Ok(())=>{},
            Err(e) if dir.join("report.json").exists()=>{
                degraded+=1;eprintln!("segment {i} degraded: {e}");
            }
            Err(e)=>return Err(e),
        }
        // Deliberately separate monotonic origins: new sessions and possible
        // gaps at boundaries. Never pretend they form a seamless book.
        println!("rotation segment={i} completed; next segment reconnects");
    }
    println!("{}",json!({"completed_segments":count,"degraded_segments":degraded,"previous_degraded_or_interrupted":prior_bad}));
    if degraded>0{return Err("one or more new segments degraded; inspect reports".into());}Ok(())
}
pub(super) async fn create(root:&Path,seconds:u64,count:u64,selection:&str,budget:u64)->Result<()>{
    let p=plan(seconds,selection,budget)?;
    if !(1..=MAX_BATCH).contains(&count){return Err("invalid segment count".into());}
    fs::create_dir(root)?;let _lock=lock(root)?;
    publish(root,"rotation.json",&p)?;
    execute(root,&p,count).await
}
pub(super) async fn resume(root:&Path,count:u64)->Result<()>{
    let _lock=lock(root)?;let p=read_json(&root.join("rotation.json"))?;validate_plan(&p)?;
    execute(root,&p,count).await
}

#[cfg(test)]
mod tests{
    use super::*;
    fn temp()->std::path::PathBuf{
        let p=std::env::temp_dir().join(format!("radar-rotate-{}-{}",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        fs::create_dir(&p).unwrap();p
    }
    fn fixture(p:&Path,tail:&str)->Vec<u8>{
        let meta=json!({"venue":"binance","market":"spot","symbol":"BTCUSDT","requested_seconds":60}).to_string();
        let mut out=Vec::new();
        for (i,(sid,kind,raw)) in [(0,"run_begin",meta),(1,"session_begin","".into()),(1,"event","raw".into())].into_iter().enumerate(){
            writeln!(out,"{}",json!({"version":2,"seq":i,"session":sid,"receipt_wall_ms":1000+i,"receipt_mono_ns":i,"kind":kind,"raw":raw})).unwrap();
        }
        let mut full=out.clone();full.extend_from_slice(tail.as_bytes());fs::write(p,full).unwrap();out
    }
    #[test]fn prefix_preserves_bytes_without_terminal(){
        let d=temp();let src=d.join("raw.jsonl");let clean=fixture(&src,"{broken");
        let out=d.join("recover");recover(&src,&out).unwrap();
        let r=read_json(&out.join("recovery.json")).unwrap();
        assert_eq!(r["valid_records"],3);assert_eq!(r["excluded_suffix_bytes"],7);assert_eq!(r["structurally_complete"],false);
        assert_eq!(fs::read(out.join("prefix.jsonl")).unwrap(),clean);
        assert!(fs::read(&src).unwrap().len()>clean.len());assert!(recover(&src,&out).is_err());
        fs::remove_dir_all(d).unwrap();
    }
    #[test]fn invalid_complete_line_excluded(){
        let d=temp();let src=d.join("raw.jsonl");fixture(&src,"{}\n");
        let r=prefix(&src,None).unwrap();assert_eq!(r["valid_records"],3);assert_eq!(r["excluded_suffix_bytes"],3);
        fs::remove_dir_all(d).unwrap();
    }
    #[test]fn resume_prefix_report_and_no_index_reuse(){
        let d=temp();let p=plan(60,"binance",8).unwrap();
        let first=d.join("segment-000000");fs::create_dir(&first).unwrap();
        fixture(&first.join("binance.jsonl"),"");
        assert_eq!(prior(&d,&p).unwrap(),(1,1));assert!(first.join("interrupted.json").exists());
        assert_eq!(prior(&d,&p).unwrap(),(1,1));
        fs::create_dir(d.join("segment-000002")).unwrap();assert!(segments(&d).is_err());
        fs::remove_dir_all(d).unwrap();
    }
    #[test]fn budget_and_exclusive_lock(){
        assert!(plan(60,"all",1).is_err());assert!(plan(60,"all",64).is_ok());
        let d=temp();let f=lock(&d).unwrap();assert!(lock(&d).is_err());drop(f);assert!(lock(&d).is_ok());
        assert_eq!(disk_usage(&d).unwrap(),0);fs::remove_dir_all(d).unwrap();
    }
}
