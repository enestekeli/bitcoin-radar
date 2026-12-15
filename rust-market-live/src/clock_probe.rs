//! Public REST clock diagnostics. No clock adjustment, no inferred one-way latency.
use super::{Result,wall_ms,mono_ns};
use futures_util::future::join_all;
use serde_json::{json,Value};
use std::{fs::OpenOptions,io::Write,path::Path,time::{Duration,Instant}};
const CAP:usize=64*1024;
#[derive(Clone,Copy,Debug)]
struct Endpoint{key:&'static str,url:&'static str,precision:u64}
const SOURCES:[Endpoint;6]=[
    Endpoint{key:"binance_spot",url:"https://data-api.binance.vision/api/v3/time",precision:1},
    Endpoint{key:"binance_futures",url:"https://fapi.binance.com/fapi/v1/time",precision:1},
    Endpoint{key:"okx",url:"https://www.okx.com/api/v5/public/time",precision:1},
    Endpoint{key:"bybit",url:"https://api.bybit.com/v5/market/time",precision:1},
    Endpoint{key:"kraken",url:"https://api.kraken.com/0/public/Time",precision:1000},
    Endpoint{key:"deribit",url:"https://www.deribit.com/api/v2/public/get_time",precision:1},
];
fn uint(v:&Value)->Result<u64>{if let Some(n)=v.as_u64(){return Ok(n);}
    let s=v.as_str().ok_or("missing integer timestamp")?;
    if s.is_empty()||s.len()>20||!s.bytes().all(|b|b.is_ascii_digit()){return Err("invalid timestamp digits".into());}Ok(s.parse()?)
}
fn server(ep:Endpoint,v:&Value)->Result<u64>{
    let ms=match ep.key{
        "binance_spot"|"binance_futures"=>uint(&v["serverTime"])?,
        "okx"=>{if v["code"]!="0"||v["data"].as_array().is_none_or(|a|a.len()!=1){return Err("OKX time response rejected".into());}uint(&v["data"][0]["ts"])?},
        "bybit"=>{if v["retCode"]!=0{return Err("Bybit time response rejected".into());}
            uint(&v["result"]["timeNano"])?/1_000_000},
        "kraken"=>{if v["error"].as_array().is_none_or(|a|!a.is_empty()){return Err("Kraken time response rejected".into());}
            uint(&v["result"]["unixtime"])?.checked_mul(1000).ok_or("Kraken time overflow")?},
        "deribit"=>{if v.get("error").is_some()||v["jsonrpc"]!="2.0"{return Err("Deribit time response rejected".into());}uint(&v["result"])?},
        _=>return Err("unknown clock endpoint".into())
    };
    if !(1_500_000_000_000..=4_000_000_000_000).contains(&ms){return Err("implausible provider epoch".into());}Ok(ms)
}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
struct Bound{low:i64,high:i64}
fn bound(ep:Endpoint,remote:u64,before:u64,after:u64,rtt_ns:u64)->Result<Bound>{
    if after<before||rtt_ns>2_000_000_000{return Err("clock probe backstep or slow response".into());}
    if ((after-before) as i128-rtt_ns as i128/1_000_000).abs()>20{return Err("local wall vs monotonic discontinuity".into());}
    // Conservative +/- provider quantization and +/- local ms truncation.
    // Assumes timestamp generated during the request, not a cached reply.
    let low=remote as i128-after as i128-ep.precision as i128-1;
    let high=remote as i128-before as i128+ep.precision as i128+1;
    if low.abs()>60_000||high.abs()>60_000{return Err("offset exceeds diagnostic range".into());}
    Ok(Bound{low:low as i64,high:high as i64})
}
async fn sample(client:&reqwest::Client,ep:Endpoint,origin:Instant,round:u64)->Value{
    let before=wall_ms();let began=mono_ns(origin);
    let mut raw=Value::Null;let mut http=None;let mut age=None::<String>;
    let body:Result<Vec<u8>>=async{
        let req=if ep.key=="deribit"{
            client.post(ep.url).header("Content-Type","application/json")
                .body(r#"{"jsonrpc":"2.0","id":1,"method":"public/get_time","params":{}}"#)
        }else{client.get(ep.url)};
        let mut res=req.header("Cache-Control","no-cache, no-store").send().await?;
        http=Some(res.status().as_u16());age=res.headers().get("age").map(|h|h.to_str().unwrap_or("invalid").to_owned());
        res=res.error_for_status()?;
        let mut b=Vec::new();while let Some(c)=res.chunk().await?{
            if c.len()>CAP-b.len(){return Err("clock body too large".into());}b.extend_from_slice(&c);
        }Ok(b)
    }.await;
    let ended=mono_ns(origin);let after=wall_ms();let rtt=ended.saturating_sub(began);
    let result:Result<(u64,Bound)>= (||{
        let b=body?;raw=serde_json::from_slice(&b)?;
        if age.as_deref().is_some_and(|a|a!="0"){return Err("cached response or invalid Age header".into());}
        if ep.key=="deribit"&&raw["id"]!=1{return Err("Deribit response id mismatch".into());}
        let time=server(ep,&raw)?;
        let b=bound(ep,time,*before.as_ref().map_err(|_|"local start clock failed")?,*after.as_ref().map_err(|_|"local end clock failed")?,rtt)?;
        Ok((time,b))
    })();
    let (time,offset,error)=match result{
        Ok((t,b))=>(Some(t),json!({"low_ms":b.low,"high_ms":b.high,"width_ms":b.high-b.low}),None),
        Err(e)=>(None,Value::Null,Some(e.to_string().chars().take(512).collect::<String>())),
    };
    json!({"round":round,"source":ep.key,"url":ep.url,"provider_resolution_ms":ep.precision,
        "start_wall_ms":before.ok(),"end_wall_ms":after.ok(),"start_mono_ns":began,"end_mono_ns":ended,
        "rtt_ns":rtt,"http_status":http,"http_age":age,"provider_time_ms":time,"offset_server_minus_host":offset,"error":error,"raw":raw})
}
fn summarize(ep:Endpoint,samples:&[Value])->Value{
    let good:Vec<_>=samples.iter().filter(|r|r["source"]==ep.key&&r["error"].is_null()).collect();
    let min_rtt=good.iter().min_by_key(|v|v["rtt_ns"].as_u64().unwrap_or(u64::MAX));
    let lo=good.iter().filter_map(|r|r["offset_server_minus_host"]["low_ms"].as_i64()).max();
    let hi=good.iter().filter_map(|r|r["offset_server_minus_host"]["high_ms"].as_i64()).min();
    let last_good=samples.iter().rev().find(|r|r["source"]==ep.key).is_some_and(|r|r["error"].is_null());
    let common=lo.zip(hi).filter(|(l,h)|l<=h);
    let usable=good.len()>=3&&last_good&&common.is_some()&&ep.precision==1;
    json!({"source":ep.key,"successful_probes":good.len(),"latest_probe_ok":last_good,"provider_resolution_ms":ep.precision,
        "minimum_rtt_ns":min_rtt.map(|r|r["rtt_ns"].clone()),"min_rtt_probe_round":min_rtt.map(|r|r["round"].clone()),
        "consistent_interval":common.map(|(l,h)|json!({"low_ms":l,"high_ms":h,"width_ms":h-l})),
        "diagnostic_offset_available":usable,
        "status":if usable{"consistent_rest_probe"}else if ep.precision>1&&common.is_some(){"coarse_only"}else{"unavailable_or_inconsistent"}})
}
pub(super) async fn run(path:&Path,rounds:u64)->Result<()>{
    if !(3..=30).contains(&rounds){return Err("clock rounds out of range".into());}
    let mut f=OpenOptions::new().create_new(true).write(true).open(path)?;
    let client=reqwest::Client::builder().timeout(Duration::from_secs(4)).redirect(reqwest::redirect::Policy::none()).build()?;
    let origin=Instant::now();let mut samples=Vec::new();
    let initial=wall_ms()?;
    for r in 1..=rounds{
        let batch=join_all(SOURCES.iter().copied().map(|ep|sample(&client,ep,origin,r))).await;
        samples.extend(batch);
        if r<rounds{tokio::time::sleep(Duration::from_secs(1)).await;}
    }
    let final_wall=wall_ms()?;let elapsed=mono_ns(origin);
    let wall_stable=((final_wall as i128-initial as i128)-elapsed as i128/1_000_000).abs()<=20;
    let sources:Vec<_>=SOURCES.iter().copied().map(|ep|summarize(ep,&samples)).collect();
    let usable=wall_stable&&sources.iter().any(|s|s["diagnostic_offset_available"]==true);
    let report=json!({"version":1,"rounds":rounds,"start_wall_ms":initial,"end_wall_ms":final_wall,
        "elapsed_mono_ns":elapsed,"local_wall_stable_over_run":wall_stable,"some_rest_diagnostics_available":usable,
        "sources":sources,"samples":samples,"unsupported":["coinbase","hyperliquid"],
        "scope":"REST clock observation only; offset interval conditional on uncached timestamp generated inside request; REST and market event clocks may differ; not a correction or one-way latency"});
    serde_json::to_writer_pretty(&mut f,&report)?;f.write_all(b"\n")?;f.sync_all()?;
    println!("{}",serde_json::to_string_pretty(&report)?);
    if !usable{return Err("no usable clock diagnostics; report retained".into());}Ok(())
}
#[cfg(test)]
mod tests{
    use super::*;
    const T:u64=1_700_000_000_000;
    #[test]fn strict_parsers(){
        assert_eq!(server(SOURCES[0],&json!({"serverTime":T})).unwrap(),T);
        assert_eq!(server(SOURCES[2],&json!({"code":"0","data":[{"ts":T.to_string()}]})).unwrap(),T);
        assert_eq!(server(SOURCES[3],&json!({"retCode":0,"result":{"timeNano":(T*1_000_000).to_string()}})).unwrap(),T);
        assert_eq!(server(SOURCES[4],&json!({"error":[],"result":{"unixtime":T/1000}})).unwrap(),T);
        assert_eq!(server(SOURCES[5],&json!({"jsonrpc":"2.0","result":T})).unwrap(),T);
        assert!(server(SOURCES[3],&json!({"retCode":1,"result":{"timeNano":"1700000000000000000"}})).is_err());
        assert!(server(SOURCES[0],&json!({"serverTime":0})).is_err());
    }
    #[test]fn conditional_bounds(){
        assert_eq!(bound(SOURCES[0],T+30,T,T+40,40_000_000).unwrap(),Bound{low:-12,high:32});
        assert!(bound(SOURCES[0],T,T+1,T,1_000_000).is_err());
        assert!(bound(SOURCES[0],T,T,T+80,1_000_000).is_err());
        assert!(bound(SOURCES[0],T,T,T+3000,3_000_000_000).is_err());
        assert!(bound(SOURCES[4],T,T,T+20,20_000_000).unwrap().high>=1000);
    }
    #[test]fn intersection_and_latest_failure(){
        let ep=SOURCES[0];
        let row=|l,h|json!({"source":ep.key,"rtt_ns":1,"round":1,"error":null,"offset_server_minus_host":{"low_ms":l,"high_ms":h}});
        let mut a=vec![row(-10,30),row(0,40),row(5,20)];
        assert_eq!(summarize(ep,&a)["consistent_interval"]["low_ms"],5);
        assert_eq!(summarize(ep,&a)["diagnostic_offset_available"],true);
        a.push(row(50,60));assert_eq!(summarize(ep,&a)["diagnostic_offset_available"],false);
        a.pop();a.push(json!({"source":ep.key,"error":"timeout"}));
        assert_eq!(summarize(ep,&a)["diagnostic_offset_available"],false);
    }
}
