//! Public BTC-settled options catalog and chain summary pilot.
//! Deribit documents summary open interest as delayed by 8 hours.
use super::{Archive,Counts,Result,mono_ns,wall_ms};
use serde_json::Value;
use std::{collections::HashSet,time::{Duration,Instant}};
use tokio::time::{sleep,timeout};

const ROOT:&str="https://www.deribit.com/api/v2/public/";
const MAX_BODY:usize=3*1024*1024;
const MAX_ROWS:usize=20_000;
const OI_DELAY_SECONDS:u64=28_800;

fn text<'a>(v:&'a Value,k:&str)->Result<&'a str>{
    v.get(k).and_then(Value::as_str).ok_or_else(||format!("missing Deribit {k}").into())
}
fn integer(v:&Value,k:&str)->Result<u64>{
    v.get(k).and_then(Value::as_u64).ok_or_else(||format!("invalid Deribit {k}").into())
}
fn nonnegative(v:&Value,k:&str,positive:bool)->Result<()>{
    // serde_json arbitrary_precision is enabled. Validate numeric syntax
    // without rounding or converting to floating point.
    let n=v.get(k).and_then(Value::as_number).ok_or_else(||format!("invalid Deribit number {k}"))?;
    let s=n.to_string();
    if s.len()>128||s.starts_with('-'){return Err("negative or oversized Deribit number".into());}
    let mantissa=s.split(['e','E']).next().ok_or("invalid number")?;
    if positive&&!mantissa.bytes().any(|b|matches!(b,b'1'..=b'9')){return Err("zero Deribit number".into());}
    Ok(())
}
fn rows(v:&Value)->Result<&Vec<Value>>{
    if v.get("error").is_some()||v.get("jsonrpc").and_then(Value::as_str)!=Some("2.0"){return Err("Deribit RPC error".into());}
    let r=v.get("result").and_then(Value::as_array).ok_or("missing Deribit result")?;
    if r.is_empty()||r.len()>MAX_ROWS{return Err("invalid Deribit row count".into());}
    Ok(r)
}
fn name(v:&Value)->Result<&str>{
    let n=text(v,"instrument_name")?;
    if n.len()>100||!n.starts_with("BTC-")||!(n.ends_with("-C")||n.ends_with("-P")){
        return Err("unexpected BTC option identity".into());
    }
    Ok(n)
}
fn catalog(raw:&str)->Result<HashSet<String>>{
    let v:Value=serde_json::from_str(raw)?;
    let mut known=HashSet::new();
    for r in rows(&v)?{
        let n=name(r)?;
        if text(r,"kind")?!="option"||text(r,"base_currency")?!="BTC"||text(r,"settlement_currency")?!="BTC"{
            return Err("wrong Deribit option market".into());
        }
        let kind=text(r,"option_type")?;
        if !(kind=="call"&&n.ends_with("-C")||kind=="put"&&n.ends_with("-P")){
            return Err("Deribit option type mismatch".into());
        }
        if integer(r,"expiration_timestamp")?<=integer(r,"creation_timestamp")?{
            return Err("invalid Deribit option lifetime".into());
        }
        nonnegative(r,"strike",true)?;nonnegative(r,"contract_size",true)?;
        if !known.insert(n.to_owned()){return Err("duplicate Deribit instrument".into());}
    }
    Ok(known)
}
fn chain(raw:&str,known:&HashSet<String>)->Result<u64>{
    let v:Value=serde_json::from_str(raw)?;
    let mut seen=HashSet::new();
    for r in rows(&v)?{
        let n=name(r)?;
        if !known.contains(n)||!seen.insert(n){return Err("unknown or duplicate Deribit option".into());}
        if text(r,"base_currency")?!="BTC"{return Err("wrong Deribit summary base".into());}
        integer(r,"creation_timestamp")?;
        for k in ["mark_price","mark_iv","open_interest","volume"]{nonnegative(r,k,false)?;}
        for k in ["bid_price","ask_price","mid_price","last"]{
            if r.get(k).is_some_and(|x|!x.is_null()){nonnegative(r,k,false)?;}
        }
        // Null and zero quotes are retained; no synthetic mid or live OI.
    }
    Ok(seen.len() as u64)
}
fn transport_kind(e:&reqwest::Error)->&'static str{
    if e.is_timeout(){"timeout"}else if e.is_connect(){"connect"}else if e.is_redirect(){"redirect"}else if e.is_body(){"body"}else{"transport"}
}
fn http_kind(status:reqwest::StatusCode)->&'static str{
    match status.as_u16(){401|403|451=>"access_denied",429=>"rate_limited",500..=599=>"server_error",_=>"http_error"}
}
// First failed session waits 2s, then 4/8/16/32/60s; bounded even for persistent errors.
// Only a successfully validated chain resets the streak in the supervisor.
pub(super) fn retry_delay(streak:u32)->Duration{
    Duration::from_secs((2u64 << streak.saturating_sub(1).min(5)).min(60))
}
async fn fetch(client:&reqwest::Client,method:&str)->Result<String>{
    let url=format!("{ROOT}{method}");
    timeout(Duration::from_secs(8),async{
        let mut r=client.get(url).query(&[("currency","BTC"),("kind","option")]).send().await
            .map_err(|e|format!("Deribit {method} request {}: {e}",transport_kind(&e)))?;
        let status=r.status();
        if !status.is_success(){return Err(format!("Deribit {method} {} HTTP {}",http_kind(status),status.as_u16()).into());}
        let mut bytes=Vec::new();
        while let Some(chunk)=r.chunk().await.map_err(|e|format!("Deribit {method} response {}: {e}",transport_kind(&e)))?{
            if chunk.len()>MAX_BODY-bytes.len(){return Err(format!("Deribit {method} body too large").into());}
            bytes.extend_from_slice(&chunk);
        }
        String::from_utf8(bytes).map_err(|e|format!("Deribit {method} invalid UTF-8: {e}").into())
    }).await.map_err(|_|format!("Deribit {method} total request timeout (8s)"))?
}
pub(super) async fn session(client:&reqwest::Client,archive:&Archive,start:Instant,id:u64,counts:&mut Counts)->Result<()>{
    let mut known=HashSet::new();let mut refresh=None;
    let mut last_wall=None;
    loop{
        if refresh.is_none_or(|t:Instant|t.elapsed()>=Duration::from_secs(300)){
            let raw=fetch(client,"get_instruments").await?;
            let wall=wall_ms()?;
            if last_wall.is_some_and(|p|wall<p){return Err("Deribit wall clock backstep".into());}
            last_wall=Some(wall);
            archive.record("option_catalog",id,wall,mono_ns(start),&raw)?;
            known=catalog(&raw)?;
            counts.option_catalog+=1;refresh=Some(Instant::now());
        }
        let raw=fetch(client,"get_book_summary_by_currency").await?;
        let wall=wall_ms()?;
        if last_wall.is_some_and(|p|wall<p){return Err("Deribit wall clock backstep".into());}
        last_wall=Some(wall);
        archive.record("option_chain",id,wall,mono_ns(start),&raw)?;
        let n=chain(&raw,&known)?;
        counts.option_chain+=1;counts.option_rows+=n;
        // Delayed OI is documented, not estimated from local clocks.
        debug_assert_eq!(OI_DELAY_SECONDS,28800);
        sleep(Duration::from_secs(30)).await;
    }
}
#[cfg(test)]
mod tests{
    use super::*;
    const I:&str=r#"{"jsonrpc":"2.0","result":[{"instrument_name":"BTC-25DEC26-100000-C","kind":"option","base_currency":"BTC","settlement_currency":"BTC","option_type":"call","expiration_timestamp":2000,"creation_timestamp":1000,"strike":100000,"contract_size":1}]}"#;
    const C:&str=r#"{"jsonrpc":"2.0","result":[{"instrument_name":"BTC-25DEC26-100000-C","base_currency":"BTC","creation_timestamp":1000,"mark_price":0.012345678901,"mark_iv":40.1,"open_interest":123.456,"volume":0,"bid_price":null,"ask_price":0.02}]}"#;
    #[test]fn instrument_identity(){
        assert_eq!(catalog(I).unwrap().len(),1);
        assert!(catalog(&I.replace("call","put")).is_err());
        assert!(catalog(&I.replace("2000","500")).is_err());
        assert!(catalog(&I.replace("100000,\"contract_size","0,\"contract_size")).is_err());
    }
    #[test]fn chain_precision_and_nullable_quotes(){
        let k=catalog(I).unwrap();
        assert_eq!(chain(C,&k).unwrap(),1);
        assert!(chain(&C.replace("123.456","-1"),&k).is_err());
        assert!(chain(&C.replace("100000-C","110000-C"),&k).is_err());
        assert!(chain(r#"{"jsonrpc":"2.0","error":{"code":1}}"#,&k).is_err());
    }
    #[test]fn retry_and_http_classification(){
        let expected=[2,4,8,16,32,60,60];
        for (i,seconds) in expected.into_iter().enumerate(){assert_eq!(retry_delay(i as u32+1).as_secs(),seconds);}
        assert_eq!(retry_delay(u32::MAX).as_secs(),60);
        assert_eq!(http_kind(reqwest::StatusCode::TOO_MANY_REQUESTS),"rate_limited");
        assert_eq!(http_kind(reqwest::StatusCode::FORBIDDEN),"access_denied");
        assert_eq!(http_kind(reqwest::StatusCode::UNAVAILABLE_FOR_LEGAL_REASONS),"access_denied");
        assert_eq!(http_kind(reqwest::StatusCode::BAD_GATEWAY),"server_error");
    }
    #[test]fn duplicate_and_delay(){
        let mut v:Value=serde_json::from_str(C).unwrap();
        let row=v["result"][0].clone();v["result"].as_array_mut().unwrap().push(row);
        assert!(chain(&v.to_string(),&catalog(I).unwrap()).is_err());
        assert_eq!(OI_DELAY_SECONDS,28800);
    }
}
