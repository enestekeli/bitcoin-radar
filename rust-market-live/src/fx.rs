//! Independent stablecoin USD reference observations, never a fixed peg.
use super::{Result,wall_ms};
use radar_market_core::{Fixed,SCALE};
use serde_json::{json,Value};
use std::{fs::{File,OpenOptions},io::{BufRead,BufReader,BufWriter,Read,Write},path::Path,time::{Duration,Instant}};
const MAX_BODY:usize=64*1024;
const MAX_LINE:u64=1024*1024;
const MAX_FILE:u64=384*1024*1024;
const MAX_RTT:u64=1500;
const MAX_SKEW:u64=2000;
const MAX_AGE:u64=15000;
const MAX_SPREAD_BPS:u128=20;
const MAX_DISAGREE_BPS:u128=10;

#[derive(Clone,Copy)]
struct Spec{venue:&'static str,asset:&'static str,url:&'static str}
const SPECS:[Spec;4]=[
    Spec{venue:"kraken",asset:"USDT",url:"https://api.kraken.com/0/public/Ticker?pair=USDTUSD"},
    Spec{venue:"bitstamp",asset:"USDT",url:"https://www.bitstamp.net/api/v2/ticker/usdtusd/"},
    Spec{venue:"kraken",asset:"USDC",url:"https://api.kraken.com/0/public/Ticker?pair=USDCUSD"},
    Spec{venue:"bitstamp",asset:"USDC",url:"https://www.bitstamp.net/api/v2/ticker/usdcusd/"},
];
fn s<'a>(v:&'a Value,k:&str)->Result<&'a str>{v.get(k).and_then(Value::as_str).ok_or_else(||format!("invalid FX field {k}").into())}
fn u(v:&Value,k:&str)->Result<u64>{v.get(k).and_then(Value::as_u64).ok_or_else(||format!("invalid FX integer {k}").into())}
fn px(v:&Value)->Result<u64>{
    let n=Fixed::parse(v.as_str().ok_or("FX price must be text")?).map_err(|_|"unsupported FX price")?.units();
    if n==0{return Err("zero FX price".into());}Ok(n)
}
#[derive(Clone,Copy,Debug)]
struct Quote{bid:u64,ask:u64,received:u64,rtt:u64}
impl Quote{fn twice(self)->u128{self.bid as u128+self.ask as u128}}
fn parse(spec:Spec,raw:&str,received:u64,rtt:u64)->Result<Quote>{
    if raw.len()>MAX_BODY{return Err("FX body exceeds bound".into());}
    let v:Value=serde_json::from_str(raw)?;
    let(bid,ask)=if spec.venue=="kraken"{
        if v["error"].as_array().is_none_or(|a|!a.is_empty()){return Err("Kraken FX error".into());}
        let r=v["result"].as_object().ok_or("missing Kraken FX result")?;
        if r.len()!=1{return Err("unexpected Kraken FX pair count".into());}
        let(k,x)=r.iter().next().unwrap();
        let valid=match spec.asset{"USDT"=>matches!(k.as_str(),"USDTUSD"|"USDTZUSD"),"USDC"=>matches!(k.as_str(),"USDCUSD"|"USDCZUSD"),_=>false};
        if !valid{return Err("wrong Kraken FX symbol".into());}
        (px(&x["b"][0])?,px(&x["a"][0])?)
    }else{
        // The market is identified by the requested endpoint; if present,
        // pair metadata must also match. Do not treat last trade as quote time.
        if let Some(pair)=v.get("pair"){
            if pair.as_str()!=Some(if spec.asset=="USDT"{"USDT/USD"}else{"USDC/USD"}){return Err("wrong Bitstamp FX pair".into());}
        }
        (px(&v["bid"])?,px(&v["ask"])?)
    };
    if bid>ask{return Err("crossed FX quote".into());}
    Ok(Quote{bid,ask,received,rtt})
}
fn spread_ok(q:Quote)->bool{(q.ask-q.bid) as u128*20000<=q.twice()*MAX_SPREAD_BPS}
fn consensus(a:Quote,b:Quote,at:u64)->Result<u128>{
    for q in [a,b]{
        if q.received>at||at-q.received>MAX_AGE{return Err("FX receipt stale or in future".into());}
        if q.rtt>MAX_RTT{return Err("FX request too slow".into());}
        if !spread_ok(q){return Err("FX spread too wide".into());}
    }
    if a.received.abs_diff(b.received)>MAX_SKEW{return Err("FX source receipts too far apart".into());}
    let sum=a.twice()+b.twice();
    if a.twice().abs_diff(b.twice())*20000>sum*MAX_DISAGREE_BPS{return Err("FX sources disagree".into());}
    // Exact mean of both midpoints in units of 1/(4*SCALE) USD.
    Ok(sum)
}
async fn request(client:&reqwest::Client,spec:Spec)->Result<String>{
    let mut r=client.get(spec.url).send().await?.error_for_status()?;
    let mut data=Vec::new();
    while let Some(c)=r.chunk().await?{
        if c.len()>MAX_BODY-data.len(){return Err("FX response too large".into());}
        data.extend_from_slice(&c);
    }
    Ok(String::from_utf8(data)?)
}
async fn sample(client:&reqwest::Client,spec:Spec)->Result<Value>{
    let started=wall_ms()?;let mono=Instant::now();
    let response=request(client,spec).await;
    let received=wall_ms()?;let rtt=mono.elapsed().as_millis().min(u64::MAX as u128) as u64;
    let(raw,error)=match response{Ok(raw)=>(Some(raw),None),Err(e)=>(None,Some(e.to_string()))};
    Ok(json!({"venue":spec.venue,"asset":spec.asset,"url":spec.url,"started_wall_ms":started,
        "receipt_wall_ms":received,"rtt_ms":rtt,"raw":raw,"error":error}))
}
fn validated(r:&Value,spec:Spec)->Result<Quote>{
    if s(r,"venue")?!=spec.venue||s(r,"asset")?!=spec.asset||s(r,"url")?!=spec.url{return Err("FX source identity mismatch".into());}
    let started=u(r,"started_wall_ms")?;let received=u(r,"receipt_wall_ms")?;let rtt=u(r,"rtt_ms")?;
    if received<started||received.abs_diff(started.saturating_add(rtt))>100{return Err("FX local clock inconsistency".into());}
    if !r["error"].is_null(){return Err("FX request failed".into());}
    parse(spec,s(r,"raw")?,received,rtt)
}
fn round_value(rows:&[Value],asset:&str,at:u64)->Result<u128>{
    if rows.len()!=4{return Err("invalid FX sample count".into());}
    let offset=match asset{"USDT"=>0,"USDC"=>2,_=>return Err("unknown stablecoin".into())};
    consensus(validated(&rows[offset],SPECS[offset])?,validated(&rows[offset+1],SPECS[offset+1])?,at)
}
fn line(out:&mut impl Write,v:&Value)->Result<()>{
    let data=serde_json::to_vec(v)?;
    if data.len() as u64+1>MAX_LINE{return Err("FX record too large".into());}
    out.write_all(&data)?;out.write_all(b"\n")?;Ok(())
}
pub(super) async fn capture(output:&Path,rounds:u64)->Result<()>{
    let mut out=BufWriter::new(OpenOptions::new().create_new(true).write(true).open(output)?);
    let client=reqwest::Client::builder().timeout(Duration::from_secs(4)).redirect(reqwest::redirect::Policy::none()).build()?;
    line(&mut out,&json!({"version":1,"type":"fx_begin","rounds":rounds}))?;
    let(mut usdt,mut usdc)=(0u64,0u64);
    let mut previous=0u64;
    for i in 0..rounds{
        let(a,b,c,d)=tokio::join!(sample(&client,SPECS[0]),sample(&client,SPECS[1]),sample(&client,SPECS[2]),sample(&client,SPECS[3]));
        let rows=[a?,b?,c?,d?];let published=wall_ms()?;
        if published<previous||rows.iter().any(|r|r["receipt_wall_ms"].as_u64().is_none_or(|t|t>published||t<previous)){
            return Err("FX wall clock regression".into());
        }
        previous=published;
        usdt+=u64::from(round_value(&rows,"USDT",published).is_ok());
        usdc+=u64::from(round_value(&rows,"USDC",published).is_ok());
        line(&mut out,&json!({"version":1,"type":"fx_round","seq":i,"published_wall_ms":published,"samples":rows}))?;
        out.flush()?;
        if i+1<rounds{tokio::time::sleep(Duration::from_secs(5)).await;}
    }
    line(&mut out,&json!({"version":1,"type":"fx_end","rounds":rounds,"eligible_usdt_rounds":usdt,"eligible_usdc_rounds":usdc}))?;
    out.flush()?;out.get_ref().sync_all()?;
    println!("FX rounds={rounds} eligible_usdt={usdt} eligible_usdc={usdc}");
    if usdt==0||usdc==0{return Err("no corroborated FX observations for one or more assets".into());}Ok(())
}
fn lookup(input:&Path,asset:&str,at:u64)->Result<(u64,u128)>{
    if !matches!(asset,"USDT"|"USDC"){return Err("unknown stablecoin".into());}
    let mut r=BufReader::new(File::open(input)?);let mut bytes=0u64;let mut buf=Vec::new();
    let mut expected=None;let mut seen=0u64;let mut previous=0u64;let mut ended=false;
    let mut selected=None;let(mut usdt,mut usdc)=(0u64,0u64);
    loop{
        buf.clear();let n=r.by_ref().take(MAX_LINE+1).read_until(b'\n',&mut buf)?;
        if n==0{break;}bytes+=n as u64;
        if ended||bytes>MAX_FILE||n as u64>MAX_LINE||!buf.ends_with(b"\n"){return Err("invalid FX archive bounds".into());}
        let v:Value=serde_json::from_slice(&buf)?;
        if u(&v,"version")?!=1{return Err("unknown FX schema".into());}
        match s(&v,"type")?{
            "fx_begin" if expected.is_none()=>{let k=u(&v,"rounds")?;if !(1..=360).contains(&k){return Err("invalid FX round limit".into());}expected=Some(k);}
            "fx_round" if expected.is_some_and(|k|seen<k)=>{
                if u(&v,"seq")?!=seen{return Err("FX sequence mismatch".into());}
                let t=u(&v,"published_wall_ms")?;
                if t<previous{return Err("FX publication time regression".into());}
                let samples=v["samples"].as_array().ok_or("missing FX samples")?;
                if samples.len()!=4{return Err("wrong FX sample count".into());}
                for(i,x)in samples.iter().enumerate(){
                    let spec=SPECS[i];
                    if s(x,"venue")?!=spec.venue||s(x,"asset")?!=spec.asset||s(x,"url")?!=spec.url{return Err("FX source identity mismatch".into());}
                    let received=u(x,"receipt_wall_ms")?;
                    if received<previous||received>t{return Err("FX receipt order mismatch".into());}
                }
                previous=t;seen+=1;
                usdt+=u64::from(round_value(samples,"USDT",t).is_ok());
                usdc+=u64::from(round_value(samples,"USDC",t).is_ok());
                // Select latest completed round, including a failed round;
                // no fallback to an older quote after the source fails.
                if t<=at{selected=Some((t,round_value(samples,asset,at)));}
            }
            "fx_end" if expected==Some(seen)=>{
                if u(&v,"rounds")?!=seen||u(&v,"eligible_usdt_rounds")?!=usdt||u(&v,"eligible_usdc_rounds")?!=usdc{return Err("FX terminal mismatch".into());}
                ended=true;
            }
            _=>return Err("invalid FX lifecycle".into()),
        }
    }
    if !ended{return Err("incomplete FX archive".into());}
    let(t,x)=selected.ok_or("no earlier completed FX round")?;
    Ok((t,x?))
}
pub(super) fn quote(input:&Path,asset:&str,at:u64,amount:&str)->Result<()>{
    let(t,n)=lookup(input,asset,at)?;
    let q=Fixed::parse(amount).map_err(|_|"unsupported amount precision")?.units() as u128;
    let denominator=4*SCALE as u128;
    let product=q.checked_mul(n).ok_or("FX multiplication overflow")?;
    println!("{}",json!({"asset":asset,"requested_wall_ms":at,"fx_published_wall_ms":t,
        "amount":amount,"rate_usd":{"numerator":n.to_string(),"denominator":denominator.to_string()},
        "amount_usd":{"numerator":product.to_string(),"denominator":(denominator*SCALE as u128).to_string()},
        "scope":"corroborated REST quote midpoint reference, not executable price or exchange-time freshness proof"}));
    Ok(())
}
#[cfg(test)]
mod tests{
    use super::*;
    fn q(b:u64,a:u64,t:u64,rtt:u64)->Quote{Quote{bid:b,ask:a,received:t,rtt}}
    #[test]fn depeg_not_replaced_by_one(){
        let a=q(98_990_000,99_010_000,1000,10);
        let b=q(98_980_000,99_020_000,1001,10);
        assert_eq!(consensus(a,b,1001).unwrap(),396_000_000);
    }
    #[test]fn timing_spread_and_disagreement(){
        let a=q(100_000_000,100_000_000,1000,10);
        for b in [q(100_000_000,100_000_000,1002,10),q(100_000_000,100_000_000,1000,1501),
            q(99_000_000,101_000_000,1000,10),q(99_000_000,99_000_000,1000,10)]{
            assert!(consensus(a,b,1001).is_err());
        }
        assert!(consensus(a,a,16001).is_err());
    }
    #[test]fn source_identity_and_exact_quote(){
        let raw=r#"{"error":[],"result":{"USDTZUSD":{"a":["0.9999"],"b":["0.9998"]}}}"#;
        assert_eq!(parse(SPECS[0],raw,1000,1).unwrap().bid,99_980_000);
        assert!(parse(SPECS[2],raw,1000,1).is_err());
        assert!(parse(SPECS[1],r#"{"bid":"1.01","ask":"1.00"}"#,1000,1).is_err());
    }
    #[test]fn latest_failed_round_never_falls_back(){
        let p=std::env::temp_dir().join(format!("radar-fx-{}-{}.jsonl",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        let mut f=File::create(&p).unwrap();line(&mut f,&json!({"version":1,"type":"fx_begin","rounds":2})).unwrap();
        for i in 0..2{
            let t=1000+i*1000;
            let mut rows:Vec<_>=SPECS.iter().map(|spec|{
                let raw=if spec.venue=="kraken"{let k=format!("{}USD",spec.asset);json!({"error":[],"result":{(k):{"a":["1"],"b":["1"]}}}).to_string()}
                    else{json!({"bid":"1","ask":"1"}).to_string()};
                json!({"venue":spec.venue,"asset":spec.asset,"url":spec.url,"started_wall_ms":t-1,"receipt_wall_ms":t,"rtt_ms":1,"raw":raw,"error":null})
            }).collect();
            if i==1{rows[0]["error"]=json!("synthetic outage");}
            line(&mut f,&json!({"version":1,"type":"fx_round","seq":i,"published_wall_ms":t,"samples":rows})).unwrap();
        }
        f.flush().unwrap();assert!(lookup(&p,"USDT",1500).is_err());
        line(&mut f,&json!({"version":1,"type":"fx_end","rounds":2,"eligible_usdt_rounds":1,"eligible_usdc_rounds":2})).unwrap();drop(f);
        assert_eq!(lookup(&p,"USDT",1500).unwrap(),(1000,400_000_000));
        assert!(lookup(&p,"USDT",2000).is_err());
        assert!(lookup(&p,"USDC",999).is_err());
        std::fs::remove_file(p).unwrap();
    }
}
