//! OKX USDT-margined perpetual raw capture, separate from spot.
use super::{Archive, Counts, Result, MAX_FRAME, mono_ns, wall_ms};
use super::okx::{side, ts, digits, positive};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::{collections::HashSet,time::{Duration,Instant}};
use tokio::time::timeout;
use tokio_tungstenite::{connect_async,tungstenite::Message};

const URL:&str="wss://ws.okx.com/ws/v5/public";
const INST:&str="BTC-USDT-SWAP";
const INDEX:&str="BTC-USDT";
const CHANNELS:[&str;6]=["books5","trades","mark-price","index-tickers","funding-rate","open-interest"];

#[derive(Debug,PartialEq,Eq)]
enum Frame { Ack(usize), Data(usize), Pong }

fn string<'a>(v:&'a Value,k:&str)->Result<&'a str>{
    v.get(k).and_then(Value::as_str).ok_or_else(||format!("missing OKX swap {k}").into())
}
fn instrument(ch:usize)->&'static str{if ch==3 {INDEX}else{INST}}

/// Exact lexical validation for high precision OI and signed funding.
/// No conversion to f64 or the eight-decimal price representation.
fn decimal(s:&str,signed:bool)->Result<()>{
    if s.len()>128{return Err("oversize OKX decimal".into());}
    let s=if signed {s.strip_prefix('-').unwrap_or(s)}else{s};
    let (whole,fraction)=s.split_once('.').map_or((s,None),|(a,b)|(a,Some(b)));
    if whole.is_empty()||!whole.bytes().all(|c|c.is_ascii_digit())
        ||fraction.is_some_and(|f|f.is_empty()||!f.bytes().all(|c|c.is_ascii_digit())){
        return Err("invalid OKX high precision decimal".into());
    }
    Ok(())
}

fn decode(raw:&str,now:u64)->Result<Frame>{
    if raw.len()>MAX_FRAME{return Err("OKX swap frame too large".into());}
    if raw=="pong"{return Ok(Frame::Pong);}
    let v:Value=serde_json::from_str(raw)?;
    let arg=v.get("arg").ok_or("missing OKX swap arg")?;
    let ch=CHANNELS.iter().position(|&c|Some(c)==arg.get("channel").and_then(Value::as_str)).ok_or("unexpected OKX swap channel")?;
    if string(arg,"instId")?!=instrument(ch){return Err("wrong OKX swap instrument".into());}
    if let Some(event)=v.get("event"){
        if event.as_str()!=Some("subscribe"){return Err("OKX swap subscription error".into());}
        return Ok(Frame::Ack(ch));
    }
    let data=v.get("data").and_then(Value::as_array).ok_or("missing OKX swap data")?;
    if data.is_empty()||data.len()>1000||(ch!=1&&data.len()!=1){return Err("invalid OKX swap batch".into());}
    let mut trade_ids=HashSet::new();
    for d in data{
        let stamp=string(d,"ts")?;
        // Preserve the original validation threshold. Record channel and signed
        // observed age so stale metric snapshots can be distinguished from trades.
        ts(stamp,now).map_err(|e|format!("OKX swap {} timestamp: {e}; age_ms={}",
            CHANNELS[ch],stamp.parse::<u64>().map(|t|(i128::from(now)-i128::from(t)).to_string()).unwrap_or_else(|_|"invalid".into())))?;
        if ch!=0&&string(d,"instId")?!=instrument(ch){return Err("wrong OKX swap row instrument".into());}
        if d.get("instType").is_some_and(|x|x.as_str()!=Some("SWAP")){return Err("wrong OKX swap market type".into());}
        match ch {
            0=>{
                if v.get("action").is_some_and(|x|x.as_str()!=Some("snapshot")){return Err("expected OKX swap books5 snapshot".into());}
                let b:Vec<[String;4]>=serde_json::from_value(d.get("bids").ok_or("missing bids")?.clone())?;
                let a:Vec<[String;4]>=serde_json::from_value(d.get("asks").ok_or("missing asks")?.clone())?;
                if side(&b,true)?>=side(&a,false)?{return Err("crossed OKX swap book".into());}
            }
            1=>{
                let id=digits(string(d,"tradeId")?)?;
                if !trade_ids.insert(id)||!matches!(string(d,"side")?,"buy"|"sell"){return Err("invalid OKX swap trade".into());}
                positive(string(d,"px")?)?;positive(string(d,"sz")?)?;
            }
            2=>{positive(string(d,"markPx")?)?;}
            3=>{positive(string(d,"idxPx")?)?;}
            4=>{
                decimal(string(d,"fundingRate")?,true)?;
                let current=digits(string(d,"fundingTime")?)?;
                let next=digits(string(d,"nextFundingTime")?)?;
                if current==0||next<=current{return Err("invalid funding interval".into());}
                if let Some(settled)=d.get("settFundingRate"){
                    let s=settled.as_str().ok_or("invalid settled funding field")?;
                    if !s.is_empty(){decimal(s,true)?;}
                }
            }
            5=>{
                for key in ["oi","oiCcy","oiUsd"]{decimal(string(d,key)?,false)?;}
            }
            _=>return Err("unknown OKX swap channel".into()),
        }
    }
    Ok(Frame::Data(ch))
}

pub(super) async fn session(archive:&Archive,start:Instant,id:u64,counts:&mut Counts)->Result<()>{
    let(mut ws,_)=timeout(Duration::from_secs(10),connect_async(URL)).await??;
    let args:Vec<_>=CHANNELS.iter().enumerate().map(|(i,ch)|json!({"channel":ch,"instId":instrument(i)})).collect();
    timeout(Duration::from_secs(5),ws.send(Message::Text(json!({"op":"subscribe","args":args}).to_string().into()))).await??;
    let began=Instant::now();
    let mut ack=[false;6];
    let mut ping:Option<Instant>=None;
    let mut last_wall=None;
    loop{
        let ready=ack.iter().all(|x|*x);
        if !ready&&began.elapsed()>=Duration::from_secs(10){return Err("OKX swap ack timeout".into());}
        if ping.is_some_and(|p|p.elapsed()>=Duration::from_secs(5)){return Err("OKX swap pong timeout".into());}
        let wait=if let Some(p)=ping {Duration::from_secs(5).saturating_sub(p.elapsed())}
            else if !ready{Duration::from_secs(10).saturating_sub(began.elapsed())}
            else{Duration::from_secs(15)};
        let incoming=match timeout(wait,ws.next()).await{
            Ok(x)=>x.ok_or("OKX swap stream ended")??,
            Err(_) if ping.is_some()||!ready=>return Err("OKX swap control timeout".into()),
            Err(_)=>{
                timeout(Duration::from_secs(2),ws.send(Message::Text("ping".into()))).await??;
                ping=Some(Instant::now());continue;
            }
        };
        let mono=mono_ns(start);let wall=wall_ms()?;
        if last_wall.is_some_and(|x|wall<x){return Err("OKX swap wall clock backstep".into());}
        last_wall=Some(wall);
        match incoming{
            Message::Text(raw)=>{
                        let _handling=archive.telemetry.handler(start,mono);
                if raw.len()>MAX_FRAME{return Err("OKX swap frame too large".into());}
                archive.record("event",id,wall,mono,raw.as_str())?;
                match decode(raw.as_str(),wall)?{
                    Frame::Ack(ch)=>ack[ch]=true,
                    Frame::Pong=>ping=None,
                    Frame::Data(ch) if ack[ch]=>match ch{
                        0=>counts.depth+=1,1=>counts.trade+=1,2=>counts.mark+=1,
                        3=>counts.index+=1,4=>counts.funding+=1,5=>counts.oi+=1,
                        _=>return Err("unknown OKX swap channel".into()),
                    },
                    _=>return Err("OKX swap data before ack".into()),
                }
            }
            Message::Ping(_)=>{timeout(Duration::from_secs(2),ws.flush()).await??;}
            Message::Pong(_)=>{},
            Message::Close(_)=>return Err("OKX swap peer closed".into()),
            _=>return Err("unexpected OKX swap frame".into()),
        }
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    fn msg(ch:usize,row:Value)->String{
        json!({"arg":{"channel":CHANNELS[ch],"instId":instrument(ch)},"data":[row]}).to_string()
    }
    #[test]fn oi_full_precision(){
        let m=msg(5,json!({"instId":INST,"instType":"SWAP","oi":"2216113.01000000309","oiCcy":"22161.1301000000309","oiUsd":"1939251795.54769270396321","ts":"1000"}));
        assert_eq!(decode(&m,1000).unwrap(),Frame::Data(5));
        assert!(decode(&m.replace("2216113.01000000309","-1"),1000).is_err());
        assert!(decode(&m.replace("SWAP\"","SPOT\""),1000).is_err());
    }
    #[test]fn funding_sign_and_precision(){
        let m=msg(4,json!({"instId":INST,"instType":"SWAP","fundingRate":"-0.0001875391284828","fundingTime":"2000","nextFundingTime":"3000","settFundingRate":"","ts":"1000"}));
        assert_eq!(decode(&m,1000).unwrap(),Frame::Data(4));
        assert!(decode(&m.replace("-0.0001875391284828","NaN"),1000).is_err());
        assert!(decode(&m.replace("3000","1000"),1000).is_err());
    }
    #[test]fn mark_and_index_separated(){
        let m=msg(2,json!({"instId":INST,"instType":"SWAP","markPx":"100","ts":"1000"}));
        let i=msg(3,json!({"instId":INDEX,"idxPx":"99","ts":"1000"}));
        assert_eq!(decode(&m,1000).unwrap(),Frame::Data(2));
        assert_eq!(decode(&i,1000).unwrap(),Frame::Data(3));
        assert!(decode(&i.replace("BTC-USDT","BTC-USDT-SWAP"),1000).is_err());
        let error=decode(&m,40000).unwrap_err().to_string();
        assert!(error.contains("mark-price"));assert!(error.contains("age_ms=39000"));
        let error=decode(&i,0).err();assert!(error.is_none());
        let future=i.replace("1000","7000");let error=decode(&future,1000).unwrap_err().to_string();
        assert!(error.contains("index-tickers"));assert!(error.contains("age_ms=-6000"));
    }
    #[test]fn snapshot_trade_and_ack(){
        let b=msg(0,json!({"bids":[["99","2","0","1"]],"asks":[["101","3","0","1"]],"ts":"1000"}));
        let t=msg(1,json!({"instId":INST,"tradeId":"10","px":"100","sz":"2","side":"buy","ts":"1000"}));
        assert_eq!(decode(&b,1000).unwrap(),Frame::Data(0));
        assert_eq!(decode(&t,1000).unwrap(),Frame::Data(1));
        assert!(decode(&b.replace("101","98"),1000).is_err());
        assert!(decode(&t.replace("BTC-USDT-SWAP","BTC-USDT"),1000).is_err());
        let a=json!({"event":"subscribe","arg":{"channel":"funding-rate","instId":INST}}).to_string();
        assert_eq!(decode(&a,1000).unwrap(),Frame::Ack(4));
        assert_eq!(decode("pong",1000).unwrap(),Frame::Pong);
    }
}
