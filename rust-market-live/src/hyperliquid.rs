//! Hyperliquid native BTC perpetual, USDC collateral. Public observations only.
use super::{Archive, Counts, Result, MAX_FRAME, mono_ns, wall_ms};
use futures_util::{SinkExt, StreamExt};
use radar_market_core::Fixed;
use serde_json::{json,Value};
use std::{collections::HashSet,time::{Duration,Instant}};
use tokio::time::{timeout,interval,MissedTickBehavior};
use tokio_tungstenite::{connect_async,tungstenite::Message};
const URL:&str="wss://api.hyperliquid.xyz/ws";
const CHANNELS:[&str;3]=["l2Book","trades","activeAssetCtx"];
#[derive(Debug,PartialEq,Eq)]
enum Frame{Ack(usize),Book(u64),Trades,Context,Pong}
fn string<'a>(v:&'a Value,k:&str)->Result<&'a str>{
    v.get(k).and_then(Value::as_str).ok_or_else(||format!("missing HL {k}").into())
}
fn integer(v:&Value,k:&str)->Result<u64>{
    v.get(k).and_then(Value::as_u64).ok_or_else(||format!("invalid HL {k}").into())
}
fn positive(v:&Value,k:&str)->Result<Fixed>{
    let n=Fixed::parse(string(v,k)?).map_err(|_|"invalid HL price/size")?;
    if n.units()==0{return Err("nonpositive HL price/size".into());}Ok(n)
}
fn decimal(v:&Value,k:&str,signed:bool)->Result<()>{
    let s=string(v,k)?;
    if s.len()>128{return Err("oversize HL decimal".into());}
    let s=if signed{s.strip_prefix('-').unwrap_or(s)}else{s};
    let(a,b)=s.split_once('.').map_or((s,None),|(a,b)|(a,Some(b)));
    if a.is_empty()||!a.bytes().all(|c|c.is_ascii_digit())||b.is_some_and(|f|f.is_empty()||!f.bytes().all(|c|c.is_ascii_digit())){
        return Err("invalid HL decimal".into());
    }
    Ok(())
}
fn clock(v:&Value,now:u64)->Result<u64>{
    let t=integer(v,"time")?;
    if t>now.saturating_add(5000)||now.saturating_sub(t)>30000{return Err("HL timestamp out of range".into());}
    Ok(t)
}
fn coin(v:&Value)->Result<()>{
    if string(v,"coin")?!="BTC"{return Err("wrong HL coin".into());}Ok(())
}
fn side(v:&Value,bids:bool)->Result<Fixed>{
    let rows=v.as_array().ok_or("invalid HL book side")?;
    if rows.is_empty()||rows.len()>100{return Err("invalid HL book size".into());}
    let mut prev=None;let mut best=None;
    for r in rows{
        let p=positive(r,"px")?;
        positive(r,"sz")?;
        if integer(r,"n")?==0||prev.is_some_and(|q|if bids{p>=q}else{p<=q}){
            return Err("unordered or duplicate HL level".into());
        }
        best.get_or_insert(p);prev=Some(p);
    }
    best.ok_or_else(||"empty HL side".into())
}
fn decode(raw:&str,now:u64)->Result<Frame>{
    if raw.len()>MAX_FRAME{return Err("HL frame too large".into());}
    let v:Value=serde_json::from_str(raw)?;
    let ch=string(&v,"channel")?;
    if ch=="pong"{return Ok(Frame::Pong);}
    let d=v.get("data").ok_or("missing HL data")?;
    match ch{
        "subscriptionResponse"=>{
            if string(d,"method")?!="subscribe"{return Err("unexpected HL control".into());}
            let s=d.get("subscription").ok_or("missing HL subscription")?;
            coin(s)?;
            let i=CHANNELS.iter().position(|c|Some(*c)==s.get("type").and_then(Value::as_str)).ok_or("unknown HL ack")?;
            Ok(Frame::Ack(i))
        }
        "l2Book"=>{
            coin(d)?;let t=clock(d,now)?;
            let levels=d.get("levels").and_then(Value::as_array).ok_or("missing HL levels")?;
            if levels.len()!=2||side(&levels[0],true)?>=side(&levels[1],false)?{return Err("invalid or crossed HL book".into());}
            Ok(Frame::Book(t))
        }
        "trades"=>{
            let rows=d.as_array().ok_or("invalid HL trade batch")?;
            if rows.is_empty()||rows.len()>4096{return Err("invalid HL trade batch size".into());}
            let mut ids=HashSet::new();
            for r in rows{
                coin(r)?;let t=clock(r,now)?;
                let tid=integer(r,"tid")?;
                if !matches!(string(r,"side")?,"B"|"A")||!ids.insert((t,tid)){
                    return Err("invalid or duplicate HL trade".into());
                }
                positive(r,"px")?;positive(r,"sz")?;
            }
            Ok(Frame::Trades)
        }
        "activeAssetCtx"=>{
            coin(d)?;
            let c=d.get("ctx").ok_or("missing HL asset context")?;
            positive(c,"markPx")?;positive(c,"oraclePx")?;
            decimal(c,"funding",true)?;decimal(c,"openInterest",false)?;
            // Context has no documented event timestamp. Receipt time only.
            Ok(Frame::Context)
        }
        _=>Err("unknown HL channel".into())
    }
}
pub(super) async fn session(archive:&Archive,start:Instant,id:u64,counts:&mut Counts)->Result<()>{
    let(mut ws,_)=timeout(Duration::from_secs(10),connect_async(URL)).await??;
    for ch in CHANNELS{
        timeout(Duration::from_secs(4),ws.send(Message::Text(json!({"method":"subscribe","subscription":{"type":ch,"coin":"BTC"}}).to_string().into()))).await??;
    }
    let began=Instant::now();let mut ack=[false;3];
    let mut last_wall=None;let mut last_book=None;
    let mut ping:Option<Instant>=None;
    let mut heartbeat=interval(Duration::from_secs(25));
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);heartbeat.tick().await;
    let mut check=interval(Duration::from_millis(250));
    check.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut last_message=Instant::now();
    loop{
        tokio::select!{
            _=heartbeat.tick()=>{
                if ping.is_some(){return Err("HL pong timeout".into());}
                timeout(Duration::from_secs(2),ws.send(Message::Text(r#"{"method":"ping"}"#.into()))).await??;
                ping=Some(Instant::now());
            }
            _=check.tick()=>{
                if !ack.iter().all(|x|*x)&&began.elapsed()>=Duration::from_secs(10){return Err("HL ack timeout".into());}
                if ping.is_some_and(|p|p.elapsed()>=Duration::from_secs(5)){return Err("HL pong timeout".into());}
                if last_message.elapsed()>=Duration::from_secs(40){return Err("HL idle timeout".into());}
            }
            incoming=ws.next()=>{
                let m=incoming.ok_or("HL stream ended")??;
                last_message=Instant::now();
                let mono=mono_ns(start);let wall=wall_ms()?;
                if last_wall.is_some_and(|p|wall<p){return Err("HL wall clock backstep".into());}
                last_wall=Some(wall);
                match m{
                    Message::Text(raw)=>{
                        let _handling=archive.telemetry.handler(start,mono);
                        if raw.len()>MAX_FRAME{return Err("HL frame too large".into());}
                        archive.record("event",id,wall,mono,raw.as_str())?;
                        // Data can arrive before ack. Require all acks within deadline.
                        match decode(raw.as_str(),wall)?{
                            Frame::Ack(i)=>ack[i]=true,
                            Frame::Pong=>ping=None,
                            Frame::Book(t)=>{
                                if last_book.is_some_and(|p|t<p){return Err("HL book time regressed".into());}
                                last_book=Some(t);counts.depth+=1;
                            }
                            Frame::Trades=>counts.trade+=1,
                            Frame::Context=>{counts.mark+=1;counts.index+=1;counts.funding+=1;counts.oi+=1;}
                        }
                    }
                    Message::Ping(_)=>{timeout(Duration::from_secs(2),ws.flush()).await??;}
                    Message::Pong(_)=>{},
                    Message::Close(_)=>return Err("HL peer closed".into()),
                    _=>return Err("unexpected HL frame".into()),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    const B:&str=r#"{"channel":"l2Book","data":{"coin":"BTC","time":1000,"levels":[[{"px":"99","sz":"1","n":1}],[{"px":"101","sz":"2","n":2}]]}}"#;
    const T:&str=r#"{"channel":"trades","data":[{"coin":"BTC","side":"B","px":"100","sz":"0.1","time":1000,"tid":42}]}"#;
    const C:&str=r#"{"channel":"activeAssetCtx","data":{"coin":"BTC","ctx":{"markPx":"100","oraclePx":"99","funding":"-0.000000000123","openInterest":"1000.123456789"}}}"#;
    #[test]fn book_shape_clock_and_cross(){
        assert_eq!(decode(B,1000).unwrap(),Frame::Book(1000));
        assert!(decode(&B.replace("101","98"),1000).is_err());
        assert!(decode(B,40000).is_err());
        assert!(decode(&B.replace("BTC","ETH"),1000).is_err());
    }
    #[test]fn trades_composite_id(){
        assert_eq!(decode(T,1000).unwrap(),Frame::Trades);
        let mut v:Value=serde_json::from_str(T).unwrap();let r=v["data"][0].clone();
        v["data"].as_array_mut().unwrap().push(r);
        assert!(decode(&v.to_string(),1000).is_err());
        v["data"][1]["time"]=json!(1001);
        assert_eq!(decode(&v.to_string(),1001).unwrap(),Frame::Trades);
    }
    #[test]fn context_precision_and_control(){
        assert_eq!(decode(C,1000).unwrap(),Frame::Context);
        assert!(decode(&C.replace("1000.123456789","-1"),1000).is_err());
        assert!(decode(&C.replace("-0.000000000123","NaN"),1000).is_err());
        let a=r#"{"channel":"subscriptionResponse","data":{"method":"subscribe","subscription":{"type":"activeAssetCtx","coin":"BTC"}}}"#;
        assert_eq!(decode(a,1000).unwrap(),Frame::Ack(2));
        assert_eq!(decode(r#"{"channel":"pong"}"#,1000).unwrap(),Frame::Pong);
    }
}
