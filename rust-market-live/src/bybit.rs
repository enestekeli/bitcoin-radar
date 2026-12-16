//! Bybit public spot top-of-book and trades: raw capture, not full depth.
use super::{Archive, Counts, Result, MAX_FRAME, mono_ns, wall_ms};
use futures_util::{SinkExt, StreamExt};
use radar_market_core::Fixed;
use serde::Deserialize;
use serde_json::{json, Value};
use std::{collections::HashSet,time::{Duration,Instant}};
use tokio::time::{timeout,interval,MissedTickBehavior};
use tokio_tungstenite::{connect_async,tungstenite::Message};

const URL:&str="wss://stream.bybit.com/v5/public/spot";
const LINEAR_URL:&str="wss://stream.bybit.com/v5/public/linear";
const TICKER:&str="tickers.BTCUSDT";
const LIQ:&str="allLiquidation.BTCUSDT";
const BOOK:&str="orderbook.1.BTCUSDT";
const TRADES:&str="publicTrade.BTCUSDT";
const REQ:&str="radar-spot";
#[derive(Debug,PartialEq,Eq)]
enum Frame { Ack, Pong, Book, Trades, Ticker { snapshot:bool, mark:bool, index:bool, funding:bool, oi:bool }, Liquidations }

#[derive(Deserialize)]
struct Book { s:String,b:Vec<[String;2]>,a:Vec<[String;2]>,u:u64,seq:u64 }
#[derive(Deserialize)]
struct Trade {
    #[serde(rename="T")] ts:u64,
    s:String,
    #[serde(rename="S")] side:String,
    v:String,p:String,i:String,
}
fn positive(s:&str)->Result<Fixed>{
    let n=Fixed::parse(s).map_err(|_|"invalid Bybit decimal")?;
    if n.units()==0{return Err("nonpositive Bybit decimal".into());}
    Ok(n)
}
fn timestamp(ts:u64,now:u64)->Result<()>{
    if ts>now.saturating_add(5000)||now.saturating_sub(ts)>30000{return Err("Bybit timestamp out of range".into());}
    Ok(())
}
fn decimal(s:&str,signed:bool)->Result<()> {
    if s.len()>128{return Err("Bybit decimal too long".into());}
    let s=if signed{s.strip_prefix('-').unwrap_or(s)}else{s};
    let (a,b)=s.split_once('.').map_or((s,None),|(a,b)|(a,Some(b)));
    if a.is_empty()||!a.bytes().all(|x|x.is_ascii_digit())||b.is_some_and(|x|x.is_empty()||!x.bytes().all(|c|c.is_ascii_digit())){
        return Err("invalid Bybit exact decimal".into());
    }
    Ok(())
}
fn text<'a>(v:&'a Value,k:&str)->Result<&'a str>{
    v.get(k).and_then(Value::as_str).ok_or_else(||format!("invalid Bybit {k}").into())
}
fn uint(v:&Value)->Result<u64>{
    if let Some(n)=v.as_u64(){return Ok(n);}
    let s=v.as_str().ok_or("invalid Bybit timestamp type")?;
    if s.is_empty()||!s.bytes().all(|b|b.is_ascii_digit()){return Err("invalid Bybit timestamp".into());}
    Ok(s.parse()?)
}
fn decode_mode(raw:&str,now:u64,linear:bool)->Result<Frame>{
    if raw.len()>MAX_FRAME{return Err("Bybit frame too large".into());}
    let v:Value=serde_json::from_str(raw)?;
    if let Some(op)=v.get("op"){
        return match op.as_str(){
            Some("subscribe") if v.get("success").and_then(Value::as_bool)==Some(true)
                && v.get("req_id").and_then(Value::as_str)==Some(REQ)=>Ok(Frame::Ack),
            Some("ping") if v.get("success").and_then(Value::as_bool)==Some(true)
                && v.get("ret_msg").and_then(Value::as_str)==Some("pong")=>Ok(Frame::Pong),
            Some("pong")=>Ok(Frame::Pong),
            _=>Err("Bybit control or subscription error".into()),
        };
    }
    let kind=text(&v,"type")?;
    let topic=text(&v,"topic")?;
    if kind!="snapshot"&&!(linear&&topic==TICKER&&kind=="delta"){return Err("unexpected Bybit frame type".into());}
    timestamp(uint(v.get("ts").ok_or("missing Bybit ts")?)?,now)?;
    let data=v.get("data").ok_or("missing Bybit data")?;
    match v.get("topic").and_then(Value::as_str){
        Some(TICKER) if linear=>{
            if text(data,"symbol")?!="BTCUSDT"{return Err("wrong Bybit ticker symbol".into());}
            let snapshot=kind=="snapshot";
            for k in ["markPrice","indexPrice","fundingRate","openInterest","openInterestValue","nextFundingTime"]{
                if snapshot&&data.get(k).is_none(){return Err("incomplete Bybit ticker snapshot".into());}
            }
            for k in ["markPrice","indexPrice"]{
                if data.get(k).is_some(){positive(text(data,k)?)?;}
            }
            for k in ["openInterest","openInterestValue","singleOpenInterest","singleOpenInterestValue"]{
                if data.get(k).is_some(){decimal(text(data,k)?,false)?;}
            }
            if data.get("fundingRate").is_some(){decimal(text(data,"fundingRate")?,true)?;}
            if let Some(t)=data.get("nextFundingTime"){if uint(t)?==0{return Err("invalid next funding time".into());}}
            Ok(Frame::Ticker{snapshot,mark:data.get("markPrice").is_some(),index:data.get("indexPrice").is_some(),
                funding:data.get("fundingRate").is_some(),oi:data.get("openInterest").is_some()})
        }
        Some(LIQ) if linear=>{
            let rows=data.as_array().ok_or("invalid liquidation batch")?;
            if rows.is_empty()||rows.len()>4096{return Err("invalid liquidation batch size".into());}
            for r in rows{
                if text(r,"s")?!="BTCUSDT"||!matches!(text(r,"S")?,"Buy"|"Sell"){
                    return Err("invalid liquidation position side".into());
                }
                timestamp(uint(r.get("T").ok_or("missing liquidation time")?)?,now)?;
                positive(text(r,"v")?)?;positive(text(r,"p")?)?;
            }
            Ok(Frame::Liquidations)
        }
        Some(BOOK)=>{
            let b:Book=serde_json::from_value(data.clone())?;
            if b.s!="BTCUSDT"||b.b.len()!=1||b.a.len()!=1||b.u==0||b.seq==0{
                return Err("invalid Bybit level-one snapshot".into());
            }
            let bid=positive(&b.b[0][0])?;
            let ask=positive(&b.a[0][0])?;
            positive(&b.b[0][1])?;positive(&b.a[0][1])?;
            if bid>=ask{return Err("crossed Bybit book".into());}
            Ok(Frame::Book)
        }
        Some(TRADES)=>{
            let trades:Vec<Trade>=serde_json::from_value(data.clone())?;
            if trades.is_empty()||trades.len()>1024{return Err("invalid Bybit trade batch size".into());}
            let mut ids=HashSet::new();
            let mut prev=None;
            for t in &trades{
                if t.s!="BTCUSDT"||!matches!(t.side.as_str(),"Buy"|"Sell")
                    ||t.i.is_empty()||t.i.len()>128||!ids.insert(t.i.as_str()){
                    return Err("invalid or duplicate Bybit trade".into());
                }
                if prev.is_some_and(|p|t.ts<p){return Err("unsorted Bybit trade batch".into());}
                prev=Some(t.ts);
                timestamp(t.ts,now)?;positive(&t.p)?;positive(&t.v)?;
            }
            Ok(Frame::Trades)
        }
        _=>Err("unexpected Bybit topic".into())
    }
}

// Valid data can race the subscription acknowledgement. Raw frames have already
// been archived with original receipt times; only their validated counts are staged.
// No market counts escape a rejected, expired or unacknowledged subscription.
const PRE_ACK_FRAMES:usize=4096;
#[derive(Default)]
struct Subscription{
    ack:bool,ticker_ready:bool,pending:Counts,pending_frames:usize,
}
impl Subscription{
    fn frame(&mut self,frame:Frame,counts:&mut Counts)->Result<()>{
        if frame==Frame::Ack{
            if !self.ack{
                counts.depth+=self.pending.depth;counts.trade+=self.pending.trade;
                counts.mark+=self.pending.mark;counts.index+=self.pending.index;
                counts.funding+=self.pending.funding;counts.oi+=self.pending.oi;
                counts.liquidation+=self.pending.liquidation;
                self.pending=Counts::default();self.pending_frames=0;self.ack=true;
            }
            return Ok(());
        }
        if frame==Frame::Pong{return Ok(());}
        if !self.ack&&self.pending_frames>=PRE_ACK_FRAMES{return Err("Bybit pre-ack frame limit".into());}
        if let Frame::Ticker{snapshot,..}=&frame{
            if !*snapshot&&!self.ticker_ready{return Err("Bybit ticker delta before snapshot".into());}
            self.ticker_ready=true;
        }
        let dest=if self.ack{counts}else{&mut self.pending};
        match frame{
            Frame::Book=>dest.depth+=1,
            Frame::Trades=>dest.trade+=1,
            Frame::Ticker{mark,index,funding,oi,..}=>{
                dest.mark+=u64::from(mark);dest.index+=u64::from(index);
                dest.funding+=u64::from(funding);dest.oi+=u64::from(oi);
            }
            Frame::Liquidations=>dest.liquidation+=1,
            Frame::Ack|Frame::Pong=>unreachable!(),
        }
        if !self.ack{self.pending_frames+=1;}
        Ok(())
    }
}
#[cfg(test)]
fn decode(raw:&str,now:u64)->Result<Frame>{decode_mode(raw,now,false)}

pub(super) async fn session(archive:&Archive,start:Instant,id:u64,counts:&mut Counts,linear:bool)->Result<()>{
    let (mut ws,_)=timeout(Duration::from_secs(10),connect_async(if linear{LINEAR_URL}else{URL})).await??;
    let mut topics=vec![BOOK,TRADES];
    if linear{topics.extend([TICKER,LIQ]);}
    let sub=json!({"op":"subscribe","req_id":REQ,"args":topics}).to_string();
    timeout(Duration::from_secs(5),ws.send(Message::Text(sub.into()))).await??;
    let began=Instant::now();
    let mut heartbeat=interval(Duration::from_secs(20));
    heartbeat.set_missed_tick_behavior(MissedTickBehavior::Delay);
    heartbeat.tick().await;
    let mut subscription=Subscription::default();
    let mut ping:Option<Instant>=None;
    let mut last_wall=None;
    let mut last_message=Instant::now();
    let mut check=interval(Duration::from_millis(250));
    check.set_missed_tick_behavior(MissedTickBehavior::Delay);
    loop{
        tokio::select!{
            _=heartbeat.tick()=>{
                if ping.is_some(){return Err("Bybit pong timeout".into());}
                timeout(Duration::from_secs(2),ws.send(Message::Text(r#"{"op":"ping"}"#.into()))).await??;
                ping=Some(Instant::now());
            }
            _=check.tick()=>{
                if !subscription.ack&&began.elapsed()>=Duration::from_secs(10){return Err("Bybit subscription timeout".into());}
                if ping.is_some_and(|p|p.elapsed()>=Duration::from_secs(5)){return Err("Bybit pong timeout".into());}
                if last_message.elapsed()>=Duration::from_secs(30){return Err("Bybit idle timeout".into());}
            }
            incoming=ws.next()=>{
                let incoming=incoming.ok_or("Bybit stream ended")??;
                last_message=Instant::now();
                let mono=mono_ns(start);let wall=wall_ms()?;
                if last_wall.is_some_and(|x|wall<x){return Err("Bybit wall clock backstep".into());}
                last_wall=Some(wall);
                match incoming{
                    Message::Text(raw)=>{
                        let _handling=archive.telemetry.handler(start,mono);
                        if raw.len()>MAX_FRAME{return Err("Bybit frame too large".into());}
                        archive.record("event",id,wall,mono,raw.as_str())?;
                        if !subscription.ack&&began.elapsed()>=Duration::from_secs(10){
                            return Err("Bybit subscription timeout".into());
                        }
                        let frame=decode_mode(raw.as_str(),wall,linear)?;
                        if frame==Frame::Pong{ping=None;}else{subscription.frame(frame,counts)?;}
                    }
                    Message::Ping(_)=>{timeout(Duration::from_secs(2),ws.flush()).await??;}
                    Message::Pong(_)=>{}
                    Message::Close(_)=>return Err("Bybit peer closed".into()),
                    _=>return Err("unexpected Bybit frame".into())
                }
            }
        }
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    const B:&str=r#"{"topic":"orderbook.1.BTCUSDT","type":"snapshot","ts":1000,"data":{"s":"BTCUSDT","b":[["99","1"]],"a":[["101","2"]],"u":1,"seq":10}}"#;
    const T:&str=r#"{"topic":"publicTrade.BTCUSDT","type":"snapshot","ts":1000,"data":[{"T":999,"s":"BTCUSDT","S":"Buy","v":"0.00000001","p":"100","i":"abc"}]}"#;
    #[test] fn book_and_invalid_shapes(){
        assert_eq!(decode(B,1000).unwrap(),Frame::Book);
        assert!(decode(&B.replace("101","98"),1000).is_err());
        assert!(decode(&B.replace("snapshot","delta"),1000).is_err());
        assert!(decode(&B.replace("BTCUSDT","ETHUSDT"),1000).is_err());
        assert!(decode(B,40000).is_err());
        assert_eq!(decode(B,1000).unwrap(),Frame::Book); // repeated snapshots allowed
    }
    #[test] fn trade_and_duplicates(){
        assert_eq!(decode(T,1000).unwrap(),Frame::Trades);
        assert!(decode(&T.replace("Buy","unknown"),1000).is_err());
        let mut v:Value=serde_json::from_str(T).unwrap();
        let row=v["data"][0].clone();v["data"].as_array_mut().unwrap().push(row);
        assert!(decode(&v.to_string(),1000).is_err());
    }
    #[test] fn linear_snapshot_and_partial_delta(){
        let t=r#"{"topic":"tickers.BTCUSDT","type":"snapshot","ts":1000,"data":{"symbol":"BTCUSDT","markPrice":"100","indexPrice":"99","fundingRate":"-0.000000000123","openInterest":"1000.123456789","openInterestValue":"100000","nextFundingTime":"2000"}}"#;
        assert_eq!(decode_mode(t,1000,true).unwrap(),Frame::Ticker{snapshot:true,mark:true,index:true,funding:true,oi:true});
        assert!(decode(t,1000).is_err());
        let delta=r#"{"topic":"tickers.BTCUSDT","type":"delta","ts":1000,"data":{"symbol":"BTCUSDT","openInterest":"123.45"}}"#;
        assert_eq!(decode_mode(delta,1000,true).unwrap(),Frame::Ticker{snapshot:false,mark:false,index:false,funding:false,oi:true});
        assert!(decode_mode(&delta.replace("delta","snapshot"),1000,true).is_err());
        assert!(decode_mode(&t.replace("-0.000000000123","NaN"),1000,true).is_err());
    }
    #[test] fn linear_liquidation(){
        let l=r#"{"topic":"allLiquidation.BTCUSDT","type":"snapshot","ts":1000,"data":[{"T":999,"s":"BTCUSDT","S":"Buy","v":"0.1","p":"100"}]}"#;
        assert_eq!(decode_mode(l,1000,true).unwrap(),Frame::Liquidations);
        assert!(decode(l,1000).is_err());
        assert!(decode_mode(&l.replace("Buy","long"),1000,true).is_err());
    }
    #[test] fn data_before_ack_is_committed_once_after_matching_success(){
        let mut sub=Subscription::default();let mut counts=Counts::default();
        sub.frame(decode(B,1000).unwrap(),&mut counts).unwrap();
        sub.frame(decode(T,1000).unwrap(),&mut counts).unwrap();
        sub.frame(Frame::Ticker{snapshot:true,mark:true,index:true,funding:true,oi:true},&mut counts).unwrap();
        sub.frame(Frame::Ticker{snapshot:false,mark:false,index:false,funding:false,oi:true},&mut counts).unwrap();
        sub.frame(Frame::Liquidations,&mut counts).unwrap();
        assert_eq!((counts.depth,counts.trade,counts.mark,counts.oi,counts.liquidation),(0,0,0,0,0));
        assert!(decode(r#"{"op":"subscribe","req_id":"wrong","success":true}"#,0).is_err());
        assert!(decode(r#"{"op":"subscribe","req_id":"radar-spot","success":false}"#,0).is_err());
        let ack=||decode(r#"{"op":"subscribe","req_id":"radar-spot","success":true}"#,0).unwrap();
        sub.frame(ack(),&mut counts).unwrap();sub.frame(ack(),&mut counts).unwrap();
        assert_eq!((counts.depth,counts.trade,counts.mark,counts.index,counts.funding,counts.oi,counts.liquidation),(1,1,1,1,1,2,1));
        sub.frame(Frame::Trades,&mut counts).unwrap();assert_eq!(counts.trade,2);
    }
    #[test] fn pre_ack_limit_and_delta_before_snapshot_fail_closed(){
        let mut sub=Subscription::default();let mut counts=Counts::default();
        assert!(sub.frame(Frame::Ticker{snapshot:false,mark:true,index:false,funding:false,oi:false},&mut counts).is_err());
        assert!(!sub.ticker_ready);
        for _ in 0..PRE_ACK_FRAMES{sub.frame(Frame::Book,&mut counts).unwrap();}
        assert!(sub.frame(Frame::Trades,&mut counts).is_err());
        assert_eq!((counts.depth,counts.trade),(0,0));
        // Session returns on the first error; dropping pending state cannot change counts.
        drop(sub);assert_eq!(counts.depth,0);
        let mut fresh=Subscription::default();fresh.frame(Frame::Ack,&mut counts).unwrap();
        assert!(fresh.frame(Frame::Ticker{snapshot:false,mark:true,index:false,funding:false,oi:false},&mut counts).is_err());
    }
    #[test] fn controls(){
        assert_eq!(decode(r#"{"op":"subscribe","req_id":"radar-spot","success":true}"#,0).unwrap(),Frame::Ack);
        assert!(decode(r#"{"op":"subscribe","success":false}"#,0).is_err());
        assert_eq!(decode(r#"{"op":"ping","success":true,"ret_msg":"pong"}"#,0).unwrap(),Frame::Pong);
    }
}
