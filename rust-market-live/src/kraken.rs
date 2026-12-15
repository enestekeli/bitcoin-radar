//! Kraken v2 BTC/USD public ticker and live trades. Not a full order book.
use super::{Archive, Counts, Result, MAX_FRAME, mono_ns, wall_ms};
use futures_util::{SinkExt, StreamExt};
use radar_market_core::Fixed;
use serde_json::{json, Value};
use std::{collections::HashSet, time::{Duration,Instant}};
use tokio::time::timeout;
use tokio_tungstenite::{connect_async,tungstenite::Message};

const URL:&str="wss://ws.kraken.com/v2";
const SYMBOL:&str="BTC/USD";

#[derive(Debug, PartialEq, Eq)]
enum Frame { TickerAck, TradeAck, Heartbeat, Status, Quote, Trades }

fn string<'a>(v:&'a Value,key:&str)->Result<&'a str>{
    v.get(key).and_then(Value::as_str).ok_or_else(||format!("missing Kraken {key}").into())
}
fn positive(v:&Value,key:&str)->Result<Fixed>{
    // arbitrary_precision keeps the JSON number lexeme, not an f64 conversion.
    let raw=v.get(key).and_then(Value::as_number).ok_or("missing Kraken number")?.to_string();
    let n=Fixed::parse(&raw).map_err(|_|"unsupported Kraken decimal")?;
    if n.units()==0{return Err("nonpositive Kraken number".into());}
    Ok(n)
}
fn timestamp(v:&Value,now:u64,initial:bool)->Result<()>{
    let dt=chrono::DateTime::parse_from_rfc3339(string(v,"timestamp")?)?;
    let ms=u64::try_from(dt.timestamp_millis())?;
    if ms>now.saturating_add(5000)||(!initial&&now.saturating_sub(ms)>30000){
        return Err("Kraken timestamp out of range".into());
    }
    Ok(())
}
fn decode(raw:&str,now:u64)->Result<Frame>{
    if raw.len()>MAX_FRAME{return Err("Kraken frame too large".into());}
    let v:Value=serde_json::from_str(raw)?;
    if v.get("method").is_some(){
        if string(&v,"method")?!="subscribe"||v.get("success").and_then(Value::as_bool)!=Some(true){
            return Err("Kraken subscription failed".into());
        }
        let r=v.get("result").ok_or("missing Kraken subscription result")?;
        if string(r,"symbol")?!=SYMBOL{return Err("wrong Kraken ack symbol".into());}
        return match (string(r,"channel")?,v.get("req_id").and_then(Value::as_u64),r.get("snapshot").and_then(Value::as_bool)){
            ("ticker",Some(1),Some(true))=>Ok(Frame::TickerAck),
            ("trade",Some(2),Some(false))=>Ok(Frame::TradeAck),
            _=>Err("unexpected Kraken acknowledgment".into()),
        };
    }
    let channel=string(&v,"channel")?;
    if channel=="heartbeat"{return Ok(Frame::Heartbeat);}
    let kind=string(&v,"type")?;
    let data=v.get("data").and_then(Value::as_array).ok_or("missing Kraken data")?;
    if data.is_empty()||data.len()>1024{return Err("invalid Kraken data count".into());}
    match channel{
        "status"=>{
            if kind!="update"||data.len()!=1||string(&data[0],"api_version")?!="v2"{
                return Err("invalid Kraken status".into());
            }
            if string(&data[0],"system")?!="online"{return Err("Kraken market not online".into());}
            Ok(Frame::Status)
        }
        "ticker"=>{
            if !matches!(kind,"snapshot"|"update")||data.len()!=1{return Err("invalid Kraken ticker".into());}
            let q=&data[0];
            if string(q,"symbol")?!=SYMBOL{return Err("wrong Kraken ticker symbol".into());}
            timestamp(q,now,kind=="snapshot")?;
            if positive(q,"bid")?>=positive(q,"ask")?{return Err("crossed Kraken quote".into());}
            positive(q,"bid_qty")?;positive(q,"ask_qty")?;
            Ok(Frame::Quote)
        }
        "trade"=>{
            // Snapshot is disabled: never count historical snapshot trades as live.
            if kind!="update"{return Err("unexpected Kraken trade snapshot".into());}
            let mut ids=HashSet::new();
            for t in data{
                if string(t,"symbol")?!=SYMBOL||!matches!(string(t,"side")?,"buy"|"sell")
                    ||!matches!(string(t,"ord_type")?,"limit"|"market"){
                    return Err("invalid Kraken trade fields".into());
                }
                let id=t.get("trade_id").and_then(Value::as_u64).ok_or("invalid Kraken trade ID")?;
                if !ids.insert(id){return Err("duplicate Kraken trade ID within batch".into());}
                positive(t,"price")?;positive(t,"qty")?;timestamp(t,now,false)?;
            }
            Ok(Frame::Trades)
        }
        _=>Err("unexpected Kraken channel".into())
    }
}

pub(super) async fn session(archive:&Archive,start:Instant,id:u64,counts:&mut Counts)->Result<()>{
    let(mut ws,_)=timeout(Duration::from_secs(10),connect_async(URL)).await??;
    for request in [
        json!({"method":"subscribe","params":{"channel":"ticker","symbol":[SYMBOL],"event_trigger":"bbo","snapshot":true},"req_id":1}),
        json!({"method":"subscribe","params":{"channel":"trade","symbol":[SYMBOL],"snapshot":false},"req_id":2}),
    ]{
        timeout(Duration::from_secs(4),ws.send(Message::Text(request.to_string().into()))).await??;
    }
    let began=Instant::now();
    let mut ticker_ack=false;let mut trade_ack=false;
    let mut last_wall=None;
    loop{
        if !(ticker_ack&&trade_ack)&&began.elapsed()>=Duration::from_secs(10){return Err("Kraken ack timeout".into());}
        let wait=if ticker_ack&&trade_ack{Duration::from_secs(15)}
            else{Duration::from_secs(10).saturating_sub(began.elapsed())};
        let incoming=timeout(wait,ws.next()).await?.ok_or("Kraken stream ended")??;
        let mono=mono_ns(start);let wall=wall_ms()?;
        if last_wall.is_some_and(|x|wall<x){return Err("Kraken wall clock backstep".into());}
        last_wall=Some(wall);
        match incoming{
            Message::Text(raw)=>{
                        let _handling=archive.telemetry.handler(start,mono);
                if raw.len()>MAX_FRAME{return Err("Kraken frame too large".into());}
                archive.record("event",id,wall,mono,raw.as_str())?;
                match decode(raw.as_str(),wall)?{
                    Frame::TickerAck=>ticker_ack=true,
                    Frame::TradeAck=>trade_ack=true,
                    Frame::Status|Frame::Heartbeat=>{},
                    Frame::Quote if ticker_ack=>counts.depth+=1,
                    Frame::Trades if trade_ack=>counts.trade+=1,
                    _=>return Err("Kraken data before acknowledgment".into()),
                }
            }
            Message::Ping(_)=>{timeout(Duration::from_secs(2),ws.flush()).await??;}
            Message::Pong(_)=>{},
            Message::Close(_)=>return Err("Kraken peer closed".into()),
            _=>return Err("unexpected Kraken frame".into()),
        }
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    const Q:&str=r#"{"channel":"ticker","type":"update","data":[{"symbol":"BTC/USD","bid":99.01,"ask":101.01,"bid_qty":0.00000001,"ask_qty":1.2,"timestamp":"1970-01-01T00:00:01Z"}]}"#;
    const T:&str=r#"{"channel":"trade","type":"update","data":[{"symbol":"BTC/USD","side":"sell","ord_type":"market","price":100.01,"qty":0.00000001,"trade_id":9,"timestamp":"1970-01-01T00:00:01Z"}]}"#;
    #[test]fn quote_exact_number_and_clock(){
        assert_eq!(decode(Q,1000).unwrap(),Frame::Quote);
        assert!(decode(&Q.replace("101.01","98"),1000).is_err());
        assert!(decode(&Q.replace("BTC/USD","BTC/USDT"),1000).is_err());
        assert!(decode(&Q.replace("0.00000001","0.000000001"),1000).is_err());
        assert!(decode(Q,40000).is_err());
        assert_eq!(decode(&Q.replace("update","snapshot"),40000).unwrap(),Frame::Quote);
    }
    #[test]fn trade_batch_and_duplicates(){
        assert_eq!(decode(T,1000).unwrap(),Frame::Trades);
        assert!(decode(&T.replace("update","snapshot"),1000).is_err());
        assert!(decode(&T.replace("sell","unknown"),1000).is_err());
        let mut v:Value=serde_json::from_str(T).unwrap();
        let row=v["data"][0].clone();v["data"].as_array_mut().unwrap().push(row);
        assert!(decode(&v.to_string(),1000).is_err());
    }
    #[test]fn controls(){
        assert_eq!(decode(r#"{"method":"subscribe","success":true,"req_id":1,"result":{"channel":"ticker","symbol":"BTC/USD","snapshot":true}}"#,0).unwrap(),Frame::TickerAck);
        assert_eq!(decode(r#"{"method":"subscribe","success":true,"req_id":2,"result":{"channel":"trade","symbol":"BTC/USD","snapshot":false}}"#,0).unwrap(),Frame::TradeAck);
        assert!(decode(r#"{"method":"subscribe","success":false}"#,0).is_err());
        assert_eq!(decode(r#"{"channel":"heartbeat"}"#,0).unwrap(),Frame::Heartbeat);
        assert_eq!(decode(r#"{"channel":"status","type":"update","data":[{"system":"online","api_version":"v2"}]}"#,0).unwrap(),Frame::Status);
        assert!(decode(r#"{"channel":"status","type":"update","data":[{"system":"maintenance","api_version":"v2"}]}"#,0).is_err());
    }
}
