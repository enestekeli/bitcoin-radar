//! Coinbase Exchange public BTC-USD ticker/matches/heartbeat raw capture.
use super::{Archive, Counts, Result, MAX_FRAME, mono_ns, wall_ms};
use futures_util::{SinkExt, StreamExt};
use radar_market_core::Fixed;
use serde_json::{json, Value};
use std::time::{Duration, Instant};
use tokio::time::timeout;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const URL: &str = "wss://ws-feed.exchange.coinbase.com";
const PRODUCT: &str = "BTC-USD";
const CHANNELS: [&str; 3] = ["ticker", "matches", "heartbeat"];

#[derive(Debug, PartialEq, Eq)]
enum Frame { Ack, Quote, Match(u64), Anchor(u64), Heartbeat(u64) }

fn string<'a>(v: &'a Value, key: &str) -> Result<&'a str> {
    v.get(key).and_then(Value::as_str).ok_or_else(|| format!("missing Coinbase {key}").into())
}
fn integer(v: &Value,key: &str) -> Result<u64> {
    v.get(key).and_then(Value::as_u64).ok_or_else(|| format!("invalid Coinbase {key}").into())
}
fn positive(v: &Value,key: &str) -> Result<Fixed> {
    let n = Fixed::parse(string(v,key)?).map_err(|_| "invalid Coinbase decimal")?;
    if n.units()==0 { return Err("nonpositive Coinbase decimal".into()); }
    Ok(n)
}
fn check_time(v: &Value, now: u64, historical: bool) -> Result<()> {
    let stamp = chrono::DateTime::parse_from_rfc3339(string(v,"time")?)?;
    let ms = u64::try_from(stamp.timestamp_millis())?;
    // Initial last_match and ticker can refer to an earlier trade.
    if ms > now.saturating_add(5000) || (!historical && now.saturating_sub(ms)>30000) {
        return Err("Coinbase timestamp out of range".into());
    }
    Ok(())
}
fn decode(raw: &str, now: u64, first_quote: bool) -> Result<Frame> {
    if raw.len()>MAX_FRAME { return Err("Coinbase frame too large".into()); }
    let v: Value = serde_json::from_str(raw)?;
    let kind = string(&v,"type")?;
    if kind=="subscriptions" {
        let channels=v.get("channels").and_then(Value::as_array).ok_or("missing Coinbase channels")?;
        if channels.len()!=CHANNELS.len() { return Err("unexpected Coinbase channel count".into()); }
        for name in CHANNELS {
            let n=channels.iter().filter(|c|c.get("name").and_then(Value::as_str)==Some(name)
                && c.get("product_ids").and_then(Value::as_array).is_some_and(|p|p.len()==1 && p[0].as_str()==Some(PRODUCT))).count();
            if n!=1 { return Err("invalid Coinbase subscription acknowledgment".into()); }
        }
        return Ok(Frame::Ack);
    }
    if kind=="error" { return Err("Coinbase subscription/server error".into()); }
    if string(&v,"product_id")?!=PRODUCT { return Err("wrong Coinbase product".into()); }
    integer(&v,"sequence")?;
    check_time(&v,now,kind=="last_match" || (kind=="ticker" && first_quote))?;
    match kind {
        "ticker" => {
            let bid=positive(&v,"best_bid")?;
            let ask=positive(&v,"best_ask")?;
            if bid>=ask { return Err("crossed Coinbase ticker".into()); }
            positive(&v,"price")?;
            integer(&v,"trade_id")?;
            // Optional sizes are never invented; preserve raw values.
            for key in ["best_bid_size","best_ask_size"] {
                if v.get(key).is_some() { positive(&v,key)?; }
            }
            Ok(Frame::Quote)
        }
        "match" | "last_match" => {
            positive(&v,"price")?;
            positive(&v,"size")?;
            // Coinbase Exchange reports maker side; preserve, do not mix with taker side.
            if !matches!(string(&v,"side")?,"buy"|"sell") { return Err("invalid Coinbase maker side".into()); }
            let id=integer(&v,"trade_id")?;
            if kind=="last_match" { Ok(Frame::Anchor(id)) } else { Ok(Frame::Match(id)) }
        }
        "heartbeat" => Ok(Frame::Heartbeat(integer(&v,"last_trade_id")?)),
        _ => Err("unknown Coinbase frame".into())
    }
}

#[derive(Default)]
struct MatchSequence { last: Option<u64> }
impl MatchSequence {
    fn anchor(&mut self,id:u64)->Result<()> {
        if self.last.is_some(){return Err("unexpected Coinbase last_match".into());}
        self.last=Some(id);Ok(())
    }
    fn trade(&mut self,id:u64)->Result<()> {
        if let Some(last)=self.last {
            if last.checked_add(1)!=Some(id){return Err("Coinbase trade ID discontinuity".into());}
        }
        self.last=Some(id);Ok(())
    }
}

pub(super) async fn session(archive:&Archive,start:Instant,id:u64,counts:&mut Counts)->Result<()> {
    let (mut ws,_)=timeout(Duration::from_secs(10),connect_async(URL)).await??;
    let sub=json!({"type":"subscribe","product_ids":[PRODUCT],"channels":CHANNELS}).to_string();
    timeout(Duration::from_secs(4),ws.send(Message::Text(sub.into()))).await??;
    let began=Instant::now();
    let mut ack=false;
    let mut first_quote=true;
    let mut sequence=MatchSequence::default();
    let mut last_heartbeat=Instant::now();
    let mut last_wall=None;
    loop {
        if !ack && began.elapsed()>=Duration::from_secs(10) {return Err("Coinbase ack timeout".into());}
        if last_heartbeat.elapsed()>=Duration::from_secs(10) {return Err("Coinbase heartbeat timeout".into());}
        let wait=Duration::from_secs(10).saturating_sub(last_heartbeat.elapsed());
        let wait=if ack {wait} else {wait.min(Duration::from_secs(10).saturating_sub(began.elapsed()))};
        let message=timeout(wait,ws.next()).await?.ok_or("Coinbase stream ended")??;
        let mono=mono_ns(start);
        let wall=wall_ms()?;
        if last_wall.is_some_and(|x|wall<x){return Err("Coinbase wall clock backstep".into());}
        last_wall=Some(wall);
        match message {
            Message::Text(raw)=>{
                        let _handling=archive.telemetry.handler(start,mono);
                if raw.len()>MAX_FRAME{return Err("Coinbase frame too large".into());}
                archive.record("event",id,wall,mono,raw.as_str())?;
                match decode(raw.as_str(),wall,first_quote)? {
                    Frame::Ack=>ack=true,
                    Frame::Anchor(n)=>sequence.anchor(n)?,
                    Frame::Quote=>{first_quote=false;counts.depth+=1;}
                    Frame::Match(n)=>{sequence.trade(n)?;counts.trade+=1;}
                    // Raw heartbeat trade ID retained for offline comparison.
                    // No instantaneous equality check: channels can arrive asynchronously.
                    Frame::Heartbeat(_)=>last_heartbeat=Instant::now(),
                }
                // Some initial channel data can arrive before subscriptions acknowledgment.
                // Such data are retained; fail the session if acknowledgment never arrives.
            }
            Message::Ping(_)=>{timeout(Duration::from_secs(2),ws.flush()).await??;}
            Message::Pong(_)=>{}
            Message::Close(_)=>return Err("Coinbase peer closed".into()),
            _=>return Err("unexpected Coinbase frame".into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    const Q:&str=r#"{"type":"ticker","product_id":"BTC-USD","sequence":100,"price":"100","best_bid":"99","best_ask":"101","trade_id":8,"time":"1970-01-01T00:00:01.000001Z"}"#;
    const T:&str=r#"{"type":"match","product_id":"BTC-USD","sequence":101,"price":"100","size":"0.00000001","trade_id":9,"side":"sell","time":"1970-01-01T00:00:01Z"}"#;
    #[test] fn quote_and_clock(){
        assert_eq!(decode(Q,1000,false).unwrap(),Frame::Quote);
        assert!(decode(&Q.replace("BTC-USD","BTC-USDT"),1000,false).is_err());
        assert!(decode(&Q.replace("101","98"),1000,false).is_err());
        assert!(decode(Q,40000,false).is_err());
        assert_eq!(decode(Q,40000,true).unwrap(),Frame::Quote);
        assert!(decode(&Q.replace("1970-01-01","1970-02-30"),1000,false).is_err());
    }
    #[test] fn match_and_anchor(){
        assert_eq!(decode(T,1000,false).unwrap(),Frame::Match(9));
        assert_eq!(decode(&T.replace("\"match\"","\"last_match\""),40000,false).unwrap(),Frame::Anchor(9));
        assert!(decode(&T.replace("sell","other"),1000,false).is_err());
        let mut seq=MatchSequence::default();seq.anchor(9).unwrap();seq.trade(10).unwrap();
        assert!(seq.trade(12).is_err());assert!(seq.trade(10).is_err());assert!(seq.anchor(10).is_err());
    }
    #[test] fn ack_and_heartbeat(){
        let ack=json!({"type":"subscriptions","channels":CHANNELS.map(|name|json!({"name":name,"product_ids":[PRODUCT]}))}).to_string();
        assert_eq!(decode(&ack,1000,false).unwrap(),Frame::Ack);
        assert!(decode(&ack.replace("heartbeat","unknown"),1000,false).is_err());
        let hb=r#"{"type":"heartbeat","product_id":"BTC-USD","sequence":120,"last_trade_id":9,"time":"1970-01-01T00:00:01Z"}"#;
        assert_eq!(decode(hb,1000,false).unwrap(),Frame::Heartbeat(9));
    }
}
