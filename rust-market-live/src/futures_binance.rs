//! Read-only Binance USD-M BTCUSDT perpetual market streams.
use super::{Archive, Counts, Result, MAX_FRAME, mono_ns, wall_ms};
use futures_util::{SinkExt, StreamExt};
use radar_market_core::Fixed;
use serde_json::Value;
use std::time::{Duration, Instant};
use tokio::time::timeout;
use tokio_tungstenite::{connect_async, tungstenite::Message};

const URL:&str="wss://fstream.binance.com/market/stream?streams=btcusdt@aggTrade/btcusdt@markPrice@1s/btcusdt@forceOrder";
#[derive(Debug,PartialEq,Eq)]
enum Frame { Mark, Trade(u64), Liquidation }

fn string<'a>(v:&'a Value,k:&str)->Result<&'a str>{
    v.get(k).and_then(Value::as_str).ok_or_else(||format!("missing futures {k}").into())
}
fn integer(v:&Value,k:&str)->Result<u64>{
    v.get(k).and_then(Value::as_u64).ok_or_else(||format!("invalid futures {k}").into())
}
fn number(v:&Value,k:&str,zero:bool)->Result<u64>{
    let n=Fixed::parse(string(v,k)?).map_err(|_|"unsupported futures decimal")?.units();
    if !zero&&n==0{return Err("nonpositive futures decimal".into());} Ok(n)
}
fn time(v:&Value,k:&str,now:u64)->Result<()>{
    let t=integer(v,k)?;
    if t>now.saturating_add(5000)||now.saturating_sub(t)>30000{return Err("futures timestamp out of range".into());}
    Ok(())
}
fn market(v:&Value)->Result<()>{
    // New provider versions carry symbol type. Reject COIN-M if present.
    if v.get("st").is_some_and(|x|x.as_u64()!=Some(1)){return Err("wrong futures market type".into());}
    Ok(())
}
fn decode(raw:&str,now:u64)->Result<Frame>{
    if raw.len()>MAX_FRAME{return Err("futures frame too large".into());}
    let envelope:Value=serde_json::from_str(raw)?;
    let v=envelope.get("data").ok_or("missing futures payload")?;
    market(v)?; time(v,"E",now)?;
    match (string(&envelope,"stream")?,string(v,"e")?){
        ("btcusdt@markPrice@1s","markPriceUpdate")=>{
            if string(v,"s")?!="BTCUSDT"{return Err("wrong futures symbol".into());}
            number(v,"p",false)?;number(v,"i",false)?;
            let r=string(v,"r")?;
            // Signed funding, exact scale; do not confuse rate with percent.
            Fixed::parse(r.strip_prefix('-').unwrap_or(r)).map_err(|_|"invalid funding rate")?;
            if integer(v,"T")?==0{return Err("invalid next funding timestamp".into());}
            if v.get("ap").is_some(){number(v,"ap",false)?;}
            Ok(Frame::Mark)
        }
        ("btcusdt@aggTrade","aggTrade")=>{
            if string(v,"s")?!="BTCUSDT"{return Err("wrong futures symbol".into());}
            time(v,"T",now)?;
            number(v,"p",false)?;
            let q=number(v,"q",false)?;
            if v.get("nq").is_some()&&number(v,"nq",true)?>q{return Err("normal quantity exceeds total".into());}
            if integer(v,"f")?>integer(v,"l")?||v.get("m").and_then(Value::as_bool).is_none(){return Err("invalid futures trade".into());}
            Ok(Frame::Trade(integer(v,"a")?))
        }
        ("btcusdt@forceOrder","forceOrder")=>{
            let o=v.get("o").ok_or("missing force order")?;
            if string(o,"s")?!="BTCUSDT"||!matches!(string(o,"S")?,"BUY"|"SELL"){return Err("invalid force order identity".into());}
            time(o,"T",now)?;
            let q=number(o,"q",false)?;
            let z=number(o,"z",true)?;
            let l=number(o,"l",true)?;
            number(o,"p",true)?;number(o,"ap",true)?;
            if l>z||z>q{return Err("invalid force order quantities".into());}
            string(o,"X")?;
            Ok(Frame::Liquidation)
        }
        _=>Err("unexpected futures stream".into()),
    }
}

pub(super) async fn session(archive:&Archive,start:Instant,id:u64,counts:&mut Counts)->Result<()>{
    let(mut ws,_)=timeout(Duration::from_secs(10),connect_async(URL)).await??;
    let mut last_wall=None;
    let mut last_trade:Option<u64>=None;
    let mut last_mark=Instant::now();
    loop{
        if last_mark.elapsed()>=Duration::from_secs(10){return Err("futures mark timeout".into());}
        let wait=Duration::from_secs(10).saturating_sub(last_mark.elapsed()).min(Duration::from_secs(5));
        let incoming=timeout(wait,ws.next()).await?.ok_or("futures stream ended")??;
        let mono=mono_ns(start);let wall=wall_ms()?;
        if last_wall.is_some_and(|x|wall<x){return Err("futures wall clock backstep".into());}
        last_wall=Some(wall);
        match incoming{
            Message::Text(raw)=>{
                if raw.len()>MAX_FRAME{return Err("futures frame too large".into());}
                archive.record("event",id,wall,mono,raw.as_str())?;
                match decode(raw.as_str(),wall)?{
                    Frame::Mark=>{last_mark=Instant::now();counts.mark+=1;},
                    Frame::Trade(n)=>{
                        if last_trade.is_some_and(|prev|n<=prev){return Err("nonincreasing futures aggregate ID".into());}
                        // Do not assume consecutive IDs mean complete market executions.
                        last_trade=Some(n);counts.trade+=1;
                    }
                    Frame::Liquidation=>counts.liquidation+=1,
                }
            }
            Message::Ping(_)=>{timeout(Duration::from_secs(2),ws.flush()).await??;}
            Message::Pong(_)=>{},
            Message::Close(_)=>return Err("futures peer closed".into()),
            _=>return Err("unexpected futures frame".into()),
        }
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    const M:&str=r#"{"stream":"btcusdt@markPrice@1s","data":{"e":"markPriceUpdate","E":1000,"s":"BTCUSDT","p":"100.00000001","i":"99.5","r":"-0.00010000","T":2000,"st":1}}"#;
    const T:&str=r#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","E":1000,"s":"BTCUSDT","a":1,"p":"100","q":"2","nq":"1","f":3,"l":4,"T":1000,"m":false,"st":1}}"#;
    const L:&str=r#"{"stream":"btcusdt@forceOrder","data":{"e":"forceOrder","E":1000,"st":1,"o":{"s":"BTCUSDT","S":"SELL","q":"2","p":"100","ap":"99","X":"FILLED","l":"1","z":"2","T":1000}}}"#;
    #[test]fn mark_funding_and_market(){
        assert_eq!(decode(M,1000).unwrap(),Frame::Mark);
        assert!(decode(&M.replace("-0.00010000","NaN"),1000).is_err());
        assert!(decode(&M.replace("\"st\":1","\"st\":2"),1000).is_err());
        assert!(decode(M,40000).is_err());
    }
    #[test]fn aggregate_trade_quantity(){
        assert_eq!(decode(T,1000).unwrap(),Frame::Trade(1));
        assert!(decode(&T.replace("\"nq\":\"1\"","\"nq\":\"3\""),1000).is_err());
        assert!(decode(&T.replace("\"m\":false","\"m\":0"),1000).is_err());
    }
    #[test]fn liquidation_quantities(){
        assert_eq!(decode(L,1000).unwrap(),Frame::Liquidation);
        assert!(decode(&L.replace("\"z\":\"2\"","\"z\":\"3\""),1000).is_err());
        assert!(decode(&L.replace("BTCUSDT","BTCUSD"),1000).is_err());
    }
}
