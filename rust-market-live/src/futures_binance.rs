//! Read-only Binance USD-M BTCUSDT perpetual market streams.
use super::{Archive, Counts, Result, MAX_FRAME, mono_ns, wall_ms};
use futures_util::{SinkExt, StreamExt};
use radar_market_core::Fixed;
use serde_json::Value;
use std::{collections::BTreeMap,time::{Duration, Instant}};
use tokio::time::{timeout, sleep, interval, MissedTickBehavior};
use tokio_tungstenite::{connect_async, tungstenite::Message};

const URL:&str="wss://fstream.binance.com/market/stream?streams=btcusdt@aggTrade/btcusdt@markPrice@1s/btcusdt@forceOrder";
const DEPTH_URL:&str="wss://fstream.binance.com/public/stream?streams=btcusdt@depth@100ms";
const OI_URL:&str="https://fapi.binance.com/fapi/v1/openInterest?symbol=BTCUSDT";
const MAX_OI:usize=16*1024;
const SNAP_URL:&str="https://fapi.binance.com/fapi/v1/depth?symbol=BTCUSDT&limit=1000";
const MAX_LEVELS:usize=20_000;
const MAX_PENDING:usize=2000;
const MAX_PENDING_BYTES:usize=16*1024*1024;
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

/// Raw differential depth only: require previous update linkage, do not
/// infer an executable book or cross prices from a differential message.
fn depth(raw:&str,now:u64,previous:Option<u64>)->Result<u64>{
    if raw.len()>MAX_FRAME{return Err("futures depth frame too large".into());}
    let e:Value=serde_json::from_str(raw)?;
    let v=e.get("data").ok_or("missing futures depth data")?;
    if string(&e,"stream")?!="btcusdt@depth@100ms"||string(v,"e")?!="depthUpdate"||string(v,"s")?!="BTCUSDT"{
        return Err("wrong futures depth stream".into());
    }
    market(v)?;time(v,"E",now)?;time(v,"T",now)?;
    let first=integer(v,"U")?;let last=integer(v,"u")?;let pu=integer(v,"pu")?;
    if first>last||pu>=last||previous.is_some_and(|p|pu!=p||last<=p){
        return Err("futures depth sequence discontinuity".into());
    }
    for key in ["b","a"]{
        let rows=v.get(key).and_then(Value::as_array).ok_or("missing futures depth side")?;
        if rows.len()>20_000{return Err("futures depth side too large".into());}
        let mut seen=std::collections::HashSet::new();
        for row in rows{
            let pair=row.as_array().ok_or("invalid futures depth level")?;
            if pair.len()!=2{return Err("invalid futures depth level length".into());}
            let price=Fixed::parse(pair[0].as_str().ok_or("invalid depth price type")?).map_err(|_|"invalid depth price")?.units();
            Fixed::parse(pair[1].as_str().ok_or("invalid depth qty type")?).map_err(|_|"invalid depth quantity")?;
            if price==0||!seen.insert(price){return Err("zero or duplicate futures depth price".into());}
        }
    }
    Ok(last)
}
type Side=BTreeMap<u64,u64>;
fn book_side(v:&Value,allow_zero:bool)->Result<Side>{
    let a=v.as_array().ok_or("missing book side")?;
    if a.len()>MAX_LEVELS{return Err("book side capacity".into());}
    let mut out=Side::new();
    for r in a{
        let pair=r.as_array().ok_or("invalid book row")?;
        if pair.len()!=2{return Err("invalid book row size".into());}
        let parse=|x:&Value|->Result<u64>{Ok(Fixed::parse(x.as_str().ok_or("invalid book decimal type")?).map_err(|_|"invalid book decimal")?.units())};
        let p=parse(&pair[0])?;let q=parse(&pair[1])?;
        if p==0||(!allow_zero&&q==0)||out.insert(p,q).is_some(){return Err("zero or duplicate book level".into());}
    }
    Ok(out)
}
struct Delta{first:u64,last:u64,previous:u64,bids:Side,asks:Side}
impl Delta{
    fn parse(raw:&str,now:u64)->Result<Self>{
        depth(raw,now,None)?;
        let e:Value=serde_json::from_str(raw)?;let v=&e["data"];
        Ok(Self{first:integer(v,"U")?,last:integer(v,"u")?,previous:integer(v,"pu")?,bids:book_side(&v["b"],true)?,asks:book_side(&v["a"],true)?})
    }
}
struct FuturesBook{last:u64,bridged:bool,bids:Side,asks:Side}
impl FuturesBook{
    fn snapshot(raw:&str)->Result<Self>{
        let v:Value=serde_json::from_str(raw)?;
        let b=Self{last:integer(&v,"lastUpdateId")?,bridged:false,bids:book_side(&v["bids"],false)?,asks:book_side(&v["asks"],false)?};
        if b.bids.len()>1000||b.asks.len()>1000{return Err("unexpected snapshot depth".into());}
        b.validate()?;Ok(b)
    }
    fn validate(&self)->Result<()>{
        if self.bids.len()+self.asks.len()>MAX_LEVELS{return Err("futures book capacity".into());}
        match(self.bids.last_key_value(),self.asks.first_key_value()){
            (Some((b,_)),Some((a,_))) if b<a=>Ok(()),_=>Err("empty or crossed futures book".into())
        }
    }
    fn apply(&mut self,d:Delta)->Result<bool>{
        if !self.bridged{
            if d.last<self.last{return Ok(false);}
            if d.first>self.last||d.last<self.last{return Err("futures snapshot bridge missing".into());}
        }else if d.previous!=self.last||d.last<=self.last{
            return Err("futures snapshot-linked pu discontinuity".into());
        }
        for(side,changes)in [(&mut self.bids,d.bids),(&mut self.asks,d.asks)]{
            for(p,q)in changes{if q==0{side.remove(&p);}else{side.insert(p,q);}}
        }
        self.validate()?;self.last=d.last;self.bridged=true;Ok(true)
    }
}
async fn fetch_snapshot(client:&reqwest::Client)->Result<String>{
    timeout(Duration::from_secs(10),async{
        let mut r=client.get(SNAP_URL).header("Cache-Control","no-cache").send().await?.error_for_status()?;
        if r.headers().get("age").is_some_and(|v|v.as_bytes()!=b"0"){return Err("cached futures snapshot".into());}
        let mut bytes=Vec::new();
        while let Some(c)=r.chunk().await?{if c.len()>4*1024*1024-bytes.len(){return Err("futures snapshot size".into());}bytes.extend_from_slice(&c);}
        Ok(String::from_utf8(bytes)?)
    }).await?
}
fn oi(raw:&str,now:u64)->Result<u64>{
    if raw.len()>MAX_OI{return Err("OI response too large".into());}
    let v:Value=serde_json::from_str(raw)?;
    if string(&v,"symbol")?!="BTCUSDT"{return Err("wrong OI symbol".into());}
    time(&v,"time",now)?;
    number(&v,"openInterest",true)?;
    integer(&v,"time")
}

async fn poll_oi(client:&reqwest::Client,delay:Duration)->Result<String>{
    sleep(delay).await;
    // No synchronous network I/O or blocking sleep on the websocket path.
    timeout(Duration::from_secs(5),async {
        let mut r=client.get(OI_URL).send().await?.error_for_status()?;
        let mut bytes=Vec::new();
        while let Some(chunk)=r.chunk().await?{
            if chunk.len()>MAX_OI-bytes.len(){return Err("OI response too large".into());}
            bytes.extend_from_slice(&chunk);
        }
        Ok(String::from_utf8(bytes)?)
    }).await?
}

pub(super) async fn session(client:&reqwest::Client,archive:&Archive,start:Instant,id:u64,counts:&mut Counts)->Result<()>{
    let ((mut ws,_),(mut public,_))=timeout(Duration::from_secs(10),async {
        tokio::try_join!(connect_async(URL),connect_async(DEPTH_URL))
    }).await??;
    let mut last_wall=None;
    let mut last_trade:Option<u64>=None;
    let mut last_depth_id=None;
    let mut book:Option<FuturesBook>=None;
    let mut pending:Vec<Delta>=Vec::new();let mut pending_bytes=0usize;
    let bootstrap=Instant::now();
    let mut snapshot=Box::pin(fetch_snapshot(client));
    let mut last_mark=Instant::now();
    let mut last_depth=Instant::now();
    let mut last_oi=None;
    let mut check=interval(Duration::from_millis(250));
    check.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut request=Box::pin(poll_oi(client,Duration::ZERO));
    loop{
        // One owner for the archive preserves local observation order.
        tokio::select!{
            _=check.tick()=>{
                if !book.as_ref().is_some_and(|b|b.bridged)&&bootstrap.elapsed()>=Duration::from_secs(15){return Err("futures book bootstrap timeout".into());}
                if last_mark.elapsed()>=Duration::from_secs(10){return Err("futures mark timeout".into());}
                if last_depth.elapsed()>=Duration::from_secs(10){return Err("futures depth timeout".into());}
            }
            response=&mut snapshot, if book.is_none()=>{
                let raw=response?;let wall=wall_ms()?;let mono=mono_ns(start);
                if last_wall.is_some_and(|x|wall<x){return Err("futures wall clock backstep".into());}
                last_wall=Some(wall);
                archive.record("snapshot",id,wall,mono,&raw)?;
                let mut b=FuturesBook::snapshot(&raw)?;
                for d in pending.drain(..){if b.apply(d)?{counts.depth+=1;}else{counts.old+=1;}}
                pending_bytes=0;book=Some(b);
            }
            response=&mut request=>{
                let wall=wall_ms()?;let mono=mono_ns(start);
                if last_wall.is_some_and(|x|wall<x){return Err("futures wall clock backstep".into());}
                last_wall=Some(wall);
                let accepted=match response{
                    Ok(raw)=>{
                        archive.record("oi",id,wall,mono,&raw)?;
                        match oi(&raw,wall){
                            Ok(ts) if last_oi.is_none_or(|prev|ts>=prev)=>{
                                last_oi=Some(ts);counts.oi+=1;true
                            }
                            _=>false
                        }
                    }
                    Err(err)=>{eprintln!("OI request failed: {err}");false}
                };
                if !accepted{
                    counts.oi_errors+=1;
                    archive.record("oi_error",id,wall_ms()?,mono_ns(start),"unavailable_or_invalid")?;
                }
                // Slow down on any failure; no tight retry, no interruption of WS.
                request=Box::pin(poll_oi(client,Duration::from_secs(if accepted{10}else{60})));
            }
            incoming=ws.next()=>{
                let incoming=incoming.ok_or("futures market stream ended")??;
                let mono=mono_ns(start);let wall=wall_ms()?;
                if last_wall.is_some_and(|x|wall<x){return Err("futures wall clock backstep".into());}
                last_wall=Some(wall);
                match incoming{
                    Message::Text(raw)=>{
                        let _handling=archive.telemetry.handler(start,mono);
                        if raw.len()>MAX_FRAME{return Err("futures frame too large".into());}
                        archive.record("event",id,wall,mono,raw.as_str())?;
                        match decode(raw.as_str(),wall)?{
                            Frame::Mark=>{last_mark=Instant::now();counts.mark+=1;},
                            Frame::Trade(n)=>{
                                if last_trade.is_some_and(|prev|n<=prev){return Err("nonincreasing futures aggregate ID".into());}
                                last_trade=Some(n);counts.trade+=1;
                            }
                            Frame::Liquidation=>counts.liquidation+=1,
                        }
                    }
                    Message::Ping(_)=>{timeout(Duration::from_secs(2),ws.flush()).await??;}
                    Message::Pong(_)=>{},
                    Message::Close(_)=>return Err("futures market peer closed".into()),
                    _=>return Err("unexpected futures market frame".into()),
                }
            }
            incoming=public.next()=>{
                let incoming=incoming.ok_or("futures public stream ended")??;
                let mono=mono_ns(start);let wall=wall_ms()?;
                if last_wall.is_some_and(|x|wall<x){return Err("futures wall clock backstep".into());}
                last_wall=Some(wall);
                match incoming{
                    Message::Text(raw)=>{
                        let _handling=archive.telemetry.handler(start,mono);
                        if raw.len()>MAX_FRAME{return Err("futures depth frame too large".into());}
                        archive.record("event",id,wall,mono,raw.as_str())?;
                        let d=Delta::parse(raw.as_str(),wall)?;
                        if last_depth_id.is_some_and(|p|d.previous!=p||d.last<=p){return Err("futures depth sequence discontinuity".into());}
                        last_depth_id=Some(d.last);
                        last_depth=Instant::now();
                        if let Some(b)=&mut book{
                            if b.apply(d)?{counts.depth+=1;}else{counts.old+=1;}
                        }else{
                            if pending.len()>=MAX_PENDING||raw.len()>MAX_PENDING_BYTES-pending_bytes{return Err("futures snapshot bootstrap overflow".into());}
                            pending_bytes+=raw.len();pending.push(d);
                        }
                    }
                    Message::Ping(_)=>{timeout(Duration::from_secs(2),public.flush()).await??;}
                    Message::Pong(_)=>{},
                    Message::Close(_)=>return Err("futures public peer closed".into()),
                    _=>return Err("unexpected futures public frame".into()),
                }
            }
        }
    }
}

#[cfg(test)]
mod tests{
    use super::*;
    const M:&str=r#"{"stream":"btcusdt@markPrice@1s","data":{"e":"markPriceUpdate","E":1000,"s":"BTCUSDT","p":"100.00000001","i":"99.5","r":"-0.00010000","T":2000,"st":1}}"#;
    const T:&str=r#"{"stream":"btcusdt@aggTrade","data":{"e":"aggTrade","E":1000,"s":"BTCUSDT","a":1,"p":"100","q":"2","nq":"1","f":3,"l":4,"T":1000,"m":false,"st":1}}"#;
    const L:&str=r#"{"stream":"btcusdt@forceOrder","data":{"e":"forceOrder","E":1000,"st":1,"o":{"s":"BTCUSDT","S":"SELL","q":"2","p":"100","ap":"99","X":"FILLED","l":"1","z":"2","T":1000}}}"#;
    const D:&str=r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","E":1000,"T":1000,"s":"BTCUSDT","U":11,"u":12,"pu":10,"b":[["99","0"],["98","1"]],"a":[["101","2"]],"st":1}}"#;
    #[test]fn depth_chain_and_exact_levels(){
        assert_eq!(depth(D,1000,None).unwrap(),12);
        assert_eq!(depth(D,1000,Some(10)).unwrap(),12);
        assert!(depth(D,1000,Some(9)).is_err());
        assert!(depth(D,1000,Some(12)).is_err());
        assert!(depth(&D.replace("98","99"),1000,None).is_err());
        assert!(depth(&D.replace("\"99\",\"0\"","\"99\",\"-1\""),1000,None).is_err());
    }
    #[test]fn snapshot_bridge_and_pu(){
        let s=r#"{"lastUpdateId":11,"bids":[["99","1"],["97","1"]],"asks":[["101","1"]]}"#;
        let mut b=FuturesBook::snapshot(s).unwrap();
        assert!(b.apply(Delta::parse(D,1000).unwrap()).unwrap());
        assert_eq!(b.last,12);assert!(!b.bids.contains_key(&Fixed::parse("99").unwrap().units()));
        let mut next=Delta::parse(D,1000).unwrap();next.first=14;next.last=15;next.previous=12;
        assert!(b.apply(next).unwrap());assert_eq!(b.last,15);
        assert!(b.apply(Delta::parse(D,1000).unwrap()).is_err());
        let mut gap=FuturesBook::snapshot(&s.replace("11","10")).unwrap();
        assert!(gap.apply(Delta::parse(D,1000).unwrap()).is_err());
        let mut eq=FuturesBook::snapshot(&s.replace("11","12")).unwrap();
        assert!(eq.apply(Delta::parse(D,1000).unwrap()).unwrap());
    }
    #[test]fn oi_quantity_time_and_symbol(){
        let o=r#"{"symbol":"BTCUSDT","openInterest":"10659.509","time":1000}"#;
        assert_eq!(oi(o,1000).unwrap(),1000);
        assert!(oi(o,40000).is_err());
        assert!(oi(&o.replace("BTCUSDT","ETHUSDT"),1000).is_err());
        assert!(oi(&o.replace("10659.509","-1"),1000).is_err());
    }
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
