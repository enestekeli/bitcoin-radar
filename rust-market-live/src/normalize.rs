//! Offline normalization of raw V2 observations. Not accepted-event replay.
use super::{Result,ARCHIVE_LIMIT,provenance::Lineage};
use serde_json::{json,Value};
use std::{fs::{File,OpenOptions},io::{BufRead,BufReader,BufWriter,Read,Write},path::Path};
const LIMIT:usize=8*1024*1024+1;
const OUTPUT_LIMIT:u64=2*1024*1024*1024;
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
pub(super) enum Source { Binance, BinanceF, Okx, OkxF, Bybit, BybitF, Coinbase, Kraken, Hl, Deribit }
impl Source {
    pub(super) fn parse(v:&Value)->Result<Self>{
        use Source::*;
        match (s(v,"venue")?,s(v,"market")?,s(v,"symbol")?){
            ("binance","spot","BTCUSDT")=>Ok(Binance),
            ("binance","usdt_perpetual","BTCUSDT")=>Ok(BinanceF),
            ("okx","spot","BTC-USDT")=>Ok(Okx),
            ("okx","usdt_perpetual","BTC-USDT-SWAP")=>Ok(OkxF),
            ("bybit","spot","BTCUSDT")=>Ok(Bybit),
            ("bybit","usdt_perpetual","BTCUSDT")=>Ok(BybitF),
            ("coinbase","spot","BTC-USD")=>Ok(Coinbase),
            ("kraken","spot","BTC/USD")=>Ok(Kraken),
            ("hyperliquid","usdc_collateral_perpetual","BTC")=>Ok(Hl),
            ("deribit","btc_settled_options","BTC")=>Ok(Deribit),
            _=>Err("unknown source identity".into()),
        }
    }
    fn symbol(self)->&'static str{
        match self{Self::Okx=>"BTC-USDT",Self::OkxF=>"BTC-USDT-SWAP",Self::Coinbase=>"BTC-USD",Self::Kraken=>"BTC/USD",Self::Hl|Self::Deribit=>"BTC",_=>"BTCUSDT"}
    }
    fn price_unit(self)->&'static str{
        match self{Self::Coinbase|Self::Kraken=>"USD_per_BTC",Self::Deribit=>"BTC_per_option_unit",_=>"USDT_per_BTC"}
    }
    fn qty_unit(self)->&'static str{if self==Self::OkxF{"contract"}else if self==Self::Deribit{"source_option_amount"}else{"BTC"}}
}
fn s<'a>(v:&'a Value,k:&str)->Result<&'a str>{v.get(k).and_then(Value::as_str).ok_or_else(||format!("missing text {k}").into())}
fn u(v:&Value,k:&str)->Result<u64>{v.get(k).and_then(Value::as_u64).ok_or_else(||format!("missing integer {k}").into())}
fn identity(v:&Value,k:&str,want:&str)->Result<()>{if s(v,k)?!=want{return Err("instrument mismatch".into());}Ok(())}
fn arr<'a>(v:&'a Value,k:&str)->Result<&'a Vec<Value>>{v.get(k).and_then(Value::as_array).ok_or_else(||format!("missing array {k}").into())}
fn decimal(v:&Value,signed:bool,zero:bool)->Result<String>{
    let t=if let Some(s)=v.as_str(){s.to_owned()}else if let Some(n)=v.as_number(){n.to_string()}else{return Err("invalid decimal type".into())};
    if t.is_empty()||t.len()>128{return Err("decimal length".into());}
    let body=if signed{t.strip_prefix('-').unwrap_or(&t)}else{&t};
    // Plain decimal or exponent syntax, no float conversion. Bounded exponent.
    let mut parts=body.split(['e','E']);
    let m=parts.next().ok_or("missing mantissa")?;
    if let Some(e)=parts.next(){
        let n=e.parse::<i32>().map_err(|_|"invalid decimal exponent")?;
        if n.unsigned_abs()>1000||parts.next().is_some(){return Err("decimal exponent bound".into());}
    }
    let (a,b)=m.split_once('.').map_or((m,None),|(a,b)|(a,Some(b)));
    if a.is_empty()||!a.bytes().all(|x|x.is_ascii_digit())||b.is_some_and(|b|b.is_empty()||!b.bytes().all(|x|x.is_ascii_digit())){return Err("invalid decimal syntax".into());}
    if !zero&&!m.bytes().any(|x|matches!(x,b'1'..=b'9')){return Err("zero decimal".into());}
    Ok(t)
}
fn d(v:&Value,k:&str,signed:bool,zero:bool)->Result<String>{decimal(v.get(k).ok_or_else(||format!("missing decimal {k}"))?,signed,zero)}
fn opt(v:&Value,k:&str,signed:bool,zero:bool)->Result<Value>{
    match v.get(k){None|Some(Value::Null)=>Ok(Value::Null),Some(x)=>Ok(json!(decimal(x,signed,zero)?))}
}
fn millis(v:&Value,k:&str)->Result<u64>{
    let x=v.get(k).ok_or("missing source timestamp")?;
    if let Some(n)=x.as_u64(){return Ok(n);}
    let t=x.as_str().ok_or("invalid source timestamp")?;
    if !t.is_empty()&&t.bytes().all(|c|c.is_ascii_digit()){return Ok(t.parse()?);}
    Ok(u64::try_from(chrono::DateTime::parse_from_rfc3339(t)?.timestamp_millis())?)
}
fn id(v:&Value,k:&str)->Result<String>{
    let x=v.get(k).ok_or("missing id")?;
    if let Some(n)=x.as_u64(){return Ok(n.to_string());}
    let t=x.as_str().ok_or("invalid id")?;
    if t.is_empty()||t.len()>128{return Err("invalid id length".into());}Ok(t.to_owned())
}
fn direction(x:&str)->Result<&'static str>{match x{"buy"|"Buy"|"BUY"|"B"=>Ok("buy"),"sell"|"Sell"|"SELL"|"A"=>Ok("sell"),_=>Err("invalid side".into())}}
fn trade(src:Source,v:&Value,pk:&str,qk:&str,ik:&str,tk:&str,side:&str,role:&str)->Result<Value>{
    let direction=direction(side)?;
    let taker=match role{"taker"=>Some(direction),"maker"=>Some(if direction=="buy"{"sell"}else{"buy"}),_=>None};
    Ok(json!({"price":d(v,pk,false,false)?,"quantity":d(v,qk,false,false)?,"trade_id":id(v,ik)?,
        "exchange_time_ms":millis(v,tk)?,"source_time":v[tk],"side":direction,"side_role":role,"taker_side":taker,
        "quantity_unit":src.qty_unit(),"price_unit":src.price_unit()}))
}
fn levels(rows:&[Value],objects:bool,delta:bool)->Result<Vec<Value>>{
    if rows.len()>20_000{return Err("too many book levels".into());}
    rows.iter().map(|r|{
        let (p,q)=if objects{(r.get("px"),r.get("sz"))}else{(r.get(0),r.get(1))};
        Ok(json!({"price":decimal(p.ok_or("missing level price")?,false,false)?,
            "quantity":decimal(q.ok_or("missing level quantity")?,false,delta)?,
            "order_count":if objects{r.get("n").cloned().unwrap_or(Value::Null)}else{r.get(3).cloned().unwrap_or(Value::Null)}}))
    }).collect()
}
fn book(src:Source,b:&[Value],a:&[Value],objects:bool,delta:bool,time:Option<u64>,seq:Value)->Result<Value>{
    Ok(json!({"type":if delta{"book_delta"}else{"book_snapshot"},"exchange_time_ms":time,
        "sequence":seq,"price_unit":src.price_unit(),"quantity_unit":src.qty_unit(),
        "bids":levels(b,objects,delta)?,"asks":levels(a,objects,delta)?,
        "coverage":if delta{"incremental_not_book"}else{"source_visible_levels"}}))
}
fn mark(src:Source,v:&Value,pk:&str,ik:&str,fk:&str,ok:&str,time:Option<u64>)->Result<Value>{
    Ok(json!({"type":"derivative_metrics","exchange_time_ms":time,"price_unit":src.price_unit(),
        "mark_price":opt(v,pk,false,false)?,"index_or_oracle_price":opt(v,ik,false,false)?,
        "reference_kind":if src==Source::Hl{"oracle"}else{"index"},
        "funding_rate_fraction":opt(v,fk,true,true)?,"open_interest":opt(v,ok,false,true)?,
        "open_interest_unit":if src==Source::OkxF{"contract"}else{"BTC"},
        "funding_period_seconds":if src==Source::Hl{Some(3600)}else{None::<u64>}}))
}
pub(super) fn normalize(src:Source,kind:&str,raw:&str)->Result<Value>{
    use Source::*;
    if kind=="oi_error"{return Ok(json!({"type":"source_error","reason":raw}));}
    if raw=="pong"&&matches!(src,Okx|OkxF){return Ok(json!({"type":"control","channel":"pong"}));}
    let v:Value=serde_json::from_str(raw)?;
    if kind=="oi"&&src==BinanceF{
        identity(&v,"symbol",src.symbol())?;
        return Ok(json!({"type":"derivative_metrics","exchange_time_ms":millis(&v,"time")?,"open_interest":d(&v,"openInterest",false,true)?,"open_interest_unit":"BTC"}));
    }
    if src==Deribit{
        if !matches!(kind,"option_catalog"|"option_chain"){return Err("unexpected options record".into());}
        if v.get("error").is_some()||s(&v,"jsonrpc")?!="2.0"{return Err("option RPC error".into());}
        let mut out=Vec::new();
        for r in arr(&v,"result")?{
            let n=s(r,"instrument_name")?;
            if !n.starts_with("BTC-")||!(n.ends_with("-C")||n.ends_with("-P")){return Err("wrong option identity".into());}
            identity(r,"base_currency","BTC")?;
            if kind=="option_catalog"{
                identity(r,"settlement_currency","BTC")?;identity(r,"kind","option")?;
                let side=s(r,"option_type")?;
                if !(side=="call"&&n.ends_with("-C")||side=="put"&&n.ends_with("-P")){return Err("option type mismatch".into());}
                out.push(json!({"instrument":n,"option_type":side,"strike":d(r,"strike",false,false)?,"strike_unit":"USD_per_BTC","expiry_ms":u(r,"expiration_timestamp")?,"contract_size":d(r,"contract_size",false,false)?,"settlement":"BTC"}));
            }else{
                out.push(json!({"instrument":n,"summary_creation_ms":u(r,"creation_timestamp")?,
                    "mark_price":d(r,"mark_price",false,true)?,"bid":opt(r,"bid_price",false,true)?,"ask":opt(r,"ask_price",false,true)?,
                    "price_unit":src.price_unit(),"mark_iv_percent":d(r,"mark_iv",false,true)?,
                    "open_interest":d(r,"open_interest",false,true)?,"open_interest_unit":"source_option_amount","oi_delay_seconds":28800,
                    "volume":d(r,"volume",false,true)?,"volume_unit":"source_option_amount"}));
            }
        }
        return Ok(json!({"type":kind,"rows":out}));
    }
    if kind=="snapshot"&&matches!(src,Binance|BinanceF){
        let t=if src==BinanceF&&v.get("E").is_some(){Some(millis(&v,"E")?)}else{None};
        return book(src,arr(&v,"bids")?,arr(&v,"asks")?,false,false,t,json!({"last":u(&v,"lastUpdateId")?}));
    }
    if kind!="event"{return Err("unexpected normalization record kind".into());}
    match src{
        Binance|BinanceF=>{
            let channel=s(&v,"stream")?;let x=v.get("data").ok_or("missing Binance data")?;
            if x.get("st").is_some_and(|a|a.as_u64()!=Some(1)){return Err("wrong Binance contract type".into());}
            match (channel,s(x,"e")?){
                ("btcusdt@depth@100ms","depthUpdate")=>{
                    identity(x,"s",src.symbol())?;
                    book(src,arr(x,"b")?,arr(x,"a")?,false,true,Some(millis(x,"E")?),json!({"first":u(x,"U")?,"last":u(x,"u")?,"previous":x.get("pu")}))
                }
                ("btcusdt@aggTrade","aggTrade")=>{
                    identity(x,"s",src.symbol())?;
                    let maker=x.get("m").and_then(Value::as_bool).ok_or("missing maker flag")?;
                    let mut r=trade(src,x,"p","q","a","T",if maker{"buy"}else{"sell"},"maker")?;
                    r["aggregation"]=json!("provider_aggregate");
                    r["normal_quantity"]=opt(x,"nq",false,true)?;
                    Ok(json!({"type":"trade_batch","rows":[r]}))
                }
                ("btcusdt@markPrice@1s","markPriceUpdate") if src==BinanceF=>{
                    identity(x,"s",src.symbol())?;
                    let mut m=mark(src,x,"p","i","r","unused",Some(millis(x,"E")?))?;
                    m["next_funding_ms"]=json!(millis(x,"T")?);Ok(m)
                }
                ("btcusdt@forceOrder","forceOrder") if src==BinanceF=>{
                    let o=x.get("o").ok_or("missing liquidation order")?;identity(o,"s",src.symbol())?;
                    Ok(json!({"type":"liquidation_batch","coverage":"sampled","rows":[{"side":direction(s(o,"S")?)?,"side_role":"order",
                        "order_quantity":d(o,"q",false,false)?,"filled_quantity":d(o,"z",false,true)?,"last_fill_quantity":d(o,"l",false,true)?,
                        "order_price":d(o,"p",false,true)?,"average_price":d(o,"ap",false,true)?,"exchange_time_ms":millis(o,"T")?,
                        "quantity_unit":src.qty_unit(),"price_unit":src.price_unit()}]}))
                }
                _=>Err("unknown Binance channel".into()),
            }
        }
        Okx|OkxF=>{
            if v.get("event").is_some(){return Ok(json!({"type":"control","channel":s(&v,"event")?}));}
            let arg=v.get("arg").ok_or("missing OKX arg")?;
            let ch=s(arg,"channel")?;
            let sym=if src==OkxF&&ch=="index-tickers"{"BTC-USDT"}else{src.symbol()};
            identity(arg,"instId",sym)?;
            let rows=arr(&v,"data")?;
            if rows.is_empty(){return Err("empty OKX rows".into());}
            if ch=="trades"{
                let mut out=Vec::new();
                for x in rows{
                    identity(x,"instId",sym)?;
                    let mut r=trade(src,x,"px","sz","tradeId","ts",s(x,"side")?,"taker")?;
                    r["aggregation"]=json!("provider_trade_message");r["source_count"]=x.get("count").cloned().unwrap_or(Value::Null);
                    out.push(r);
                }
                return Ok(json!({"type":"trade_batch","rows":out}));
            }
            if rows.len()!=1{return Err("expected one OKX row".into());}
            let x=&rows[0];let t=Some(millis(x,"ts")?);
            if ch=="books5"{return book(src,arr(x,"bids")?,arr(x,"asks")?,false,false,t,json!({"last":x.get("seqId")}));}
            if src!=OkxF{return Err("unexpected spot metric".into());}
            identity(x,"instId",sym)?;
            let mut m=match ch{
                "mark-price"=>mark(src,x,"markPx","unused","unused","unused",t)?,
                "index-tickers"=>mark(src,x,"unused","idxPx","unused","unused",t)?,
                "funding-rate"=>mark(src,x,"unused","unused","fundingRate","unused",t)?,
                "open-interest"=>mark(src,x,"unused","unused","unused","oi",t)?,
                _=>return Err("unknown OKX metric".into()),
            };
            if ch=="funding-rate"{m["funding_time_ms"]=json!(millis(x,"fundingTime")?);m["next_funding_ms"]=json!(millis(x,"nextFundingTime")?);}
            if ch=="open-interest"{m["open_interest_btc"]=json!(d(x,"oiCcy",false,true)?);m["open_interest_usd"]=json!(d(x,"oiUsd",false,true)?);}
            Ok(m)
        }
        Bybit|BybitF=>{
            if v.get("op").is_some(){return Ok(json!({"type":"control","channel":s(&v,"op")?}));}
            let x=v.get("data").ok_or("missing Bybit data")?;
            let t=Some(millis(&v,"ts")?);
            match s(&v,"topic")?{
                "orderbook.1.BTCUSDT"=>{identity(x,"s",src.symbol())?;identity(&v,"type","snapshot")?;book(src,arr(x,"b")?,arr(x,"a")?,false,false,t,json!({"last":u(x,"u")?,"cross_sequence":u(x,"seq")?}))}
                "publicTrade.BTCUSDT"=>{
                    let mut out=Vec::new();
                    for r in x.as_array().ok_or("invalid trade batch")?{
                        identity(r,"s",src.symbol())?;let mut row=trade(src,r,"p","v","i","T",s(r,"S")?,"taker")?;
                        row["block_trade"]=r.get("BT").cloned().unwrap_or(Value::Null);out.push(row);
                    }
                    Ok(json!({"type":"trade_batch","rows":out}))
                }
                "tickers.BTCUSDT" if src==BybitF=>{
                    identity(x,"symbol",src.symbol())?;
                    let mut m=mark(src,x,"markPrice","indexPrice","fundingRate","openInterest",t)?;
                    m["update_kind"]=json!(s(&v,"type")?);
                    m["open_interest_value_usdt"]=opt(x,"openInterestValue",false,true)?;
                    m["single_open_interest_btc"]=opt(x,"singleOpenInterest",false,true)?;
                    if x.get("nextFundingTime").is_some(){m["next_funding_ms"]=json!(millis(x,"nextFundingTime")?);}
                    Ok(m)
                }
                "allLiquidation.BTCUSDT" if src==BybitF=>{
                    let mut out=Vec::new();
                    for r in x.as_array().ok_or("invalid liquidation batch")?{
                        identity(r,"s",src.symbol())?;
                        out.push(json!({"side":direction(s(r,"S")?)?,"side_role":"position","bankruptcy_price":d(r,"p",false,false)?,
                            "filled_quantity":d(r,"v",false,false)?,"exchange_time_ms":millis(r,"T")?,"quantity_unit":src.qty_unit(),"price_unit":src.price_unit()}));
                    }
                    Ok(json!({"type":"liquidation_batch","coverage":"provider_all_liquidation_channel","rows":out}))
                }
                _=>Err("unknown Bybit topic".into()),
            }
        }
        Coinbase=>{
            let ch=s(&v,"type")?;
            if ch=="subscriptions"{return Ok(json!({"type":"control","channel":ch}));}
            identity(&v,"product_id",src.symbol())?;
            match ch{
                "match"=>Ok(json!({"type":"trade_batch","rows":[trade(src,&v,"price","size","trade_id","time",s(&v,"side")?,"maker")?]})),
                "last_match"|"heartbeat"=>Ok(json!({"type":"control","channel":ch})),
                "ticker"=>Ok(json!({"type":"quote","exchange_time_ms":millis(&v,"time")?,"time_role":"last_trade","source_time":v["time"],
                    "bid":d(&v,"best_bid",false,false)?,"ask":d(&v,"best_ask",false,false)?,"bid_size":opt(&v,"best_bid_size",false,true)?,"ask_size":opt(&v,"best_ask_size",false,true)?,"price_unit":src.price_unit(),"quantity_unit":src.qty_unit()})),
                _=>Err("unknown Coinbase frame".into()),
            }
        }
        Kraken=>{
            if v.get("method").is_some(){return Ok(json!({"type":"control","channel":s(&v,"method")?}));}
            let ch=s(&v,"channel")?;
            if matches!(ch,"status"|"heartbeat"){return Ok(json!({"type":"control","channel":ch}));}
            let rows=arr(&v,"data")?;
            match ch{
                "trade"=>{identity(&v,"type","update")?;let mut out=Vec::new();for x in rows{identity(x,"symbol",src.symbol())?;out.push(trade(src,x,"price","qty","trade_id","timestamp",s(x,"side")?,"taker")?);}Ok(json!({"type":"trade_batch","rows":out}))}
                "ticker" if rows.len()==1=>{let x=&rows[0];identity(x,"symbol",src.symbol())?;Ok(json!({"type":"quote","exchange_time_ms":millis(x,"timestamp")?,"source_time":x["timestamp"],"bid":d(x,"bid",false,false)?,"ask":d(x,"ask",false,false)?,"bid_size":d(x,"bid_qty",false,true)?,"ask_size":d(x,"ask_qty",false,true)?,"price_unit":src.price_unit(),"quantity_unit":src.qty_unit()}))}
                _=>Err("unknown Kraken channel".into()),
            }
        }
        Hl=>{
            let ch=s(&v,"channel")?;
            if matches!(ch,"pong"|"subscriptionResponse"){return Ok(json!({"type":"control","channel":ch}));}
            let x=v.get("data").ok_or("missing HL data")?;
            match ch{
                "trades"=>{let mut out=Vec::new();for r in x.as_array().ok_or("invalid HL trade batch")?{identity(r,"coin",src.symbol())?;let mut row=trade(src,r,"px","sz","tid","time",s(r,"side")?,"source")?;row["id_scope"]=json!("coin,time,tid");out.push(row);}Ok(json!({"type":"trade_batch","rows":out}))}
                "l2Book"=>{identity(x,"coin",src.symbol())?;let r=arr(x,"levels")?;if r.len()!=2{return Err("invalid HL sides".into());}book(src,r[0].as_array().ok_or("invalid bids")?,r[1].as_array().ok_or("invalid asks")?,true,false,Some(millis(x,"time")?),Value::Null)}
                "activeAssetCtx"=>{identity(x,"coin",src.symbol())?;mark(src,x.get("ctx").ok_or("missing HL context")?,"markPx","oraclePx","funding","openInterest",None)}
                _=>Err("unknown HL channel".into()),
            }
        }
        Deribit=>unreachable!(),
    }
}

fn write(out:&mut impl Write,v:&Value,total:&mut u64,lineage:Option<&mut Lineage>)->Result<()>{
    let line=serde_json::to_vec(v)?;
    let n=line.len() as u64+1;
    if n>OUTPUT_LIMIT-*total{return Err("normalized output limit".into());}
    out.write_all(&line)?;out.write_all(b"\n")?;*total+=n;
    if let Some(l)=lineage{l.normalized(&line);l.normalized(b"\n");}Ok(())
}
pub(super) fn run(input:&Path,output:&Path)->Result<()>{
    let mut reader=BufReader::new(File::open(input)?);
    let mut out=BufWriter::new(OpenOptions::new().create_new(true).write(true).open(output)?);
    let mut source=None;let mut metadata=Value::Null;let mut seq=0u64;let mut session=0u64;let mut active=false;let mut ended=false;
    let mut previous_mono=0u64;let mut input_bytes=0u64;let mut total=0u64;let mut mapped=0u64;let mut rejected=0u64;
    let mut line=Vec::new();let mut lineage=Lineage::default();
    loop{
        line.clear();let n=reader.by_ref().take(LIMIT as u64+1).read_until(b'\n',&mut line)?;
        if n==0{break;}
        input_bytes+=n as u64;
        if n>LIMIT||input_bytes>ARCHIVE_LIMIT||!line.ends_with(b"\n")||ended{return Err("invalid archive size/termination".into());}
        lineage.raw(&line);
        let r:Value=serde_json::from_slice(&line)?;
        if r.as_object().is_none_or(|m|m.len()!=7)||u(&r,"version")?!=2||u(&r,"seq")?!=seq{return Err("invalid raw envelope sequence".into());}
        let k=s(&r,"kind")?;let raw=s(&r,"raw")?;let sid=u(&r,"session")?;let mono=u(&r,"receipt_mono_ns")?;let wall=u(&r,"receipt_wall_ms")?;
        if mono<previous_mono{return Err("raw monotonic clock regressed".into());}previous_mono=mono;
        let payload=match k{
            "run_begin" if seq==0&&sid==0=>{metadata=serde_json::from_str(raw)?;source=Some(Source::parse(&metadata)?);json!({"type":"run_begin"})}
            "session_begin" if source.is_some()&&!active&&sid==session+1&&raw.is_empty()=>{active=true;session=sid;json!({"type":"session_begin"})}
            "session_end"|"session_error" if active&&sid==session=>{active=false;json!({"type":k,"reason":raw})}
            "run_end" if source.is_some()&&!active&&sid==0=>{ended=true;json!({"type":"run_end","raw_summary":serde_json::from_str::<Value>(raw)?})}
            "event"|"snapshot"|"oi"|"oi_error"|"option_catalog"|"option_chain" if active&&sid==session=>{
                match normalize(source.ok_or("missing source")?,k,raw){Ok(v)=>{mapped+=1;v},Err(e)=>{rejected+=1;json!({"type":"rejected","reason":e.to_string()})}}
            }
            _=>return Err("invalid archive lifecycle".into()),
        };
        write(&mut out,&json!({"version":1,"source":metadata,"raw_seq":seq,"session":sid,"receipt_wall_ms":wall,"receipt_mono_ns":mono,"payload":payload}),&mut total,Some(&mut lineage))?;
        seq+=1;
    }
    if !ended{return Err("missing archive terminal marker".into());}
    write(&mut out,&json!({"version":1,"type":"normalization_end","input_records":seq,"mapped_records":mapped,"rejected_records":rejected,"scope":"raw observations, not accepted-event replay","provenance":lineage.report()}),&mut total,None)?;
    out.flush()?;out.get_ref().sync_all()?;
    println!("normalized raw_records={seq} mapped={mapped} rejected={rejected}");
    if rejected>0{return Err("normalization rejected records; see output".into());}Ok(())
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn coinbase_maker_and_precision(){
        let r=normalize(Source::Coinbase,"event",r#"{"type":"match","product_id":"BTC-USD","price":"100.000000001","size":"0.01","trade_id":1,"side":"sell","time":"1970-01-01T00:00:01.123456Z"}"#).unwrap();
        assert_eq!(r["rows"][0]["taker_side"],"buy");assert_eq!(r["rows"][0]["price"],"100.000000001");assert_eq!(r["rows"][0]["exchange_time_ms"],1123);
        assert_eq!(r["rows"][0]["price_unit"],"USD_per_BTC");
    }
    #[test]fn okx_contract_and_liquidation_semantics(){
        let r=normalize(Source::OkxF,"event",r#"{"arg":{"channel":"trades","instId":"BTC-USDT-SWAP"},"data":[{"instId":"BTC-USDT-SWAP","px":"100","sz":"2","tradeId":"1","side":"buy","ts":"1000"}]}"#).unwrap();
        assert_eq!(r["rows"][0]["quantity_unit"],"contract");
        let l=normalize(Source::BybitF,"event",r#"{"topic":"allLiquidation.BTCUSDT","ts":1000,"data":[{"s":"BTCUSDT","S":"Buy","p":"100","v":"1","T":999}]}"#).unwrap();
        assert_eq!(l["rows"][0]["side_role"],"position");assert!(l["rows"][0].get("trade_price").is_none());
    }
    #[test]fn delta_missing_fields_and_hl_receipt_only(){
        let r=normalize(Source::BybitF,"event",r#"{"topic":"tickers.BTCUSDT","type":"delta","ts":1000,"data":{"symbol":"BTCUSDT","openInterest":"1.123456789123"}}"#).unwrap();
        assert!(r["mark_price"].is_null());assert_eq!(r["open_interest"],"1.123456789123");
        let h=normalize(Source::Hl,"event",r#"{"channel":"activeAssetCtx","data":{"coin":"BTC","ctx":{"markPx":"100","oraclePx":"99","funding":"-0.001","openInterest":"2"}}}"#).unwrap();
        assert!(h["exchange_time_ms"].is_null());assert_eq!(h["funding_period_seconds"],3600);
    }
    #[test]fn book_deletion_and_wrong_symbol(){
        let x=r#"{"stream":"btcusdt@depth@100ms","data":{"e":"depthUpdate","s":"BTCUSDT","E":1000,"U":1,"u":2,"b":[["99","0"]],"a":[]}}"#;
        let d=normalize(Source::Binance,"event",x).unwrap();assert_eq!(d["type"],"book_delta");assert_eq!(d["bids"][0]["quantity"],"0");
        assert!(normalize(Source::Binance,"event",&x.replace("BTCUSDT","ETHUSDT")).is_err());
    }
    #[test]fn exact_number_and_option_delay(){
        let n:Value=serde_json::from_str("0.123456789123456789").unwrap();assert_eq!(decimal(&n,false,true).unwrap(),"0.123456789123456789");
        assert!(decimal(&json!("NaN"),true,true).is_err());
        let c=normalize(Source::Deribit,"option_chain",r#"{"jsonrpc":"2.0","result":[{"instrument_name":"BTC-25DEC26-100000-C","base_currency":"BTC","creation_timestamp":1000,"mark_price":0.1,"mark_iv":40,"open_interest":123,"volume":0}]}"#).unwrap();
        assert_eq!(c["rows"][0]["oi_delay_seconds"],28800);assert!(c["rows"][0]["bid"].is_null());
    }
    #[test]fn source_identity_is_strict(){
        assert!(Source::parse(&json!({"venue":"hyperliquid","market":"usdt_perpetual","symbol":"BTC"})).is_err());
        assert_eq!(Source::parse(&json!({"venue":"hyperliquid","market":"usdc_collateral_perpetual","symbol":"BTC"})).unwrap(),Source::Hl);
    }
}
