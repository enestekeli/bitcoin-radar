//! Point-in-time instrument metadata and exact, non-backfilled conversions.
use super::{Result,wall_ms,normalize::Source};
use serde_json::{json,Value};
use std::{fs::{File,OpenOptions},io::{BufRead,BufReader,BufWriter,Read,Write},path::Path,time::Duration};
const OKX:&str="https://www.okx.com/api/v5/public/instruments?instType=SWAP&instId=BTC-USDT-SWAP";
const BYBIT:&str="https://api.bybit.com/v5/market/instruments-info?category=linear&symbol=BTCUSDT";
const META_LIMIT:u64=1024*1024;
const MAX_LINE:u64=32*1024*1024;
const MAX_FILE:u64=2*1024*1024*1024;
const MAX_META_AGE:u64=3600_000;

fn s<'a>(v:&'a Value,k:&str)->Result<&'a str>{v.get(k).and_then(Value::as_str).ok_or_else(||format!("missing metadata {k}").into())}
fn u(v:&Value,k:&str)->Result<u64>{v.get(k).and_then(Value::as_u64).ok_or_else(||format!("invalid metadata {k}").into())}
fn eq(v:&Value,k:&str,x:&str)->Result<()>{if s(v,k)?!=x{return Err("metadata identity mismatch".into());}Ok(())}
#[derive(Clone,Copy,Debug,PartialEq,Eq)]
struct Dec{n:i128,scale:u32}
impl Dec{
    fn parse(t:&str)->Result<Self>{
        if t.is_empty()||t.len()>64{return Err("decimal length".into());}
        let neg=t.starts_with('-');let t=t.strip_prefix('-').unwrap_or(t);
        let(a,b)=t.split_once('.').unwrap_or((t,""));
        if a.is_empty()||!a.bytes().all(|c|c.is_ascii_digit())||!b.bytes().all(|c|c.is_ascii_digit())||(t.contains('.')&&b.is_empty())||b.len()>28{return Err("unsupported exact decimal".into());}
        let n=format!("{a}{b}").parse::<i128>()?;
        Ok(Self{n:if neg{-n}else{n},scale:b.len() as u32})
    }
    fn mul(self,other:Self)->Result<Self>{
        let mut n=self.n.checked_mul(other.n).ok_or("exact decimal overflow")?;
        let mut scale=self.scale.checked_add(other.scale).ok_or("scale overflow")?;
        while scale>0&&n%10==0{n/=10;scale-=1;}
        if scale>56{return Err("unsupported product scale".into());}Ok(Self{n,scale})
    }
    fn fmt(self)->String{
        let mut t=self.n.unsigned_abs().to_string();let k=self.scale as usize;
        if k>0{if t.len()<=k{t=format!("{}{}", "0".repeat(k+1-t.len()),t);}
            t.insert(t.len()-k,'.');while t.ends_with('0'){t.pop();}if t.ends_with('.') {t.pop();}}
        if self.n<0{t.insert(0,'-');}t
    }
}
fn positive(v:&Value,k:&str)->Result<Dec>{let x=Dec::parse(s(v,k)?)?;if x.n<=0{return Err("nonpositive contract factor".into());}Ok(x)}
fn singleton(v:&Value)->Result<&Value>{let a=v.as_array().ok_or("missing metadata rows")?;if a.len()!=1{return Err("expected one instrument".into());}Ok(&a[0])}
fn okx_factor(raw:&str)->Result<Dec>{
    let v:Value=serde_json::from_str(raw)?;eq(&v,"code","0")?;
    let r=singleton(&v["data"])?;
    for(k,x)in [("instId","BTC-USDT-SWAP"),("instType","SWAP"),("ctType","linear"),("ctValCcy","BTC"),("settleCcy","USDT"),("state","live")]{eq(r,k,x)?;}
    // OKX defines notional per contract = ctVal * ctMult in ctValCcy.
    positive(r,"ctVal")?.mul(positive(r,"ctMult")?)
}
fn period(seconds:u64)->Result<u64>{if seconds==0||seconds>86400||seconds%60!=0{return Err("unsupported funding period".into());}Ok(seconds)}
fn bybit_period(raw:&str)->Result<u64>{
    let v:Value=serde_json::from_str(raw)?;
    if u(&v,"retCode")?!=0{return Err("Bybit metadata API error".into());}
    eq(&v["result"],"category","linear")?;let r=singleton(&v["result"]["list"])?;
    for(k,x)in [("symbol","BTCUSDT"),("contractType","LinearPerpetual"),("baseCoin","BTC"),("quoteCoin","USDT"),("settleCoin","USDT"),("status","Trading")]{eq(r,k,x)?;}
    period(u(r,"fundingInterval")?.checked_mul(60).ok_or("funding interval overflow")?)
}
async fn request(client:&reqwest::Client,url:&str)->Result<String>{
    let mut r=client.get(url).send().await?.error_for_status()?;
    let mut bytes=Vec::new();
    while let Some(c)=r.chunk().await?{if c.len() as u64>META_LIMIT-bytes.len() as u64{return Err("metadata response too large".into());}bytes.extend_from_slice(&c);}
    Ok(String::from_utf8(bytes)?)
}
async fn snapshot(client:&reqwest::Client,url:&str,venue:&str)->Value{
    let result=request(client,url).await;
    let observed=wall_ms().ok();
    let (raw,validation)=match result{
        Ok(raw)=>{let valid=if venue=="okx"{okx_factor(&raw).map(|x|json!({"btc_per_contract":x.fmt()}))}
            else{bybit_period(&raw).map(|x|json!({"funding_period_seconds":x}))};
            (Some(raw),match valid{Ok(x)=>json!({"ok":true,"fields":x}),Err(e)=>json!({"ok":false,"error":e.to_string()})})}
        Err(e)=>(None,json!({"ok":false,"error":e.to_string()})),
    };
    json!({"venue":venue,"url":url,"observed_wall_ms":observed,"raw":raw,"validation":validation})
}
pub(super) async fn fetch(output:&Path)->Result<()>{
    let mut f=OpenOptions::new().create_new(true).write(true).open(output)?;
    let client=reqwest::Client::builder().timeout(Duration::from_secs(8)).build()?;
    let(a,b)=tokio::join!(snapshot(&client,OKX,"okx"),snapshot(&client,BYBIT,"bybit"));
    let all=a["validation"]["ok"]==true&&b["validation"]["ok"]==true&&a["observed_wall_ms"].is_u64()&&b["observed_wall_ms"].is_u64();
    serde_json::to_writer_pretty(&mut f,&json!({"version":1,"sources":[a,b],"scope":"point-in-time REST instrument observations"}))?;
    f.write_all(b"\n")?;f.sync_all()?;
    if !all{return Err("one or more metadata requests failed; see snapshot".into());}Ok(())
}
#[derive(Default)]
struct Metadata{okx:Option<(u64,Dec)>,bybit:Option<(u64,u64)>}
fn load(path:&Path)->Result<Metadata>{
    let mut bytes=Vec::new();File::open(path)?.take(4*META_LIMIT+1).read_to_end(&mut bytes)?;
    if bytes.len() as u64>4*META_LIMIT{return Err("metadata file exceeds bound".into());}
    let v:Value=serde_json::from_slice(&bytes)?;
    if u(&v,"version")?!=1{return Err("unsupported metadata version".into());}
    let rows=v["sources"].as_array().ok_or("missing metadata sources")?;
    if rows.len()!=2{return Err("invalid metadata source count".into());}
    let mut m=Metadata::default();let mut seen=std::collections::HashSet::new();
    for r in rows{
        let venue=s(r,"venue")?;if !seen.insert(venue){return Err("duplicate metadata source".into());}
        let url=match venue{"okx"=>OKX,"bybit"=>BYBIT,_=>return Err("unknown metadata source".into())};eq(r,"url",url)?;
        if r["validation"]["ok"]!=true{continue;}
        let t=u(r,"observed_wall_ms")?;let raw=s(r,"raw")?;
        if raw.len() as u64>META_LIMIT{return Err("metadata body exceeds bound".into());}
        // Never trust cached derived fields; derive again from raw response.
        if venue=="okx"{m.okx=Some((t,okx_factor(raw)?));}else{m.bybit=Some((t,bybit_period(raw)?));}
    }
    Ok(m)
}
fn usable<T:Copy>(x:Option<(u64,T)>,wall:u64)->Option<(u64,T)>{x.filter(|(t,_)|*t<=wall&&wall-*t<=MAX_META_AGE)}
fn quantity(row:&mut Value,key:&str,factor:Option<(u64,Dec)>)->Result<bool>{
    let Some(raw)=row.get(key).and_then(Value::as_str)else{return Ok(false);};
    let Some((t,f))=factor else{return Ok(false);};
    let q=Dec::parse(raw)?;if q.n<0{return Err("negative contract quantity".into());}
    row["quantity_btc"]=json!(q.mul(f)?.fmt());row["contract_metadata_observed_ms"]=json!(t);Ok(true)
}
fn funding(rate:&str,seconds:u64)->Result<Value>{
    let r=Dec::parse(rate)?;let numerator=r.mul(Dec{n:28800,scale:0})?;
    // Exact rational avoids rounding repeating decimals. Not a forecast or
    // compound return; simple linear rate-equivalent across intervals.
    Ok(json!({"numerator":numerator.fmt(),"denominator":period(seconds)?,"target_period_seconds":28800,"method":"linear_rate_equivalent"}))
}
fn enrich_payload(src:Source,p:&mut Value,wall:u64,m:&Metadata)->Result<(u64,u64)>{
    let k=s(p,"type")?.to_owned();let mut converted=0;let mut missing=0;
    if src==Source::OkxF{
        let factor=usable(m.okx,wall);
        match k.as_str(){
            "trade_batch"=>{for r in p["rows"].as_array_mut().ok_or("missing trades")?{
                if r["quantity_unit"]!="contract"{return Err("wrong trade quantity unit".into());}
                if quantity(r,"quantity",factor)?{converted+=1;}else{missing+=1;}
            }}
            "book_snapshot"|"book_delta"=>{
                eq(p,"quantity_unit","contract")?;
                for side in ["bids","asks"]{for r in p[side].as_array_mut().ok_or("missing book side")?{
                    if quantity(r,"quantity",factor)?{converted+=1;}else{missing+=1;}
                }}
            }
            "derivative_metrics" if p["open_interest"].is_string()=>{
                eq(p,"open_interest_unit","contract")?;
                if let Some((t,f))=factor{
                    let x=Dec::parse(s(p,"open_interest")?)?;if x.n<0{return Err("negative OI".into());}
                    p["open_interest_btc_from_contracts"]=json!(x.mul(f)?.fmt());
                    p["contract_metadata_observed_ms"]=json!(t);converted+=1;
                }else{missing+=1;}
            }
            _=>{}
        }
    }
    if k=="derivative_metrics"&&p["funding_rate_fraction"].is_string(){
        let observed_period=match src{
            Source::OkxF=>{
                let interval=p["next_funding_ms"].as_u64().zip(p["funding_time_ms"].as_u64())
                    .and_then(|(next,current)|next.checked_sub(current)).filter(|n|n%1000==0).map(|n|n/1000).and_then(|n|period(n).ok());
                interval.map(|n|(n,"provider_next_minus_current",None))
            }
            Source::BybitF=>usable(m.bybit,wall).map(|(t,n)|(n,"instrument_metadata",Some(t))),
            Source::Hl=>p["funding_period_seconds"].as_u64().filter(|&n|n==3600).map(|n|(n,"documented_hourly",None)),
            _=>None,
        };
        if let Some((n,method,t))=observed_period{
            let f=funding(s(p,"funding_rate_fraction")?,n)?;
            p["funding_8h_equivalent"]=f;p["funding_period_evidence"]=json!({"seconds":n,"method":method,"metadata_observed_ms":t});converted+=1;
        }else{missing+=1;p["funding_conversion_status"]=json!("unknown_or_unavailable_period");}
    }
    Ok((converted,missing))
}

pub(super) fn enrich(input:&Path,meta:&Path,output:&Path)->Result<()>{
    let m=load(meta)?;
    // Validate lifecycle and terminal counters while streaming.
    let mut reader=BufReader::new(File::open(input)?);
    let mut out=BufWriter::new(OpenOptions::new().create_new(true).write(true).open(output)?);
    let mut src=None;let mut source=Value::Null;let mut seq=0u64;let mut in_bytes=0u64;let mut out_bytes=0u64;
    let mut terminal=false;let mut ended=false;let mut active=false;let mut sid=0u64;let mut prev=0u64;
    let mut converted=0u64;let mut missing=0u64;let mut mapped=0u64;let mut rejected=0u64;
    let mut line=Vec::new();
    loop{
        line.clear();let n=reader.by_ref().take(MAX_LINE+1).read_until(b'\n',&mut line)?;
        if n==0{break;}in_bytes+=n as u64;
        if n as u64>MAX_LINE||in_bytes>MAX_FILE||!line.ends_with(b"\n")||terminal{return Err("invalid normalized input bounds".into());}
        let mut r:Value=serde_json::from_slice(&line)?;
        if u(&r,"version")?!=1{return Err("unexpected normalized version".into());}
        if r["type"]=="normalization_end"{
            if !ended||u(&r,"input_records")?!=seq||u(&r,"mapped_records")?!=mapped||u(&r,"rejected_records")?!=rejected{return Err("normalization terminal mismatch".into());}
            // The parent digest describes the unmodified input, never the enriched output.
            if let Some(p)=r.as_object_mut().and_then(|x|x.remove("provenance")){r["parent_normalization_provenance"]=p;}
            terminal=true;r["enrichment"]=json!({"converted_fields":converted,"unavailable_fields":missing,"metadata_max_age_ms":MAX_META_AGE});
        }else{
            if ended||u(&r,"raw_seq")?!=seq{return Err("normalized sequence mismatch".into());}
            if seq==0{source=r["source"].clone();src=Some(Source::parse(&source)?);}
            if r["source"]!=source{return Err("source changed".into());}
            let wall=u(&r,"receipt_wall_ms")?;let mono=u(&r,"receipt_mono_ns")?;let session=u(&r,"session")?;
            if mono<prev{return Err("monotonic regression".into());}prev=mono;
            let kind=s(&r["payload"],"type")?.to_owned();
            match kind.as_str(){
                "run_begin" if seq==0&&session==0=>{},
                "session_begin" if seq>0&&!active&&session==sid+1=>{active=true;sid=session;},
                "session_end"|"session_error" if active&&session==sid=>{active=false;},
                "run_end" if seq>0&&!active&&session==0=>{ended=true;},
                "run_begin"|"session_begin"|"session_end"|"session_error"|"run_end"=>return Err("invalid enrichment lifecycle".into()),
                _ if active&&session==sid=>{
                    if kind=="rejected"{rejected+=1;}else{mapped+=1;}
                    let(c,n)=enrich_payload(src.ok_or("missing source")?,&mut r["payload"],wall,&m)?;
                    converted+=c;missing+=n;
                }
                _=>return Err("observation outside session".into()),
            }
            seq+=1;
        }
        // Separate schema marker, not a replacement for the raw archive.
        r["enrichment_version"]=json!(1);
        let data=serde_json::to_vec(&r)?;let size=data.len() as u64+1;
        if size>MAX_FILE-out_bytes{return Err("enriched output exceeds cap".into());}
        out.write_all(&data)?;out.write_all(b"\n")?;out_bytes+=size;
    }
    if !terminal{return Err("missing normalization terminal".into());}
    out.flush()?;out.get_ref().sync_all()?;
    println!("enriched fields={converted} unavailable={missing}");Ok(())
}
#[cfg(test)]
mod tests{
    use super::*;
    const O:&str=r#"{"code":"0","data":[{"instId":"BTC-USDT-SWAP","instType":"SWAP","ctType":"linear","ctValCcy":"BTC","settleCcy":"USDT","state":"live","ctVal":"0.01","ctMult":"2"}]}"#;
    const B:&str=r#"{"retCode":0,"result":{"category":"linear","list":[{"symbol":"BTCUSDT","contractType":"LinearPerpetual","baseCoin":"BTC","quoteCoin":"USDT","settleCoin":"USDT","status":"Trading","fundingInterval":60}]}}"#;
    #[test]fn exact_contract_math(){
        assert_eq!(okx_factor(O).unwrap().fmt(),"0.02");
        assert!(okx_factor(&O.replace("\"ctValCcy\":\"BTC\"","\"ctValCcy\":\"USD\"")).is_err());
        assert_eq!(Dec::parse("1.23456789123456789").unwrap().mul(Dec::parse("0.02").unwrap()).unwrap().fmt(),"0.0246913578246913578");
    }
    #[test]fn temporal_metadata_guard(){
        let m=Metadata{okx:Some((1000,okx_factor(O).unwrap())),bybit:None};
        let mut p=json!({"type":"trade_batch","rows":[{"quantity":"2","quantity_unit":"contract"}]});
        assert_eq!(enrich_payload(Source::OkxF,&mut p,999,&m).unwrap(),(0,1));assert!(p["rows"][0]["quantity_btc"].is_null());
        assert_eq!(enrich_payload(Source::OkxF,&mut p,1000,&m).unwrap(),(1,0));assert_eq!(p["rows"][0]["quantity_btc"],"0.04");
        assert!(usable(m.okx,1000+MAX_META_AGE+1).is_none());
    }
    #[test]fn funding_preserves_exact_rational(){
        assert_eq!(bybit_period(B).unwrap(),3600);
        assert!(bybit_period(&B.replace("60}","0}")).is_err());
        let r=funding("-0.000000000123456789",10800).unwrap();
        assert_eq!(r["numerator"],"-0.0000035555555232");assert_eq!(r["denominator"],10800);
        let mut p=json!({"type":"derivative_metrics","funding_rate_fraction":"0.0001"});
        assert_eq!(enrich_payload(Source::BinanceF,&mut p,1000,&Metadata::default()).unwrap(),(0,1));assert!(p["funding_8h_equivalent"].is_null());
    }
    #[test]fn okx_interval_from_observation(){
        let mut p=json!({"type":"derivative_metrics","funding_rate_fraction":"0.0001","funding_time_ms":1000,"next_funding_ms":3601000});
        assert_eq!(enrich_payload(Source::OkxF,&mut p,1000,&Metadata::default()).unwrap(),(1,0));
        assert_eq!(p["funding_8h_equivalent"]["denominator"],3600);
    }
}
