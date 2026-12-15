//! Bounded offline diagnostics of normalized raw observations, not acceptance replay.
use super::Result;
use radar_market_core::Fixed;
use serde_json::{json,Value};
use std::{collections::{BTreeMap,HashSet,VecDeque},fs::{File,OpenOptions},io::{BufRead,BufReader,Read,Write},path::Path};

const MAX_INPUT:u64=2*1024*1024*1024;
const MAX_LINE:usize=32*1024*1024;
const ID_LIMIT:usize=100_000;
const CLAMP:i64=60_000;
const KINDS:[&str;8]=["trade_batch","quote","book_snapshot","book_delta","derivative_metrics","liquidation_batch","option_catalog","option_chain"];

fn text<'a>(v:&'a Value,k:&str)->Result<&'a str>{v.get(k).and_then(Value::as_str).ok_or_else(||format!("invalid quality field {k}").into())}
fn uint(v:&Value,k:&str)->Result<u64>{v.get(k).and_then(Value::as_u64).ok_or_else(||format!("invalid quality integer {k}").into())}
fn optional_uint(v:&Value,k:&str)->Result<Option<u64>>{
    match v.get(k){None|Some(Value::Null)=>Ok(None),Some(x)=>Ok(Some(x.as_u64().ok_or("invalid optional timestamp")?))}
}
fn rows<'a>(v:&'a Value,k:&str)->Result<&'a Vec<Value>>{v.get(k).and_then(Value::as_array).ok_or_else(||format!("invalid quality rows {k}").into())}
fn source_ok(v:&Value)->Result<()>{
    if v.as_object().is_none_or(|m|m.len()!=4)||!(1..=3600).contains(&uint(v,"requested_seconds")?){return Err("invalid source metadata".into());}
    match(text(v,"venue")?,text(v,"market")?,text(v,"symbol")?){
        ("binance"|"bybit","spot"|"usdt_perpetual","BTCUSDT")|
        ("okx","spot","BTC-USDT")|("okx","usdt_perpetual","BTC-USDT-SWAP")|
        ("coinbase","spot","BTC-USD")|("kraken","spot","BTC/USD")|
        ("hyperliquid","usdc_collateral_perpetual","BTC")|("deribit","btc_settled_options","BTC")=>Ok(()),
        _=>Err("unknown source identity".into())
    }
}

#[derive(Default)]
struct Histogram{bins:BTreeMap<i64,u64>,n:u64,below:u64,above:u64}
impl Histogram{
    fn add(&mut self,x:i128){
        if x< -(CLAMP as i128){self.below+=1;}else if x>CLAMP as i128{self.above+=1;}
        let b=x.clamp(-(CLAMP as i128),CLAMP as i128) as i64;
        *self.bins.entry(b).or_default()+=1;self.n+=1;
    }
    fn q(&self,p:u64)->Option<i64>{
        if self.n==0{return None;}
        let rank=((self.n as u128*p as u128+99)/100) as u64;
        let mut count=0;for (&x,&n) in &self.bins{count+=n;if count>=rank{return Some(x);}}
        None
    }
    fn report(&self)->Value{json!({"samples":self.n,"p50_ms":self.q(50),"p95_ms":self.q(95),"p99_ms":self.q(99),
        "below_minus_60000_ms":self.below,"above_60000_ms":self.above,"clamp_ms":CLAMP})}
}
#[derive(Default)]
struct Stream{
    frames:u64,observations:u64,missing_time:u64,negative_age:u64,future_over_5s:u64,age_over_threshold:u64,
    age:Histogram,gaps:Histogram,last_receipt:Option<(u64,u64)>,
}
impl Stream{
    fn frame(&mut self,sid:u64,mono:u64){
        self.frames+=1;
        if let Some((prev_sid,prev))=self.last_receipt{
            if prev_sid==sid{self.gaps.add(((mono-prev)/1_000_000) as i128);}
        }
        self.last_receipt=Some((sid,mono));
    }
    fn observe(&mut self,t:Option<u64>,wall:u64,threshold:u64){
        self.observations+=1;
        if let Some(t)=t{
            let age=wall as i128-t as i128;
            self.age.add(age);
            if age<0{self.negative_age+=1;}
            if age< -5000{self.future_over_5s+=1;}
            if age>threshold as i128{self.age_over_threshold+=1;}
        }else{self.missing_time+=1;}
    }
    fn report(&self,threshold:u64)->Value{json!({"frames":self.frames,"observations":self.observations,
        "missing_exchange_time":self.missing_time,"negative_age":self.negative_age,"future_over_5s":self.future_over_5s,
        "age_threshold_ms":threshold,"age_over_threshold":self.age_over_threshold,"apparent_age":self.age.report(),
        "interarrival_same_session":self.gaps.report()})}
}
fn threshold(kind:&str)->u64{match kind{"quote"|"book_snapshot"|"book_delta"=>2000,"trade_batch"|"derivative_metrics"|"liquidation_batch"=>5000,_=>30000}}
struct Recent{
    set:HashSet<String>,fifo:VecDeque<String>,limit:usize,duplicates:u64,evicted:u64,
}
impl Recent{
    fn new(limit:usize)->Self{Self{set:HashSet::new(),fifo:VecDeque::new(),limit,duplicates:0,evicted:0}}
    fn add(&mut self,key:String){
        if self.set.contains(&key){self.duplicates+=1;return;}
        if self.fifo.len()==self.limit{
            if let Some(old)=self.fifo.pop_front(){self.set.remove(&old);self.evicted+=1;}
        }
        self.set.insert(key.clone());self.fifo.push_back(key);
    }
}

#[derive(Default)]
struct DepthChain{last:Option<u64>,bridges:u64,links:u64,gaps:u64,old:u64,unanchored:u64}
impl DepthChain{
    fn reset(&mut self){self.last=None;}
    fn spot_snapshot(&mut self,p:&Value)->Result<()>{self.last=Some(uint(&p["sequence"],"last")?);Ok(())}
    fn delta(&mut self,p:&Value,futures:bool)->Result<()>{
        let seq=&p["sequence"];let first=uint(seq,"first")?;let last=uint(seq,"last")?;
        if first>last{return Err("invalid depth sequence range".into());}
        if let Some(prev)=self.last{
            if last<=prev{self.old+=1;return Ok(());}
            let linked=if futures{optional_uint(seq,"previous")?==Some(prev)}
                else{first<=prev.saturating_add(1)};
            if linked{self.links+=1;}else{self.gaps+=1;}
        }else{self.unanchored+=1;}
        self.last=Some(last);Ok(())
    }
    fn report(&self)->Value{json!({"linked":self.links,"candidate_gaps":self.gaps,"old_or_repeat":self.old,
        "unanchored":self.unanchored,"snapshot_anchors":self.bridges,
        "scope":"raw candidate order; spot pre-snapshot buffered deltas not replayed"})}
}

pub(super) struct Quality{
    streams:BTreeMap<String,Stream>,recent:Recent,depth:DepthChain,
    wall_backsteps:u64,wall_offset_jumps:u64,interruptions:u64,rejected:u64,source_errors:u64,
    crossed_or_locked:u64,quote_comparable:u64,quote_unassessable:u64,option_delayed:u64,
    previous_clock:Option<(u64,u64)>,raw_summary:Value,
}
impl Quality{
    pub(super) fn new()->Self{Self{streams:BTreeMap::new(),recent:Recent::new(ID_LIMIT),depth:DepthChain::default(),
        wall_backsteps:0,wall_offset_jumps:0,interruptions:0,rejected:0,source_errors:0,crossed_or_locked:0,
        quote_comparable:0,quote_unassessable:0,option_delayed:0,previous_clock:None,raw_summary:Value::Null}}
    pub(super) fn clock(&mut self,wall:u64,mono:u64){
        if let Some((w,m))=self.previous_clock{
            if wall<w{self.wall_backsteps+=1;}
            let offset_delta=(wall as i128-w as i128)-((mono-m) as i128/1_000_000);
            if offset_delta.abs()>100{self.wall_offset_jumps+=1;}
        }
        self.previous_clock=Some((wall,mono));
    }
    fn quote(&mut self,b:&Value,a:&Value){
        let pair=b.as_str().and_then(|s|Fixed::parse(s).ok()).zip(a.as_str().and_then(|s|Fixed::parse(s).ok()));
        if let Some((bid,ask))=pair{self.quote_comparable+=1;if bid>=ask{self.crossed_or_locked+=1;}}
        else{self.quote_unassessable+=1;}
    }
    pub(super) fn payload(&mut self,p:&Value,src:&Value,sid:u64,wall:u64,mono:u64)->Result<()>{
        let k=text(p,"type")?;
        match k{
            "session_begin"=>{self.depth.reset();return Ok(());}
            "session_error"=>{self.interruptions+=1;return Ok(());}
            "rejected"=>{self.rejected+=1;return Ok(());}
            "source_error"=>{self.source_errors+=1;return Ok(());}
            "run_end"=>{self.raw_summary=p.get("raw_summary").cloned().ok_or("missing raw summary")?;return Ok(());}
            "run_begin"|"session_end"|"control"=>return Ok(()),
            _=>{}
        }
        if !KINDS.contains(&k){return Err("unknown normalized payload".into());}
        let st=self.streams.entry(k.to_owned()).or_default();
        st.frame(sid,mono);
        let limit=threshold(k);
        match k{
            "trade_batch"|"liquidation_batch"=>{
                let batch=rows(p,"rows")?;
                if batch.is_empty()||batch.len()>20_000{return Err("invalid quality batch size".into());}
                for r in batch{
                    let t=optional_uint(r,"exchange_time_ms")?;st.observe(t,wall,limit);
                    if k=="trade_batch"{
                        let id=text(r,"trade_id")?;
                        if id.is_empty()||id.len()>128{return Err("invalid trade id".into());}
                        let key=if src["venue"]=="hyperliquid"{format!("{}:{id}",t.ok_or("missing HL trade time")?)}else{id.to_owned()};
                        self.recent.add(key);
                    }
                }
            }
            "option_catalog"|"option_chain"=>{
                let batch=rows(p,"rows")?;
                if batch.is_empty()||batch.len()>20_000{return Err("invalid option batch".into());}
                for r in batch{
                    // Summary creation is not exchange event time, and OI is delayed.
                    st.observe(None,wall,limit);
                    if k=="option_chain"&&optional_uint(r,"oi_delay_seconds")?==Some(28800){self.option_delayed+=1;}
                }
            }
            _=>st.observe(optional_uint(p,"exchange_time_ms")?,wall,limit),
        }
        if k=="quote"{self.quote(&p["bid"],&p["ask"]);}
        if k=="book_snapshot"{
            let b=rows(p,"bids")?;let a=rows(p,"asks")?;
            // Only complete visible snapshot sides, never compare delta sides.
            if let (Some(b),Some(a))=(b.first(),a.first()){self.quote(&b["price"],&a["price"]);}else{self.quote_unassessable+=1;}
            if src["venue"]=="binance"&&src["market"]=="spot"{self.depth.spot_snapshot(p)?;self.depth.bridges+=1;}
        }
        if k=="book_delta"&&src["venue"]=="binance"{self.depth.delta(p,src["market"]=="usdt_perpetual")?;}
        Ok(())
    }
    pub(super) fn report(&self,src:&Value,records:u64)->Value{
        let streams:BTreeMap<_,_>=self.streams.iter().map(|(k,v)|(k.clone(),v.report(threshold(k)))).collect();
        json!({"version":1,"source":src,"normalized_records":records,"streams":streams,
            "clock":{"wall_backsteps":self.wall_backsteps,"wall_vs_monotonic_jumps_over_100ms":self.wall_offset_jumps},
            "trade_ids":{"repeat_observations":self.recent.duplicates,"evicted_keys":self.recent.evicted,"retained_keys":self.recent.set.len(),"capacity":ID_LIMIT},
            "binance_depth_candidate_chain":self.depth.report(),
            "quotes":{"comparable":self.quote_comparable,"crossed_or_locked":self.crossed_or_locked,"unassessable":self.quote_unassessable},
            "session_interruptions":self.interruptions,"normalization_rejections":self.rejected,"source_error_records":self.source_errors,
            "option_rows_with_8h_oi_delay":self.option_delayed,"collector_summary":self.raw_summary,
            "scope":"raw observation diagnostics, not accepted-event replay or trading readiness",
            "timing_note":"receipt wall minus provider timestamp includes clock offset, batching and source event semantics; not network latency",
            "limitations":["no independent exchange completeness proof","no cross-venue comparison","no calibrated clock offset","no full order book reconstruction","no composite quality score"]})
    }
}

fn inspect(input:&Path)->Result<Value>{
    let mut reader=BufReader::new(File::open(input)?);let mut line=Vec::new();let mut bytes=0u64;
    let mut seq=0u64;let mut source=Value::Null;let mut q=Quality::new();
    let mut sid=0u64;let mut active=false;let mut run_end=false;let mut terminal=false;let mut previous=0u64;
    let mut mapped=0u64;let mut rejected=0u64;
    loop{
        line.clear();let n=reader.by_ref().take(MAX_LINE as u64+1).read_until(b'\n',&mut line)?;
        if n==0{break;}
        bytes+=n as u64;
        if n>MAX_LINE||bytes>MAX_INPUT||!line.ends_with(b"\n")||terminal{return Err("invalid normalized size/termination".into());}
        let r:Value=serde_json::from_slice(&line)?;
        if uint(&r,"version")?!=1{return Err("unknown normalized version".into());}
        if r.get("type").and_then(Value::as_str)==Some("normalization_end"){
            if !run_end||uint(&r,"input_records")?!=seq||uint(&r,"mapped_records")?!=mapped||uint(&r,"rejected_records")?!=rejected{
                return Err("normalization terminal mismatch".into());
            }
            terminal=true;continue;
        }
        if run_end||uint(&r,"raw_seq")?!=seq{return Err("normalized sequence mismatch".into());}
        let src=r.get("source").ok_or("missing source")?;
        let p=r.get("payload").ok_or("missing payload")?;
        let k=text(p,"type")?;let session=uint(&r,"session")?;
        let wall=uint(&r,"receipt_wall_ms")?;let mono=uint(&r,"receipt_mono_ns")?;
        if mono<previous{return Err("normalized monotonic backstep".into());}previous=mono;
        if seq==0{source_ok(src)?;source=src.clone();}
        if src!=&source{return Err("source changed in capture".into());}
        match k{
            "run_begin" if seq==0&&session==0=>{}
            "session_begin" if seq>0&&!active&&session==sid+1=>{sid=session;active=true;}
            "session_end"|"session_error" if active&&session==sid=>{active=false;}
            "run_end" if seq>0&&!active&&session==0=>{run_end=true;}
            "run_begin"|"session_begin"|"session_end"|"session_error"|"run_end"=>return Err("invalid normalized lifecycle".into()),
            _ if active&&session==sid=>{if k=="rejected"{rejected+=1;}else{mapped+=1;}}
            _=>return Err("observation outside session".into()),
        }
        q.clock(wall,mono);q.payload(p,src,session,wall,mono)?;seq+=1;
    }
    if !terminal{return Err("incomplete normalized input".into());}
    Ok(q.report(&source,seq))
}
pub(super) fn run(input:&Path,output:&Path)->Result<()>{
    let report=inspect(input)?;
    let mut f=OpenOptions::new().create_new(true).write(true).open(output)?;
    serde_json::to_writer_pretty(&mut f,&report)?;f.write_all(b"\n")?;f.sync_all()?;
    println!("{}",serde_json::to_string(&report)?);
    Ok(())
}

#[cfg(test)]
mod tests{
    use super::*;
    #[test]fn histogram_signed_and_bounded(){
        let mut h=Histogram::default();assert_eq!(h.q(99),None);
        for n in [-100000,-20,0,10,20,100000]{h.add(n);}
        assert_eq!(h.q(50),Some(0));assert_eq!(h.q(95),Some(60000));assert_eq!((h.below,h.above),(1,1));
    }
    #[test]fn repeat_cache_evicts_and_counts(){
        let mut r=Recent::new(2);for k in ["a","a","b","c","a"]{r.add(k.into());}
        assert_eq!((r.duplicates,r.evicted,r.set.len()),(1,2,2));
    }
    #[test]fn age_and_interarrival_are_distinct(){
        let mut s=Stream::default();s.frame(1,0);s.observe(Some(2000),1000,2000);
        s.frame(1,10_000_000);s.observe(Some(1),6000,2000);
        s.frame(2,999_000_000);s.observe(None,7000,2000);
        assert_eq!((s.negative_age,s.age_over_threshold,s.missing_time,s.gaps.n),(1,1,1,1));
        assert_eq!(s.gaps.q(50),Some(10));
    }
    #[test]fn futures_link_and_spot_candidate_gaps(){
        let mut d=DepthChain::default();
        let p=|u,pu|json!({"sequence":{"first":u,"last":u,"previous":pu}});
        d.delta(&p(10,9),true).unwrap();d.delta(&p(12,10),true).unwrap();d.delta(&p(14,13),true).unwrap();
        d.delta(&p(14,13),true).unwrap();
        assert_eq!((d.unanchored,d.links,d.gaps,d.old),(1,1,1,1));
        d.reset();d.spot_snapshot(&json!({"sequence":{"last":20}})).unwrap();d.delta(&p(23,22),false).unwrap();
        assert_eq!(d.gaps,2);
    }
    #[test]fn crossed_quotes_and_clock(){
        let mut q=Quality::new();q.quote(&json!("100"),&json!("99"));q.quote(&json!("99"),&json!("100"));q.quote(&json!("1.000000001"),&json!("2"));
        q.clock(1000,0);q.clock(800,1_000_000);
        assert_eq!((q.crossed_or_locked,q.quote_comparable,q.quote_unassessable,q.wall_backsteps,q.wall_offset_jumps),(1,2,1,1,1));
    }
    #[test]fn full_normalized_lifecycle_and_terminal(){
        let p=std::env::temp_dir().join(format!("radar-quality-{}-{}.jsonl",std::process::id(),std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()));
        let src=json!({"venue":"coinbase","market":"spot","symbol":"BTC-USD","requested_seconds":60});
        let mut f=File::create(&p).unwrap();
        for (i,(sid,payload)) in [(0,json!({"type":"run_begin"})),(1,json!({"type":"session_begin"})),
            (1,json!({"type":"trade_batch","rows":[{"trade_id":"a","exchange_time_ms":999}]})),
            (1,json!({"type":"trade_batch","rows":[{"trade_id":"a","exchange_time_ms":999}]})),
            (1,json!({"type":"session_end"})),(0,json!({"type":"run_end","raw_summary":{}}))].into_iter().enumerate(){
            writeln!(f,"{}",json!({"version":1,"source":src,"raw_seq":i,"session":sid,"receipt_wall_ms":1000+i,"receipt_mono_ns":i*1_000_000,"payload":payload})).unwrap();
        }
        f.flush().unwrap();assert!(inspect(&p).is_err());
        writeln!(f,"{}",json!({"version":1,"type":"normalization_end","input_records":6,"mapped_records":2,"rejected_records":0})).unwrap();drop(f);
        let r=inspect(&p).unwrap();assert_eq!(r["trade_ids"]["repeat_observations"],1);assert_eq!(r["streams"]["trade_batch"]["apparent_age"]["samples"],2);
        std::fs::remove_file(p).unwrap();
    }
}
