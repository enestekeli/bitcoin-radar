//! Offline causal same-run cross-venue candidate price diagnostics.
use super::{normalize::{self,Source},Result,ARCHIVE_LIMIT};
use radar_market_core::Fixed;
use serde_json::{json,Value};
use std::{collections::{BTreeMap,BTreeSet},fs::{File,OpenOptions},io::{BufRead,BufReader,Read,Write},path::Path};
const MAX_LINE:u64=8*1024*1024+1;
const MAX_MANIFEST:u64=1024*1024;
const PEER_AGE_NS:u64=500_000_000;
const MAX_EVENT_AGE_MS:i128=2000;
const FUTURE_TOLERANCE_MS:i128=100;
const CLOCK_TOLERANCE_MS:i128=250;
const MAX_BPS:u64=1000;
const MODES:[&str;10]=["binance","okx","bybit","coinbase","kraken","binance-futures","okx-futures","bybit-futures","hyperliquid","deribit-options"];

fn s<'a>(v:&'a Value,k:&str)->Result<&'a str>{v.get(k).and_then(Value::as_str).ok_or_else(||format!("invalid cross text {k}").into())}
fn u(v:&Value,k:&str)->Result<u64>{v.get(k).and_then(Value::as_u64).ok_or_else(||format!("invalid cross integer {k}").into())}
fn a<'a>(v:&'a Value,k:&str)->Result<&'a Vec<Value>>{v.get(k).and_then(Value::as_array).ok_or_else(||format!("invalid cross array {k}").into())}
fn load(path:&Path)->Result<Value>{
    let mut data=Vec::new();File::open(path)?.take(MAX_MANIFEST+1).read_to_end(&mut data)?;
    if data.len() as u64>MAX_MANIFEST{return Err("manifest too large".into());}
    Ok(serde_json::from_slice(&data)?)
}
fn mode(src:&Value)->Result<&'static str>{
    Ok(match Source::parse(src)?{
        Source::Binance=>"binance",Source::Okx=>"okx",Source::Bybit=>"bybit",Source::Coinbase=>"coinbase",Source::Kraken=>"kraken",
        Source::BinanceF=>"binance-futures",Source::OkxF=>"okx-futures",Source::BybitF=>"bybit-futures",Source::Hl=>"hyperliquid",Source::Deribit=>"deribit-options",
    })
}
struct Raw{
    reader:BufReader<File>,name:String,expected_bytes:u64,expected_seconds:u64,bytes:u64,seq:u64,
    session:u64,active:bool,ended:bool,previous:u64,src:Option<Source>,meta:Value,
}
struct Record{mono:u64,wall:u64,kind:String,raw:String}
impl Raw{
    fn open(dir:&Path,name:&str,bytes:u64,seconds:u64)->Result<Self>{
        let file=File::open(dir.join(format!("{name}.jsonl")))?;
        if bytes==0||bytes>ARCHIVE_LIMIT||file.metadata()?.len()!=bytes{return Err("archive length differs from supervisor report".into());}
        Ok(Self{reader:BufReader::new(file),name:name.into(),expected_bytes:bytes,expected_seconds:seconds,bytes:0,seq:0,session:0,active:false,ended:false,previous:0,src:None,meta:Value::Null})
    }
    fn next(&mut self)->Result<Option<Record>>{
        let mut line=Vec::new();
        let n=self.reader.by_ref().take(MAX_LINE+1).read_until(b'\n',&mut line)?;
        if n==0{
            if !self.ended||self.bytes!=self.expected_bytes{return Err("incomplete cross archive".into());}
            return Ok(None);
        }
        self.bytes+=n as u64;
        if self.ended||n as u64>MAX_LINE||self.bytes>self.expected_bytes||!line.ends_with(b"\n"){return Err("invalid cross archive bounds".into());}
        let r:Value=serde_json::from_slice(&line)?;
        if r.as_object().is_none_or(|m|m.len()!=7)||u(&r,"version")?!=2||u(&r,"seq")?!=self.seq{return Err("cross archive sequence mismatch".into());}
        let mono=u(&r,"receipt_mono_ns")?;let wall=u(&r,"receipt_wall_ms")?;let sid=u(&r,"session")?;
        let k=s(&r,"kind")?;let raw=s(&r,"raw")?;
        if mono<self.previous{return Err("cross archive monotonic regression".into());}
        self.previous=mono;
        match k{
            "run_begin" if self.seq==0&&sid==0=>{
                self.meta=serde_json::from_str(raw)?;
                if mode(&self.meta)?!=self.name||u(&self.meta,"requested_seconds")?!=self.expected_seconds{return Err("cross source metadata mismatch".into());}
                self.src=Some(Source::parse(&self.meta)?);
            }
            "session_begin" if self.src.is_some()&&!self.active&&sid==self.session+1&&raw.is_empty()=>{self.active=true;self.session=sid;}
            "session_end"|"session_error" if self.active&&sid==self.session=>{self.active=false;}
            "run_end" if self.src.is_some()&&!self.active&&sid==0=>{self.ended=true;}
            "event"|"snapshot"|"oi"|"oi_error"|"option_catalog"|"option_chain" if self.active&&sid==self.session=>{}
            _=>return Err("cross archive lifecycle mismatch".into()),
        }
        self.seq+=1;
        Ok(Some(Record{mono,wall,kind:k.into(),raw:raw.into()}))
    }
}
#[derive(Clone,Copy,Debug,PartialEq,Eq,PartialOrd,Ord)]
enum Kind{Trade,Quote,Mark}
impl Kind{fn label(self)->&'static str{match self{Self::Trade=>"trade",Self::Quote=>"visible_mid",Self::Mark=>"mark"}}}
#[derive(Clone,Copy,Debug)]
struct Price{kind:Kind,twice:u128,ts:u64,mono:u64}
fn px(v:&Value)->Option<u64>{let n=Fixed::parse(v.as_str()?).ok()?.units();(n>0).then_some(n)}
fn candidate(p:&Value,mono:u64)->Option<(Kind,Option<Price>)>{
    let k=p["type"].as_str()?;
    let (kind,price,time)=match k{
        "trade_batch"=>{
            let rows=p["rows"].as_array()?;
            // At the frame receipt, all its rows are available. Prefer the
            // highest source timestamp, last row on equal timestamps.
            let r=rows.iter().filter(|r|r["exchange_time_ms"].as_u64().is_some()).max_by_key(|r|r["exchange_time_ms"].as_u64())?;
            (Kind::Trade,px(&r["price"]).map(|x|2*x as u128),r["exchange_time_ms"].as_u64())
        }
        "quote"|"book_snapshot"=>{
            let (b,a)=if k=="quote"{(px(&p["bid"]),px(&p["ask"]))}
                else{(px(&p["bids"][0]["price"]),px(&p["asks"][0]["price"]))};
            (Kind::Quote,b.zip(a).filter(|(b,a)|b<a).map(|(b,a)|b as u128+a as u128),p["exchange_time_ms"].as_u64())
        }
        "derivative_metrics" if !p["mark_price"].is_null()=>(Kind::Mark,px(&p["mark_price"]).map(|x|2*x as u128),p["exchange_time_ms"].as_u64()),
        _=>return None,
    };
    Some((kind,price.zip(time).map(|(twice,ts)|Price{kind,twice,ts,mono})))
}
fn group(src:&Value)->Result<&'static str>{
    match (s(src,"market")?,s(src,"venue")?){
        ("spot","binance"|"okx"|"bybit")=>Ok("spot_USDT"),
        ("spot","coinbase"|"kraken")=>Ok("spot_USD"),
        ("usdt_perpetual","binance"|"okx"|"bybit")=>Ok("perpetual_USDT"),
        ("usdc_collateral_perpetual","hyperliquid")=>Ok("perpetual_USDC_collateral"),
        _=>Err("noncomparable market".into())
    }
}
fn age_ok(p:Price,wall:u64)->bool{
    let age=wall as i128-p.ts as i128;
    (-FUTURE_TOLERANCE_MS..=MAX_EVENT_AGE_MS).contains(&age)
}
fn clock_ok(wall:u64,mono:u64,before:u64,after:u64)->bool{
    let origin=wall as i128-(mono/1_000_000) as i128;
    origin>=before as i128-CLOCK_TOLERANCE_MS&&origin<=after as i128+CLOCK_TOLERANCE_MS
}
#[derive(Default)]
struct Stats{n:u64,bins:BTreeMap<u64,u64>,over5:u64,over10:u64,over25:u64,over_cap:u64,peak_milli_bps:u64,stale:u64,tie:u64}
impl Stats{
    fn compare(&mut self,current:Price,peer:Price){
        if peer.mono>=current.mono{self.tie+=1;return;}
        if current.mono-peer.mono>PEER_AGE_NS{self.stale+=1;return;}
        // Symmetric absolute difference / arithmetic mean; integer
        // thousandths of a basis point, rounded down, no float arithmetic.
        let m=(current.twice.abs_diff(peer.twice)*20_000_000/(current.twice+peer.twice)) as u64;
        self.n+=1;*self.bins.entry((m/1000).min(MAX_BPS)).or_default()+=1;
        self.over5+=u64::from(m>5000);self.over10+=u64::from(m>10000);self.over25+=u64::from(m>25000);
        self.over_cap+=u64::from(m>MAX_BPS*1000);self.peak_milli_bps=self.peak_milli_bps.max(m);
    }
    fn q(&self,p:u64)->Option<u64>{
        if self.n==0{return None;}let rank=((self.n as u128*p as u128+99)/100) as u64;
        let mut n=0;for (&b,&c) in &self.bins{n+=c;if n>=rank{return Some(b);}}None
    }
    fn report(&self)->Value{json!({"samples":self.n,"p50_bps_floor":self.q(50),"p95_bps_floor":self.q(95),"p99_bps_floor":self.q(99),
        "max_milli_bps":if self.n>0{Some(self.peak_milli_bps)}else{None},"over_5bps":self.over5,"over_10bps":self.over10,
        "over_25bps":self.over25,"over_histogram_cap":self.over_cap,"stale_peer_skips":self.stale,"same_or_later_receipt_skips":self.tie})}
}
#[derive(Default)]
struct Feed{latest:BTreeMap<Kind,Price>,clock_invalid:u64,rejected:u64,unusable:u64,age_rejected:u64,regressed:u64,accepted_candidates:u64}
struct Compare{feeds:Vec<Feed>,groups:Vec<&'static str>,pairs:BTreeMap<(usize,usize,Kind),Stats>}
impl Compare{
    fn new(groups:Vec<&'static str>)->Self{
        let feeds=(0..groups.len()).map(|_|Feed::default()).collect();
        Self{feeds,groups,pairs:BTreeMap::new()}
    }
    fn reset(&mut self,i:usize){self.feeds[i].latest.clear();}
    fn ingest(&mut self,i:usize,k:Kind,p:Option<Price>,wall:u64){
        let Some(p)=p else{self.feeds[i].latest.remove(&k);self.feeds[i].unusable+=1;return;};
        if !age_ok(p,wall){self.feeds[i].latest.remove(&k);self.feeds[i].age_rejected+=1;return;}
        if self.feeds[i].latest.get(&k).is_some_and(|prev|p.ts<prev.ts){
            self.feeds[i].latest.remove(&k);self.feeds[i].regressed+=1;return;
        }
        self.feeds[i].accepted_candidates+=1;
        for j in 0..self.feeds.len(){
            if i==j||self.groups[i]!=self.groups[j]{continue;}
            if let Some(peer)=self.feeds[j].latest.get(&k).copied(){
                let stats=self.pairs.entry((i.min(j),i.max(j),p.kind)).or_default();
                if !age_ok(peer,wall){stats.stale+=1;continue;}
                stats.compare(p,peer);
            }
        }
        self.feeds[i].latest.insert(k,p);
    }
}

pub(super) fn run(dir:&Path,output:&Path)->Result<()>{
    let manifest=load(&dir.join("run.json"))?;let report=load(&dir.join("report.json"))?;
    if u(&manifest,"version")?!=1||u(&report,"version")?!=1||s(&manifest["clock"],"origin")?!="shared process monotonic"{return Err("not a shared-clock supervisor run".into());}
    let before=u(&manifest["clock"],"wall_before_ms")?;let after=u(&manifest["clock"],"wall_after_ms")?;
    if after<before||after-before>100{return Err("invalid shared clock anchor".into());}
    let seconds=u(&manifest,"requested_seconds")?;
    if !(1..=3600).contains(&seconds){return Err("invalid run seconds".into());}
    let names=a(&manifest,"modes")?;let results=a(&report,"results")?;
    if names.is_empty()||names.len()>10||names.len()!=results.len()||u(&report,"requested_sources")?!=names.len() as u64{return Err("invalid supervisor source count".into());}
    let mut seen=BTreeSet::new();let mut excluded=Vec::new();let mut readers=Vec::new();let mut heads=Vec::new();
    for n in names{
        let name=n.as_str().ok_or("invalid supervisor mode")?;
        if !MODES.contains(&name)||!seen.insert(name){return Err("unknown or duplicate supervisor mode".into());}
        let found:Vec<_>=results.iter().filter(|r|r["mode"].as_str()==Some(name)).collect();
        if found.len()!=1{return Err("missing or duplicate supervisor result".into());}
        let r=found[0];
        if r["archive"].as_str()!=Some(format!("{name}.jsonl").as_str()){return Err("unexpected supervisor archive name".into());}
        if name=="deribit-options"||r["ok"].as_bool()!=Some(true){
            excluded.push(json!({"mode":name,"reason":if name=="deribit-options"{"different option instrument"}else{"supervisor did not report accepted samples"}}));continue;
        }
        let mut reader=Raw::open(dir,name,u(r,"bytes")?,seconds)?;
        let head=reader.next()?.ok_or("missing run begin")?;
        if head.kind!="run_begin"{return Err("missing cross run begin".into());}
        readers.push(reader);heads.push(Some(head));
    }
    let groups=readers.iter().map(|r|group(&r.meta)).collect::<Result<Vec<_>>>()?;
    let mut cmp=Compare::new(groups);
    // Streaming k-way merge of at most nine archives. Only earlier receipt
    // observations are eligible peers; equal receipt times never compared.
    while let Some(i)=heads.iter().enumerate().filter_map(|(i,r)|r.as_ref().map(|r|(i,r.mono))).min_by_key(|(i,t)|(*t,*i)).map(|(i,_)|i){
        let r=heads[i].take().unwrap();
        if !clock_ok(r.wall,r.mono,before,after){cmp.reset(i);cmp.feeds[i].clock_invalid+=1;}
        else if matches!(r.kind.as_str(),"run_begin"|"session_begin"|"session_end"|"session_error"|"run_end"|"oi_error"){cmp.reset(i);}
        else{
            match normalize::normalize(readers[i].src.ok_or("missing source")?,&r.kind,&r.raw){
                Ok(p)=>{if let Some((kind,price))=candidate(&p,r.mono){cmp.ingest(i,kind,price,r.wall);}},
                Err(_)=>{cmp.reset(i);cmp.feeds[i].rejected+=1;}
            }
        }
        heads[i]=readers[i].next()?;
    }
    let feeds:Vec<_>=readers.iter().enumerate().map(|(i,r)|{
        let f=&cmp.feeds[i];json!({"mode":r.name,"group":cmp.groups[i],"raw_records":r.seq,"candidates":f.accepted_candidates,
            "clock_anchor_rejections":f.clock_invalid,"normalization_rejections":f.rejected,"unusable_prices_or_timestamps":f.unusable,
            "apparent_age_rejections":f.age_rejected,"source_time_regressions":f.regressed})
    }).collect();
    let pairs:Vec<_>=cmp.pairs.iter().map(|(&(i,j,k),v)|json!({"left":readers[i].name,"right":readers[j].name,"group":cmp.groups[i],"price_kind":k.label(),"diagnostics":v.report()})).collect();
    let count:u64=cmp.pairs.values().map(|s|s.n).sum();
    let result=json!({"version":1,"comparisons":count,"feeds":feeds,"excluded":excluded,"pairs":pairs,
        "peer_max_age_ms":PEER_AGE_NS/1_000_000,"apparent_age_max_ms":MAX_EVENT_AGE_MS,"future_tolerance_ms":FUTURE_TOLERANCE_MS,
        "clock_anchor_tolerance_ms":CLOCK_TOLERANCE_MS,"histogram_cap_bps":MAX_BPS,
        "scope":"same-run raw candidate observations; not accepted replay, arbitrage, execution or exchange accuracy proof",
        "limitations":["no FX or collateral conversion","no full book replay","no independent source clock calibration","event-weighted comparisons not time-weighted","manifest and length checks not cryptographic provenance"]});
    let mut f=OpenOptions::new().create_new(true).write(true).open(output)?;
    serde_json::to_writer_pretty(&mut f,&result)?;f.write_all(b"\n")?;f.sync_all()?;
    println!("cross-venue comparisons={count}");
    if count==0{return Err("no eligible pair comparisons; see report".into());}Ok(())
}
#[cfg(test)]
mod tests{
    use super::*;
    fn p(t:u64,m:u64,x:u128)->Price{Price{kind:Kind::Trade,twice:x,ts:t,mono:m}}
    #[test]fn no_future_equal_or_stale_peer(){
        let mut stats=Stats::default();
        stats.compare(p(1000,100,200),p(1000,100,202));
        stats.compare(p(1000,100,200),p(1000,101,202));
        stats.compare(p(1000,PEER_AGE_NS+1,200),p(1000,0,202));
        stats.compare(p(1000,200,200),p(1000,100,202));
        assert_eq!((stats.n,stats.tie,stats.stale),(1,2,1));
        assert_eq!(stats.q(50),Some(99));
    }
    #[test]fn same_market_only_and_reset(){
        let mut c=Compare::new(vec!["spot_USDT","spot_USD","spot_USDT"]);
        c.ingest(0,Kind::Trade,Some(p(1000,10,200)),1000);
        c.ingest(1,Kind::Trade,Some(p(1000,20,202)),1000);
        c.ingest(2,Kind::Trade,Some(p(1000,30,204)),1000);
        assert_eq!(c.pairs.len(),1);assert_eq!(c.pairs[&(0,2,Kind::Trade)].n,1);
        c.reset(0);c.ingest(2,Kind::Trade,Some(p(1000,40,204)),1000);
        assert_eq!(c.pairs[&(0,2,Kind::Trade)].n,1);
    }
    #[test]fn candidate_exact_mid_and_missing_timestamp(){
        let q=json!({"type":"quote","bid":"99","ask":"101","exchange_time_ms":1000});
        assert_eq!(candidate(&q,10).unwrap().1.unwrap().twice,20_000_000_000);
        let q=json!({"type":"quote","bid":"99","ask":"101"});
        assert!(candidate(&q,10).unwrap().1.is_none());
        assert!(candidate(&json!({"type":"book_delta","bids":[],"asks":[]}),10).is_none());
    }
    #[test]fn clock_and_event_age(){
        assert!(clock_ok(1100,100_000_000,1000,1001));
        assert!(!clock_ok(2000,100_000_000,1000,1001));
        assert!(!age_ok(p(1200,0,200),1000));
        assert!(!age_ok(p(1000,0,200),3001));
    }
    #[test]fn group_identity_does_not_assume_fx(){
        assert_eq!(group(&json!({"market":"spot","venue":"coinbase"})).unwrap(),"spot_USD");
        assert_eq!(group(&json!({"market":"spot","venue":"binance"})).unwrap(),"spot_USDT");
        assert_eq!(group(&json!({"market":"usdc_collateral_perpetual","venue":"hyperliquid"})).unwrap(),"perpetual_USDC_collateral");
    }
}
